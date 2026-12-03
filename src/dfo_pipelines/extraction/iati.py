"""Fetch the IATI Tables snapshot and the Bulk Data Service indexes.

IATI Tables publishes its whole corpus as one zip of CSVs. The zip is downloaded
once, pinned to the observed ETag, so every table a landing writes comes from the
same snapshot. The Bulk Data Service publishes two JSON indexes from one build,
each downloaded at its own observed ETag.
"""

import csv
import io
import json
import tempfile
import zipfile
from datetime import UTC, datetime
from typing import IO

import httpx
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from upath import UPath

TABLES_ZIP_URL = "https://data.tables.iatistandard.org/iati_csv.zip"
DATASETS_INDEX_URL = "https://bulk-data.iatistandard.org/datasets-minimal"
REPORTING_ORGS_INDEX_URL = "https://bulk-data.iatistandard.org/reporting-orgs"

# The tables to land, by the stem of their CSV in the zip's `iati/` folder.
TABLES = (
    "metadata",
    "activity",
    "transaction",
    "transaction_breakdown",
    "sector",
    "recipientcountry",
    "recipientregion",
    "transaction_sector",
    "transaction_aidtype",
    "defaultaidtype",
    "relatedactivity",
)

# Each block is one row group; at 16 MiB a full landing peaks near 1.5 GB of memory.
CSV_BLOCK_SIZE = 16 << 20


def read_etag(client: httpx.Client, url: str) -> str:
    """The ETag of the resource at `url`

    Raises:
        ValueError: If the response carries no ETag.
    """
    response = client.head(url)
    response.raise_for_status()
    etag = response.headers.get("etag")
    if etag is None:
        raise ValueError(f"No ETag at {url}")
    return etag


def fetch_tables(client: httpx.Client, *, etag: str, directory: UPath) -> datetime:
    """Download the zip at `etag`, write each of `TABLES` to `<table>.parquet` in
    `directory`, and return when the data dump the tables were built from was taken

    Every column is a string. An unquoted empty field, Postgres's NULL, is null,
    and a quoted empty field is an empty string.

    Raises:
        httpx.HTTPStatusError: If the zip's ETag is not `etag`, as a 412.
        zipfile.BadZipFile: If the download is not a whole zip, or an entry fails
            its CRC32 check.
    """
    with tempfile.TemporaryFile() as zip_file:
        _download_zip(client, etag=etag, zip_file=zip_file)
        with zipfile.ZipFile(zip_file) as archive:
            for table in TABLES:
                entry = archive.getinfo(f"iati/{table}.csv")
                _write_zipped_csv_as_parquet(
                    archive, entry, path=directory / f"{table}.parquet"
                )
    return _read_data_dump_time(directory)


def fetch_bulk_data(
    client: httpx.Client,
    *,
    datasets_etag: str,
    reporting_orgs_etag: str,
    directory: UPath,
) -> datetime:
    """Write both Bulk Data Service indexes, each at its ETag, to `directory`, and
    return when the build that wrote them created them

    Raises:
        httpx.HTTPStatusError: If an index's ETag is not the one given, as a 412.
        ValueError: If the two indexes were created at different times.
    """
    datasets_created = fetch_index(
        client, DATASETS_INDEX_URL, directory, name="datasets", etag=datasets_etag
    )
    reporting_orgs_created = fetch_index(
        client,
        REPORTING_ORGS_INDEX_URL,
        directory,
        name="reporting_orgs",
        etag=reporting_orgs_etag,
    )
    if datasets_created != reporting_orgs_created:
        raise ValueError(
            f"Bulk Data Service indexes created apart: datasets at {datasets_created},"
            f" reporting orgs at {reporting_orgs_created}"
        )
    return datasets_created


def fetch_index(
    client: httpx.Client, url: str, directory: UPath, *, name: str, etag: str
) -> datetime:
    """Write the Bulk Data Service index at `url` and `etag` to `<name>.json` in
    `directory` as published, and its list under `name` to `<name>.parquet`, one row
    per entry, and return its `index_created` time

    Raises:
        httpx.HTTPStatusError: If the index's ETag is not `etag`, as a 412.
        pyarrow.ArrowInvalid: If a field's values have no one type across the list.
    """
    response = client.get(url, headers={"If-Match": etag})
    response.raise_for_status()
    (directory / f"{name}.json").write_bytes(response.content)
    index = json.loads(response.content)
    entries = pa.Table.from_pylist(index[name])
    with (directory / f"{name}.parquet").open("wb") as landed:
        pq.write_table(entries, landed)
    return datetime.fromisoformat(index["index_created"]).astimezone(UTC)


def _download_zip(client: httpx.Client, *, etag: str, zip_file: IO[bytes]) -> None:
    """Stream the zip at `etag` into `zip_file`"""
    with client.stream("GET", TABLES_ZIP_URL, headers={"If-Match": etag}) as response:
        response.raise_for_status()
        for chunk in response.iter_bytes():
            zip_file.write(chunk)


def _write_zipped_csv_as_parquet(
    archive: zipfile.ZipFile, entry: zipfile.ZipInfo, *, path: UPath
) -> None:
    """Stream a CSV entry into an all-string parquet file at `path`"""
    with archive.open(entry) as member:
        header = next(
            csv.reader(io.TextIOWrapper(member, encoding="utf-8", newline=""))
        )
    read_options = pacsv.ReadOptions(
        column_names=header, skip_rows=1, block_size=CSV_BLOCK_SIZE
    )
    parse_options = pacsv.ParseOptions(newlines_in_values=True)
    # Only the empty string is null. pyarrow's default list would turn the
    # unquoted country code NA, Namibia, into a null.
    convert_options = pacsv.ConvertOptions(
        column_types=dict.fromkeys(header, pa.string()),
        strings_can_be_null=True,
        quoted_strings_can_be_null=False,
        null_values=[""],
    )
    # Reading the entry to its end, as the CSV reader does, makes zipfile check
    # its CRC32.
    with archive.open(entry) as member, path.open("wb") as landed:
        batches = pacsv.open_csv(
            member,
            read_options=read_options,
            parse_options=parse_options,
            convert_options=convert_options,
        )
        with pq.ParquetWriter(landed, batches.schema) as writer:
            for batch in batches:
                writer.write_batch(batch)


def _read_data_dump_time(directory: UPath) -> datetime:
    """Read `data_dump_updated_at` from the landed `metadata.parquet`"""
    with (directory / "metadata.parquet").open("rb") as landed:
        [row] = pq.read_table(landed).to_pylist()
    # metadata.csv writes UTC with no zone.
    return datetime.fromisoformat(row["data_dump_updated_at"]).replace(tzinfo=UTC)
