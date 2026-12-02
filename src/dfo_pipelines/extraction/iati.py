"""Fetch the IATI Tables snapshot and the Bulk Data Service indexes.

IATI Tables publishes its whole corpus as one zip of CSVs. The zip is downloaded
once, pinned to the observed ETag, so every table a landing writes comes from the
same snapshot.
"""

import csv
import io
import json
import tempfile
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import IO

import httpx
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from upath import UPath

TABLES_ZIP_URL = "https://data.tables.iatistandard.org/iati_csv.zip"
DATASETS_INDEX_URL = "https://bulk-data.iatistandard.org/datasets-full"
REPORTING_ORGS_INDEX_URL = "https://bulk-data.iatistandard.org/reporting-orgs"

# The tables landed, by the stem of their CSV in the zip's `iati/` folder.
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

CSV_BLOCK_SIZE = 16 << 20  # 16 MiB


class TablesZipChangedError(Exception):
    """The IATI Tables zip's ETag differs from the one it was observed at"""


@dataclass(frozen=True)
class LandedSnapshot:
    """An IATI Tables snapshot landed from the zip

    Attributes:
        data_dump_updated_at: When the IATI data dump the tables were built from
            was taken.
        iati_tables_updated_at: When IATI Tables built the tables.
    """

    data_dump_updated_at: datetime
    iati_tables_updated_at: datetime


def read_etag(client: httpx.Client) -> str:
    """The IATI Tables zip's ETag

    Raises:
        ValueError: If the response carries no ETag.
    """
    response = client.head(TABLES_ZIP_URL)
    response.raise_for_status()
    etag = response.headers.get("etag")
    if etag is None:
        raise ValueError(f"IATI Tables zip has no ETag: {TABLES_ZIP_URL}")
    return etag


def land_tables(client: httpx.Client, *, etag: str, directory: UPath) -> LandedSnapshot:
    """Download the zip at `etag` and write each of `TABLES` to `<table>.parquet` in
    `directory`

    Every column is a string. An unquoted empty field, Postgres's NULL, is null,
    and a quoted empty field is an empty string.

    Raises:
        TablesZipChangedError: If the zip's ETag is not `etag`.
        zipfile.BadZipFile: If the download is not a whole zip, or an entry fails
            its CRC32 check.
    """
    with tempfile.TemporaryFile() as zip_file:
        _download_zip(client, etag=etag, zip_file=zip_file)
        with zipfile.ZipFile(zip_file) as archive:
            for table in TABLES:
                entry = archive.getinfo(f"iati/{table}.csv")
                _write_csv_as_parquet(
                    archive, entry, path=directory / f"{table}.parquet"
                )
    return _read_snapshot(directory)


def land_index(
    client: httpx.Client, url: str, directory: UPath, *, name: str
) -> datetime:
    """Write the Bulk Data Service index at `url` to `<name>.json` in `directory` as
    published, and its list under `name` to `<name>.parquet`, one row per entry,
    and return when the index was created

    Raises:
        pyarrow.ArrowInvalid: If a field's values have no one type across the list.
    """
    response = client.get(url)
    response.raise_for_status()
    (directory / f"{name}.json").write_bytes(response.content)
    index = json.loads(response.content)
    entries = pa.Table.from_pylist(
        [_with_http_headers_as_text(entry) for entry in index[name]]
    )
    with (directory / f"{name}.parquet").open("wb") as landed:
        pq.write_table(entries, landed)
    return datetime.fromisoformat(index["index_created"]).astimezone(UTC)


def _with_http_headers_as_text(value: object) -> object:
    """`value` with each `http_headers` object as JSON text, since its keys vary by
    server"""
    if not isinstance(value, dict):
        return value
    return {
        key: json.dumps(item)
        if key == "http_headers" and isinstance(item, dict)
        else _with_http_headers_as_text(item)
        for key, item in value.items()
    }


def _download_zip(client: httpx.Client, *, etag: str, zip_file: IO[bytes]) -> None:
    """Stream the zip at `etag` into `zip_file`

    Raises:
        TablesZipChangedError: If the zip's ETag is not `etag`.
    """
    with client.stream("GET", TABLES_ZIP_URL, headers={"If-Match": etag}) as response:
        if response.status_code == httpx.codes.PRECONDITION_FAILED:
            raise TablesZipChangedError(
                f"IATI Tables zip is no longer at ETag {etag}: observe it again"
            )
        response.raise_for_status()
        for chunk in response.iter_bytes():
            zip_file.write(chunk)


def _write_csv_as_parquet(
    archive: zipfile.ZipFile, entry: zipfile.ZipInfo, *, path: UPath
) -> None:
    """Stream a CSV entry into an all-string parquet file at `path`

    Raises:
        ValueError: If the entry has no header.
    """
    with archive.open(entry) as member:
        header = next(
            csv.reader(io.TextIOWrapper(member, encoding="utf-8", newline="")), None
        )
    if header is None:
        raise ValueError(f"IATI Tables zip entry {entry.filename} has no header")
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


def _read_snapshot(directory: UPath) -> LandedSnapshot:
    """Read the snapshot's times from the landed `metadata.parquet`"""
    with (directory / "metadata.parquet").open("rb") as landed:
        [row] = pq.read_table(landed).to_pylist()
    # metadata.csv writes UTC with no zone.
    return LandedSnapshot(
        data_dump_updated_at=datetime.fromisoformat(
            row["data_dump_updated_at"]
        ).replace(tzinfo=UTC),
        iati_tables_updated_at=datetime.fromisoformat(
            row["iati_tables_updated_at"]
        ).replace(tzinfo=UTC),
    )
