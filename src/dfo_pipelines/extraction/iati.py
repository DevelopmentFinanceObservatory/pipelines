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

HEAD_TIMEOUT_SECONDS = 30
# Bounds each wait for the next bytes of the download, not the whole download.
DOWNLOAD_TIMEOUT_SECONDS = 120
INDEX_TIMEOUT_SECONDS = 300

CSV_BLOCK_SIZE = 16 << 20  # 16 MiB


class TablesZipChangedError(Exception):
    """The IATI Tables zip's ETag differs from the one it was observed at"""


@dataclass(frozen=True)
class LandedTable:
    """A table landed from the zip, with its zip entry's CRC32 and sizes in bytes"""

    table: str
    crc32: int
    compressed_size: int
    size: int


@dataclass(frozen=True)
class LandedSnapshot:
    """An IATI Tables snapshot landed from the zip

    Attributes:
        data_dump_updated_at: When the IATI data dump the tables were built from
            was taken.
        iati_tables_updated_at: When IATI Tables built the tables.
        tables: The tables landed.
    """

    data_dump_updated_at: datetime
    iati_tables_updated_at: datetime
    tables: list[LandedTable]


def read_etag(client: httpx.Client) -> str:
    """The IATI Tables zip's ETag

    Raises:
        ValueError: If the response carries no ETag.
    """
    response = client.head(TABLES_ZIP_URL, timeout=HEAD_TIMEOUT_SECONDS)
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
    with tempfile.TemporaryFile() as download:
        with client.stream(
            "GET",
            TABLES_ZIP_URL,
            headers={"If-Match": etag},
            timeout=DOWNLOAD_TIMEOUT_SECONDS,
        ) as response:
            # A server that ignores If-Match answers 200 with its own ETag.
            if response.status_code == httpx.codes.PRECONDITION_FAILED or (
                response.is_success and response.headers.get("etag") != etag
            ):
                raise TablesZipChangedError(
                    f"IATI Tables zip is no longer at ETag {etag}: observe it again"
                )
            response.raise_for_status()
            for chunk in response.iter_bytes():
                download.write(chunk)

        with zipfile.ZipFile(download) as archive:
            tables = []
            for table in TABLES:
                entry = archive.getinfo(_entry_name(table))
                _land_entry(archive, entry, path=directory / f"{table}.parquet")
                tables.append(
                    LandedTable(
                        table=table,
                        crc32=entry.CRC,
                        compressed_size=entry.compress_size,
                        size=entry.file_size,
                    )
                )
            with archive.open(_entry_name("metadata")) as member:
                [row] = csv.DictReader(
                    io.TextIOWrapper(member, encoding="utf-8", newline="")
                )
    return LandedSnapshot(
        data_dump_updated_at=_parse_tables_timestamp(row["data_dump_updated_at"]),
        iati_tables_updated_at=_parse_tables_timestamp(row["iati_tables_updated_at"]),
        tables=tables,
    )


def land_index(
    client: httpx.Client, url: str, directory: UPath, *, name: str
) -> datetime:
    """Write the Bulk Data Service index at `url` to `<name>.json` in `directory` as
    published, and its list under `name` to `<name>.parquet`, one row per entry,
    and return when the index was created

    Raises:
        ValueError: If the index's `index_created` carries no time zone.
        pyarrow.ArrowInvalid: If a field's values have no one type across the list.
    """
    response = client.get(url, timeout=INDEX_TIMEOUT_SECONDS)
    response.raise_for_status()
    (directory / f"{name}.json").write_bytes(response.content)
    index = json.loads(response.content)
    entries = pa.Table.from_pylist(
        [_with_http_headers_as_text(entry) for entry in index[name]]
    )
    with (directory / f"{name}.parquet").open("wb") as landed:
        pq.write_table(entries, landed)
    index_created = datetime.fromisoformat(index["index_created"])
    if index_created.tzinfo is None:
        raise ValueError(
            f"Bulk Data Service index {url} has no time zone on its index_created: "
            f"{index_created}"
        )
    return index_created.astimezone(UTC)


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


def _entry_name(table: str) -> str:
    return f"iati/{table}.csv"


def _parse_tables_timestamp(value: str) -> datetime:
    """A timestamp from `iati/metadata.csv`, which writes UTC with no zone"""
    return datetime.fromisoformat(value).replace(tzinfo=UTC)


def _land_entry(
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
