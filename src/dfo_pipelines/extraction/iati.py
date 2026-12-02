"""Fetch the IATI Tables snapshot and the Bulk Data Service indexes.

IATI Tables publishes its whole corpus as one zip of CSVs. Each table is read
straight out of the remote zip with HTTP range requests pinned to one ETag, so
every file a landing writes comes from the same snapshot.
"""

import csv
import io
import json
import zipfile
from collections.abc import Buffer, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from time import sleep
from typing import override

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
# Bounds each wait for the next bytes of a streamed range, not the whole stream.
RANGE_TIMEOUT_SECONDS = 120
INDEX_TIMEOUT_SECONDS = 300

# Reopens of a dropped range stream in a row, with no bytes between, before giving up.
MAX_STREAM_RESUMES = 5
# The wait before the first reopen, doubling before each one after it in a row.
FIRST_RESUME_DELAY_SECONDS = 1

CSV_BLOCK_SIZE = 16 << 20  # 16 MiB


class TablesZipChangedError(Exception):
    """The IATI Tables zip's ETag differs from the one it was read at"""


@dataclass(frozen=True)
class TablesSnapshot:
    """An IATI Tables snapshot, as its zip's ETag and `iati/metadata.csv` record it

    Attributes:
        etag: The zip's strong ETag.
        data_dump_updated_at: When the IATI data dump the tables were built from
            was taken.
        iati_tables_updated_at: When IATI Tables built the tables.
    """

    etag: str
    data_dump_updated_at: datetime
    iati_tables_updated_at: datetime


@dataclass(frozen=True)
class LandedTable:
    """A table landed from the zip, with its zip entry's CRC32 and sizes in bytes"""

    table: str
    crc32: int
    compressed_size: int
    size: int


def read_snapshot(client: httpx.Client) -> TablesSnapshot:
    """The IATI Tables snapshot the zip holds, read with a few range requests

    Raises:
        zipfile.BadZipFile: If the zip has no readable central directory.
        TablesZipChangedError: If the zip changes while it is read.
    """
    etag, size = _head_zip(client)
    with (
        _PinnedZipReader(client, etag=etag, size=size) as reader,
        zipfile.ZipFile(reader) as archive,
        archive.open(_entry_name("metadata")) as member,
    ):
        [row] = csv.DictReader(io.TextIOWrapper(member, encoding="utf-8", newline=""))
    return TablesSnapshot(
        etag=etag,
        data_dump_updated_at=_parse_tables_timestamp(row["data_dump_updated_at"]),
        iati_tables_updated_at=_parse_tables_timestamp(row["iati_tables_updated_at"]),
    )


def land_tables(
    client: httpx.Client, *, etag: str, directory: UPath
) -> list[LandedTable]:
    """Write each of `TABLES` to `<table>.parquet` in `directory`, from the zip at
    `etag`

    Every column is a string. An unquoted empty field, Postgres's NULL, is null,
    and a quoted empty field is an empty string.

    Raises:
        TablesZipChangedError: If the zip's ETag is not `etag`, or changes from it
            before the last table is landed.
        zipfile.BadZipFile: If an entry fails its CRC32 check.
    """
    # The pinned reads raise if the zip's ETag is not `etag`.
    _, size = _head_zip(client)
    landed = []
    with (
        _PinnedZipReader(client, etag=etag, size=size) as reader,
        zipfile.ZipFile(reader) as archive,
    ):
        for table in TABLES:
            entry = archive.getinfo(_entry_name(table))
            _land_entry(archive, entry, path=directory / f"{table}.parquet")
            landed.append(
                LandedTable(
                    table=table,
                    crc32=entry.CRC,
                    compressed_size=entry.compress_size,
                    size=entry.file_size,
                )
            )
    final_etag, _ = _head_zip(client)
    if final_etag != etag:
        raise TablesZipChangedError(
            f"IATI Tables zip moved from ETag {etag} to {final_etag} while it was "
            "landed: observe it again"
        )
    return landed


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


def _head_zip(client: httpx.Client) -> tuple[str, int]:
    """The zip's ETag and size in bytes

    Raises:
        ValueError: If the response carries no ETag or no size.
    """
    response = client.head(TABLES_ZIP_URL, timeout=HEAD_TIMEOUT_SECONDS)
    response.raise_for_status()
    etag = response.headers.get("etag")
    if etag is None:
        raise ValueError(f"IATI Tables zip has no ETag: {TABLES_ZIP_URL}")
    size = response.headers.get("content-length")
    if size is None:
        raise ValueError(f"IATI Tables zip has no Content-Length: {TABLES_ZIP_URL}")
    return etag, int(size)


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


class _PinnedZipReader(io.RawIOBase):
    """A seekable, read-only view of the IATI Tables zip, fetched with range
    requests pinned to one ETag

    Sequential reads share one streamed response. A dropped stream is reopened
    from where it broke.
    """

    def __init__(self, client: httpx.Client, *, etag: str, size: int) -> None:
        super().__init__()
        self._client = client
        self._etag = etag
        self._size = size
        self._position = 0
        self._response: httpx.Response | None = None
        self._chunks: Iterator[bytes] | None = None
        self._pending = memoryview(b"")

    @override
    def readable(self) -> bool:
        return True

    @override
    def seekable(self) -> bool:
        return True

    @override
    def tell(self) -> int:
        return self._position

    @override
    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        match whence:
            case io.SEEK_SET:
                position = offset
            case io.SEEK_CUR:
                position = self._position + offset
            case io.SEEK_END:
                position = self._size + offset
            case _:
                raise ValueError(f"Invalid whence: {whence}")
        # zipfile seeks before every read, mostly to where the last one ended.
        if position != self._position:
            self._close_stream()
            self._position = position
        return self._position

    @override
    def readinto(self, buffer: Buffer) -> int:
        """Fill `buffer`, short only at the end of the zip, as zipfile expects"""
        view = memoryview(buffer).cast("B")
        filled = 0
        while filled < len(view) and self._position < self._size:
            if not self._pending:
                self._pending = memoryview(self._next_chunk())
            count = min(len(view) - filled, len(self._pending))
            view[filled : filled + count] = self._pending[:count]
            self._pending = self._pending[count:]
            filled += count
            self._position += count
        return filled

    @override
    def close(self) -> None:
        self._close_stream()
        super().close()

    def _next_chunk(self) -> bytes:
        """The next bytes from the position, reopening a dropped stream

        Raises:
            httpx.ReadError: If the stream drops more than `MAX_STREAM_RESUMES`
                times in a row with no bytes between. Not an OSError, which zipfile
                would report as a zip with no central directory.
        """
        dropped: httpx.TransportError | None = None
        for resume in range(MAX_STREAM_RESUMES + 1):
            if resume > 0:
                sleep(FIRST_RESUME_DELAY_SECONDS * 2 ** (resume - 1))
            try:
                if self._chunks is None:
                    self._chunks = self._open_stream()
                for chunk in self._chunks:
                    if chunk:
                        return chunk
            except httpx.TransportError as error:
                dropped = error
            # The stream broke or ended short of the zip's end.
            self._close_stream()
        raise httpx.ReadError(
            f"IATI Tables zip {TABLES_ZIP_URL} at ETag {self._etag} dropped "
            f"{MAX_STREAM_RESUMES + 1} times in a row at byte {self._position} of "
            f"{self._size}"
        ) from dropped

    def _open_stream(self) -> Iterator[bytes]:
        """Open a streamed range from the position to the end, pinned to the ETag

        Raises:
            TablesZipChangedError: If the server answers with anything but a range
                of the zip at the ETag.
        """
        # Unencoded, so the range's offsets are the zip's.
        request = self._client.build_request(
            "GET",
            TABLES_ZIP_URL,
            headers={
                "Range": f"bytes={self._position}-",
                "If-Range": self._etag,
                "Accept-Encoding": "identity",
            },
            timeout=RANGE_TIMEOUT_SECONDS,
        )
        response = self._client.send(request, stream=True)
        if response.status_code != httpx.codes.PARTIAL_CONTENT:
            response.close()
            raise TablesZipChangedError(
                f"IATI Tables zip answered a range request pinned to ETag "
                f"{self._etag} with {response.status_code}, so it has changed or "
                "refuses ranges: observe it again"
            )
        self._response = response
        # Unchunked, so the bytes received before a drop are kept.
        return response.iter_raw()

    def _close_stream(self) -> None:
        if self._response is not None:
            self._response.close()
        self._response = None
        self._chunks = None
        self._pending = memoryview(b"")
