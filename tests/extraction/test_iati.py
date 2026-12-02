import io
import itertools
import json
import re
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from upath import UPath

from dfo_pipelines.extraction.iati import (
    DATASETS_INDEX_URL,
    MAX_STREAM_RESUMES,
    TABLES,
    TABLES_ZIP_URL,
    LandedTable,
    TablesSnapshot,
    TablesZipChangedError,
    land_index,
    land_tables,
    read_snapshot,
)

ETAG = '"snapshot-1"'

METADATA_CSV = (
    "data_dump_updated_at,iati_tables_updated_at\n"
    "2026-12-01 15:29:13,2026-12-01 22:36:43\n"
)

# As Postgres COPY ... WITH CSV HEADER writes it, an unquoted empty field is NULL,
# a quoted one an empty string, and a quoted value may hold a newline.
RECIPIENTCOUNTRY_CSV = (
    "_link,code,percentage,narrative\n"
    '1,NA,,""\n'
    '2,NULL,50,"two\nlines"\n'
    "3,nan,25,plain\n"
)


def _table_csv(table: str) -> str:
    if table == "metadata":
        return METADATA_CSV
    if table == "recipientcountry":
        return RECIPIENTCOUNTRY_CSV
    # Enough rows that an entry takes many reads, so a reader that requested
    # per read would show in the request count.
    rows = "".join(f"{row},{table}-{row}\n" for row in range(2000))
    return f"_link,value\n{rows}"


def _zip_bytes(compression: int = zipfile.ZIP_DEFLATED) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=compression) as archive:
        for table in TABLES:
            archive.writestr(f"iati/{table}.csv", _table_csv(table))
        archive.writestr("iati/unlanded.csv", "_link\n1\n")
    return buffer.getvalue()


@dataclass
class TablesServer:
    """Serves a zip as Apache does, with HEAD giving the ETag and size, a GET with a
    matching If-Range getting 206 with the range, and any other GET 200 with the
    whole zip

    Attributes:
        body: The zip served.
        etag: The ETag GETs are served at and the first HEAD returns.
        later_etag: The ETag HEADs after the first return, if it differs.
        drops: GET streams to drop before ending, each after `drop_after` bytes.
        drop_after: Bytes a dropped stream delivers first.
        gets: GETs served.
        heads: HEADs served.
        encodings: The Accept-Encoding of each GET.
    """

    body: bytes
    etag: str = ETAG
    later_etag: str | None = None
    drops: int = 0
    drop_after: int = 0
    gets: int = field(default=0, init=False)
    heads: int = field(default=0, init=False)
    encodings: list[str | None] = field(default_factory=list, init=False)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            self.heads += 1
            etag = self.etag if self.heads == 1 else self.later_etag or self.etag
            return httpx.Response(
                200, headers={"ETag": etag, "Content-Length": str(len(self.body))}
            )
        self.gets += 1
        self.encodings.append(request.headers.get("accept-encoding"))
        if request.headers.get("if-range") != self.etag:
            return httpx.Response(200, headers={"ETag": self.etag}, content=self.body)
        matched = re.fullmatch(r"bytes=(\d+)-", request.headers["range"])
        assert matched is not None
        start = int(matched[1])
        content_range = f"bytes {start}-{len(self.body) - 1}/{len(self.body)}"
        return httpx.Response(
            206,
            headers={"ETag": self.etag, "Content-Range": content_range},
            content=self._stream(self.body[start:]),
        )

    def _stream(self, data: bytes) -> Iterator[bytes]:
        if self.drops > 0:
            self.drops -= 1
            yield data[: self.drop_after]
            raise httpx.ReadError("connection reset")
        yield data

    def client(self) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(self.handle))


def _landed_table(directory: Path, table: str) -> pa.Table:
    return pq.read_table(directory / f"{table}.parquet")


@pytest.fixture(autouse=True)
def resume_delays(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The waits before each stream reopen, recorded in place of sleeping"""
    delays: list[float] = []
    monkeypatch.setattr("dfo_pipelines.extraction.iati.sleep", delays.append)
    return delays


def test_read_snapshot_reads_the_etag_and_dump_times() -> None:
    """Test the snapshot carries the zip's ETag and metadata.csv's times, as UTC"""
    server = TablesServer(_zip_bytes())

    with server.client() as client:
        snapshot = read_snapshot(client)

    assert snapshot == TablesSnapshot(
        etag=ETAG,
        data_dump_updated_at=datetime(2026, 12, 1, 15, 29, 13, tzinfo=UTC),
        iati_tables_updated_at=datetime(2026, 12, 1, 22, 36, 43, tzinfo=UTC),
    )


def test_read_snapshot_raises_on_a_truncated_zip() -> None:
    """Test a zip cut short of its central directory raises"""
    server = TablesServer(_zip_bytes()[:-100])

    with server.client() as client, pytest.raises(zipfile.BadZipFile):
        read_snapshot(client)


def test_land_tables_writes_every_table_with_its_entry(tmp_path: Path) -> None:
    """Test each table lands as parquet with its row count, and is returned with its
    zip entry's CRC32 and sizes"""
    body = _zip_bytes()
    server = TablesServer(body)

    with server.client() as client:
        landed = land_tables(client, etag=ETAG, directory=UPath(tmp_path))

    entries = zipfile.ZipFile(io.BytesIO(body))
    assert landed == [
        LandedTable(
            table=table,
            crc32=entries.getinfo(f"iati/{table}.csv").CRC,
            compressed_size=entries.getinfo(f"iati/{table}.csv").compress_size,
            size=entries.getinfo(f"iati/{table}.csv").file_size,
        )
        for table in TABLES
    ]
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(
        f"{table}.parquet" for table in TABLES
    )
    for table in TABLES:
        expected_rows = _table_csv(table).count("\n") - 1
        if table == "recipientcountry":
            expected_rows -= 1  # one value holds a newline
        assert _landed_table(tmp_path, table).num_rows == expected_rows, table


def test_land_tables_keeps_values_as_strings_as_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test every column is a string, NULL stays apart from "", a quoted newline is
    kept, and NA, NULL and nan stay strings"""
    # Blocks small enough that one splits at the quoted newline.
    monkeypatch.setattr("dfo_pipelines.extraction.iati.CSV_BLOCK_SIZE", 48)
    server = TablesServer(_zip_bytes())

    with server.client() as client:
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))

    landed = _landed_table(tmp_path, "recipientcountry")
    assert landed.schema == pa.schema(
        [(name, pa.string()) for name in ("_link", "code", "percentage", "narrative")]
    )
    assert landed.to_pylist() == [
        {"_link": "1", "code": "NA", "percentage": None, "narrative": ""},
        {"_link": "2", "code": "NULL", "percentage": "50", "narrative": "two\nlines"},
        {"_link": "3", "code": "nan", "percentage": "25", "narrative": "plain"},
    ]


def test_land_tables_raises_when_the_zip_changed_since_it_was_observed(
    tmp_path: Path,
) -> None:
    """Test a zip whose ETag differs from the observed one raises"""
    server = TablesServer(_zip_bytes(), etag='"snapshot-2"')

    with (
        server.client() as client,
        pytest.raises(TablesZipChangedError, match="snapshot-1"),
    ):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))


def test_land_tables_raises_when_the_zip_moves_after_the_last_table(
    tmp_path: Path,
) -> None:
    """Test a zip that moves once every table is read fails the final ETag check"""
    server = TablesServer(_zip_bytes(), later_etag='"snapshot-2"')

    with (
        server.client() as client,
        pytest.raises(TablesZipChangedError, match="snapshot-2"),
    ):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))


def test_land_tables_raises_on_a_crc_mismatch(tmp_path: Path) -> None:
    """Test an entry whose bytes differ from its recorded CRC32 raises"""
    body = _zip_bytes(compression=zipfile.ZIP_STORED)
    # Change one byte of a stored value, leaving the CSV well formed.
    at = body.index(b"activity-1999")
    corrupted = body[:at] + b"b" + body[at + 1 :]
    server = TablesServer(corrupted)

    with server.client() as client, pytest.raises(zipfile.BadZipFile, match="CRC"):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))


def test_land_tables_resumes_a_dropped_stream(tmp_path: Path) -> None:
    """Test dropped streams, more in all than the bound but each after some bytes,
    resume where they broke and land the same rows"""
    body = _zip_bytes()
    for name in ("whole", "resumed"):
        (tmp_path / name).mkdir()
    with TablesServer(body).client() as client:
        land_tables(client, etag=ETAG, directory=UPath(tmp_path / "whole"))
    server = TablesServer(body, drops=MAX_STREAM_RESUMES + 3, drop_after=10)

    with server.client() as client:
        land_tables(client, etag=ETAG, directory=UPath(tmp_path / "resumed"))

    assert server.drops == 0
    for table in TABLES:
        assert _landed_table(tmp_path / "resumed", table) == _landed_table(
            tmp_path / "whole", table
        ), table


def test_land_tables_gives_up_on_a_stream_that_keeps_dropping(
    tmp_path: Path, resume_delays: list[float]
) -> None:
    """Test a stream that drops with no bytes, more times in a row than the bound,
    raises from the last drop, after doubling waits between reopens"""
    server = TablesServer(_zip_bytes(), drops=MAX_STREAM_RESUMES + 1)

    with (
        server.client() as client,
        pytest.raises(httpx.ReadError, match="dropped") as raised,
    ):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))

    assert TABLES_ZIP_URL in str(raised.value)
    assert ETAG in str(raised.value)
    assert isinstance(raised.value.__cause__, httpx.ReadError)
    assert str(raised.value.__cause__) == "connection reset"
    assert len(resume_delays) == MAX_STREAM_RESUMES
    assert all(
        later == 2 * earlier for earlier, later in itertools.pairwise(resume_delays)
    )
    assert resume_delays[0] > 0


def test_land_tables_requests_ranges_unencoded(tmp_path: Path) -> None:
    """Test every ranged GET asks for the zip's own bytes, so its offsets hold"""
    server = TablesServer(_zip_bytes())

    with server.client() as client:
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))

    assert server.encodings
    assert set(server.encodings) == {"identity"}


def test_land_tables_raises_on_an_entry_with_no_header(tmp_path: Path) -> None:
    """Test an empty entry raises an error naming it"""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for table in TABLES:
            archive.writestr(
                f"iati/{table}.csv", "" if table == "activity" else _table_csv(table)
            )
    server = TablesServer(buffer.getvalue())

    with (
        server.client() as client,
        pytest.raises(ValueError, match=re.escape("iati/activity.csv")),
    ):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))


def test_read_snapshot_raises_on_a_zip_with_no_size() -> None:
    """Test a HEAD with no Content-Length raises an error naming the zip"""
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, headers={"ETag": ETAG})
    )

    with (
        httpx.Client(transport=transport) as client,
        pytest.raises(ValueError, match=re.escape(TABLES_ZIP_URL)),
    ):
        read_snapshot(client)


def test_land_tables_reads_each_entry_in_one_stream(tmp_path: Path) -> None:
    """Test landing makes no more GETs than reading the snapshot makes to open the
    zip's directory, plus two per table, one for its header and one for its rows

    Fewer when an entry is read to its end before the next starts, in one stream.
    """
    body = _zip_bytes()
    snapshot_server = TablesServer(body)
    with snapshot_server.client() as client:
        read_snapshot(client)
    # Reading the snapshot opens the directory and then the metadata entry.
    directory_gets = snapshot_server.gets - 1
    server = TablesServer(body)

    with server.client() as client:
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))

    assert server.gets <= directory_gets + 2 * len(TABLES)


def _land_published_index(
    directory: Path, published: bytes, *, name: str = "datasets"
) -> datetime:
    transport = httpx.MockTransport(
        lambda request: (
            httpx.Response(200, content=published)
            if str(request.url) == DATASETS_INDEX_URL
            else httpx.Response(404)
        )
    )
    with httpx.Client(transport=transport) as client:
        return land_index(client, DATASETS_INDEX_URL, UPath(directory), name=name)


def test_land_index_writes_the_index_as_published(tmp_path: Path) -> None:
    """Test the index's bytes are written unchanged and its creation time returned"""
    published = (
        b'{"datasets": [{"short_name": "a"}],\n'
        b' "index_created": "2026-12-02 08:51:41+00:00",'
        b' "index_created_unix_timestamp": 1796201501}'
    )

    index_created = _land_published_index(tmp_path, published)

    assert (tmp_path / "datasets.json").read_bytes() == published
    assert index_created == datetime(2026, 12, 2, 8, 51, 41, tzinfo=UTC)


def test_land_index_writes_its_list_as_parquet_in_published_types(
    tmp_path: Path,
) -> None:
    """Test the index's list becomes one row per entry, nested objects structs and
    values in their JSON types, with each `http_headers` object as JSON text"""
    entries = [
        {
            "short_name": "a",
            "last_known_good_dataset": {"content_length": 55060, "hash": None},
            "most_recent_head_attempt": {
                "error_occurred": True,
                "error_details": {
                    "http_status": 404,
                    "http_headers": {"Content-Type": "text/html", "Server": "nginx"},
                },
            },
        },
        {
            "short_name": "b",
            "last_known_good_dataset": {"content_length": None, "hash": "f00"},
            "most_recent_head_attempt": {
                "error_occurred": False,
                "error_details": {"http_status": None, "http_headers": {}},
            },
        },
    ]
    published = json.dumps(
        {"reporting_orgs": entries, "index_created": "2026-12-02 08:51:41+00:00"}
    ).encode()

    _land_published_index(tmp_path, published, name="reporting_orgs")

    landed = pq.read_table(tmp_path / "reporting_orgs.parquet")
    details = landed.schema.field("most_recent_head_attempt").type.field(
        "error_details"
    )
    assert landed.schema.field("short_name").type == pa.string()
    assert landed.schema.field("last_known_good_dataset").type == pa.struct(
        [("content_length", pa.int64()), ("hash", pa.string())]
    )
    assert details.type == pa.struct(
        [("http_status", pa.int64()), ("http_headers", pa.string())]
    )
    rows = landed.to_pylist()
    assert [row["short_name"] for row in rows] == ["a", "b"]
    assert [row["most_recent_head_attempt"]["error_occurred"] for row in rows] == [
        True,
        False,
    ]
    assert [
        json.loads(row["most_recent_head_attempt"]["error_details"]["http_headers"])
        for row in rows
    ] == [{"Content-Type": "text/html", "Server": "nginx"}, {}]


def test_land_index_raises_on_a_field_with_mixed_types(tmp_path: Path) -> None:
    """Test a field whose values differ in JSON type raises rather than being
    coerced to one"""
    published = json.dumps(
        {
            "datasets": [{"content_length": 55060}, {"content_length": "55060"}],
            "index_created": "2026-12-02 08:51:41+00:00",
        }
    ).encode()

    with pytest.raises(pa.ArrowInvalid):
        _land_published_index(tmp_path, published)


def test_land_index_returns_the_creation_time_in_utc(tmp_path: Path) -> None:
    """Test a creation time with another offset is returned as UTC, on the UTC
    date"""
    published = json.dumps(
        {"datasets": [], "index_created": "2026-12-02 01:30:00+05:00"}
    ).encode()

    index_created = _land_published_index(tmp_path, published)

    assert index_created == datetime(2026, 12, 1, 20, 30, tzinfo=UTC)
    assert index_created.tzinfo == UTC
    assert index_created.date().isoformat() == "2026-12-01"


def test_land_index_raises_on_a_creation_time_with_no_zone(tmp_path: Path) -> None:
    """Test an index_created with no time zone raises, since it would otherwise be
    read as local time"""
    published = json.dumps(
        {"datasets": [], "index_created": "2026-12-02 08:51:41"}
    ).encode()

    with pytest.raises(ValueError, match="time zone"):
        _land_published_index(tmp_path, published)
