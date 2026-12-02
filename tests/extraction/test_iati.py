import io
import json
import re
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from upath import UPath

from dfo_pipelines.extraction.iati import (
    DATASETS_INDEX_URL,
    TABLES,
    TABLES_ZIP_URL,
    LandedSnapshot,
    LandedTable,
    TablesZipChangedError,
    land_index,
    land_tables,
    read_etag,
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
    """Serves a zip at an ETag, answering a GET whose If-Match differs with 412

    Attributes:
        body: The zip served.
        etag: The ETag the zip is served at.
        ignores_if_match: Whether a GET gets the zip whatever its If-Match.
        truncate_to: Bytes of the zip a GET delivers, if not all of them.
    """

    body: bytes
    etag: str = ETAG
    ignores_if_match: bool = False
    truncate_to: int | None = None

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(200, headers={"ETag": self.etag})
        if not self.ignores_if_match and request.headers["if-match"] != self.etag:
            return httpx.Response(412)
        return httpx.Response(
            200, headers={"ETag": self.etag}, content=self.body[: self.truncate_to]
        )

    def client(self) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(self.handle))


def _landed_table(directory: Path, table: str) -> pa.Table:
    return pq.read_table(directory / f"{table}.parquet")


def test_read_etag_reads_the_zips_etag() -> None:
    """Test the ETag is the one the zip's HEAD returns"""
    with TablesServer(_zip_bytes()).client() as client:
        assert read_etag(client) == ETAG


def test_read_etag_raises_on_a_zip_with_no_etag() -> None:
    """Test a HEAD with no ETag raises an error naming the zip"""
    transport = httpx.MockTransport(lambda request: httpx.Response(200))

    with (
        httpx.Client(transport=transport) as client,
        pytest.raises(ValueError, match=re.escape(TABLES_ZIP_URL)),
    ):
        read_etag(client)


def test_land_tables_writes_every_table_with_its_entry_and_the_snapshot_times(
    tmp_path: Path,
) -> None:
    """Test each table lands as parquet with its row count, and is returned with its
    zip entry's CRC32 and sizes and metadata.csv's times, as UTC"""
    body = _zip_bytes()

    with TablesServer(body).client() as client:
        snapshot = land_tables(client, etag=ETAG, directory=UPath(tmp_path))

    entries = zipfile.ZipFile(io.BytesIO(body))
    assert snapshot == LandedSnapshot(
        data_dump_updated_at=datetime(2026, 12, 1, 15, 29, 13, tzinfo=UTC),
        iati_tables_updated_at=datetime(2026, 12, 1, 22, 36, 43, tzinfo=UTC),
        tables=[
            LandedTable(
                table=table,
                crc32=entries.getinfo(f"iati/{table}.csv").CRC,
                compressed_size=entries.getinfo(f"iati/{table}.csv").compress_size,
                size=entries.getinfo(f"iati/{table}.csv").file_size,
            )
            for table in TABLES
        ],
    )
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

    with TablesServer(_zip_bytes()).client() as client:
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


@pytest.mark.parametrize("ignores_if_match", [False, True])
def test_land_tables_raises_when_the_zip_changed_since_it_was_observed(
    tmp_path: Path, ignores_if_match: bool
) -> None:
    """Test a zip at another ETag raises, whether the server refuses the If-Match or
    ignores it"""
    server = TablesServer(
        _zip_bytes(), etag='"snapshot-2"', ignores_if_match=ignores_if_match
    )

    with (
        server.client() as client,
        pytest.raises(TablesZipChangedError, match="snapshot-1"),
    ):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))


def test_land_tables_raises_on_a_truncated_download(tmp_path: Path) -> None:
    """Test a download cut short raises as a bad zip, which a retry can land"""
    body = _zip_bytes()
    server = TablesServer(body, truncate_to=len(body) - 100)

    with server.client() as client, pytest.raises(zipfile.BadZipFile):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))


def test_land_tables_raises_on_a_crc_mismatch(tmp_path: Path) -> None:
    """Test an entry whose bytes differ from its recorded CRC32 raises"""
    body = _zip_bytes(compression=zipfile.ZIP_STORED)
    # Change one byte of a stored value, leaving the CSV well formed.
    at = body.index(b"activity-1999")
    corrupted = body[:at] + b"b" + body[at + 1 :]

    with (
        TablesServer(corrupted).client() as client,
        pytest.raises(zipfile.BadZipFile, match="CRC"),
    ):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))


def test_land_tables_raises_on_an_entry_with_no_header(tmp_path: Path) -> None:
    """Test an empty entry raises an error naming it"""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for table in TABLES:
            archive.writestr(
                f"iati/{table}.csv", "" if table == "activity" else _table_csv(table)
            )

    with (
        TablesServer(buffer.getvalue()).client() as client,
        pytest.raises(ValueError, match=re.escape("iati/activity.csv")),
    ):
        land_tables(client, etag=ETAG, directory=UPath(tmp_path))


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
