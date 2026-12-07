import io
import json
import re
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest
from upath import UPath

from dfo_pipelines.extraction.iati import (
    DATASETS_INDEX_URL,
    TABLES,
    TABLES_ZIP_URL,
    fetch_bulk_data,
    fetch_index,
    fetch_tables,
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
    rows = "".join(f"{row},{table}-{row}\n" for row in range(2))
    return f"_link,value\n{rows}"


def _zip_bytes(compression: int = zipfile.ZIP_DEFLATED) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=compression) as archive:
        for table in TABLES:
            archive.writestr(f"iati/{table}.csv", _table_csv(table))
        archive.writestr("iati/unlanded.csv", "_link\n1\n")
    return buffer.getvalue()


def _tables_client(body: bytes, etag: str = ETAG) -> httpx.Client:
    """A client for a server holding `body` at `etag`, answering a GET whose
    If-Match differs with 412"""

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(200, headers={"ETag": etag})
        if request.headers.get("if-match") != etag:
            return httpx.Response(412)
        return httpx.Response(200, headers={"ETag": etag}, content=body)

    return httpx.Client(transport=httpx.MockTransport(handle))


def test_read_etag_reads_the_zips_etag() -> None:
    """Test the ETag is the one the zip's HEAD returns"""
    with _tables_client(b"") as client:
        assert read_etag(client, TABLES_ZIP_URL) == ETAG


def test_read_etag_raises_on_a_resource_with_no_etag() -> None:
    """Test a HEAD with no ETag raises an error naming the URL"""
    transport = httpx.MockTransport(lambda request: httpx.Response(200))

    with (
        httpx.Client(transport=transport) as client,
        pytest.raises(ValueError, match=re.escape(TABLES_ZIP_URL)),
    ):
        read_etag(client, TABLES_ZIP_URL)


def test_fetch_tables_writes_every_table_and_returns_the_data_dump_time(
    tmp_path: Path,
) -> None:
    """Test each table lands as parquet, and metadata.csv's data dump time is
    returned as UTC"""
    with _tables_client(_zip_bytes()) as client:
        data_dump_updated_at = fetch_tables(
            client, etag=ETAG, directory=UPath(tmp_path)
        )

    assert data_dump_updated_at == datetime(2026, 12, 1, 15, 29, 13, tzinfo=UTC)
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(
        f"{table}.parquet" for table in TABLES
    )


def test_fetch_tables_keeps_values_as_strings_as_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test every column is a string, NULL stays apart from "", a quoted newline is
    kept, and NA, NULL and nan stay strings"""
    # Blocks small enough that one splits at the quoted newline.
    monkeypatch.setattr("dfo_pipelines.extraction.iati.CSV_BLOCK_SIZE", 48)

    with _tables_client(_zip_bytes()) as client:
        fetch_tables(client, etag=ETAG, directory=UPath(tmp_path))

    landed = pq.read_table(tmp_path / "recipientcountry.parquet")
    assert landed.to_pylist() == [
        {"_link": "1", "code": "NA", "percentage": None, "narrative": ""},
        {"_link": "2", "code": "NULL", "percentage": "50", "narrative": "two\nlines"},
        {"_link": "3", "code": "nan", "percentage": "25", "narrative": "plain"},
    ]


def test_fetch_tables_raises_when_the_zip_changed_since_it_was_observed(
    tmp_path: Path,
) -> None:
    """Test a zip at another ETag, which the server refuses for the If-Match, raises"""
    with (
        _tables_client(_zip_bytes(), etag='"snapshot-2"') as client,
        pytest.raises(httpx.HTTPStatusError, match="412"),
    ):
        fetch_tables(client, etag=ETAG, directory=UPath(tmp_path))


def test_fetch_tables_raises_on_a_crc_mismatch(tmp_path: Path) -> None:
    """Test an entry whose bytes differ from its recorded CRC32 raises"""
    body = _zip_bytes(compression=zipfile.ZIP_STORED)
    # Change one byte of a stored value, leaving the CSV well formed.
    at = body.index(b"activity-1")
    corrupted = body[:at] + b"b" + body[at + 1 :]

    with (
        _tables_client(corrupted) as client,
        pytest.raises(zipfile.BadZipFile, match="CRC"),
    ):
        fetch_tables(client, etag=ETAG, directory=UPath(tmp_path))


def _index_client(indexes: dict[str, tuple[str, bytes]]) -> httpx.Client:
    """A client for a server holding each index, keyed by its path, as its ETag and
    body, answering a GET whose If-Match differs with 412"""

    def handle(request: httpx.Request) -> httpx.Response:
        etag, body = indexes[request.url.path]
        if request.headers.get("if-match") != etag:
            return httpx.Response(412)
        return httpx.Response(200, content=body)

    return httpx.Client(transport=httpx.MockTransport(handle))


def _index_bytes(name: str, *, index_created: str) -> bytes:
    return json.dumps(
        {name: [{"short_name": "a"}], "index_created": index_created}
    ).encode()


def test_fetch_index_writes_the_index_as_published_and_its_list_as_parquet(
    tmp_path: Path,
) -> None:
    """Test the index's bytes are written unchanged, its list becomes one row per
    entry, nested objects structs and values in their JSON types, and its creation
    time is returned as UTC"""
    entries = [
        {
            "short_name": "a",
            "last_known_good_dataset": {"content_length": 55060, "hash": None},
        },
        {
            "short_name": "b",
            "last_known_good_dataset": {"content_length": None, "hash": "f00"},
        },
    ]
    published = json.dumps(
        {"datasets": entries, "index_created": "2026-12-02 08:51:41+00:00"}
    ).encode()

    with _index_client({"/datasets-minimal": (ETAG, published)}) as client:
        index_created = fetch_index(
            client, DATASETS_INDEX_URL, UPath(tmp_path), name="datasets", etag=ETAG
        )

    assert index_created == datetime(2026, 12, 2, 8, 51, 41, tzinfo=UTC)
    assert (tmp_path / "datasets.json").read_bytes() == published
    assert pq.read_table(tmp_path / "datasets.parquet").to_pylist() == entries


def test_fetch_index_raises_when_the_index_changed_since_it_was_observed(
    tmp_path: Path,
) -> None:
    """Test an index at another ETag, which the server refuses for the If-Match,
    raises"""
    published = _index_bytes("datasets", index_created="2026-12-02 08:51:41+00:00")

    with (
        _index_client({"/datasets-minimal": ('"index-2"', published)}) as client,
        pytest.raises(httpx.HTTPStatusError, match="412"),
    ):
        fetch_index(
            client, DATASETS_INDEX_URL, UPath(tmp_path), name="datasets", etag=ETAG
        )


def test_fetch_bulk_data_writes_both_indexes_and_returns_their_creation_time(
    tmp_path: Path,
) -> None:
    """Test each index lands at its own ETag, and the creation time they share is
    returned"""
    indexes = {
        "/datasets-minimal": (
            '"datasets-1"',
            _index_bytes("datasets", index_created="2026-12-02 08:51:41+00:00"),
        ),
        "/reporting-orgs": (
            '"reporting-orgs-1"',
            _index_bytes("reporting_orgs", index_created="2026-12-02 08:51:41+00:00"),
        ),
    }

    with _index_client(indexes) as client:
        index_created = fetch_bulk_data(
            client,
            datasets_etag='"datasets-1"',
            reporting_orgs_etag='"reporting-orgs-1"',
            directory=UPath(tmp_path),
        )

    assert index_created == datetime(2026, 12, 2, 8, 51, 41, tzinfo=UTC)
    assert sorted(path.name for path in tmp_path.iterdir()) == [
        "datasets.json",
        "datasets.parquet",
        "reporting_orgs.json",
        "reporting_orgs.parquet",
    ]


def test_fetch_bulk_data_raises_on_indexes_created_apart(tmp_path: Path) -> None:
    """Test indexes from two builds, by their creation times, raise"""
    indexes = {
        "/datasets-minimal": (
            ETAG,
            _index_bytes("datasets", index_created="2026-12-02 08:51:41+00:00"),
        ),
        "/reporting-orgs": (
            ETAG,
            _index_bytes("reporting_orgs", index_created="2026-12-02 09:51:41+00:00"),
        ),
    }

    with (
        _index_client(indexes) as client,
        pytest.raises(ValueError, match="created apart"),
    ):
        fetch_bulk_data(
            client,
            datasets_etag=ETAG,
            reporting_orgs_etag=ETAG,
            directory=UPath(tmp_path),
        )
