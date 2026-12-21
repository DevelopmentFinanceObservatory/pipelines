from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from importlib.metadata import version as installed_version
from pathlib import Path
from unittest.mock import patch

import pytest
from oda_reader import BulkFileNotCachedError, ScannedTable
from upath import UPath

from dfo_pipelines.extraction.oecd import (
    fetch_bulk_file,
    fetch_label_release_date,
    observed_release_date,
    parse_release_date,
    resolve_bulk_file,
)

# Stand-in for a resolved bulk-download URL: never fetched, the lookup is mocked.
BULK_FILE_URL = "https://webfs-dcd.oecd.org/data/dac1/DAC1.parquet"

FLOW_URL = "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_DAC1@DF_DAC1"


def test_parse_release_date_reads_the_date_from_the_release_id() -> None:
    """Test the publication date is read out of a vYYYYMMDD release id"""
    assert parse_release_date("v20260801", label="CRS") == date(2026, 8, 1)


def test_parse_release_date_reads_the_date_from_a_same_day_republish_id() -> None:
    """Test a vYYYYMMDD-N same-day republish id resolves to the bare date

    oda_reader appends a within-day sequence number when OECD republishes a
    bulk file twice in the same day; it carries no date information of its
    own, so it must resolve to the same date as the bare id.
    """
    assert parse_release_date("v20260801-1", label="CRS") == date(2026, 8, 1)


@pytest.mark.parametrize(
    "release_id",
    ["20260801", "v2026080", "vYYYYMMDD", "v20260801\n"],
    ids=["no prefix", "wrong length", "not digits", "trailing newline"],
)
def test_parse_release_date_raises_when_the_release_id_carries_no_date(
    release_id: str,
) -> None:
    """Test a changed release id format fails rather than recording a wrong release date"""
    with pytest.raises(ValueError, match="CRS release id carries no release date"):
        parse_release_date(release_id, label="CRS")


def _label_release(release_id: str | None):
    """Patch the annotation label lookup oda_reader makes"""
    return patch(
        "dfo_pipelines.extraction.oecd.label_release",
        autospec=True,
        return_value=release_id,
    )


def test_fetch_label_release_date_reads_the_label_bypassing_the_cache() -> None:
    """Test the release date comes from the annotation label, read past oda_reader's
    annotation cache"""
    with _label_release("v20260801-1") as lookup:
        assert fetch_label_release_date("crs") == date(2026, 8, 1)

    lookup.assert_called_once_with("crs", refresh=True)


@pytest.mark.parametrize("release_id", [None, "0x8DF2533665E7CB7"])
def test_fetch_label_release_date_raises_when_the_label_carries_no_date(
    release_id: str | None,
) -> None:
    """Test a label with no dated release id refuses rather than guessing"""
    with (
        _label_release(release_id),
        pytest.raises(ValueError, match="carries no release"),
    ):
        fetch_label_release_date("crs")


def test_observed_release_date_raises_when_the_observation_recorded_none() -> None:
    """Test an observation made before its source recorded release dates is refused"""
    with pytest.raises(ValueError, match="observe the source again"):
        observed_release_date({"version": "0x8DF2533665E7CB7"}, key="release_date")


def _version_lookup(version: str | None):
    """Patch the bulk file lookup oda_reader makes"""
    return patch(
        "dfo_pipelines.extraction.oecd.get_bulk_file_url_with_version",
        autospec=True,
        return_value=(BULK_FILE_URL, version),
    )


def test_resolve_bulk_file_returns_the_url_and_version_bypassing_the_cache() -> None:
    """Test the bulk file is looked up by flow and label, bypassing oda_reader's
    annotation cache so a daily observation sees a republish"""
    with _version_lookup("0x8DEDC2882EAC20B") as lookup:
        assert resolve_bulk_file(flow_url=FLOW_URL, label="DAC1 full dataset") == (
            BULK_FILE_URL,
            "0x8DEDC2882EAC20B",
        )

    lookup.assert_called_once_with(
        flow_url=FLOW_URL, label="DAC1 full dataset", bypass_annotation_cache=True
    )


def test_resolve_bulk_file_raises_without_a_version() -> None:
    """Test a lookup with no version token raises, since nothing could gate a rerun"""
    with (
        _version_lookup(None),
        pytest.raises(ValueError, match="Bulk file version check"),
    ):
        resolve_bulk_file(flow_url=FLOW_URL, label="DAC1 full dataset")


VERSION = "0x8DF2533665E7CB7"
OTHER_VERSION = "0x8DEDC2882EAC20B"
BULK_FILE = b"the bytes oda_reader delivers"


@dataclass
class _Reader:
    """What oda_reader's release and scan give, for a test to change"""

    available: str | None = VERSION
    delivered: str = VERSION
    published: date | None = date(2026, 7, 7)
    scanned: bool = False


@pytest.fixture
def reader() -> Iterator[_Reader]:
    """oda_reader with the release observed available and delivered, refusing a call
    that could answer from an older file or lookup it has cached"""
    reader = _Reader()

    def release(dataset: str, *, cache_dir: str, refresh: bool) -> str:
        assert refresh
        assert not any(Path(cache_dir).iterdir())
        if reader.available is None:
            raise BulkFileNotCachedError(dataset=dataset, url=None)
        return reader.available

    def scan(dataset: str, *, cache_dir: str) -> ScannedTable:
        assert not any(Path(cache_dir).iterdir())
        reader.scanned = True
        path = Path(cache_dir) / f"{dataset}.parquet"
        path.write_bytes(BULK_FILE)
        return ScannedTable(
            path=path,
            release=reader.delivered,
            label_release=None,
            downloaded=datetime(2026, 12, 18, tzinfo=UTC),
            columns=(),
            published=reader.published,
        )

    with (
        patch("dfo_pipelines.extraction.oecd.release", autospec=True) as release_mock,
        patch("dfo_pipelines.extraction.oecd.scan", autospec=True) as scan_mock,
    ):
        release_mock.side_effect = release
        scan_mock.side_effect = scan
        yield reader


def test_fetch_bulk_file_lands_the_file_delivered(
    landing_directory: UPath, reader: _Reader
) -> None:
    """Test the file lands byte for byte, dated by its publication, with its version
    and oda_reader's"""
    file_path = landing_directory / "dac1.parquet"

    fetched = fetch_bulk_file(file_path, dataset="dac1", observed_version=VERSION)

    assert file_path.read_bytes() == BULK_FILE
    assert fetched.release_dates == {"source": date(2026, 7, 7)}
    assert fetched.metadata == {
        "version": VERSION,
        "package_version": installed_version("oda-reader"),
    }


def test_fetch_bulk_file_records_the_release_date_given(
    tmp_path: Path, reader: _Reader
) -> None:
    """Test the date observed is recorded over the one delivered with the file"""
    fetched = fetch_bulk_file(
        UPath(tmp_path / "crs.parquet"),
        dataset="crs",
        observed_version=VERSION,
        release_date=date(2026, 8, 1),
    )

    assert fetched.release_dates == {"source": date(2026, 8, 1)}


def test_fetch_bulk_file_does_not_download_another_release(
    tmp_path: Path, reader: _Reader
) -> None:
    """Test a file republished since the observation is refused before the download"""
    reader.available = OTHER_VERSION

    with pytest.raises(ValueError, match=f"available is {OTHER_VERSION}"):
        fetch_bulk_file(
            UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
        )

    assert not reader.scanned


def test_fetch_bulk_file_downloads_when_no_version_is_available(
    tmp_path: Path, reader: _Reader
) -> None:
    """Test a version request that fails leaves the decision to the version delivered"""
    reader.available = None

    fetch_bulk_file(
        UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
    )

    assert (tmp_path / "dac1.parquet").exists()


@pytest.mark.parametrize("available", [VERSION, None])
def test_fetch_bulk_file_refuses_another_release_delivered(
    tmp_path: Path, reader: _Reader, available: str | None
) -> None:
    """Test another release delivered lands nothing, whether the one observed was
    available before the download or no version was"""
    reader.available = available
    reader.delivered = OTHER_VERSION

    with pytest.raises(ValueError, match=f"delivered is {OTHER_VERSION}"):
        fetch_bulk_file(
            UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
        )

    assert list(tmp_path.iterdir()) == []


def test_fetch_bulk_file_refuses_a_file_it_cannot_date(
    tmp_path: Path, reader: _Reader
) -> None:
    """Test a file delivered without a publication date lands nothing"""
    reader.published = None

    with pytest.raises(ValueError, match="without a Last-Modified date"):
        fetch_bulk_file(
            UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
        )

    assert list(tmp_path.iterdir()) == []
