from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from importlib.metadata import version as installed_version
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pytest
from oda_reader import BulkFileNotCachedError, ReleaseInfo, ScannedTable
from upath import UPath

from dfo_pipelines.extraction.oecd import (
    ObservedBulkFile,
    RecordedBulkFile,
    bulk_file_metadata,
    fetch_bulk_file,
    observe_bulk_file,
    observed_release_date,
    parse_release_date,
    recorded_bulk_file,
)

# Stand-in for a resolved bulk-download URL: never fetched, the lookup is mocked.
BULK_FILE_URL = "https://webfs-dcd.oecd.org/data/dac1/DAC1.parquet"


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


def test_observed_release_date_raises_when_the_observation_recorded_none() -> None:
    """Test an observation made before its source recorded release dates is refused"""
    with pytest.raises(ValueError, match="observe the source again"):
        observed_release_date({"version": "0x8DF2533665E7CB7"}, key="release_date")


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


M1 = datetime(2026, 8, 1, 12, tzinfo=UTC)
M2 = datetime(2026, 9, 1, 12, tzinfo=UTC)


def _info(
    source: Literal["oecd", "mirror"] = "mirror",
    *,
    version: str = OTHER_VERSION,
    label_release: str | None = "v20260901",
    last_modified: datetime | None = M2,
) -> ReleaseInfo:
    """The release oda_reader reads, from the OECD or the mirror"""
    return ReleaseInfo(
        url=BULK_FILE_URL,
        release=version,
        label_release=label_release,
        last_modified=last_modified,
        source=source,
    )


def _release_info(info: ReleaseInfo):
    """Patch oda_reader's reading of the release published now"""
    return patch(
        "dfo_pipelines.extraction.oecd.release_info", autospec=True, return_value=info
    )


def _observe(
    info: ReleaseInfo,
    dataset: Literal["crs", "dac1"] = "crs",
    *,
    previous: RecordedBulkFile | None = None,
) -> ObservedBulkFile:
    with _release_info(info) as lookup:
        observed = observe_bulk_file(dataset, previous=previous)
    lookup.assert_called_once_with(dataset)
    return observed


@pytest.mark.parametrize(
    ("dataset", "release_date"), [("crs", date(2026, 8, 1)), ("dac1", None)]
)
@pytest.mark.parametrize(("published_by", "url"), [(M1, BULK_FILE_URL), (None, None)])
def test_observe_bulk_file_accepts_the_oecds_version(
    dataset: Literal["crs", "dac1"],
    release_date: date | None,
    published_by: datetime | None,
    url: str | None,
) -> None:
    """Test the OECD's own version is taken over an older record and one it cannot be
    compared with, published by its Last-Modified and dated by its label when the file
    is dated"""
    previous = RecordedBulkFile(VERSION, published_by, date(2026, 7, 1), url)

    observed = _observe(
        _info("oecd", label_release="v20260801"), dataset, previous=previous
    )

    assert observed == ObservedBulkFile(
        url=BULK_FILE_URL,
        version=OTHER_VERSION,
        published_by=M2,
        release_date=release_date,
        version_source="oecd",
    )


def test_observe_bulk_file_dates_an_undated_answer_after_the_call() -> None:
    """Test an answer without a Last-Modified is published by a time no earlier than
    the answer"""
    answered = []

    def release_info(dataset: str) -> ReleaseInfo:
        answered.append(datetime.now(UTC))
        return _info("oecd", last_modified=None)

    with patch(
        "dfo_pipelines.extraction.oecd.release_info",
        autospec=True,
        side_effect=release_info,
    ):
        observed = observe_bulk_file("dac1", previous=None)

    assert answered[0] <= observed.published_by <= datetime.now(UTC)


def test_observe_bulk_file_keeps_a_newer_oecd_file_over_an_older_copy() -> None:
    """Test a copy published before the file the OECD last gave does not replace it,
    though published after that observation could have begun"""
    first = _observe(
        _info("oecd", version=VERSION, last_modified=M2 + timedelta(minutes=2)),
        "dac1",
    )

    second = _observe(
        _info(last_modified=M2 + timedelta(minutes=1)),
        "dac1",
        previous=recorded_bulk_file(bulk_file_metadata(first)),
    )

    assert second.version == VERSION
    assert second.version_source == "previous"


def test_observe_bulk_file_refuses_a_copy_without_a_last_modified_time() -> None:
    """Test a mirror copy that cannot be placed in time is not observed"""
    with pytest.raises(ValueError, match="no Last-Modified"):
        _observe(_info(last_modified=None), "dac1")


@pytest.mark.parametrize(
    ("dataset", "release_date"), [("crs", date(2026, 9, 1)), ("dac1", None)]
)
def test_observe_bulk_file_takes_the_mirrors_copy_when_nothing_is_recorded(
    dataset: Literal["crs", "dac1"], release_date: date | None
) -> None:
    """Test a first mirror copy is published by its Last-Modified and dated by its
    own label, a label of the day it was modified included"""
    assert _observe(_info(), dataset) == ObservedBulkFile(
        url=BULK_FILE_URL,
        version=OTHER_VERSION,
        published_by=M2,
        release_date=release_date,
        version_source="mirror",
    )


AHEAD = "v20261218"


@pytest.mark.parametrize(
    ("source", "label_release", "recorded_date", "release_date"),
    [
        ("oecd", AHEAD, date(2026, 8, 1), date(2026, 8, 1)),
        ("mirror", AHEAD, date(2026, 8, 1), date(2026, 8, 1)),
        ("oecd", None, date(2026, 8, 1), date(2026, 8, 1)),
        ("mirror", None, date(2026, 8, 1), date(2026, 8, 1)),
        ("oecd", "v20260901", date(2026, 8, 1), date(2026, 9, 1)),
        ("mirror", "v20260901", date(2026, 8, 1), date(2026, 9, 1)),
        ("oecd", "v20260901", date(2026, 10, 1), date(2026, 9, 1)),
        ("mirror", "v20260901", date(2026, 10, 1), date(2026, 10, 1)),
        ("mirror", "v20260901", None, date(2026, 9, 1)),
    ],
)
def test_observe_bulk_file_dates_the_file_recorded(
    source: Literal["oecd", "mirror"],
    label_release: str | None,
    recorded_date: date | None,
    release_date: date,
) -> None:
    """Test the same file keeps its date while its label is missing or ahead of it,
    takes the date of a label that dates it, and never moves back from the mirror"""
    previous = RecordedBulkFile(VERSION, M1, recorded_date, BULK_FILE_URL)

    observed = _observe(
        _info(source, version=VERSION, label_release=label_release), previous=previous
    )

    assert observed.release_date == release_date


@pytest.mark.parametrize("published_by", [M1, None])
def test_observe_bulk_file_keeps_the_published_by_of_the_file_recorded(
    published_by: datetime | None,
) -> None:
    """Test a mirror copy of the file recorded keeps when it was published by, and
    takes the copy's Last-Modified when none is recorded"""
    previous = RecordedBulkFile(VERSION, published_by, None, None)

    observed = _observe(_info(version=VERSION), previous=previous)

    assert observed.published_by == (published_by or M2)
    assert observed.version_source == "mirror"


@pytest.mark.parametrize("source", ["oecd", "mirror"])
@pytest.mark.parametrize("label_release", [None, AHEAD])
@pytest.mark.parametrize(
    "previous",
    [
        None,
        RecordedBulkFile(OTHER_VERSION, M1, date(2026, 8, 1), BULK_FILE_URL),
        RecordedBulkFile(VERSION, M1, None, BULK_FILE_URL),
    ],
    ids=["no record", "another file", "undated record"],
)
def test_observe_bulk_file_refuses_a_file_it_cannot_date(
    source: Literal["oecd", "mirror"],
    label_release: str | None,
    previous: RecordedBulkFile | None,
) -> None:
    """Test a file whose label is missing or ahead of it is not observed without a
    date recorded for it"""
    info = _info(source, version=VERSION, label_release=label_release)

    with pytest.raises(ValueError, match="does not date the file"):
        _observe(info, previous=previous)


def test_observe_bulk_file_reads_the_label_as_a_date_in_paris() -> None:
    """Test a file modified after midnight in Paris is dated by that day's label, while
    the UTC date is still the day before"""
    modified = datetime(2026, 8, 31, 22, 30, tzinfo=UTC)

    observed = _observe(_info("oecd", last_modified=modified))

    assert observed.release_date == date(2026, 9, 1)


def test_observe_bulk_file_accepts_a_label_it_cannot_check() -> None:
    """Test an OECD answer without a Last-Modified is dated by its label"""
    observed = _observe(_info("oecd", label_release=AHEAD, last_modified=None))

    assert observed.release_date == date(2026, 12, 18)


def test_observe_bulk_file_takes_a_copy_published_after_the_one_recorded() -> None:
    """Test a mirror copy observed late, after a newer file was published, does not
    hold that file back once the mirror serves it"""
    first = _observe(
        _info(version=VERSION, label_release="v20260801", last_modified=M1)
    )

    observed = _observe(_info(), previous=recorded_bulk_file(bulk_file_metadata(first)))

    assert observed == ObservedBulkFile(
        url=BULK_FILE_URL,
        version=OTHER_VERSION,
        published_by=M2,
        release_date=date(2026, 9, 1),
        version_source="mirror",
    )


@pytest.mark.parametrize("published_by", [M2, M2 + timedelta(seconds=1)])
@pytest.mark.parametrize("source", ["oecd", "mirror"])
def test_observe_bulk_file_keeps_the_record_over_a_file_no_newer(
    source: Literal["oecd", "mirror"],
    published_by: datetime,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test a file no newer than the one recorded, from the OECD or the mirror, leaves
    the record standing under its URL, with a warning"""
    recorded_url = "https://webfs-dcd.oecd.org/data/dac1/retired.parquet"
    previous = RecordedBulkFile(VERSION, published_by, date(2026, 10, 1), recorded_url)

    assert _observe(_info(source), previous=previous) == ObservedBulkFile(
        url=recorded_url,
        version=VERSION,
        published_by=published_by,
        release_date=date(2026, 10, 1),
        version_source="previous",
    )
    # Loading the definitions forwards each record to a Dagster logger, which
    # captures it a second time.
    (record,) = [
        record
        for record in caplog.records
        if record.name == "dfo_pipelines.extraction.oecd"
    ]
    assert record.levelname == "WARNING"
    assert VERSION in record.getMessage()
    assert OTHER_VERSION in record.getMessage()


def test_observe_bulk_file_refuses_an_undated_record_that_stands() -> None:
    """Test a lagging mirror cannot leave a CRS record without a release date"""
    previous = RecordedBulkFile(VERSION, M2, None, BULK_FILE_URL)

    with pytest.raises(ValueError, match="records no release date"):
        _observe(_info(), previous=previous)


@pytest.mark.parametrize(
    ("published_by", "url"),
    [(None, BULK_FILE_URL), (M1, None)],
    ids=["no published_by", "no url"],
)
def test_observe_bulk_file_refuses_a_copy_it_cannot_compare(
    published_by: datetime | None, url: str | None
) -> None:
    """Test another file than one recorded without published_by or a URL is refused,
    since the record could not be kept over it"""
    previous = RecordedBulkFile(VERSION, published_by, date(2026, 8, 1), url)

    with pytest.raises(ValueError, match="published_by"):
        _observe(_info(), previous=previous)


@pytest.mark.parametrize(
    ("prefix", "release_date"), [("", date(2026, 9, 1)), ("crs_", None)]
)
def test_bulk_file_metadata_reads_back_what_was_observed(
    prefix: str, release_date: date | None
) -> None:
    """Test an observation's metadata holds each value under its key and reads back"""
    observed = ObservedBulkFile(BULK_FILE_URL, VERSION, M1, release_date, "mirror")

    metadata = bulk_file_metadata(observed, prefix=prefix)

    expected = {
        f"{prefix}url": BULK_FILE_URL,
        f"{prefix}version": VERSION,
        f"{prefix}published_by": "2026-08-01T12:00:00+00:00",
        f"{prefix}version_source": "mirror",
    }
    if release_date is not None:
        expected[f"{prefix}release_date"] = "2026-09-01"
    assert metadata == expected
    assert recorded_bulk_file(metadata, prefix=prefix) == RecordedBulkFile(
        VERSION, M1, release_date, BULK_FILE_URL
    )


def test_recorded_bulk_file_is_none_without_a_version() -> None:
    """Test metadata recording no version under the prefix is no record"""
    assert recorded_bulk_file({"version": VERSION}, prefix="crs_") is None
