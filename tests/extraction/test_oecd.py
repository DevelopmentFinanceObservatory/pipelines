from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from importlib.metadata import version as installed_version
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

import pytest
from oda_reader import BulkFileNotCachedError, ScannedTable
from oda_reader.download.mirror import MirrorFile, MirrorManifest
from upath import UPath

from dfo_pipelines.extraction.oecd import (
    ObservedBulkFile,
    RecordedBulkFile,
    bulk_file_metadata,
    fetch_bulk_file,
    fetch_label_release_date,
    observe_bulk_file,
    observed_release_date,
    parse_release_date,
    recorded_bulk_file,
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


def _http_date(instant: datetime) -> str:
    return instant.strftime("%a, %d %b %Y %H:%M:%S GMT")


def _mirror_file(
    *,
    token: str = OTHER_VERSION,
    label_release: str | None = "v20260901",
    last_modified: str | None = _http_date(M2),
) -> MirrorFile:
    return MirrorFile(
        token=token,
        token_kind="etag",
        label_release=label_release,
        object="oecd/dac1/file",
        size=1,
        sha256="0" * 64,
        checked_at=M2,
        last_modified=last_modified,
    )


@dataclass
class _Mirror:
    """oda_reader's mirror, for a test to change"""

    base: str | None = "https://mirror.example/oecd/"
    entry: MirrorFile | None = None
    readable: bool = True


@pytest.fixture
def mirror() -> Iterator[_Mirror]:
    """The OECD refusing its version, and the mirror holding a copy of the file"""
    mirror = _Mirror(entry=_mirror_file())

    def fetch_manifest(*, base: str) -> MirrorManifest | None:
        assert base == mirror.base
        if not mirror.readable:
            return None
        files = {} if mirror.entry is None else {BULK_FILE_URL: mirror.entry}
        return MirrorManifest(generated_at=M2, attribution="OECD", files=files)

    with (
        _version_lookup(None),
        patch(
            "dfo_pipelines.extraction.oecd.mirror_base_url",
            autospec=True,
            side_effect=lambda: mirror.base,
        ),
        patch(
            "dfo_pipelines.extraction.oecd.fetch_manifest",
            autospec=True,
            side_effect=fetch_manifest,
        ),
    ):
        yield mirror


def _observe(
    dataset: Literal["crs", "dac1"] = "crs",
    *,
    previous: RecordedBulkFile | None = None,
) -> ObservedBulkFile:
    return observe_bulk_file(
        dataset, flow_url=FLOW_URL, label="Full dataset", previous=previous
    )


@pytest.mark.parametrize(
    ("dataset", "release_date"), [("crs", date(2026, 10, 1)), ("dac1", None)]
)
def test_observe_bulk_file_accepts_the_oecds_version(
    dataset: Literal["crs", "dac1"], release_date: date | None
) -> None:
    """Test the OECD's own version is taken over a later record, published by the
    time of observation and dated by its label when the file is dated"""
    previous = RecordedBulkFile(
        version=OTHER_VERSION,
        published_by=datetime(2100, 1, 1, tzinfo=UTC),
        release_date=date(2100, 1, 1),
    )
    before = datetime.now(UTC)
    with _version_lookup(VERSION) as lookup, _label_release("v20261001"):
        observed = _observe(dataset, previous=previous)

    lookup.assert_called_once_with(
        flow_url=FLOW_URL, label="Full dataset", bypass_annotation_cache=True
    )
    assert before <= observed.published_by <= datetime.now(UTC)
    assert observed == ObservedBulkFile(
        url=BULK_FILE_URL,
        version=VERSION,
        published_by=observed.published_by,
        release_date=release_date,
        version_source="oecd",
    )


@pytest.mark.parametrize(
    ("changes", "label_release"),
    [
        ({"base": None}, "v20260901"),
        ({"readable": False}, "v20260901"),
        ({"entry": None}, "v20260901"),
        ({"entry": _mirror_file(last_modified=None)}, "v20260901"),
        ({"entry": _mirror_file(label_release=None)}, None),
    ],
    ids=["off", "unreadable", "no entry", "no last_modified", "no release date"],
)
def test_observe_bulk_file_refuses_a_mirror_that_cannot_answer(
    mirror: _Mirror, changes: dict[str, Any], label_release: str | None
) -> None:
    """Test nothing is observed from a mirror that is off, unreadable, or lacks the
    copy or its dates"""
    for name, value in changes.items():
        setattr(mirror, name, value)

    with pytest.raises(ValueError, match="Full dataset"):
        _observe()


@pytest.mark.parametrize(
    ("dataset", "release_date"), [("crs", date(2026, 9, 1)), ("dac1", None)]
)
def test_observe_bulk_file_takes_the_mirrors_copy_when_nothing_is_recorded(
    mirror: _Mirror, dataset: Literal["crs", "dac1"], release_date: date | None
) -> None:
    """Test a first mirror copy is published by its Last-Modified and dated by its
    own label"""
    assert _observe(dataset) == ObservedBulkFile(
        url=BULK_FILE_URL,
        version=OTHER_VERSION,
        published_by=M2,
        release_date=release_date,
        version_source="mirror",
    )


@pytest.mark.parametrize(
    ("published_by", "recorded_date", "label_release", "release_date"),
    [
        (M1, date(2026, 8, 1), "v20260901", date(2026, 9, 1)),
        (M1, date(2026, 10, 1), "v20260901", date(2026, 10, 1)),
        (M1, date(2026, 8, 1), None, date(2026, 8, 1)),
        (None, None, "v20260901", date(2026, 9, 1)),
    ],
    ids=["label forward", "label back", "no label", "nothing but the version"],
)
def test_observe_bulk_file_keeps_the_file_recorded(
    mirror: _Mirror,
    published_by: datetime | None,
    recorded_date: date | None,
    label_release: str | None,
    release_date: date,
) -> None:
    """Test the same file keeps its published_by, and its release date only moves
    forward"""
    mirror.entry = _mirror_file(token=VERSION, label_release=label_release)

    observed = _observe(previous=RecordedBulkFile(VERSION, published_by, recorded_date))

    assert observed == ObservedBulkFile(
        url=BULK_FILE_URL,
        version=VERSION,
        published_by=published_by or M2,
        release_date=release_date,
        version_source="mirror",
    )


def test_observe_bulk_file_takes_a_copy_published_after_the_one_recorded(
    mirror: _Mirror,
) -> None:
    """Test a mirror copy observed late, after a newer file was published, does not
    hold that file back once the mirror serves it"""
    mirror.entry = _mirror_file(
        token=VERSION, label_release="v20260801", last_modified=_http_date(M1)
    )
    first = _observe()
    mirror.entry = _mirror_file()

    observed = _observe(previous=recorded_bulk_file(bulk_file_metadata(first)))

    assert observed == ObservedBulkFile(
        url=BULK_FILE_URL,
        version=OTHER_VERSION,
        published_by=M2,
        release_date=date(2026, 9, 1),
        version_source="mirror",
    )


@pytest.mark.parametrize("published_by", [M2, M2 + timedelta(seconds=1)])
def test_observe_bulk_file_keeps_the_record_when_the_mirror_lags(
    mirror: _Mirror, published_by: datetime, caplog: pytest.LogCaptureFixture
) -> None:
    """Test a mirror copy no newer than the file recorded leaves the record standing,
    with a warning"""
    previous = RecordedBulkFile(VERSION, published_by, date(2026, 10, 1))

    assert _observe(previous=previous) == ObservedBulkFile(
        url=BULK_FILE_URL,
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


def test_observe_bulk_file_refuses_a_copy_it_cannot_compare(mirror: _Mirror) -> None:
    """Test another file than one recorded without published_by is refused, since it
    could be older"""
    with pytest.raises(ValueError, match="published_by"):
        _observe(previous=RecordedBulkFile(VERSION, None, date(2026, 8, 1)))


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
        f"{prefix}version": VERSION,
        f"{prefix}published_by": "2026-08-01T12:00:00+00:00",
        f"{prefix}version_source": "mirror",
    }
    if release_date is not None:
        expected[f"{prefix}release_date"] = "2026-09-01"
    assert metadata == expected
    assert recorded_bulk_file(metadata, prefix=prefix) == RecordedBulkFile(
        VERSION, M1, release_date
    )


def test_recorded_bulk_file_is_none_without_a_version() -> None:
    """Test metadata recording no version under the prefix is no record"""
    assert recorded_bulk_file({"version": VERSION}, prefix="crs_") is None
