from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from unittest.mock import patch

import dagster as dg
import pytest
from oda_reader import ReleaseInfo

from dfo_pipelines.defs.oecd.dac1.assets import oecd_dac1_source
from dfo_pipelines.defs.oecd.dac2a.assets import oecd_dac2a_source
from dfo_pipelines.defs.oecd.dac2b.assets import oecd_dac2b_source
from dfo_pipelines.defs.oecd.dac_crs.assets import oecd_dac_crs_source
from dfo_pipelines.defs.one.imputed_multilateral_sectors.assets import (
    one_imputed_multilateral_sectors_source,
)
from dfo_pipelines.orchestration.oecd_observation import OECD_OBSERVATION_POOL
from tests.helpers import instance_with_pool_limit, observe_source

MOVED_HOST = "https://moved.example"

# Each OECD source, with the dataset and metadata prefix of each file it observes
SOURCES = [
    pytest.param(oecd_dac1_source, {"dac1": ""}, id="dac1"),
    pytest.param(oecd_dac2a_source, {"dac2a": ""}, id="dac2a"),
    pytest.param(oecd_dac2b_source, {"dac2b": ""}, id="dac2b"),
    pytest.param(oecd_dac_crs_source, {"crs": ""}, id="dac_crs"),
    pytest.param(
        one_imputed_multilateral_sectors_source,
        {"crs": "crs_", "multisystem": "multisystem_"},
        id="imputed_multilateral_sectors",
    ),
]


def _mirror_token(dataset: str) -> str:
    return f"mirror-{dataset}"


@dataclass
class _Oecd:
    """The versions the OECD gives by dataset, refusing any dataset not listed, which
    leaves the mirror's copy, published before any observation a test makes"""

    versions: dict[str, str] = field(default_factory=dict)
    host: str = "https://webfs.example"
    label_release: str = "v20260901"
    last_modified: datetime | None = None

    def release_info(self, dataset: str) -> ReleaseInfo:
        url = f"{self.host}/{dataset}"
        version = self.versions.get(dataset)
        if version is None:
            return ReleaseInfo(
                url=url,
                release=_mirror_token(dataset),
                label_release="v20260801",
                last_modified=datetime(2026, 8, 1, 12, tzinfo=UTC),
                source="mirror",
            )
        return ReleaseInfo(
            url=url,
            release=version,
            label_release=self.label_release,
            last_modified=self.last_modified,
            source="oecd",
        )


@pytest.fixture
def oecd() -> Iterator[_Oecd]:
    """The OECD refusing every version, and the mirror holding a copy of every file"""
    oecd = _Oecd()
    with patch(
        "dfo_pipelines.extraction.oecd.release_info",
        autospec=True,
        side_effect=oecd.release_info,
    ):
        yield oecd


def _recorded(result: dg.ObserveResult, key: str) -> object:
    assert result.metadata is not None
    value = result.metadata[key]
    assert isinstance(value, dg.TextMetadataValue)
    return value.value


@pytest.mark.parametrize(("source", "files"), SOURCES)
def test_source_observes_the_mirrors_copy_when_the_oecd_gives_no_version(
    oecd: _Oecd, source: dg.SourceAsset, files: dict[str, str]
) -> None:
    """Test a refused version leaves the source observing the mirror's copy"""
    result = observe_source(source)

    assert result.data_version is not None
    for dataset, prefix in files.items():
        assert _recorded(result, f"{prefix}version") == _mirror_token(dataset)
        assert _recorded(result, f"{prefix}version_source") == "mirror"
        assert _mirror_token(dataset) in result.data_version.value


@pytest.mark.parametrize(("source", "files"), SOURCES)
def test_source_keeps_its_data_version_when_the_mirror_lags(
    oecd: _Oecd, source: dg.SourceAsset, files: dict[str, str]
) -> None:
    """Test a copy older than the file the source last recorded changes nothing
    downstream, though the OECD has since moved the file"""
    with instance_with_pool_limit(OECD_OBSERVATION_POOL) as instance:
        oecd.versions = {dataset: f"oecd-{dataset}" for dataset in files}
        first = observe_source(source, instance=instance)
        oecd.versions = {}
        oecd.host = "https://moved.example"

        second = observe_source(source, instance=instance)

    assert second.data_version == first.data_version
    for prefix in files.values():
        assert _recorded(second, f"{prefix}version_source") == "previous"


def test_imputation_source_resolves_each_file_on_its_own(oecd: _Oecd) -> None:
    """Test the OECD answering for one file does not decide where the other's version
    comes from"""
    oecd.versions = {"crs": "oecd-crs"}

    result = observe_source(one_imputed_multilateral_sectors_source)

    assert _recorded(result, "crs_version") == "oecd-crs"
    assert _recorded(result, "crs_version_source") == "oecd"
    assert _recorded(result, "multisystem_version") == _mirror_token("multisystem")
    assert _recorded(result, "multisystem_version_source") == "mirror"


@pytest.mark.parametrize(("source", "files"), SOURCES)
def test_source_records_nothing_when_neither_answers(
    source: dg.SourceAsset, files: dict[str, str]
) -> None:
    """Test a version nobody gives fails the observation and records none"""
    with (
        patch(
            "dfo_pipelines.extraction.oecd.release_info",
            autospec=True,
            side_effect=ConnectionError("nobody answered"),
        ),
        instance_with_pool_limit(OECD_OBSERVATION_POOL) as instance,
    ):
        with pytest.raises(ConnectionError):
            observe_source(source, instance=instance)

        assert (
            instance.get_latest_data_version_record(source.key, is_source=True) is None
        )


@pytest.mark.parametrize(
    ("source", "files"),
    [
        param
        for param in SOURCES
        if param.id in {"dac_crs", "imputed_multilateral_sectors"}
    ],
)
def test_source_dates_a_file_by_a_label_that_is_not_ahead_of_it(
    oecd: _Oecd, source: dg.SourceAsset, files: dict[str, str]
) -> None:
    """Test a label announcing a file not yet published changes nothing, and the
    label in step again corrects the date a new file took from the old label"""
    oecd.versions = dict.fromkeys(files, "october")
    oecd.label_release = "v20261001"
    oecd.last_modified = datetime(2026, 10, 1, 12, tzinfo=UTC)
    with instance_with_pool_limit(OECD_OBSERVATION_POOL) as instance:
        october = observe_source(source, instance=instance)

        oecd.label_release = "v20261218"
        announced = observe_source(source, instance=instance)

        oecd.versions = dict.fromkeys(files, "december")
        oecd.label_release = "v20261001"
        oecd.last_modified = datetime(2026, 12, 22, 12, tzinfo=UTC)
        mislabelled = observe_source(source, instance=instance)

        oecd.label_release = "v20261218"
        corrected = observe_source(source, instance=instance)

    assert announced.data_version == october.data_version
    assert corrected.data_version != mislabelled.data_version
    for prefix in files.values():
        assert _recorded(announced, f"{prefix}release_date") == "2026-10-01"
        assert _recorded(mislabelled, f"{prefix}release_date") == "2026-10-01"
        assert _recorded(corrected, f"{prefix}release_date") == "2026-12-18"
