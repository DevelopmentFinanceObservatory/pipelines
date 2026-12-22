from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from unittest.mock import patch

import dagster as dg
import pytest
from oda_reader.download.download_tools import (
    CRS_FLOW_URL,
    DAC1_FLOW_URL,
    DAC2A_FLOW_URL,
    DAC2B_FLOW_URL,
    MULTI_FLOW_URL,
)
from oda_reader.download.mirror import MirrorFile, MirrorManifest

from dfo_pipelines.defs.oecd.dac1.assets import oecd_dac1_source
from dfo_pipelines.defs.oecd.dac2a.assets import oecd_dac2a_source
from dfo_pipelines.defs.oecd.dac2b.assets import oecd_dac2b_source
from dfo_pipelines.defs.oecd.dac_crs.assets import oecd_dac_crs_source
from dfo_pipelines.defs.one.imputed_multilateral_sectors.assets import (
    one_imputed_multilateral_sectors_source,
)
from tests.helpers import observe_source

OECD_MODULE = "dfo_pipelines.extraction.oecd"

# Each OECD source, with the flow and metadata prefix of each file it observes
SOURCES = [
    pytest.param(oecd_dac1_source, {DAC1_FLOW_URL: ""}, id="dac1"),
    pytest.param(oecd_dac2a_source, {DAC2A_FLOW_URL: ""}, id="dac2a"),
    pytest.param(oecd_dac2b_source, {DAC2B_FLOW_URL: ""}, id="dac2b"),
    pytest.param(oecd_dac_crs_source, {CRS_FLOW_URL: ""}, id="dac_crs"),
    pytest.param(
        one_imputed_multilateral_sectors_source,
        {CRS_FLOW_URL: "crs_", MULTI_FLOW_URL: "multisystem_"},
        id="imputed_multilateral_sectors",
    ),
]


def _url(flow_url: str) -> str:
    return f"https://webfs.example/{flow_url}"


def _mirror_token(flow_url: str) -> str:
    return f"mirror-{flow_url}"


def _mirror_file(flow_url: str) -> MirrorFile:
    """The mirror's copy, published before any observation a test makes"""
    return MirrorFile(
        token=_mirror_token(flow_url),
        token_kind="etag",
        label_release="v20260801",
        object="oecd/file",
        size=1,
        sha256="0" * 64,
        checked_at=datetime(2026, 8, 2, tzinfo=UTC),
        last_modified="Sat, 01 Aug 2026 12:00:00 GMT",
    )


@dataclass
class _Oecd:
    """The versions the OECD gives by flow, refusing any flow not listed"""

    versions: dict[str, str] = field(default_factory=dict)


@pytest.fixture
def oecd() -> Iterator[_Oecd]:
    """The OECD refusing every version, and the mirror holding a copy of every file"""
    oecd = _Oecd()
    flows = [
        DAC1_FLOW_URL,
        DAC2A_FLOW_URL,
        DAC2B_FLOW_URL,
        CRS_FLOW_URL,
        MULTI_FLOW_URL,
    ]
    manifest = MirrorManifest(
        generated_at=datetime(2026, 8, 2, tzinfo=UTC),
        attribution="OECD",
        files={_url(flow): _mirror_file(flow) for flow in flows},
    )
    with (
        patch(
            f"{OECD_MODULE}.get_bulk_file_url_with_version",
            autospec=True,
            side_effect=lambda *, flow_url, label, bypass_annotation_cache: (
                _url(flow_url),
                oecd.versions.get(flow_url),
            ),
        ),
        patch(f"{OECD_MODULE}.label_release", autospec=True, return_value="v20260901"),
        patch(
            f"{OECD_MODULE}.mirror_base_url",
            autospec=True,
            return_value="https://mirror.example/",
        ),
        patch(f"{OECD_MODULE}.fetch_manifest", autospec=True, return_value=manifest),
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
    for flow, prefix in files.items():
        assert _recorded(result, f"{prefix}version") == _mirror_token(flow)
        assert _recorded(result, f"{prefix}version_source") == "mirror"
        assert _mirror_token(flow) in result.data_version.value


@pytest.mark.parametrize(("source", "files"), SOURCES)
def test_source_keeps_its_data_version_when_the_mirror_lags(
    oecd: _Oecd, source: dg.SourceAsset, files: dict[str, str]
) -> None:
    """Test a copy older than the file the source last recorded changes nothing
    downstream"""
    instance = dg.DagsterInstance.ephemeral()
    oecd.versions = {flow: f"oecd-{flow}" for flow in files}
    first = observe_source(source, instance=instance)
    oecd.versions = {}

    second = observe_source(source, instance=instance)

    assert second.data_version == first.data_version
    for prefix in files.values():
        assert _recorded(second, f"{prefix}version_source") == "previous"


def test_imputation_source_resolves_each_file_on_its_own(oecd: _Oecd) -> None:
    """Test the OECD answering for one file does not decide where the other's version
    comes from"""
    oecd.versions = {CRS_FLOW_URL: "oecd-crs"}

    result = observe_source(one_imputed_multilateral_sectors_source)

    assert _recorded(result, "crs_version") == "oecd-crs"
    assert _recorded(result, "crs_version_source") == "oecd"
    assert _recorded(result, "multisystem_version") == _mirror_token(MULTI_FLOW_URL)
    assert _recorded(result, "multisystem_version_source") == "mirror"
