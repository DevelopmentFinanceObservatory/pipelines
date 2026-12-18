import json
from datetime import UTC, date, datetime
from importlib.metadata import version as installed_version
from pathlib import Path
from typing import Literal, NamedTuple
from unittest.mock import MagicMock, patch

import dagster as dg
import pandas as pd
import pytest
from filelock import FileLock
from oda_data import Context, ReleaseMismatchError
from oda_reader import ScannedTable, TableLease
from oda_reader.download.download_tools import CRS_FLOW_URL, MULTI_FLOW_URL
from oda_reader.multisystem import MULTISYSTEM_BULK_LABEL
from upath import UPath

from dfo_pipelines.data_commons.export import DOCUMENTATION_FILES
from dfo_pipelines.defs.one.imputed_multilateral_sectors.assets import (
    IMPUTED_MULTILATERAL_SECTORS_EXPORT_SPEC,
    build_quality_metadata,
    fetch_imputed_multilateral_sectors,
    one_imputed_multilateral_sectors_dc_export,
    one_imputed_multilateral_sectors_raw_tables,
    one_imputed_multilateral_sectors_source,
    resolve_bulk_versions,
)
from dfo_pipelines.extraction.metadata import write_extraction_metadata
from dfo_pipelines.extraction.oecd import CRS_BULK_LABEL
from dfo_pipelines.orchestration.landing import Observation
from dfo_pipelines.resources.file_store import UPathFileStoreResource
from dfo_pipelines.resources.warehouse import DuckDBWarehouseResource
from tests.helpers import DOWNLOADED_AT, exported_directory, warehouse_with_tables

ASSETS_MODULE = "dfo_pipelines.defs.one.imputed_multilateral_sectors.assets"
OECD_MODULE = "dfo_pipelines.extraction.oecd"

DOCS_DIR = Path(__file__).parents[4] / "docs" / "one" / "imputed_multilateral_sectors"

CRS_TEST_URL = "https://webfs-dcd.oecd.org/data/dac_crs/CRS.parquet"
MULTI_TEST_URL = "https://webfs-dcd.oecd.org/data/multisystem/MULTISYSTEM.parquet"

CRS_VERSION = "0x8DF2533665E7CB7"
MULTI_VERSION = "0x8DF1A5C0B2D4E66"
OTHER_VERSION = "0x8DEDC2882EAC20B"


def _observation(*, oda_data_version: str | None = None) -> Observation:
    """The source's observation of the releases, with the installed oda-data by default"""
    return Observation(
        data_version="v1",
        metadata={
            "crs_url": CRS_TEST_URL,
            "crs_version": CRS_VERSION,
            "multisystem_url": MULTI_TEST_URL,
            "multisystem_version": MULTI_VERSION,
            "crs_release_date": "2026-08-01",
            "multisystem_release_date": "2026-07-15",
            "oda_data_version": oda_data_version or installed_version("oda-data"),
        },
    )


# IFC (provider 903, channel 44004) reports only other official flows (category 21)
# to the CRS. Its spending over 2020-2022 splits 3 to 1, and one of France's two core
# contributions goes to a channel that spends nothing.
CRS_ROWS = [
    {
        "donor_code": 903,
        "agency_code": 1,
        "donor_name": "International Finance Corporation",
        "agency_name": "International Finance Corporation",
        "category": 21,
        "year": year,
        "recipient_code": recipient,
        "purpose_code": 24010,
        "usd_disbursement": disbursement,
    }
    for year, recipient, disbursement in [(2020, 248, 3.0), (2022, 645, 1.0)]
]
MULTISYSTEM_ROWS = [
    {
        "donor_code": 4,
        "year": 2022,
        "channel_code": channel,
        "flow_type": "Disbursements",
        "amount_type": "Current prices",
        "aid_to_or_thru": "Core contributions to",
        "amount": amount,
    }
    for channel, amount in [(44004, 12.0), (99999, 4.0)]
]


# The columns oda_data reads from each bulk file.
SOURCE_COLUMNS = {
    "crs": (
        "donor_code recipient_code year flow_code bi_multi category finance_t aid_t "
        "purpose_code channel_code keywords usd_commitment usd_disbursement "
        "usd_received usd_grant_equiv gender environment dig trade rmnch drr "
        "nutrition disability biodiversity climate_mitigation climate_adaptation "
        "desertification"
    ).split(),
    "multisystem": (
        "donor_code recipient_code year flow_code aid_t purpose_code channel_code "
        "flow_type amount_type aid_to_or_thru amount"
    ).split(),
}


class _Releases(NamedTuple):
    """What oda_reader reports and delivers, for a test to change"""

    labels: dict[str, str | None]
    available: dict[str, str]
    delivered: dict[str, str]
    lease: MagicMock


def _write_table(path: Path, *, table: Literal["crs", "multisystem"]) -> None:
    """A bulk file with every column oda_data reads, null where no row sets it"""
    rows = {"crs": CRS_ROWS, "multisystem": MULTISYSTEM_ROWS}[table]
    columns = dict.fromkeys([*SOURCE_COLUMNS[table], *rows[0]])
    pd.DataFrame(rows).reindex(columns=list(columns)).to_parquet(path)


@pytest.fixture(autouse=True)
def releases(tmp_path_factory: pytest.TempPathFactory):
    """Both releases labelled with a date, and available and delivered as observed"""
    directory = tmp_path_factory.mktemp("oda_reader")
    available = {"crs": CRS_VERSION, "multisystem": MULTI_VERSION}
    delivered = dict(available)

    def deliver(dataset: Literal["crs", "multisystem"], **_: object) -> TableLease:
        path = directory / f"{dataset}.parquet"
        _write_table(path, table=dataset)
        table = ScannedTable(
            path=path,
            release=delivered[dataset],
            label_release=None,
            downloaded=datetime(2026, 12, 18, tzinfo=UTC),
            columns=tuple(pd.read_parquet(path).columns),
        )
        return TableLease(table, FileLock(directory / f"{dataset}.lock"))

    labels: dict[str, str | None] = {"crs": "v20260801", "multisystem": "v20260715"}
    with (
        patch(
            f"{OECD_MODULE}.label_release",
            autospec=True,
            side_effect=lambda dataset, *, refresh: labels[dataset],
        ),
        patch(
            f"{OECD_MODULE}.release",
            autospec=True,
            side_effect=lambda dataset, **_: available[dataset],
        ),
        patch("oda_reader.lease", autospec=True, side_effect=deliver) as lease,
    ):
        yield _Releases(
            labels=labels, available=available, delivered=delivered, lease=lease
        )


def _bulk_lookup(*, flow_url: str, label: str, bypass_annotation_cache: bool) -> tuple:
    """Stand in for get_bulk_file_url_with_version, keyed on flow_url"""
    assert bypass_annotation_cache is True
    if flow_url == CRS_FLOW_URL:
        assert label == CRS_BULK_LABEL
        return CRS_TEST_URL, CRS_VERSION
    if flow_url == MULTI_FLOW_URL:
        assert label == MULTISYSTEM_BULK_LABEL
        return MULTI_TEST_URL, MULTI_VERSION
    raise AssertionError(f"unexpected flow_url {flow_url}")


def test_resolve_bulk_versions_reads_both_releases() -> None:
    """Test both the CRS and Members' Total Use bulk files are resolved"""
    with patch(
        f"{OECD_MODULE}.get_bulk_file_url_with_version",
        autospec=True,
        side_effect=_bulk_lookup,
    ) as lookup:
        crs, multi = resolve_bulk_versions()

    assert crs == (CRS_TEST_URL, CRS_VERSION)
    assert multi == (MULTI_TEST_URL, MULTI_VERSION)
    assert lookup.call_count == 2


def test_resolve_bulk_versions_raises_when_multisystem_version_unavailable() -> None:
    """Test a missing Members' Total Use version fails loudly too

    Both upstreams are fingerprinted, so either one resolving to no version
    must stop the observation rather than silently pinning only the CRS side.
    """

    def lookup(*, flow_url: str, label: str, bypass_annotation_cache: bool) -> tuple:
        if flow_url == CRS_FLOW_URL:
            return CRS_TEST_URL, CRS_VERSION
        return MULTI_TEST_URL, None

    with (
        patch(
            f"{OECD_MODULE}.get_bulk_file_url_with_version",
            autospec=True,
            side_effect=lookup,
        ),
        pytest.raises(ValueError, match="Bulk file version check"),
    ):
        resolve_bulk_versions()


def _row(
    *,
    year: int,
    provider: str,
    channel: str,
    recipient: str | None,
    sector: str | None,
    value: float,
    currency: str = "USD",
    prices: str = "current",
    allocation_status: str,
    share_channel: int | None,
    share_years: str | None,
) -> dict:
    return {
        "year": year,
        "provider": provider,
        "channel": channel,
        "recipient": recipient,
        "sector": sector,
        "value": value,
        "currency": currency,
        "prices": prices,
        "allocation_status": allocation_status,
        "share_channel": share_channel,
        "share_years": share_years,
    }


# A frame stratified by allocation_status, with an unallocated row per year
# (null recipient/purpose) and one negative value, used to hand-check
# build_quality_metadata's output.
QUALITY_ROWS = [
    _row(
        year=2021,
        provider="1",
        channel="100",
        recipient="200",
        sector="300",
        value=10.0,
        allocation_status="imputed",
        share_channel=100,
        share_years="2019-2021",
    ),
    _row(
        year=2021,
        provider="1",
        channel="100",
        recipient="201",
        sector="301",
        value=5.0,
        allocation_status="imputed",
        share_channel=100,
        share_years="2019-2021",
    ),
    _row(
        year=2021,
        provider="2",
        channel="110",
        recipient=None,
        sector=None,
        value=3.0,
        allocation_status="unallocated",
        share_channel=None,
        share_years=None,
    ),
    _row(
        year=2022,
        provider="1",
        channel="100",
        recipient="200",
        sector="300",
        value=-2.0,
        allocation_status="imputed",
        share_channel=100,
        share_years="2020-2022",
    ),
    _row(
        year=2022,
        provider="3",
        channel="120",
        recipient=None,
        sector=None,
        value=7.0,
        allocation_status="unallocated",
        share_channel=None,
        share_years=None,
    ),
    _row(
        year=2022,
        provider="4",
        channel="130",
        recipient="210",
        sector="310",
        value=4.0,
        allocation_status="stale_share",
        share_channel=130,
        share_years="2018-2020",
    ),
    _row(
        year=2022,
        provider="5",
        channel="140",
        recipient="220",
        sector="320",
        value=4.0,
        allocation_status="proxy",
        share_channel=140,
        share_years="2019-2021",
    ),
    _row(
        year=2022,
        provider="5",
        channel="140",
        recipient="221",
        sector="321",
        value=4.0,
        allocation_status="proxy",
        share_channel=140,
        share_years="2019-2021",
    ),
    _row(
        year=2022,
        provider="5",
        channel="140",
        recipient="222",
        sector="322",
        value=4.0,
        allocation_status="proxy",
        share_channel=140,
        share_years="2019-2021",
    ),
]


def test_build_quality_metadata_reports_hand_computed_values() -> None:
    """Test the metadata matches values worked out by hand from QUALITY_ROWS

    Grand total value is 39 (13 imputed + 10 unallocated + 4 stale_share + 12
    proxy). 2021's total is 18 with 3 unallocated (1/6); 2022's total is 21
    with 7 unallocated (1/3). One row (donor 1, channel 100, 2022) is
    negative at -2.0. Of the four (share_channel, share_years) windows,
    three concentrate all their money in one purpose code (a single row each
    for channel 100/2020-2022 and channel 130/2018-2020, and a 2:1 split for
    channel 100/2019-2021); the fourth (channel 140/2019-2021) splits evenly
    across three purposes at 1/3 each, under the 0.5 flag threshold.
    """
    metadata = build_quality_metadata(pd.DataFrame(QUALITY_ROWS))

    assert metadata["value_share_status_imputed"] == dg.MetadataValue.float(13 / 39)
    assert metadata["value_share_status_unallocated"] == dg.MetadataValue.float(10 / 39)
    assert metadata["value_share_status_stale_share"] == dg.MetadataValue.float(4 / 39)
    assert metadata["value_share_status_proxy"] == dg.MetadataValue.float(12 / 39)

    table = metadata["unallocated_value_share_by_year"]
    assert isinstance(table, dg.TableMetadataValue)
    by_year = {
        row.data["year"]: row.data["unallocated_value_share"] for row in table.records
    }
    assert by_year[2021] == pytest.approx(3 / 18)
    assert by_year[2022] == pytest.approx(7 / 21)

    assert metadata["negative_row_count"] == dg.MetadataValue.int(1)
    assert metadata["negative_value_sum"] == dg.MetadataValue.float(-2.0)
    assert metadata[
        "single_purpose_concentration_flagged_count"
    ] == dg.MetadataValue.int(3)


def _patched_bulk_versions(versions: tuple[tuple[str, str], tuple[str, str]]):
    """Stand in for resolve_bulk_versions, returning the given (crs, multi) pair"""
    return patch(
        f"{ASSETS_MODULE}.resolve_bulk_versions",
        autospec=True,
        return_value=versions,
    )


def test_source_observe_fn_returns_metadata_and_data_version() -> None:
    """Test the source's observe fn records both releases and joins their data version"""
    observe = one_imputed_multilateral_sectors_source.observe_fn
    assert observe is not None

    with (
        _patched_bulk_versions(
            ((CRS_TEST_URL, CRS_VERSION), (MULTI_TEST_URL, MULTI_VERSION))
        ),
        patch(f"{ASSETS_MODULE}.installed_version", return_value="3.0.1"),
    ):
        result = observe()

    assert isinstance(result, dg.ObserveResult)
    assert result.data_version == dg.DataVersion(
        ";".join(
            [
                CRS_TEST_URL,
                CRS_VERSION,
                "2026-08-01",
                MULTI_TEST_URL,
                MULTI_VERSION,
                "2026-07-15",
                "3.0.1",
            ]
        )
    )
    metadata = result.metadata
    assert metadata is not None
    assert metadata["crs_url"] == dg.MetadataValue.text(CRS_TEST_URL)
    assert metadata["crs_version"] == dg.MetadataValue.text(CRS_VERSION)
    assert metadata["multisystem_url"] == dg.MetadataValue.text(MULTI_TEST_URL)
    assert metadata["multisystem_version"] == dg.MetadataValue.text(MULTI_VERSION)
    assert metadata["oda_data_version"] == dg.MetadataValue.text("3.0.1")


def test_source_data_version_moves_when_the_crs_token_alone_changes() -> None:
    """Test a CRS republish alone is enough to move the observed data version

    Both upstreams are fingerprinted because either can move on its own; a
    data version that only tracked one input would leave the pipeline stale
    after a CRS-only republish.
    """
    observe = one_imputed_multilateral_sectors_source.observe_fn
    assert observe is not None

    with _patched_bulk_versions(
        ((CRS_TEST_URL, CRS_VERSION), (MULTI_TEST_URL, MULTI_VERSION))
    ):
        baseline = observe()
    with _patched_bulk_versions(
        ((CRS_TEST_URL, OTHER_VERSION), (MULTI_TEST_URL, MULTI_VERSION))
    ):
        changed = observe()

    assert baseline.data_version != changed.data_version


def test_source_data_version_moves_when_the_multisystem_token_alone_changes() -> None:
    """Test a Members' Total Use republish alone is enough to move the observed data version"""
    observe = one_imputed_multilateral_sectors_source.observe_fn
    assert observe is not None

    with _patched_bulk_versions(
        ((CRS_TEST_URL, CRS_VERSION), (MULTI_TEST_URL, MULTI_VERSION))
    ):
        baseline = observe()
    with _patched_bulk_versions(
        ((CRS_TEST_URL, CRS_VERSION), (MULTI_TEST_URL, OTHER_VERSION))
    ):
        changed = observe()

    assert baseline.data_version != changed.data_version


@pytest.mark.parametrize("relabelled", ["crs", "multisystem"])
def test_source_data_version_moves_when_a_release_date_alone_changes(
    releases: _Releases, relabelled: str
) -> None:
    """Test a label the OECD corrects after replacing the file reruns the landing,
    which records the release date observed"""
    observe = one_imputed_multilateral_sectors_source.observe_fn
    assert observe is not None

    with _patched_bulk_versions(
        ((CRS_TEST_URL, CRS_VERSION), (MULTI_TEST_URL, MULTI_VERSION))
    ):
        baseline = observe()
        releases.labels[relabelled] = "v20261218"
        changed = observe()

    assert baseline.data_version != changed.data_version


def test_source_data_version_moves_when_the_oda_data_version_alone_changes() -> None:
    """Test an oda-data upgrade alone is enough to move the observed data version

    oda-data computes the imputation, so a new release of it changes the
    result even when neither OECD source has republished.
    """
    observe = one_imputed_multilateral_sectors_source.observe_fn
    assert observe is not None

    with (
        _patched_bulk_versions(
            ((CRS_TEST_URL, CRS_VERSION), (MULTI_TEST_URL, MULTI_VERSION))
        ),
        patch(f"{ASSETS_MODULE}.installed_version", return_value="3.0.1"),
    ):
        baseline = observe()
    with (
        _patched_bulk_versions(
            ((CRS_TEST_URL, CRS_VERSION), (MULTI_TEST_URL, MULTI_VERSION))
        ),
        patch(f"{ASSETS_MODULE}.installed_version", return_value="3.1.0"),
    ):
        changed = observe()

    assert baseline.data_version != changed.data_version


@pytest.mark.parametrize(
    ("column", "value", "message"),
    [
        ("currency", "EUR", "unexpected currencies"),
        ("prices", "constant", "unexpected prices"),
    ],
)
def test_fetch_imputed_multilateral_sectors_refuses_rows_in_another_unit(
    tmp_path: Path, column: str, value: str, message: str
) -> None:
    """Test one row outside current USD stops the asset

    Nothing else checks this: the figures would be published in the wrong unit
    while still labelled dcid:CurrencyUSD and dcid:Nominal.
    """
    frame = pd.DataFrame([QUALITY_ROWS[0], {**QUALITY_ROWS[1], column: value}])

    with (
        patch.object(Context, "records", autospec=True, return_value=frame),
        pytest.raises(ValueError, match=message),
    ):
        fetch_imputed_multilateral_sectors(UPath(tmp_path), _observation())

    assert list(tmp_path.iterdir()) == []


def test_fetch_imputed_multilateral_sectors_writes_the_rows_oda_data_computes(
    landing_directory: UPath, releases: _Releases
) -> None:
    """Test oda_data's own computation on small bulk files is landed and described,
    under the release dates observed

    IFC reports only other official flows, so a share basis of ODA alone would leave
    its contribution unallocated.
    """
    releases.labels.update(crs="v20261218", multisystem="v20261218")

    fetched = fetch_imputed_multilateral_sectors(landing_directory, _observation())

    with (landing_directory / "imputed_multilateral_sectors.parquet").open(
        "rb"
    ) as handle:
        written = pd.read_parquet(handle)
    columns = [
        "year",
        "provider",
        "channel",
        "recipient",
        "sector",
        "allocation_status",
        "share_channel",
        "value",
    ]
    rows = written[columns].astype(object).where(written[columns].notna(), None)
    assert sorted(rows.itertuples(index=False, name=None), key=lambda r: r[-1]) == [
        (2022, "4", "44004", "645", "24010", "imputed", 44004, 3.0),
        (2022, "4", "99999", None, None, "unallocated", None, 4.0),
        (2022, "4", "44004", "248", "24010", "imputed", 44004, 9.0),
    ]

    assert fetched.release_dates == {
        "crs": date(2026, 8, 1),
        "multisystem": date(2026, 7, 15),
    }
    metadata = fetched.metadata
    assert metadata["crs_version"] == CRS_VERSION
    assert metadata["multisystem_version"] == MULTI_VERSION
    assert metadata["package_version"] == installed_version("oda-data")
    assert metadata["value_share_status_imputed"] == dg.MetadataValue.float(0.75)


def test_raw_table_renames_the_code_columns_of_oda_data(tmp_path: Path) -> None:
    """Test the raw table names oda_data's code columns as staging reads them"""
    landing = tmp_path / "landing"
    landing.mkdir()
    row = {
        "provider": "4",
        "recipient": "645",
        "channel": "44004",
        "sector": "24010",
        "share_channel": 44004,
        "year": 2022,
        "value": 3.0,
    }
    pd.DataFrame([row]).to_parquet(landing / "imputed_multilateral_sectors.parquet")
    write_extraction_metadata(
        UPath(landing),
        downloaded_at=DOWNLOADED_AT,
        run_id="example-run",
        release_dates={"crs": date(2026, 8, 1), "multisystem": date(2026, 7, 15)},
    )
    warehouse = DuckDBWarehouseResource(database=str(tmp_path / "database.duckdb"))

    @dg.asset(key="one_imputed_multilateral_sectors_landing")
    def landed() -> str:
        return str(landing)

    dg.materialize(
        [landed, one_imputed_multilateral_sectors_raw_tables],
        resources={"warehouse": warehouse},
    )

    assert warehouse.get_rows(
        "one_imputed_multilateral_sectors.raw_imputed_multilateral_sectors"
    ) == [
        {
            "donor_code": "4",
            "recipient_code": "645",
            "channel_code": "44004",
            "purpose_code": "24010",
            "share_channel_code": 44004,
            "year": 2022,
            "value": 3.0,
        }
    ]


@pytest.mark.parametrize("dataset", ["crs", "multisystem"])
def test_fetch_imputed_multilateral_sectors_writes_nothing_when_a_file_delivered_is_not_the_release_observed(
    tmp_path: Path, releases: _Releases, dataset: str
) -> None:
    """Test a file of another release refuses, though the OECD still reports the
    release observed, as when oda_reader's mirror delivers an older copy"""
    releases.delivered[dataset] = OTHER_VERSION

    with pytest.raises(ReleaseMismatchError, match=OTHER_VERSION):
        fetch_imputed_multilateral_sectors(UPath(tmp_path), _observation())

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("undated", ["crs", "multisystem"])
def test_fetch_imputed_multilateral_sectors_does_not_compute_when_the_observation_has_no_release_date(
    tmp_path: Path, releases: _Releases, undated: str
) -> None:
    """Test a release the observation did not date refuses before computing"""
    observation = _observation()
    metadata = dict(observation.metadata)
    del metadata[f"{undated}_release_date"]

    with pytest.raises(ValueError, match=f"records no {undated}_release_date"):
        fetch_imputed_multilateral_sectors(
            UPath(tmp_path), Observation(data_version="v1", metadata=metadata)
        )

    releases.lease.assert_not_called()


@pytest.mark.parametrize("republished", ["crs", "multisystem"])
def test_fetch_imputed_multilateral_sectors_does_not_compute_when_another_release_is_available(
    tmp_path: Path, releases: _Releases, republished: str
) -> None:
    """Test a bulk file republished since the observation refuses before computing"""
    releases.available[republished] = OTHER_VERSION

    with pytest.raises(ValueError, match=f"{republished!r} release available"):
        fetch_imputed_multilateral_sectors(UPath(tmp_path), _observation())

    releases.lease.assert_not_called()


def test_fetch_imputed_multilateral_sectors_does_not_compute_when_oda_data_differs_from_the_observed(
    tmp_path: Path, releases: _Releases
) -> None:
    """Test an oda-data other than the one observed refuses before computing"""
    with pytest.raises(
        ValueError, match="observe one_imputed_multilateral_sectors_source again"
    ):
        fetch_imputed_multilateral_sectors(
            UPath(tmp_path), _observation(oda_data_version="0.0.1")
        )

    releases.lease.assert_not_called()


IMPUTED_STATVAR_DCID = (
    "dcid:AttributedAmount_FinancialFlow_Gross_Disbursement_CRSTypeOfFlow10_"
    "DAC2aAidType106_CRSPurposeCode14010_Nominal"
)

IMPUTED_PROVENANCE_SQL = """
create or replace table
    one_imputed_multilateral_sectors.dc_imputed_multilateral_sectors_provenance
as
select
    'ONE Imputed Multilateral Sectors' as name,
    'source/ONEData' as source,
    'https://example.org/imputed' as url,
    'https://example.org/imputed/crs,https://example.org/imputed/multi'
        as source_data_url,
    'https://example.org/terms' as license,
    'dcid:TestLicenseType' as license_type,
    'P6M' as source_release_frequency,
    '2026-09-22' as imported_source_release_date,
    '2026-12' as next_source_release_date,
    '2026-12' as next_data_refresh_date,
    '2021' as earliest_observation_date,
    '2022' as latest_observation_date,
    null::varchar as partial_observation_date,
    'Test description' as description,
    'Test attribution' as license_attribution
"""

IMPUTED_STATVARS_SQL = f"""
create or replace table
    one_imputed_multilateral_sectors.dc_imputed_multilateral_sectors_statvars
as
select * from (values
    (
        '{IMPUTED_STATVAR_DCID}',
        'Test statvar',
        'dcid:FinancialFlow',
        'dcid:attributedAmount',
        'dcid:measuredValue',
        'nettingBasis,financialFlowType,crsTypeOfFlow,dac2aAidType,crsPurpose',
        'dcid:Gross',
        'dcid:Disbursement',
        'dcid:CRSTypeOfFlow10',
        'dcid:DAC2aAidType106',
        'dcid:CRSPurposeCode14010',
        'dcid:Nominal',
        'financingProvider,financingRecipient'
    )
) as statvars (
    dcid,
    name,
    population_type,
    measured_property,
    stat_type,
    constraint_properties,
    netting_basis,
    financial_flow_type,
    type_of_flow,
    aid_type,
    purpose_code,
    measurement_qualifier,
    observation_properties
)
"""

IMPUTED_OBSERVATIONS_SQL = f"""
create or replace table
    one_imputed_multilateral_sectors.dc_imputed_multilateral_sectors_observations
as
select
    variable,
    date::integer as date,
    financing_provider,
    financing_recipient,
    value::double as value,
    unit,
    measurement_method
from (values
    (
        '{IMPUTED_STATVAR_DCID}', 2021, 'country/FRA', 'country/KEN', 1.5,
        'USDollar', 'dcid:Modelled'
    ),
    (
        '{IMPUTED_STATVAR_DCID}', 2022, 'country/FRA', 'country/KEN', 2.5,
        'USDollar', 'dcid:Modelled'
    )
) as observations (
    variable, date, financing_provider, financing_recipient, value, unit,
    measurement_method
)
"""


# The DC schema models the export reads, holding a small fixture bundle
DC_MODELS_SQL = (
    "create schema if not exists one_imputed_multilateral_sectors",
    IMPUTED_PROVENANCE_SQL,
    IMPUTED_STATVARS_SQL,
    IMPUTED_OBSERVATIONS_SQL,
)


def _run_export(tmp_path: Path) -> Path:
    """Materialize the export asset, returning the bundle directory"""
    file_store = UPathFileStoreResource(base_path=str(tmp_path / "processed"))

    result = one_imputed_multilateral_sectors_dc_export(
        context=dg.build_asset_context(),
        warehouse=warehouse_with_tables(tmp_path, *DC_MODELS_SQL),
        export_file_store=file_store,
    )
    return exported_directory(result)


def test_dc_export_writes_the_pipeline_documentation_onto_the_provenance_node(
    tmp_path: Path,
) -> None:
    """Test the Provenance node carries this pipeline's transformations and changelog"""
    out_dir = _run_export(tmp_path)

    provenance = (out_dir / "provenance.mcf").read_text()
    for property_name, file_name in DOCUMENTATION_FILES.items():
        first_line = (DOCS_DIR / file_name).read_text().splitlines()[0]
        assert f'{property_name}: "{first_line}' in provenance


def test_dc_export_writes_the_provenance_source_description_and_refresh_date(
    tmp_path: Path,
) -> None:
    """Test the Provenance node names the ONE Data source and carries the description, next refresh date and both source data URLs"""
    out_dir = _run_export(tmp_path)

    provenance = (out_dir / "provenance.mcf").read_text()
    assert "source: dcid:source/ONEData\n" in provenance
    assert 'description: "Test description"\n' in provenance
    assert 'nextDataRefreshDate: "2026-12"\n' in provenance
    assert (
        'sourceDataUrl: "https://example.org/imputed/crs,'
        'https://example.org/imputed/multi"\n'
    ) in provenance


def test_dc_export_writes_the_conversion_recipe_onto_the_provenance_node(
    tmp_path: Path,
) -> None:
    """Test the Provenance node carries the spec's conversion recipe as a conversionRecipe arc"""
    out_dir = _run_export(tmp_path)

    provenance = (out_dir / "provenance.mcf").read_text()
    assert "conversionRecipe: dcid:ConversionRecipeDAC\n" in provenance


def test_dc_export_writes_the_import_config(tmp_path: Path) -> None:
    """Test the bundle's config registers its files, columns and observation period"""
    out_dir = _run_export(tmp_path)

    assert json.loads((out_dir / "config.json").read_text()) == {
        "importName": "one_imputed_multilateral_sectors",
        "inputFiles": [
            {
                "pattern": "*.mcf",
                "provenance": "dcid:provenance/ONEImputedMultilateralSectors",
            },
            {
                "pattern": "observations_*.csv",
                "provenance": "dcid:provenance/ONEImputedMultilateralSectors",
                "columnMappings": {
                    "dcid:variableMeasured": "variable",
                    "dcid:observationDate": "date",
                    "dcid:value": "value",
                    "dcid:unit": "unit",
                    "dcid:measurementMethod": "measurement_method",
                    "custom:financingProvider": "financing_provider",
                    "custom:financingRecipient": "financing_recipient",
                },
                "observationProperties": {"observationPeriod": "P1Y"},
                "format": "variablePerRow",
            },
        ],
    }


def test_dc_export_maps_the_statvar_dimensions_to_ontology_properties(
    tmp_path: Path,
) -> None:
    """Test the export asset names each StatVar dimension as its ontology property

    This is the piece of one_imputed_multilateral_sectors_dc_export that is
    specific to this pipeline: which model columns become which properties.
    export_bundle's own plumbing is covered by oecd/dac_crs's export tests.
    """
    out_dir = _run_export(tmp_path)

    nodes = {
        node.splitlines()[0].removeprefix("Node: "): node.strip()
        for node in (out_dir / "custom_nodes.mcf").read_text().split("\n\n")
        if node.startswith("Node: ")
    }

    node = nodes[IMPUTED_STATVAR_DCID]
    assert "nettingBasis: dcid:Gross" in node
    assert "financialFlowType: dcid:Disbursement" in node
    assert "crsTypeOfFlow: dcid:CRSTypeOfFlow10" in node
    assert "dac2aAidType: dcid:DAC2aAidType106" in node
    assert "crsPurpose: dcid:CRSPurposeCode14010" in node
    assert 'name: "Test statvar"' in node


def test_dc_export_writes_the_source_column_value_under_each_observation_property(
    tmp_path: Path,
) -> None:
    """Test the written observation CSV carries the right source column's value per property

    The observation input's property_to_column is the only place financingProvider,
    financingRecipient, and measurementMethod are wired to
    dc_imputed_multilateral_sectors_observations' own columns; export_bundle
    writes those columns straight to CSV under their own names, so a provider/
    recipient swap or a dropped measurementMethod entry in the mapping would
    not fail the export -- reading the CSV itself, rather than the mapping the
    export was configured with, is what would catch it.
    """
    out_dir = _run_export(tmp_path)

    [observations] = IMPUTED_MULTILATERAL_SECTORS_EXPORT_SPEC.observation_inputs
    mapping = observations.property_to_column
    written = pd.concat(
        pd.read_csv(csv_file) for csv_file in sorted(out_dir.glob("observations_*.csv"))
    )

    assert (written[mapping["custom:financingProvider"]] == "country/FRA").all()
    assert (written[mapping["custom:financingRecipient"]] == "country/KEN").all()

    assert "measurementMethod" in mapping
    assert (written[mapping["measurementMethod"]] == "dcid:Modelled").all()
