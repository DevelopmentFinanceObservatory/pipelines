from importlib.metadata import version as installed_version

import dagster as dg
import oda_data as oda
import pandas as pd
from oda_reader.download.download_tools import CRS_FLOW_URL, MULTI_FLOW_URL
from oda_reader.multisystem import MULTISYSTEM_BULK_LABEL
from upath import UPath

from dfo_pipelines.data_commons.export import (
    DOCS_ROOT,
    ConversionRecipe,
    ExportSpec,
    ObservationInput,
)
from dfo_pipelines.defs.dfo.ontology.assets import dfo_ontology_dc_ingestion
from dfo_pipelines.defs.dfo.shared.assets import dfo_shared_dc_ingestion
from dfo_pipelines.extraction.metadata import FetchedRelease
from dfo_pipelines.extraction.oecd import (
    CRS_BULK_LABEL,
    fetch_label_release_date,
    observed_release_date,
    resolve_bulk_file,
    verify_release_available,
)
from dfo_pipelines.orchestration.dc_export import build_dc_export_asset
from dfo_pipelines.orchestration.dc_ingestion import build_dc_ingestion_asset
from dfo_pipelines.orchestration.landing import Observation, build_landing_asset
from dfo_pipelines.orchestration.raw_tables import RawTableSpec, build_raw_table_assets

INDICATOR = "one.crs.imputed_multilateral_oda"
BASIS = "gross_disbursement"
CURRENCY = "USD"

# The landing file's name for each column oda_data names otherwise.
_LANDING_COLUMNS = {
    "provider": "donor_code",
    "recipient": "recipient_code",
    "channel": "channel_code",
    "sector": "purpose_code",
    "share_channel": "share_channel_code",
}

# A window's money concentrated at or above this share in a single purpose
# code is counted by _flagged_concentration_count.
_CONCENTRATION_THRESHOLD = 0.5


def resolve_bulk_versions() -> tuple[tuple[str, str], tuple[str, str]]:
    """Resolve (url, version) for the CRS and Members' Total Use bulk files.

    `oda_data` reads both files through `oda_reader`, whose version tokens are the
    release tokens `oda_data.Context` pins.

    Returns:
        tuple: ((crs_url, crs_version), (multisystem_url, multisystem_version)).

    Raises:
        ValueError: If either lookup returns no version.
    """
    crs_url, crs_version = resolve_bulk_file(
        flow_url=CRS_FLOW_URL, label=CRS_BULK_LABEL
    )

    multi_url, multi_version = resolve_bulk_file(
        flow_url=MULTI_FLOW_URL, label=MULTISYSTEM_BULK_LABEL
    )
    return (crs_url, crs_version), (multi_url, multi_version)


def _allocation_status_shares(result: pd.DataFrame) -> dict[str, dg.MetadataValue]:
    """One float metadata value per `allocation_status`'s share of total value."""
    totals = result.groupby("allocation_status", observed=True)["value"].sum()
    grand_total = totals.sum()
    shares = totals / grand_total if grand_total else totals * 0.0
    return {
        f"value_share_status_{status}": dg.MetadataValue.float(float(share))
        for status, share in shares.items()
    }


def _unallocated_value_share_by_year(result: pd.DataFrame) -> dg.MetadataValue:
    """Unallocated value's share of that year's total value, one row per year."""
    year_totals = result.groupby("year")["value"].sum()
    unallocated_totals = (
        result.loc[result["allocation_status"] == "unallocated"]
        .groupby("year")["value"]
        .sum()
    )
    share_by_year = (unallocated_totals / year_totals).reindex(
        year_totals.index, fill_value=0.0
    )
    return dg.MetadataValue.table(
        records=[
            dg.TableRecord(
                data={"year": int(year), "unallocated_value_share": float(share)}
            )
            for year, share in share_by_year.items()
        ],
        schema=dg.TableSchema(
            columns=[
                dg.TableColumn(name="year", type="int"),
                dg.TableColumn(name="unallocated_value_share", type="float"),
            ]
        ),
    )


def _flagged_concentration_count(result: pd.DataFrame) -> int:
    """Number of share windows with most of their money in one purpose code

    A window is a `share_channel` and its `share_years`, so a proxy's rows count
    towards the channel whose shares it borrows. Rows with no window, unallocated
    and fixed-purpose proxy ones, are left out.
    """
    window = ["share_channel", "share_years"]
    by_purpose = result.groupby([*window, "sector"])["value"].sum()
    by_window = by_purpose.groupby(level=window)
    top_shares = by_window.max() / by_window.sum()
    return int((top_shares >= _CONCENTRATION_THRESHOLD).sum())


def build_quality_metadata(result: pd.DataFrame) -> dict[str, dg.MetadataValue]:
    """Build materialization metadata on how the imputation allocated its money

    Nothing here blocks the run: negative rows and concentrated share windows are
    legitimate output shapes that oda_data keeps deliberately.

    Args:
        result: The rows of `one.crs.imputed_multilateral_oda`.

    Returns:
        dict: Metadata values keyed by name.
    """
    negatives = result.loc[result["value"] < 0, "value"]

    return {
        **_allocation_status_shares(result),
        "unallocated_value_share_by_year": _unallocated_value_share_by_year(result),
        "negative_row_count": dg.MetadataValue.int(len(negatives)),
        "negative_value_sum": dg.MetadataValue.float(float(negatives.sum())),
        "single_purpose_concentration_flagged_count": dg.MetadataValue.int(
            _flagged_concentration_count(result)
        ),
    }


@dg.observable_source_asset(
    group_name="one_imputed_multilateral_sectors",
    automation_condition=dg.AutomationCondition.on_cron("@daily"),
)
def one_imputed_multilateral_sectors_source() -> dg.ObserveResult:
    """Observed CRS and Members' Total Use data versions the imputation depends on.

    The imputation reads CRS multilateral spending for the
    sector shares and Members' Total Use for the core contributions, so the
    pipeline needs to rerun whenever either source publishes or `oda_data`
    itself is upgraded. The release dates are part of the data version because
    the OECD can correct a label after it replaces the file, and the landing
    records the release dates observed.
    """
    (crs_url, crs_version), (multi_url, multi_version) = resolve_bulk_versions()
    crs_release_date = fetch_label_release_date("crs").isoformat()
    multi_release_date = fetch_label_release_date("multisystem").isoformat()
    oda_data_version = installed_version("oda-data")

    data_version = dg.DataVersion(
        ";".join(
            [
                crs_url,
                crs_version,
                crs_release_date,
                multi_url,
                multi_version,
                multi_release_date,
                oda_data_version,
            ]
        )
    )

    return dg.ObserveResult(
        metadata={
            "crs_url": dg.MetadataValue.text(crs_url),
            "crs_version": dg.MetadataValue.text(crs_version),
            "crs_release_date": dg.MetadataValue.text(crs_release_date),
            "multisystem_url": dg.MetadataValue.text(multi_url),
            "multisystem_version": dg.MetadataValue.text(multi_version),
            "multisystem_release_date": dg.MetadataValue.text(multi_release_date),
            "oda_data_version": dg.MetadataValue.text(oda_data_version),
        },
        data_version=data_version,
    )


def fetch_imputed_multilateral_sectors(
    directory: UPath, observation: Observation
) -> FetchedRelease:
    """Compute the imputation from the releases the observation saw and write it

    Reads the rows of `one.crs.imputed_multilateral_oda` for every official
    provider and year `oda-data` has, gross disbursements at current USD prices,
    sector shares based on ODA and OOF CRS flows. This dataset aggregates over
    `channel`, without `financingChannel`. Every core dollar is allocated:
    `allocation_status` records whether a row's purpose shares came from the
    channel's own current-window CRS spending (`imputed`), a stale window
    (`stale_share`), a reviewed proxy channel (`proxy`), or could not be
    allocated at all (`unallocated`, with `recipient` and `sector` null). The
    landing file names the code columns as `_LANDING_COLUMNS` gives them.

    A bulk file whose available release is not the one observed, or an
    `oda-data` other than the observed one, refuses the run before the compute.
    The context pins both tables to the releases observed, so `oda_data` raises
    `ReleaseMismatchError` before it reads a file of another release, such as
    an older copy from `oda_reader`'s mirror.
    """
    oda_data_version = installed_version("oda-data")
    if oda_data_version != observation.metadata["oda_data_version"]:
        raise ValueError(
            f"oda-data {oda_data_version} is installed, but "
            f"{observation.metadata['oda_data_version']} was observed: observe "
            "one_imputed_multilateral_sectors_source again"
        )
    release_dates = {
        "crs": observed_release_date(observation.metadata, key="crs_release_date"),
        "multisystem": observed_release_date(
            observation.metadata, key="multisystem_release_date"
        ),
    }
    crs_version = observation.metadata["crs_version"]
    multisystem_version = observation.metadata["multisystem_version"]
    verify_release_available("crs", observed_version=crs_version)
    verify_release_available("multisystem", observed_version=multisystem_version)

    with oda.Context(
        releases={"crs": crs_version, "multisystem": multisystem_version}
    ) as context:
        data = context.records(INDICATOR, basis=BASIS, unit=oda.current(CURRENCY))

    currencies = set(data["currency"].unique())
    prices = set(data["prices"].unique())
    if not currencies <= {CURRENCY}:
        raise ValueError(
            f"{INDICATOR} returned unexpected currencies "
            f"{currencies}, expected {{{CURRENCY!r}}}"
        )
    if not prices <= {"current"}:
        raise ValueError(
            f"{INDICATOR} returned unexpected prices {prices}, expected {{'current'}}"
        )

    with (directory / "imputed_multilateral_sectors.parquet").open("wb") as handle:
        data.rename(columns=_LANDING_COLUMNS).to_parquet(handle, index=False)

    return FetchedRelease(
        release_dates=release_dates,
        metadata={
            "crs_version": crs_version,
            "multisystem_version": multisystem_version,
            "package_version": oda_data_version,
            **build_quality_metadata(data),
        },
    )


one_imputed_multilateral_sectors_landing = build_landing_asset(
    group="one_imputed_multilateral_sectors",
    source=one_imputed_multilateral_sectors_source,
    dataset="imputed_multilateral_sectors",
    title="imputed multilateral spending by purpose",
    files=["imputed_multilateral_sectors.parquet"],
    fetch=fetch_imputed_multilateral_sectors,
)


one_imputed_multilateral_sectors_raw_tables = build_raw_table_assets(
    group="one_imputed_multilateral_sectors",
    title="imputed multilateral spending by purpose",
    tables=[
        RawTableSpec(
            asset="one_imputed_multilateral_sectors_raw_table",
            file_stem="imputed_multilateral_sectors",
            table="raw_imputed_multilateral_sectors",
        )
    ],
    release_names=("crs", "multisystem"),
)


IMPUTED_MULTILATERAL_SECTORS_EXPORT_SPEC = ExportSpec(
    import_name="one_imputed_multilateral_sectors",
    provenance_dcid="ONEImputedMultilateralSectors",
    provenance_model=(
        "one_imputed_multilateral_sectors.dc_imputed_multilateral_sectors_provenance"
    ),
    conversion_recipe=ConversionRecipe.DAC,
    statvar_model=(
        "one_imputed_multilateral_sectors.dc_imputed_multilateral_sectors_statvars"
    ),
    observation_inputs=(
        ObservationInput(
            model=(
                "one_imputed_multilateral_sectors."
                "dc_imputed_multilateral_sectors_observations"
            ),
            property_to_column={
                "variable": "variable",
                "date": "date",
                "value": "value",
                "unit": "unit",
                # measurementMethod is one of add_input_file's recognised
                # column_mappings keys. Left out, the model's measurement_method
                # column would be written into the CSV but never registered in
                # config.json. dcp-tools rejects a key it does not recognise with
                # extra_forbidden, so a misspelt key fails the export.
                "measurementMethod": "measurement_method",
                "custom:financingProvider": "financing_provider",
                "custom:financingRecipient": "financing_recipient",
            },
        ),
    ),
    statvar_column_to_property={
        "name": "name",
        "netting_basis": "nettingBasis",
        "financial_flow_type": "financialFlowType",
        "type_of_flow": "crsTypeOfFlow",
        "aid_type": "dac2aAidType",
        "purpose_code": "crsPurpose",
    },
    docs_dir=DOCS_ROOT / "one" / "imputed_multilateral_sectors",
    constant_observation_properties={"observationPeriod": "P1Y"},
    provenance_column_to_property={
        "partial_observation_date": "partialObservationDate"
    },
)


one_imputed_multilateral_sectors_dc_export = build_dc_export_asset(
    spec=IMPUTED_MULTILATERAL_SECTORS_EXPORT_SPEC,
    group="one_imputed_multilateral_sectors",
    title="imputed multilateral sectors",
)


one_imputed_multilateral_sectors_dc_ingestion = build_dc_ingestion_asset(
    import_name=IMPUTED_MULTILATERAL_SECTORS_EXPORT_SPEC.import_name,
    group="one_imputed_multilateral_sectors",
    title="Imputed multilateral sectors",
    deps=[dfo_ontology_dc_ingestion, dfo_shared_dc_ingestion],
)
