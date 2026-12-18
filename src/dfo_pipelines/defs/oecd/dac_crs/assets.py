import dagster as dg
from oda_reader import bulk_download_crs
from oda_reader.download.download_tools import CRS_FLOW_URL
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
    fetch_bulk_file,
    fetch_label_release_date,
    resolve_bulk_file,
)
from dfo_pipelines.orchestration.dc_export import build_dc_export_asset
from dfo_pipelines.orchestration.dc_ingestion import build_dc_ingestion_asset
from dfo_pipelines.orchestration.landing import Observation, build_landing_asset
from dfo_pipelines.orchestration.raw_tables import RawTableSpec, build_raw_table_assets


@dg.observable_source_asset(
    group_name="oecd_dac_crs",
    automation_condition=dg.AutomationCondition.on_cron("@daily"),
)
def oecd_dac_crs_source() -> dg.ObserveResult:
    """Observed OECD DAC CRS data version.

    The source is observed daily via calls to the OECD API. The release date is part
    of the data version because the OECD can correct a label after it replaces the
    file, and the landing reads its release date from the label.
    """
    url, version = resolve_bulk_file(flow_url=CRS_FLOW_URL, label=CRS_BULK_LABEL)
    release_date = fetch_label_release_date("crs")

    data_version = dg.DataVersion(";".join([url, version, release_date.isoformat()]))

    return dg.ObserveResult(
        metadata={
            "dagster/uri": dg.MetadataValue.text(url),
            "version": dg.MetadataValue.text(version),
            "release_date": dg.MetadataValue.text(release_date.isoformat()),
        },
        data_version=data_version,
    )


def fetch_dac_crs(directory: UPath, observation: Observation) -> FetchedRelease:
    """Write the CRS bulk file the observation saw to `directory`"""
    return fetch_bulk_file(
        directory / "dac_crs.parquet",
        dataset="crs",
        flow_url=CRS_FLOW_URL,
        label=CRS_BULK_LABEL,
        observed_url=observation.metadata["dagster/uri"],
        observed_version=observation.metadata["version"],
        download=bulk_download_crs,
        downloaded_name="CRS.parquet",
        release_date=lambda _: fetch_label_release_date("crs"),
    )


oecd_dac_crs_landing = build_landing_asset(
    name="oecd_dac_crs",
    group="oecd_dac_crs",
    source=oecd_dac_crs_source,
    dataset="dac_crs",
    title="OECD DAC CRS",
    files=["dac_crs.parquet"],
    fetch=fetch_dac_crs,
)


oecd_dac_crs_raw_tables = build_raw_table_assets(
    group="oecd_dac_crs",
    title="OECD DAC CRS",
    tables=[
        RawTableSpec(
            asset="oecd_dac_crs_raw_table",
            file_stem="dac_crs",
            table="raw_dac_crs",
        )
    ],
)


CRS_EXPORT_SPEC = ExportSpec(
    import_name="oecd_dac_crs",
    provenance_dcid="OECDCreditorReportingSystem",
    provenance_model="oecd_dac_crs.dc_dac_crs_provenance",
    conversion_recipe=ConversionRecipe.DAC,
    statvar_model="oecd_dac_crs.dc_dac_crs_statvars",
    observation_inputs=(
        ObservationInput(
            model="oecd_dac_crs.dc_dac_crs_observations",
            property_to_column={
                "variable": "variable",
                "date": "date",
                "value": "value",
                "unit": "unit",
                "custom:financingProvider": "financing_provider",
                "custom:financingRecipient": "financing_recipient",
            },
        ),
    ),
    statvar_column_to_property={
        "name": "name",
        "netting_basis": "nettingBasis",
        "financial_flow_type": "financialFlowType",
        "financial_obligation_type": "financialObligationType",
        "type_of_flow": "crsTypeOfFlow",
        "type_of_finance": "crsTypeOfFinance",
        "cooperation_modality": "crsCooperationModality",
        "purpose_code": "crsPurpose",
    },
    docs_dir=DOCS_ROOT / "oecd" / "dac_crs",
    constant_observation_properties={"observationPeriod": "P1Y"},
    provenance_column_to_property={
        "partial_observation_date": "partialObservationDate"
    },
)


oecd_dac_crs_dc_export = build_dc_export_asset(
    spec=CRS_EXPORT_SPEC,
    group="oecd_dac_crs",
    title="OECD DAC CRS",
)


oecd_dac_crs_dc_ingestion = build_dc_ingestion_asset(
    import_name=CRS_EXPORT_SPEC.import_name,
    group="oecd_dac_crs",
    title="OECD DAC CRS",
    deps=[dfo_ontology_dc_ingestion, dfo_shared_dc_ingestion],
)
