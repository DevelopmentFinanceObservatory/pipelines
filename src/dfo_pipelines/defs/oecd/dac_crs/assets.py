import dagster as dg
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
    bulk_file_metadata,
    fetch_bulk_file,
    observed_release_date,
)
from dfo_pipelines.orchestration.dc_export import build_dc_export_asset
from dfo_pipelines.orchestration.dc_ingestion import build_dc_ingestion_asset
from dfo_pipelines.orchestration.landing import Observation, build_landing_asset
from dfo_pipelines.orchestration.oecd_observation import observe_oecd_bulk_file
from dfo_pipelines.orchestration.raw_tables import RawTableSpec, build_raw_table_assets


@dg.observable_source_asset(
    group_name="oecd_dac_crs",
    automation_condition=dg.AutomationCondition.on_cron("@daily"),
)
def oecd_dac_crs_source(context: dg.AssetExecutionContext) -> dg.ObserveResult:
    """Observed OECD DAC CRS data version.

    The source is observed daily via calls to the OECD API. When the OECD gives no
    version, it and the release date come from oda_reader's mirror, which never
    replaces a newer release. The release date is part of the data version because the
    OECD can correct a label after it replaces the file, and the landing records the
    release date observed.
    """
    observed = observe_oecd_bulk_file(
        context, "crs", flow_url=CRS_FLOW_URL, label=CRS_BULK_LABEL
    )
    assert observed.release_date is not None  # observe_bulk_file dates a CRS file

    data_version = dg.DataVersion(
        ";".join([observed.url, observed.version, observed.release_date.isoformat()])
    )

    return dg.ObserveResult(
        metadata={
            "dagster/uri": dg.MetadataValue.text(observed.url),
            **bulk_file_metadata(observed),
        },
        data_version=data_version,
    )


def fetch_dac_crs(directory: UPath, observation: Observation) -> FetchedRelease:
    """Write the CRS bulk file the observation saw to `directory`"""
    return fetch_bulk_file(
        directory / "dac_crs.parquet",
        dataset="crs",
        observed_version=observation.metadata["version"],
        release_date=observed_release_date(observation.metadata, key="release_date"),
    )


oecd_dac_crs_landing = build_landing_asset(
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
