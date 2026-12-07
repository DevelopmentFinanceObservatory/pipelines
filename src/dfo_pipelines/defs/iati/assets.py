"""IATI assets."""

import logging
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import httpx
from dcp_tools import CustomDataManager
from upath import UPath

from dfo_pipelines.data_commons.export import (
    DOCS_ROOT,
    ConversionRecipe,
    documentation_hash,
    documentation_properties,
    export_manager,
    write_statvars_csv,
)
from dfo_pipelines.data_commons.mcf import escape_markdown
from dfo_pipelines.defs.dfo.ontology.assets import dfo_ontology_dc_ingestion
from dfo_pipelines.defs.dfo.shared.assets import dfo_shared_dc_ingestion
from dfo_pipelines.extraction.iati import (
    DATASETS_INDEX_URL,
    REPORTING_ORGS_INDEX_URL,
    TABLES,
    TABLES_ZIP_URL,
    fetch_bulk_data,
    fetch_tables,
    read_etag,
)
from dfo_pipelines.extraction.metadata import FetchedRelease
from dfo_pipelines.orchestration.automation import (
    EAGER_ON_DEPS_OR_CODE_CHANGE_WHEN_CHECKS_PASS,
)
from dfo_pipelines.orchestration.dc_export import export_directory_result
from dfo_pipelines.orchestration.dc_ingestion import build_dc_ingestion_asset
from dfo_pipelines.orchestration.landing import Observation, build_landing_asset
from dfo_pipelines.orchestration.raw_tables import RawTableSpec, build_raw_table_assets
from dfo_pipelines.resources.file_store import UPathFileStoreResource
from dfo_pipelines.resources.warehouse import WarehouseResource


@dg.observable_source_asset(
    group_name="iati",
    automation_condition=dg.AutomationCondition.on_cron("@hourly"),
)
def iati_tables_source() -> dg.ObserveResult:
    """Observed IATI Tables zip, by its ETag."""
    with httpx.Client(follow_redirects=True, timeout=30) as client:
        etag = read_etag(client, TABLES_ZIP_URL)
    return dg.ObserveResult(
        metadata={
            "dagster/uri": dg.MetadataValue.text(TABLES_ZIP_URL),
            "etag": dg.MetadataValue.text(etag),
        },
        data_version=dg.DataVersion(etag),
    )


def fetch_iati_tables(directory: UPath, observation: Observation) -> FetchedRelease:
    """Write the tables of the snapshot the observation saw to `directory`"""
    with httpx.Client(follow_redirects=True, timeout=300) as client:
        data_dump_updated_at = fetch_tables(
            client, etag=observation.metadata["etag"], directory=directory
        )
    return FetchedRelease(
        release_dates={"source": data_dump_updated_at.date()},
        metadata={"etag": observation.metadata["etag"]},
    )


iati_tables_landing = build_landing_asset(
    name="iati_tables",
    group="iati",
    source=iati_tables_source,
    dataset="tables",
    title="IATI Tables",
    files=[f"{table}.parquet" for table in TABLES],
    fetch=fetch_iati_tables,
    retry_policy=dg.RetryPolicy(
        max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL
    ),
)


iati_tables_raw_tables = build_raw_table_assets(
    landing=iati_tables_landing,
    dataset="tables",
    group="iati",
    title="IATI Tables",
    tables=[
        RawTableSpec(
            asset=f"iati_tables_raw_{table}",
            file_stem=table,
            table=f"raw_tables_{table}",
        )
        for table in TABLES
    ],
)


@dg.observable_source_asset(
    group_name="iati",
    automation_condition=dg.AutomationCondition.on_cron("@hourly"),
)
def iati_bulk_data_source() -> dg.ObserveResult:
    """Observed IATI Bulk Data Service indexes, by their ETags."""
    with httpx.Client(follow_redirects=True, timeout=30) as client:
        datasets_etag = read_etag(client, DATASETS_INDEX_URL)
        reporting_orgs_etag = read_etag(client, REPORTING_ORGS_INDEX_URL)
    return dg.ObserveResult(
        metadata={
            "datasets_etag": dg.MetadataValue.text(datasets_etag),
            "reporting_orgs_etag": dg.MetadataValue.text(reporting_orgs_etag),
        },
        data_version=dg.DataVersion(f"{datasets_etag};{reporting_orgs_etag}"),
    )


def fetch_iati_bulk_data(directory: UPath, observation: Observation) -> FetchedRelease:
    """Write the indexes the observation saw to `directory`"""
    with httpx.Client(follow_redirects=True, timeout=300) as client:
        index_created = fetch_bulk_data(
            client,
            datasets_etag=observation.metadata["datasets_etag"],
            reporting_orgs_etag=observation.metadata["reporting_orgs_etag"],
            directory=directory,
        )
    return FetchedRelease(
        release_dates={"source": index_created.date()},
        metadata={
            "datasets_etag": observation.metadata["datasets_etag"],
            "reporting_orgs_etag": observation.metadata["reporting_orgs_etag"],
        },
    )


iati_bulk_data_landing = build_landing_asset(
    name="iati_bulk_data",
    group="iati",
    source=iati_bulk_data_source,
    dataset="bulk_data",
    title="IATI Bulk Data Service indexes",
    files=["datasets.parquet", "reporting_orgs.parquet"],
    fetch=fetch_iati_bulk_data,
    retry_policy=dg.RetryPolicy(
        max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL
    ),
)


iati_bulk_data_raw_tables = build_raw_table_assets(
    landing=iati_bulk_data_landing,
    dataset="bulk_data",
    group="iati",
    title="IATI Bulk Data Service indexes",
    tables=[
        RawTableSpec(
            asset=f"iati_bulk_data_raw_{index}",
            file_stem=index,
            table=f"raw_bulk_data_{index}",
        )
        for index in ("datasets", "reporting_orgs")
    ],
)


IMPORT_NAME = "iati"
DOCS_DIR = DOCS_ROOT / "iati" / "tables"

SOURCE_MODEL = "iati.iati_source"
DATASET_MODEL = "iati.iati_dataset"
PROVENANCE_MODEL = "iati.dc_iati_provenance"
UNRESOLVED_PARTIES_MODEL = "iati.dc_iati_unresolved_parties"
STATVAR_MODEL = "iati.dc_iati_statvars"
OBSERVATION_MODEL = "iati.dc_iati_observations"

# Token of the provenance of the nodes every publisher's data shares: the
# StatVars, the unresolved parties, the Source and the Dataset.
SHARED_NODES_PROVENANCE = "IATI"

STATVAR_COLUMN_TO_PROPERTY = {
    "name": "name",
    "netting_basis": "nettingBasis",
    "financial_flow_type": "financialFlowType",
    "financial_obligation_type": "financialObligationType",
    "iati_transaction_type": "iatiTransactionType",
    "type_of_flow": "crsTypeOfFlow",
    "type_of_finance": "crsTypeOfFinance",
    "cooperation_modality": "crsCooperationModality",
    "purpose_code": "crsPurpose",
}
# Stand-ins for a CRS code a transaction leaves out, one per enum, until the
# ontology defines them.
NOT_REPORTED_NODES = [
    (
        "dcid:CRSTypeOfFlowNotReported",
        "dcid:CRSTypeOfFlowEnum",
        "flow type not reported",
    ),
    (
        "dcid:CRSTypeOfFinanceNotReported",
        "dcid:CRSTypeOfFinanceEnum",
        "finance type not reported",
    ),
    (
        "dcid:CRSCooperationModalityNotReported",
        "dcid:CRSCooperationModalityEnum",
        "modality not reported",
    ),
    (
        "dcid:CRSPurposeCodeNotReported",
        "dcid:CRSPurposeCodeEnum",
        "purpose not reported",
    ),
]
OBSERVATION_PROPERTY_TO_COLUMN = {
    "variable": "variable",
    "date": "date",
    "value": "value",
    "unit": "unit",
    "measurementMethod": "measurement_method",
    "custom:financingExtender": "financing_extender",
    "custom:financingRecipient": "financing_recipient",
}


def _stage_observations(
    warehouse: WarehouseResource, staging_dir: Path
) -> tuple[dict[str, Path], int]:
    """Write each publisher's observations to `staging_dir`, returning the file of
    each publisher with any, keyed on its prefix, and the count of observations"""
    observation_count = warehouse.write_csv(
        OBSERVATION_MODEL,
        directory=str(staging_dir),
        file_stem="observations",
        partition_column="prefix",
    )
    files = {
        path.stem.removeprefix("observations_"): path
        for path in staging_dir.glob("observations_*.csv")
    }
    return files, observation_count


def export_iati_bundle(
    *, warehouse: WarehouseResource, out_dir: UPath, log: logging.Logger
) -> dict[str, int]:
    """Write the IATI models to `out_dir` as one bundle with a folder per publisher

    Each publisher's folder holds its provenance and, when it has any, its
    observations. A publisher with none keeps its provenance, so an ingest clears
    its series. The shared nodes sit at the root under their own provenance. The
    Dataset carries the conversion recipe, which dfo-apis falls back on for every
    provenance that is part of it.

    Returns:
        The counts of observations, StatVars and publisher provenances written.

    Raises:
        ValueError: If a publisher's observations name no publisher provenance.
    """
    manager = CustomDataManager()
    manager.set_import_name(IMPORT_NAME)
    manager.set_include_input_subdirs(True)

    (source,) = warehouse.get_rows(SOURCE_MODEL)
    domain = source.pop("domain")
    manager.add_source(**source, additional_properties={"domain": f'"{domain}"'})

    (dataset,) = warehouse.get_rows(DATASET_MODEL)
    manager.add_node(
        dcid=dataset["dcid"],
        name=dataset["name"],
        type_of="Dataset",
        description=dataset["description"],
        additional_properties={
            "url": f'"{dataset["url"]}"',
            "isPartOf": dataset["is_part_of"],
            "conversionRecipe": ConversionRecipe.DAC.value,
        },
        mcf_file_name="provenance.mcf",
    )

    manager.add_provenance(
        dcid=SHARED_NODES_PROVENANCE,
        name="IATI Shared Nodes",
        description="Nodes that the IATI data from every publisher shares.",
        url="https://github.com/DevelopmentFinanceObservatory/pipelines",
        license="https://developmentfinance.org/docs/about/cite-and-licence",
        license_type="dcid:DFOCiteAndLicense",
        # Defined by the ontology import, which must be ingested first.
        source="dcid:source/ONEData",
    )

    for party in warehouse.get_rows(UNRESOLVED_PARTIES_MODEL):
        manager.add_node(**party)
    for dcid, enum, name in NOT_REPORTED_NODES:
        manager.add_node(dcid=dcid, type_of=enum, name=name)

    statvars = warehouse.get_rows(STATVAR_MODEL)
    with tempfile.TemporaryDirectory() as staging_dir:
        # A model with no rows gives no columns to write a header from.
        if statvars:
            statvars_csv = Path(staging_dir) / "statvars.csv"
            write_statvars_csv(statvars, statvars_csv)
            manager.add_variables_to_mcf_from_csv(
                statvars_csv, column_to_property_mapping=STATVAR_COLUMN_TO_PROPERTY
            )

        observation_files, observation_count = _stage_observations(
            warehouse, Path(staging_dir)
        )
        documentation = documentation_properties(DOCS_DIR)
        export_date = datetime.now(UTC).strftime("%Y-%m-%d")
        provenances = sorted(
            warehouse.get_rows(PROVENANCE_MODEL), key=lambda row: row["prefix"]
        )
        if unknown := observation_files.keys() - {row["prefix"] for row in provenances}:
            raise ValueError(
                f"Observations of publishers {sorted(unknown)} have no provenance"
            )
        for provenance in provenances:
            prefix = provenance.pop("prefix")
            dcid = provenance.pop("dcid")
            partial_observation_date = provenance.pop("partial_observation_date")
            provenance.setdefault("last_data_refresh_date", export_date)
            manager.add_provenance(
                **provenance,
                dcid=dcid,
                additional_properties={
                    "partialObservationDate": escape_markdown(partial_observation_date),
                    **documentation,
                },
                mcf_file_name=f"{prefix}/provenance.mcf",
            )
            manager.add_mcf_file(f"{prefix}/provenance.mcf", provenance=dcid)
            if prefix in observation_files:
                manager.add_input_file(
                    pattern=f"{prefix}/observations.csv",
                    provenance=dcid,
                    column_mappings=OBSERVATION_PROPERTY_TO_COLUMN,
                    observation_properties={"observationPeriod": "P1Y"},
                    ignore_columns=["prefix"],
                )
        # Registered last, so each publisher's own entry claims its provenance.mcf.
        manager.add_mcf_file("*.mcf", provenance=SHARED_NODES_PROVENANCE)

        export_manager(manager, out_dir, validate_data=True)
        for prefix, path in observation_files.items():
            (out_dir / prefix / "observations.csv").write_bytes(path.read_bytes())

    log.info(f"Exported {len(provenances)} IATI publishers to {out_dir}")
    return {
        "observation_count": observation_count,
        "statvar_count": len(statvars),
        "provenance_count": len(provenances),
    }


@dg.asset(
    group_name="iati",
    automation_condition=EAGER_ON_DEPS_OR_CODE_CHANGE_WHEN_CHECKS_PASS,
    code_version=documentation_hash(DOCS_DIR),
    deps=[
        dg.AssetKey(model.split("."))
        for model in (
            SOURCE_MODEL,
            DATASET_MODEL,
            PROVENANCE_MODEL,
            UNRESOLVED_PARTIES_MODEL,
            STATVAR_MODEL,
            OBSERVATION_MODEL,
        )
    ],
)
def iati_dc_export(
    context: dg.AssetExecutionContext,
    warehouse: WarehouseResource,
    export_file_store: UPathFileStoreResource,
) -> dg.MaterializeResult:
    """Data Commons export for IATI, with a provenance for each publisher"""
    with export_file_store.write_once_directory(
        IMPORT_NAME,
        created_at=datetime.now(UTC),
        run_id=context.run.run_id,
        log=context.log,
    ) as out_dir:
        counts = export_iati_bundle(
            warehouse=warehouse, out_dir=out_dir, log=context.log
        )
        return export_directory_result(out_dir, counts)


iati_dc_ingestion = build_dc_ingestion_asset(
    import_name=IMPORT_NAME,
    group="iati",
    title="IATI",
    deps=[dfo_ontology_dc_ingestion, dfo_shared_dc_ingestion],
)
