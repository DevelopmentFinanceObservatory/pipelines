"""IATI assets."""

import dagster as dg
import httpx
from upath import UPath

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
from dfo_pipelines.orchestration.landing import Observation, build_landing_asset
from dfo_pipelines.orchestration.raw_tables import RawTableSpec, build_raw_table_assets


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
            asset=f"iati_raw_tables_{table}",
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
            asset=f"iati_raw_bulk_data_{index}",
            file_stem=index,
            table=f"raw_bulk_data_{index}",
        )
        for index in ("datasets", "reporting_orgs")
    ],
)
