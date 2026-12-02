"""IATI assets."""

import json
from datetime import datetime

import dagster as dg
import httpx
from upath import UPath

from dfo_pipelines.extraction.iati import (
    DATASETS_INDEX_URL,
    REPORTING_ORGS_INDEX_URL,
    TABLES,
    TABLES_ZIP_URL,
    TablesZipChangedError,
    land_index,
    land_tables,
    read_snapshot,
)
from dfo_pipelines.extraction.metadata import FetchedRelease
from dfo_pipelines.orchestration.landing import Observation, build_landing_asset

DATASETS_INDEX_FILE = "datasets_index.json"
REPORTING_ORGS_INDEX_FILE = "reporting_orgs_index.json"

# Every six hours, clear of the Tables upload between 22:30 and 00:30 UTC, which
# a midnight observation would miss by a day
OBSERVATION_CRON = "0 3,9,15,21 * * *"


@dg.observable_source_asset(
    group_name="iati",
    automation_condition=dg.AutomationCondition.on_cron(OBSERVATION_CRON),
)
def iati_source() -> dg.ObserveResult:
    """Observed IATI Tables snapshot, by the date of its data dump and the zip's ETag.

    The date is read from the zip's `metadata.csv` with range requests, so the
    observation does not download the zip.
    """
    with httpx.Client(follow_redirects=True) as client:
        snapshot = read_snapshot(client)
    return dg.ObserveResult(
        metadata={
            "dagster/uri": dg.MetadataValue.text(TABLES_ZIP_URL),
            "etag": dg.MetadataValue.text(snapshot.etag),
            "data_dump_updated_at": dg.MetadataValue.text(
                snapshot.data_dump_updated_at.isoformat()
            ),
            "iati_tables_updated_at": dg.MetadataValue.text(
                snapshot.iati_tables_updated_at.isoformat()
            ),
        },
        data_version=dg.DataVersion(
            f"{snapshot.data_dump_updated_at.isoformat()};{snapshot.etag}"
        ),
    )


def fetch_iati(directory: UPath, observation: Observation) -> FetchedRelease:
    """Write the tables of the snapshot the observation saw, then the Bulk Data
    Service indexes, to `directory`

    Raises:
        dg.Failure: If the zip's ETag differs from the observed one, a snapshot
            no retry can land.
    """
    with httpx.Client(follow_redirects=True) as client:
        try:
            tables = land_tables(
                client, etag=observation.metadata["etag"], directory=directory
            )
        except TablesZipChangedError as changed:
            raise dg.Failure(str(changed), allow_retries=False) from changed
        datasets_index_created = land_index(
            client, DATASETS_INDEX_URL, directory / DATASETS_INDEX_FILE
        )
        reporting_orgs_index_created = land_index(
            client, REPORTING_ORGS_INDEX_URL, directory / REPORTING_ORGS_INDEX_FILE
        )
    snapshot_date = datetime.fromisoformat(
        observation.metadata["data_dump_updated_at"]
    ).date()
    return FetchedRelease(
        release_dates={
            "snapshot": snapshot_date,
            "datasets_index": datasets_index_created.date(),
            "reporting_orgs_index": reporting_orgs_index_created.date(),
        },
        metadata={
            "etag": observation.metadata["etag"],
            "data_dump_updated_at": observation.metadata["data_dump_updated_at"],
            "iati_tables_updated_at": observation.metadata["iati_tables_updated_at"],
            "datasets_index_created": datasets_index_created.isoformat(),
            "reporting_orgs_index_created": reporting_orgs_index_created.isoformat(),
            "tables": dg.MetadataValue.json(
                {
                    table.table: {
                        "crc32": table.crc32,
                        "compressed_size": table.compressed_size,
                        "size": table.size,
                    }
                    for table in tables
                }
            ),
        },
    )


def _lists_datasets(landing_directory: UPath) -> bool:
    """Whether the landed datasets index lists at least one dataset"""
    index = json.loads((landing_directory / DATASETS_INDEX_FILE).read_bytes())
    return bool(index["datasets"])


def _lists_reporting_orgs(landing_directory: UPath) -> bool:
    """Whether the landed reporting orgs index lists at least one organisation"""
    index = json.loads((landing_directory / REPORTING_ORGS_INDEX_FILE).read_bytes())
    return bool(index["reporting_orgs"])


iati_landing = build_landing_asset(
    group="iati",
    source=iati_source,
    dataset="tables",
    title="IATI Tables",
    files=[
        *(f"{table}.parquet" for table in TABLES),
        DATASETS_INDEX_FILE,
        REPORTING_ORGS_INDEX_FILE,
    ],
    fetch=fetch_iati,
    checks={
        "datasets_index_lists_datasets": _lists_datasets,
        "reporting_orgs_index_lists_organisations": _lists_reporting_orgs,
    },
    # Automation only reruns the landing on a new data version
    retry_policy=dg.RetryPolicy(
        max_retries=3, delay=300, backoff=dg.Backoff.EXPONENTIAL
    ),
)
