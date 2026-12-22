from collections.abc import Iterator
from datetime import UTC, date, datetime
from unittest.mock import patch

import dagster as dg
import pytest
from dagster._core.definitions.job_base import InMemoryJob
from dagster._core.execution.api import execute_run_iterator

from dfo_pipelines.defs.oecd.dac1.assets import oecd_dac1_source
from dfo_pipelines.extraction.oecd import ObservedBulkFile, RecordedBulkFile
from dfo_pipelines.orchestration.landing import latest_observation
from dfo_pipelines.orchestration.oecd_observation import OECD_OBSERVATION_POOL
from dfo_pipelines.orchestration.pools import PoolLimitError
from tests.helpers import (
    instance_with_pool_limit,
    observe_source,
    project_definitions,
)

OBSERVE_BULK_FILE = "dfo_pipelines.orchestration.oecd_observation.observe_bulk_file"

OECD_SOURCES = [
    "oecd_dac1_source",
    "oecd_dac2a_source",
    "oecd_dac2b_source",
    "oecd_dac_crs_source",
    "one_imputed_multilateral_sectors_source",
]


def _observed(version: str) -> ObservedBulkFile:
    return ObservedBulkFile(
        url="https://webfs.example/file",
        version=version,
        published_by=datetime(2026, 8, 1, tzinfo=UTC),
        release_date=date(2026, 8, 1),
        version_source="oecd",
    )


@pytest.mark.parametrize("name", OECD_SOURCES)
def test_oecd_source_takes_the_observation_pool(name: str) -> None:
    """Test Dagster reads the shared pool from the source's step in the project's
    graph"""
    job = project_definitions().resolve_implicit_job_def_def_for_assets(
        [dg.AssetKey(name)]
    )
    assert job is not None

    with dg.DagsterInstance.ephemeral() as instance:
        run = instance.create_run_for_job(job, asset_selection={dg.AssetKey(name)})

    assert run.run_op_concurrency is not None
    assert run.run_op_concurrency.root_key_counts == {OECD_OBSERVATION_POOL: 1}


def test_oecd_source_is_not_observed_without_the_pools_limit() -> None:
    """Test the observation stops before it looks for a version on an instance that
    leaves the pool unlimited"""
    with (
        instance_with_pool_limit(OECD_OBSERVATION_POOL, None) as instance,
        patch(OBSERVE_BULK_FILE, autospec=True) as observe_bulk_file,
        pytest.raises(PoolLimitError),
    ):
        observe_source(oecd_dac1_source, instance=instance)

    observe_bulk_file.assert_not_called()


def _observation_events(instance: dg.DagsterInstance) -> Iterator[dg.DagsterEvent]:
    """A run observing the DAC1 source, which advances as its events are read"""
    job = dg.Definitions(
        assets=[oecd_dac1_source],
        jobs=[
            dg.define_asset_job(
                "observe",
                selection=[oecd_dac1_source.key],
                executor_def=dg.in_process_executor,
            )
        ],
    ).resolve_job_def("observe")
    run = instance.create_run_for_job(job)
    return execute_run_iterator(InMemoryJob(job), run, instance)


def test_overlapping_observations_leave_the_newer_version_latest() -> None:
    """Test a run that starts while another is between reading the latest observation
    and recording its own waits, and compares its file with what that run recorded"""
    compared_with: dict[str, str | None] = {}

    with instance_with_pool_limit(OECD_OBSERVATION_POOL) as instance:
        # Both runs exist before either executes: creating a run's SQLite file logs to
        # the executing run, whose storage lock is held by then.
        first_run = _observation_events(instance)
        second_run = _observation_events(instance)

        def observe_bulk_file(
            *_args: object, previous: RecordedBulkFile | None, **_kwargs: object
        ) -> ObservedBulkFile:
            """The older file for the first run, once the second waits or has ended"""
            version = "newer" if compared_with else "older"
            compared_with[version] = previous.version if previous else None
            if version == "older":
                storage = instance.event_log_storage
                for _event in second_run:
                    if storage.get_concurrency_info(
                        OECD_OBSERVATION_POOL
                    ).pending_steps:
                        break
            return _observed(version)

        with patch(OBSERVE_BULK_FILE, autospec=True, side_effect=observe_bulk_file):
            assert [event for event in first_run if event.is_failure] == []
            assert [event for event in second_run if event.is_failure] == []

        latest = latest_observation(instance, oecd_dac1_source.key)

    assert latest is not None
    assert latest.metadata["version"] == "newer"
    assert compared_with == {"older": None, "newer": "older"}
