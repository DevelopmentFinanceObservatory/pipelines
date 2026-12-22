from collections.abc import Generator, Mapping
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import UTC, date, datetime
from functools import cache
from pathlib import Path
from types import MappingProxyType
from typing import Any, Self

import dagster as dg
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from dagster_duckdb import DuckDBResource
from upath import UPath

from dfo_pipelines.definitions import defs
from dfo_pipelines.extraction.metadata import write_extraction_metadata
from dfo_pipelines.orchestration.oecd_observation import OECD_OBSERVATION_POOL
from dfo_pipelines.resources.file_store import UPathFileStoreResource
from dfo_pipelines.resources.warehouse import DuckDBWarehouseResource

# Instant the `download_clock` fixture stamps each download with. Late enough in
# the UTC day that any zone east of UTC has moved to the next date.
DOWNLOADED_AT = datetime(2026, 8, 3, 23, 47, 5, tzinfo=UTC)


@cache
def project_definitions() -> dg.Definitions:
    """The project's definitions, loaded as dg dev and dg check defs load them"""
    return defs()


def meta[T](result: dg.MaterializeResult, key: str, kind: type[T]) -> T:
    assert result.metadata is not None
    value = result.metadata[key]
    assert isinstance(value, kind)
    return value


def materialize_landing(
    asset: dg.AssetsDefinition,
    tmp_path: Path,
    *,
    resources: Mapping[str, Any] = MappingProxyType({}),
    instance: dg.DagsterInstance | None = None,
    raise_on_error: bool = True,
) -> dg.ExecuteInProcessResult:
    """Materialize a landing asset against a file store under `tmp_path`"""
    return dg.materialize(
        [asset],
        resources={
            "landing_file_store": UPathFileStoreResource(
                base_path=str(tmp_path / "landing")
            ),
            "io_manager": dg.mem_io_manager,
            **resources,
        },
        instance=instance,
        raise_on_error=raise_on_error,
    )


def write_landing_directory(
    directory: Path,
    *,
    tables: Mapping[str, pa.Table],
    downloaded_at: datetime = datetime(2026, 8, 3, 12, tzinfo=UTC),
    release_dates: Mapping[str, date] = MappingProxyType({"source": date(2026, 7, 7)}),
) -> Path:
    """A landing directory holding each of `tables` as a parquet file under its stem,
    with the extraction metadata"""
    directory.mkdir(parents=True)
    for stem, table in tables.items():
        pq.write_table(table, directory / f"{stem}.parquet")
    write_extraction_metadata(
        UPath(directory),
        downloaded_at=downloaded_at,
        run_id="example-run",
        release_dates=release_dates,
    )
    return directory


def load_raw_tables(
    assets: dg.AssetsDefinition,
    *,
    warehouse: DuckDBWarehouseResource,
    directory: Path,
    raise_on_error: bool = True,
) -> dg.ExecuteInProcessResult:
    """Run the raw tables in a run whose landing asset returned `directory`"""
    [landing_key] = assets.keys_by_input_name.values()

    @dg.asset(key=landing_key)
    def landing() -> str:
        return str(directory)

    return dg.materialize(
        [landing, assets],
        resources={"warehouse": warehouse},
        raise_on_error=raise_on_error,
    )


def record_observation(
    instance: dg.DagsterInstance,
    source: dg.SourceAsset,
    *,
    data_version: str,
    metadata: Mapping[str, Any],
) -> None:
    """Record an observation of the source, as its daily tick does"""
    instance.report_runless_asset_event(
        dg.AssetObservation(
            asset_key=source.key,
            metadata=metadata,
            tags={"dagster/data_version": data_version},
        )
    )


@contextmanager
def instance_with_pool_limit(
    pool: str, limit: int | None = 1
) -> Generator[dg.DagsterInstance]:
    """A persistent Dagster instance whose `pool` has `limit` slots, or no limit

    It captures no compute logs, since runs that overlap in one process would
    restore each other's standard streams out of order.
    """
    no_compute_logs = {
        "module": "dagster._core.storage.noop_compute_log_manager",
        "class": "NoOpComputeLogManager",
    }
    with dg.instance_for_test(overrides={"compute_logs": no_compute_logs}) as instance:
        if limit is not None:
            instance.event_log_storage.set_concurrency_slots(pool, limit)
        yield instance


def observe_source(
    source: dg.SourceAsset, *, instance: dg.DagsterInstance | None = None
) -> dg.ObserveResult:
    """Observe the source as its daily run does, returning what it recorded

    Observations run through an explicitly resolved job because dg.materialize()
    accepts a source asset but never calls its observe function. The default
    instance gives the OECD sources' pool its one slot.
    """
    defs = dg.Definitions(
        assets=[source],
        jobs=[dg.define_asset_job("observe", selection=[source.key])],
    )
    job = defs.resolve_job_def("observe")
    with (
        nullcontext(instance)
        if instance
        else instance_with_pool_limit(OECD_OBSERVATION_POOL)
    ) as observing:
        assert job.execute_in_process(instance=observing).success
        record = observing.get_latest_data_version_record(source.key, is_source=True)
    assert record is not None
    observation = record.asset_observation
    assert observation is not None
    assert observation.data_version is not None
    return dg.ObserveResult(
        metadata=observation.metadata,
        data_version=dg.DataVersion(observation.data_version),
    )


def materialization(result: dg.ExecuteInProcessResult) -> dg.AssetMaterialization:
    """The one asset materialization the run recorded"""
    [event] = result.get_asset_materialization_events()
    return event.step_materialization_data.materialization


def landed_directory(result: dg.ExecuteInProcessResult) -> Path:
    """The landing directory the run's one materialization recorded"""
    uri = materialization(result).metadata["dagster/uri"]
    assert isinstance(uri, dg.TextMetadataValue)
    return Path(uri.value)


def exported_directory(result: object) -> Path:
    """The bundle directory an export asset's result recorded"""
    assert isinstance(result, dg.MaterializeResult)
    return Path(meta(result, "dagster/uri", dg.TextMetadataValue).value)


def check_outcomes(result: dg.ExecuteInProcessResult) -> dict[str, bool]:
    """Whether each check the run evaluated passed, keyed on its name"""
    return {
        check.check_name: check.passed for check in result.get_asset_check_evaluations()
    }


def row_count(duckdb: DuckDBResource, table: str) -> int:
    """Number of rows in a database table"""
    with duckdb.get_connection() as connection:
        return connection.sql(f"select count(*) from {table}").fetchall()[0][0]


def warehouse_with_tables(tmp_path: Path, *statements: str) -> DuckDBWarehouseResource:
    """A DuckDB warehouse in `tmp_path` holding the tables `statements` create"""
    database = str(tmp_path / "database.duckdb")
    with duckdb.connect(database) as connection:
        for statement in statements:
            connection.execute(statement)
    return DuckDBWarehouseResource(database=database)


def logged_messages(
    assets: list[dg.AssetsDefinition],
    resources: dict[str, object],
    *,
    instance: dg.DagsterInstance | None = None,
) -> list[str]:
    """The run log's messages from materializing the assets, other than event records"""
    instance = instance or dg.DagsterInstance.ephemeral()
    result = dg.materialize(assets, resources=resources, instance=instance)
    assert result.success
    return [
        entry.user_message
        for entry in instance.all_logs(result.run_id)
        if entry.dagster_event is None
    ]


class AutomationHarness:
    """Drives a source and its raw assets against an ephemeral instance, as the daemon does.

    Automation conditions are evaluated with a single cursor advancing over the
    raw assets, one tick at a time.

    Subclasses patch their pipeline's network layer for as long as the context
    is open, from the `_start_mocks` hook, and pass any resource their assets
    take beyond the file store and the database.
    """

    def __init__(
        self,
        tmp_path: Path,
        *,
        source: dg.SourceAsset,
        raw_assets: list[dg.AssetsDefinition],
        resources: dict[str, object] | None = None,
    ) -> None:
        self._source = source
        self._raw_assets = raw_assets
        self._instance = dg.DagsterInstance.ephemeral()
        self._resources = {
            "landing_file_store": UPathFileStoreResource(
                base_path=str(tmp_path / "landing")
            ),
            "warehouse": DuckDBWarehouseResource(
                database=str(tmp_path / "database.duckdb")
            ),
            **(resources or {}),
        }
        self._defs = dg.Definitions(
            assets=[source, *raw_assets],
            jobs=[
                dg.define_asset_job(
                    f"observe_{source.key.to_python_identifier()}",
                    selection=dg.AssetSelection.assets(source.key),
                )
            ],
            resources=self._resources,
        )
        self._last_tick: dg.EvaluateAutomationConditionsResult | None = None
        self._stack = ExitStack()

    def __enter__(self) -> Self:
        self._stack.enter_context(self._instance)
        try:
            self._start_mocks()
        except BaseException:
            self._stack.close()
            raise
        return self

    def _start_mocks(self) -> None:
        """Patch the pipeline's network layer, entered for the context's lifetime"""
        raise NotImplementedError

    def __exit__(self, *exc_info: object) -> None:
        self._stack.close()

    def observe(self) -> dg.ExecuteInProcessResult:
        """Observe the source at the current version

        Observations run through an explicitly resolved job because
        dg.materialize() accepts a source asset but never calls its observe
        function.
        """
        result = self._defs.resolve_job_def(
            f"observe_{self._source.key.to_python_identifier()}"
        ).execute_in_process(instance=self._instance)
        assert result.success
        return result

    def materialize(self, *assets: dg.AssetsDefinition) -> None:
        """Materialize assets, as a run launched by the daemon would"""
        result = dg.materialize(
            list(assets), resources=self._resources, instance=self._instance
        )
        assert result.success

    def source_tick(self, at: datetime) -> int:
        """Evaluate the source's cron condition at a fixed time, advancing the cursor

        The caller supplies the time because on_cron fires relative to the
        evaluation clock, which defaults to the real wall clock. A test run
        lasts seconds: the first tick is an initial evaluation, and no midnight
        UTC boundary ever falls between two ticks, so the condition could never
        fire — the result would be 0 on every tick even if the condition were
        deleted. A fixed evaluation_time past midnight makes the boundary fall
        between ticks deterministically.
        """
        result = dg.evaluate_automation_conditions(
            defs=self._defs,
            instance=self._instance,
            asset_selection=dg.AssetSelection.assets(self._source.key),
            cursor=self._last_tick.cursor if self._last_tick else None,
            evaluation_time=at,
        )
        self._last_tick = result
        return result.get_num_requested(self._source.key)

    def tick(self) -> dict[str, int]:
        """Evaluate the raw assets' automation conditions, advancing the cursor

        The source is left out of the selection because its observations are
        driven explicitly by observe() rather than by its daily condition.
        """
        result = dg.evaluate_automation_conditions(
            defs=self._defs,
            instance=self._instance,
            asset_selection=dg.AssetSelection.assets(*self._raw_assets),
            cursor=self._last_tick.cursor if self._last_tick else None,
        )
        self._last_tick = result
        return {
            key.to_user_string(): result.get_num_requested(key)
            for asset in self._raw_assets
            for key in asset.keys
        }
