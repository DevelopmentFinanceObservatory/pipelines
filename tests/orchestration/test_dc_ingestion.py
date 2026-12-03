from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest

from dfo_pipelines.orchestration.dc_ingestion import (
    DC_INGESTION_POOL,
    PoolLimitError,
    build_dc_ingestion_asset,
)
from dfo_pipelines.resources.knowledge_graph import KnowledgeGraphResource
from tests.helpers import project_definitions

ONTOLOGY_INGESTION = dg.AssetKey("dfo_ontology_dc_ingestion")
SHARED_INGESTION = dg.AssetKey("dfo_shared_dc_ingestion")
# The ingestions that define what the shared nodes link to, so precede them.
INGESTIONS_BEFORE_SHARED = {
    ONTOLOGY_INGESTION,
    SHARED_INGESTION,
    dg.AssetKey("dfo_skills_dc_ingestion"),
}


BUNDLE = "data/exports/example/20260101T000000Z"
DESTINATION = "gs://test-bucket/ingestion/input/example"


def _materialize_example(
    knowledge_graph: KnowledgeGraphResource, instance: dg.DagsterInstance
) -> tuple[dg.ExecuteInProcessResult, MagicMock]:
    """Materialize an export and its ingestion, with `ingest_bundle` patched"""

    @dg.asset(group_name="example")
    def example_dc_export() -> str:
        return BUNDLE

    example_dc_ingestion = build_dc_ingestion_asset(
        import_name="example", group="example", title="Example"
    )
    with patch(
        "dfo_pipelines.orchestration.dc_ingestion.ingest_bundle",
        return_value=DESTINATION,
    ) as ingest_bundle:
        result = dg.materialize(
            [example_dc_export, example_dc_ingestion],
            resources={"knowledge_graph": knowledge_graph},
            instance=instance,
            raise_on_error=False,
        )
    return result, ingest_bundle


@contextmanager
def _instance_with_pool_limit(limit: int | None) -> Iterator[dg.DagsterInstance]:
    """A Dagster instance whose ingestion pool has `limit` slots, or no limit"""
    with dg.instance_for_test() as instance:
        if limit is not None:
            instance.event_log_storage.set_concurrency_slots(DC_INGESTION_POOL, limit)
        yield instance


def test_build_dc_ingestion_asset_ingests_the_bundle_the_export_wrote(
    knowledge_graph: KnowledgeGraphResource,
) -> None:
    """Test the ingestion hands the export's directory to `ingest_bundle` under its
    import name, and reports where the bundle was staged"""
    with _instance_with_pool_limit(1) as instance:
        result, ingest_bundle = _materialize_example(knowledge_graph, instance)

    assert result.success
    [ingestion] = result.asset_materializations_for_node("example_dc_ingestion")
    ingest_bundle.assert_called_once()
    args, kwargs = ingest_bundle.call_args
    assert str(args[0]) == BUNDLE
    assert kwargs["import_name"] == "example"
    assert kwargs["settings"] == knowledge_graph.settings
    assert ingestion.metadata == {
        "dagster/uri": dg.TextMetadataValue(DESTINATION),
        "import_name": dg.TextMetadataValue("example"),
    }
    asset = build_dc_ingestion_asset(
        import_name="example", group="example", title="Example"
    )
    assert asset.specs_by_key[asset.key].kinds == {"gcs"}


@pytest.mark.parametrize(
    "instance",
    [
        lambda: _instance_with_pool_limit(None),
        lambda: _instance_with_pool_limit(2),
        dg.DagsterInstance.ephemeral,
    ],
    ids=["no-limit", "two-slots", "storage-without-pools"],
)
def test_build_dc_ingestion_asset_refuses_a_pool_that_is_not_one_slot(
    knowledge_graph: KnowledgeGraphResource,
    instance: Callable[[], AbstractContextManager[dg.DagsterInstance]],
) -> None:
    """Test the ingestion stops before it ingests anything unless the instance
    limits the ingestion pool to one slot"""
    with instance() as dagster_instance:
        result, ingest_bundle = _materialize_example(knowledge_graph, dagster_instance)

    assert not result.success
    [failure] = [
        event
        for event in result.all_events
        if event.is_step_failure and event.step_key == "example_dc_ingestion"
    ]
    error = failure.step_failure_data.error
    assert error is not None
    assert error.cause is not None
    assert error.cause.cls_name == PoolLimitError.__name__
    ingest_bundle.assert_not_called()


EXAMPLE_EXPORT = dg.AssetKey("example_dc_export")
EXAMPLE_EXPORT_CHECK = dg.AssetCheckKey(EXAMPLE_EXPORT, "bundle_valid")
EXAMPLE_INGESTION = dg.AssetKey("example_dc_ingestion")
UPSTREAM_INGESTION = dg.AssetKey("upstream_dc_ingestion")


def _example_ingestion_definitions(
    knowledge_graph: KnowledgeGraphResource,
) -> dg.Definitions:
    """An export with a blocking check, and its ingestion waiting on another one"""

    @dg.asset(key=EXAMPLE_EXPORT)
    def export() -> str:
        return "bundle"

    @dg.asset_check(asset=export, name=EXAMPLE_EXPORT_CHECK.name, blocking=True)
    def bundle_valid() -> dg.AssetCheckResult:
        return dg.AssetCheckResult(passed=True)

    @dg.asset(key=UPSTREAM_INGESTION)
    def upstream_ingestion() -> None: ...

    ingestion = build_dc_ingestion_asset(
        import_name="example",
        group="example",
        title="Example",
        deps=[upstream_ingestion],
    )
    return dg.Definitions(
        assets=[export, upstream_ingestion, ingestion],
        asset_checks=[bundle_valid],
        resources={"knowledge_graph": knowledge_graph},
    )


def _report_export(instance: dg.DagsterInstance, *, check_passed: bool) -> None:
    instance.report_runless_asset_event(
        dg.AssetMaterialization(asset_key=EXAMPLE_EXPORT)
    )
    instance.report_runless_asset_event(
        dg.AssetCheckEvaluation(
            asset_key=EXAMPLE_EXPORT,
            check_name=EXAMPLE_EXPORT_CHECK.name,
            passed=check_passed,
        )
    )


@pytest.mark.parametrize(
    ("materialized", "check_passed", "requested"),
    [
        (EXAMPLE_EXPORT, True, 1),
        (EXAMPLE_EXPORT, False, 0),
        (UPSTREAM_INGESTION, True, 0),
    ],
    ids=["export", "export-with-failed-check", "upstream-ingestion"],
)
def test_build_dc_ingestion_asset_runs_after_each_checked_export(
    knowledge_graph: KnowledgeGraphResource,
    materialized: dg.AssetKey,
    check_passed: bool,
    requested: int,
) -> None:
    """Test a new export requests its ingestion unless the export's blocking check
    failed, and a new upstream ingestion requests nothing"""
    defs = _example_ingestion_definitions(knowledge_graph)
    with dg.DagsterInstance.ephemeral() as instance:
        _report_export(instance, check_passed=True)
        instance.report_runless_asset_event(
            dg.AssetMaterialization(asset_key=UPSTREAM_INGESTION)
        )
        # The initial evaluation requests nothing, whatever has happened.
        baseline = dg.evaluate_automation_conditions(defs=defs, instance=instance)

        if materialized == EXAMPLE_EXPORT:
            _report_export(instance, check_passed=check_passed)
        else:
            instance.report_runless_asset_event(
                dg.AssetMaterialization(asset_key=materialized)
            )
        result = dg.evaluate_automation_conditions(
            defs=defs, instance=instance, cursor=baseline.cursor
        )

    assert result.get_num_requested(EXAMPLE_INGESTION) == requested


def test_build_dc_ingestion_asset_holds_a_new_export_while_an_upstream_runs(
    knowledge_graph: KnowledgeGraphResource,
) -> None:
    """Test a new export requests nothing while an upstream ingestion's run is in
    progress, and requests its ingestion once when that run ends"""
    defs = _example_ingestion_definitions(knowledge_graph)
    with dg.DagsterInstance.ephemeral() as instance:
        _report_export(instance, check_passed=True)
        instance.report_runless_asset_event(
            dg.AssetMaterialization(asset_key=UPSTREAM_INGESTION)
        )
        baseline = dg.evaluate_automation_conditions(defs=defs, instance=instance)
        upstream_run = instance.create_run_for_job(
            job_def=defs.resolve_implicit_global_asset_job_def(),
            asset_selection=frozenset({UPSTREAM_INGESTION}),
            status=dg.DagsterRunStatus.STARTED,
        )

        _report_export(instance, check_passed=True)
        during = dg.evaluate_automation_conditions(
            defs=defs, instance=instance, cursor=baseline.cursor
        )
        instance.report_run_failed(upstream_run)
        after = dg.evaluate_automation_conditions(
            defs=defs, instance=instance, cursor=during.cursor
        )
        settled = dg.evaluate_automation_conditions(
            defs=defs, instance=instance, cursor=after.cursor
        )

    assert [
        tick.get_num_requested(EXAMPLE_INGESTION) for tick in (during, after, settled)
    ] == [0, 1, 0]


def test_every_export_has_an_ingestion_after_the_shared_nodes() -> None:
    """Test each export has an ingestion, which reads its own pipeline's export,
    runs when that export materializes, takes the one ingestion pool, since it
    rewrites the shared graph, and waits on the ontology's and the shared nodes'
    ingestions"""
    graph = project_definitions().resolve_asset_graph()
    names = {key.path[-1] for key in graph.get_all_asset_keys()}
    imports = {
        name.removesuffix("_dc_export") for name in names if name.endswith("_dc_export")
    }

    assert {name for name in names if name.endswith("_dc_ingestion")} == {
        f"{import_name}_dc_ingestion" for import_name in imports
    }
    for import_name in imports:
        key = dg.AssetKey(f"{import_name}_dc_ingestion")
        node = graph.get(key)
        export = graph.get(dg.AssetKey(f"{import_name}_dc_export"))
        assert node.automation_condition is not None, key
        assert node.automation_condition.get_label() == (
            f"eager_on_update_of({export.key.to_user_string()})"
        ), key
        assert node.pools == {DC_INGESTION_POOL}, key
        assert export.is_materializable, key
        assert export.group_name == node.group_name, key
        assert export.key in node.parent_keys, key
        if key != ONTOLOGY_INGESTION:
            assert ONTOLOGY_INGESTION in node.parent_keys, key
        if key not in INGESTIONS_BEFORE_SHARED:
            assert SHARED_INGESTION in node.parent_keys, key
