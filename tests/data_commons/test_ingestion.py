import logging
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from dcp_tools.gcp_utilities.ingestion import (
    IngestionExecutionState,
    WorkflowContractError,
)
from dcp_tools.gcp_utilities.settings import KGSettings
from upath import UPath

from dfo_pipelines.data_commons.ingestion import (
    INGESTION_TIMEOUT_SECONDS,
    IngestionFailedError,
    IngestionInProgressError,
    ingest_bundle,
    list_active_executions,
)
from dfo_pipelines.resources.knowledge_graph import KnowledgeGraphResource

LOG = logging.getLogger(__name__)

IMPORT_NAME = "test_import"
WORKFLOW = "projects/test/locations/test/workflows/ingest"
EXECUTION = f"{WORKFLOW}/executions/1"
EARLIER_EXECUTION = f"{WORKFLOW}/executions/0"
QUEUED_EXECUTION = f"{WORKFLOW}/executions/queued"


@pytest.fixture
def gcp() -> Iterator[MagicMock]:
    """dcp-tools' GCP calls, recorded in the order they are made"""
    calls = MagicMock()
    with (
        patch(
            "dfo_pipelines.data_commons.ingestion.check_ingestion_workflow_contract",
            calls.check_ingestion_workflow_contract,
        ),
        patch(
            "dfo_pipelines.data_commons.ingestion.get_gcs_client",
            calls.get_gcs_client,
        ),
        patch(
            "dfo_pipelines.data_commons.ingestion.sync_directory_to_gcs",
            calls.sync_directory_to_gcs,
        ),
        patch(
            "dfo_pipelines.data_commons.ingestion.run_ingestion_workflow",
            calls.run_ingestion_workflow,
        ),
        patch(
            "dfo_pipelines.data_commons.ingestion.wait_for_ingestion",
            calls.wait_for_ingestion,
        ),
        patch(
            "dfo_pipelines.data_commons.ingestion.list_active_executions",
            calls.list_active_executions,
        ),
    ):
        calls.list_active_executions.return_value = []
        calls.run_ingestion_workflow.return_value = EXECUTION
        calls.wait_for_ingestion.return_value = IngestionExecutionState(
            state="SUCCEEDED", current_steps=("main.return_result",), error=None
        )
        yield calls


def write_bundle(directory: Path) -> Path:
    """Write a minimal bundle, as an export would"""
    directory.mkdir(parents=True)
    (directory / "config.json").write_text("{}")
    (directory / "nodes.mcf").write_text("Node: dcid:Test\n")
    return directory


def ingest(bundle: Path, settings: KGSettings) -> str:
    """Ingest a bundle into the test knowledge graph"""
    return ingest_bundle(
        UPath(bundle), import_name=IMPORT_NAME, settings=settings, log=LOG
    )


def test_ingest_syncs_the_bundle_into_the_import_folder_then_ingests_it(
    tmp_path: Path, gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test the sync lands in the import's own folder before the workflow starts"""
    bundle = write_bundle(tmp_path / "bundle")
    settings = knowledge_graph.settings
    folder = f"{settings.gcs_input_folder_path}/{IMPORT_NAME}"

    destination = ingest(bundle, settings)

    bucket = gcp.get_gcs_client.return_value.bucket
    bucket.assert_called_once_with(settings.gcs_bucket_name)
    sync, trigger = [
        call
        for call in gcp.mock_calls
        if call[0] in ("sync_directory_to_gcs", "run_ingestion_workflow")
    ]
    assert sync == (
        "sync_directory_to_gcs",
        (bucket.return_value, bundle),
        {"gcs_folder_name": folder},
    )
    assert trigger == (
        "run_ingestion_workflow",
        (settings,),
        {"imports": IMPORT_NAME, "skip_workflow_contract_check": True},
    )
    assert destination == f"gs://{settings.gcs_bucket_name}/{folder}"


def test_ingest_waits_for_the_workflow_it_started(
    tmp_path: Path, gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test the ingestion returns only after the execution it started has finished,
    and gives up on one that runs on"""
    bundle = write_bundle(tmp_path / "bundle")
    settings = knowledge_graph.settings

    ingest(bundle, settings)

    trigger, wait = [
        call[0]
        for call in gcp.mock_calls
        if call[0] in ("run_ingestion_workflow", "wait_for_ingestion")
    ]
    assert (trigger, wait) == ("run_ingestion_workflow", "wait_for_ingestion")
    gcp.wait_for_ingestion.assert_called_once_with(
        settings, EXECUTION, timeout=INGESTION_TIMEOUT_SECONDS
    )


@pytest.mark.parametrize(
    ("wait", "error"),
    [
        (
            IngestionExecutionState(
                state="FAILED", current_steps=("main.ingest",), error="boom"
            ),
            IngestionFailedError,
        ),
        (
            IngestionExecutionState(
                state="CANCELLED", current_steps=("main.ingest",), error=None
            ),
            IngestionFailedError,
        ),
        (TimeoutError("still running"), TimeoutError),
    ],
    ids=["failed", "cancelled", "timed-out"],
)
def test_ingest_raises_when_the_workflow_does_not_succeed(
    tmp_path: Path,
    gcp: MagicMock,
    knowledge_graph: KnowledgeGraphResource,
    wait: IngestionExecutionState | Exception,
    error: type[Exception],
) -> None:
    """Test a materialization fails unless the graph holds the bundle"""
    bundle = write_bundle(tmp_path / "bundle")
    if isinstance(wait, Exception):
        gcp.wait_for_ingestion.side_effect = wait
    else:
        gcp.wait_for_ingestion.return_value = wait

    with pytest.raises(error):
        ingest(bundle, knowledge_graph.settings)


def test_ingest_syncs_nothing_while_an_earlier_ingestion_runs_on(
    tmp_path: Path, gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test an execution still ACTIVE at the deadline stops the ingestion before it
    touches the bucket or starts a second workflow"""
    bundle = write_bundle(tmp_path / "bundle")
    gcp.list_active_executions.return_value = [EARLIER_EXECUTION]
    gcp.wait_for_ingestion.side_effect = TimeoutError("still running")

    with pytest.raises(IngestionInProgressError, match=EARLIER_EXECUTION):
        ingest(bundle, knowledge_graph.settings)

    gcp.sync_directory_to_gcs.assert_not_called()
    gcp.run_ingestion_workflow.assert_not_called()


def test_ingest_waits_for_an_earlier_ingestion_before_the_sync(
    tmp_path: Path, gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test an ACTIVE execution that finishes in time is waited out, then the
    ingestion goes ahead"""
    bundle = write_bundle(tmp_path / "bundle")
    gcp.list_active_executions.side_effect = [[EARLIER_EXECUTION], []]

    ingest(bundle, knowledge_graph.settings)

    order = [
        (call[0], call[1][1] if call[0] == "wait_for_ingestion" else None)
        for call in gcp.mock_calls
        if call[0]
        in ("wait_for_ingestion", "sync_directory_to_gcs", "run_ingestion_workflow")
    ]
    assert order == [
        ("wait_for_ingestion", EARLIER_EXECUTION),
        ("sync_directory_to_gcs", None),
        ("run_ingestion_workflow", None),
        ("wait_for_ingestion", EXECUTION),
    ]


def test_list_active_executions_reads_every_page(
    knowledge_graph: KnowledgeGraphResource,
) -> None:
    """Test the listing asks for ACTIVE then QUEUED executions of the workflow and
    follows each page token to the last page"""
    pages = [
        {"executions": [{"name": EARLIER_EXECUTION}], "nextPageToken": "next"},
        {"executions": [{"name": EXECUTION}]},
        {"executions": [{"name": QUEUED_EXECUTION}]},
    ]
    with patch(
        "dfo_pipelines.data_commons.ingestion.IngestionJobClient"
    ) as client_class:
        client = client_class.return_value
        client.full_workflow_name = WORKFLOW
        client.session.get.return_value.ok = True
        client.session.get.return_value.json.side_effect = pages

        names = list_active_executions(knowledge_graph.settings)

    assert names == [EARLIER_EXECUTION, EXECUTION, QUEUED_EXECUTION]
    first, second, third = client.session.get.call_args_list
    assert first.args[0].endswith(f"/{WORKFLOW}/executions")
    assert first.kwargs["params"]["filter"] == 'state="ACTIVE"'
    assert "pageToken" not in first.kwargs["params"]
    assert second.kwargs["params"]["filter"] == 'state="ACTIVE"'
    assert second.kwargs["params"]["pageToken"] == "next"
    assert third.kwargs["params"] == {"filter": 'state="QUEUED"', "pageSize": "100"}


def test_ingest_builds_its_storage_client_in_the_graph_project(
    tmp_path: Path, gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test the client takes the graph's project, not the environment's default"""
    bundle = write_bundle(tmp_path / "bundle")
    settings = knowledge_graph.settings

    ingest(bundle, settings)

    gcp.get_gcs_client.assert_called_once_with(
        settings.gcp_credentials, project=settings.gcp_project_id
    )


def test_ingest_checks_the_workflow_contract_before_the_sync(
    tmp_path: Path, gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test the workflow is confirmed as one dcp-tools can start before any upload"""
    bundle = write_bundle(tmp_path / "bundle")
    settings = knowledge_graph.settings

    ingest(bundle, settings)

    check, sync = [
        call
        for call in gcp.mock_calls
        if call[0] in ("check_ingestion_workflow_contract", "sync_directory_to_gcs")
    ]
    assert check == ("check_ingestion_workflow_contract", (settings,), {})
    assert sync[0] == "sync_directory_to_gcs"


def test_ingest_uploads_nothing_when_the_workflow_contract_fails(
    tmp_path: Path, gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test a workflow from an older stack stops the ingestion before any upload"""
    bundle = write_bundle(tmp_path / "bundle")
    gcp.check_ingestion_workflow_contract.side_effect = WorkflowContractError(
        "older stack"
    )

    with pytest.raises(WorkflowContractError, match="older stack"):
        ingest(bundle, knowledge_graph.settings)

    gcp.sync_directory_to_gcs.assert_not_called()
    gcp.run_ingestion_workflow.assert_not_called()


def test_ingest_starts_no_workflow_when_the_sync_fails(
    tmp_path: Path, gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test a failed sync is not followed by an ingestion of the old bundle"""
    bundle = write_bundle(tmp_path / "bundle")
    gcp.sync_directory_to_gcs.side_effect = RuntimeError("upload failed")

    with pytest.raises(RuntimeError, match="upload failed"):
        ingest(bundle, knowledge_graph.settings)

    gcp.run_ingestion_workflow.assert_not_called()


@pytest.mark.parametrize(
    "contents",
    [None, [], ["subdirectory/"], ["report.txt"]],
    ids=["missing", "empty", "only-a-subdirectory", "only-files-not-uploaded"],
)
def test_ingest_refuses_a_bundle_with_no_files(
    tmp_path: Path,
    gcp: MagicMock,
    knowledge_graph: KnowledgeGraphResource,
    contents: list[str] | None,
) -> None:
    """Test nothing reaches GCP when there is no bundle to ingest"""
    bundle = tmp_path / "bundle"
    if contents is not None:
        bundle.mkdir()
        for name in contents:
            if name.endswith("/"):
                (bundle / name).mkdir()
            else:
                (bundle / name).write_text("")

    with pytest.raises(ValueError, match="Found no bundle"):
        ingest(bundle, knowledge_graph.settings)

    gcp.sync_directory_to_gcs.assert_not_called()
    gcp.run_ingestion_workflow.assert_not_called()


def test_ingest_downloads_a_remote_bundle_and_syncs_it(
    gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test a bundle off local disk reaches dcp-tools' upload as a local copy of its
    files, at the paths they have in the bundle, and the workflow ingests it"""
    bundle = UPath(f"memory://{uuid4().hex}/bundle")
    (bundle / "observations").mkdir(parents=True)
    (bundle / "config.json").write_text("{}")
    (bundle / "observations" / "observations_2020.csv").write_text("date\n2020\n")
    synced: dict[str, str] = {}

    def record(_: object, directory: Path, **__: object) -> None:
        # The directory is a temporary one, gone once the call returns
        synced.update(
            {
                path.relative_to(directory).as_posix(): path.read_text()
                for path in directory.rglob("*")
                if path.is_file()
            }
        )

    gcp.sync_directory_to_gcs.side_effect = record

    ingest_bundle(
        bundle, import_name=IMPORT_NAME, settings=knowledge_graph.settings, log=LOG
    )

    assert synced == {
        "config.json": "{}",
        "observations/observations_2020.csv": "date\n2020\n",
    }
    gcp.run_ingestion_workflow.assert_called_once()


def test_knowledge_graph_settings_build_beside_the_project_env_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    knowledge_graph: KnowledgeGraphResource,
) -> None:
    """Test the settings build with a .env holding variables KGSettings doesn't declare"""
    (tmp_path / ".env").write_text("DUCKDB_PATH=elsewhere.duckdb\n")
    monkeypatch.chdir(tmp_path)

    settings = knowledge_graph.settings

    assert settings.gcs_bucket_name == knowledge_graph.bucket_name
    assert settings.ingestion_workflow_name == knowledge_graph.workflow_name
