"""Ingest a Data Commons import bundle into the knowledge graph.

The graph reads each import's bundle from its own folder in the ingestion
bucket, so ingesting means syncing the bundle into that folder, starting the
workflow that reads it, and waiting for the workflow to finish. An ingestion
rebuilds every node and edge carrying the import's provenance and leaves the
rest of the graph alone, which is why the folder holds that import's current
bundle and nothing else.
"""

import logging
import tempfile
import time
from pathlib import Path

from datacommons_admin.core.clients import IngestionJobClient
from dcp_tools.gcp_utilities.clients import get_gcs_client
from dcp_tools.gcp_utilities.ingestion import (
    WORKFLOW_EXECUTIONS_API,
    check_ingestion_workflow_contract,
    run_ingestion_workflow,
    wait_for_ingestion,
)
from dcp_tools.gcp_utilities.settings import KGSettings
from dcp_tools.gcp_utilities.storage import sync_directory_to_gcs
from upath import UPath

# How long an ingestion waits for its own workflow, and for executions it finds
# already running, before it gives up.
INGESTION_TIMEOUT_SECONDS = 6 * 60 * 60


class IngestionFailedError(RuntimeError):
    """The ingestion workflow finished in a state other than SUCCEEDED."""


class IngestionInProgressError(RuntimeError):
    """Executions of the ingestion workflow were still running at the deadline."""


def list_active_executions(settings: KGSettings) -> list[str]:
    """Resource names of the ingestion workflow's executions in state ACTIVE or QUEUED.

    Uses the credentials dcp-tools starts the workflow with: Application Default
    Credentials, impersonating `ingestion_service_account` when it is set.

    Raises:
        RuntimeError: If the Workflow Executions API returned an error.
    """
    client = IngestionJobClient(
        workflow_name=settings.ingestion_workflow_name,
        service_account_email=settings.ingestion_service_account,
        project_id=settings.gcp_project_id,
        location=settings.gcp_region,
    )
    url = f"{WORKFLOW_EXECUTIONS_API}/{client.full_workflow_name}/executions"
    names: list[str] = []
    # Workflows queues an execution when the workflow's concurrency limit is
    # reached, and a queued execution rewrites the graph once it starts.
    for state in ("ACTIVE", "QUEUED"):
        query = {"filter": f'state="{state}"', "pageSize": "100"}
        params = query
        while True:
            response = client.session.get(url, params=params, timeout=60)
            if not response.ok:
                raise RuntimeError(
                    f"GET {url} returned HTTP {response.status_code}: {response.text}"
                )
            page = response.json()
            names.extend(execution["name"] for execution in page.get("executions", []))
            if not (token := page.get("nextPageToken")):
                break
            params = {**query, "pageToken": token}
    return names


def _wait_for_active_executions(
    settings: KGSettings, *, deadline: float, log: logging.Logger
) -> None:
    """Return once no execution of the ingestion workflow is ACTIVE or QUEUED.

    An ingestion whose wait ended early, for example on a timeout, a failed poll
    or a terminated run, leaves its workflow rewriting the graph. Starting
    another beside it would break the rule that ingestions run one at a time.
    """
    while active := list_active_executions(settings):
        log.warning(f"Waiting for running ingestions to finish: {', '.join(active)}")
        for execution in active:
            # A timeout of 0 polls once and raises unless the execution has ended.
            remaining = max(deadline - time.monotonic(), 0)
            try:
                wait_for_ingestion(settings, execution, timeout=remaining)
            except TimeoutError as e:
                raise IngestionInProgressError(
                    f"Ingestions still running after {INGESTION_TIMEOUT_SECONDS} "
                    f"seconds: {', '.join(active)}"
                ) from e


def ingest_bundle(
    bundle: UPath, *, import_name: str, settings: KGSettings, log: logging.Logger
) -> str:
    """Sync a bundle into the import's folder in the ingestion bucket and ingest it.

    The sync removes anything in the folder that the bundle does not contain, so
    the graph is built from what the export wrote rather than from that plus
    whatever an earlier bundle left behind. Returns once the workflow has
    succeeded, so the graph then holds the bundle.

    Args:
        bundle: Directory the export wrote the bundle to, on local disk or remote.
        import_name: Name of the import, which names its folder in the bucket.
        settings: Knowledge graph the bundle is ingested into.
        log: Logger to use, e.g. an asset's `context.log`.

    Returns:
        str: URI of the folder the bundle was synced to.

    Raises:
        ValueError: If the bundle holds no files to upload.
        WorkflowContractError: If the workflow comes from a Data Commons Platform
            stack dcp-tools can't start, or its definition cannot be read.
        IngestionInProgressError: If executions of the workflow started earlier
            were still running after `INGESTION_TIMEOUT_SECONDS`. Nothing is
            synced or started.
        IngestionFailedError: If the workflow failed or was cancelled.
        TimeoutError: If the workflow had not finished after
            `INGESTION_TIMEOUT_SECONDS`. It keeps running.
    """
    # dcp-tools uploads from local disk.
    if bundle.protocol not in ("", "file"):
        with tempfile.TemporaryDirectory() as staging_dir:
            bundle.fs.get(f"{bundle.path}/", staging_dir, recursive=True)
            log.info(f"Downloaded {bundle} to {staging_dir}")
            return ingest_bundle(
                UPath(staging_dir), import_name=import_name, settings=settings, log=log
            )
    directory = Path(bundle.path)
    # Syncing nothing would leave the folder as it was, and the ingestion would
    # then publish the previous bundle as if it were this one. dcp-tools uploads
    # only these file types and skips everything else in the bundle.
    if not any(
        path.is_file() and path.suffix in {".csv", ".json", ".mcf"}
        for path in directory.rglob("*")
    ):
        raise ValueError(f"Found no bundle to ingest at {bundle}")
    # Before the sync, so nothing uploads to a stack dcp-tools can't ingest into.
    check_ingestion_workflow_contract(settings)
    # Before the sync too, which would replace files a running ingestion reads.
    deadline = time.monotonic() + INGESTION_TIMEOUT_SECONDS
    _wait_for_active_executions(settings, deadline=deadline, log=log)

    folder = f"{settings.gcs_input_folder_path}/{import_name}"
    bucket = get_gcs_client(
        settings.gcp_credentials, project=settings.gcp_project_id
    ).bucket(settings.gcs_bucket_name)
    sync_directory_to_gcs(bucket, directory, gcs_folder_name=folder)
    destination = f"gs://{settings.gcs_bucket_name}/{folder}"
    log.info(f"Synced {bundle} to {destination}")

    log.info(f"Starting the ingestion workflow for {import_name}")
    execution = run_ingestion_workflow(
        settings, imports=import_name, skip_workflow_contract_check=True
    )
    log.info(f"Waiting for {execution} to finish")
    final = wait_for_ingestion(settings, execution, timeout=INGESTION_TIMEOUT_SECONDS)
    if final.state != "SUCCEEDED":
        steps = ", ".join(final.current_steps) or "no step"
        reason = f": {final.error}" if final.error else ""
        raise IngestionFailedError(
            f"Ingestion of {import_name} ended {final.state} at {steps}{reason}"
        )
    log.info(f"Ingested {import_name}")
    return destination
