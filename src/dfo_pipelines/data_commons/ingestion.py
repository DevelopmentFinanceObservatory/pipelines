"""Ingest a Data Commons import bundle into the knowledge graph.

The graph reads each import's bundle from its own folder in the ingestion
bucket, so ingesting means syncing the bundle into that folder and starting the
workflow that reads it. An ingestion rebuilds every node and edge carrying the
import's provenance and leaves the rest of the graph alone, which is why the
folder holds that import's current bundle and nothing else.
"""

import logging
from pathlib import Path, PurePosixPath

from dcp_tools.gcp_utilities.clients import get_gcs_client
from dcp_tools.gcp_utilities.ingestion import (
    check_ingestion_workflow_contract,
    run_ingestion_workflow,
)
from dcp_tools.gcp_utilities.settings import KGSettings
from dcp_tools.gcp_utilities.storage import (
    delete_bucket_files,
    list_bucket_files,
    sync_directory_to_gcs,
)
from google.cloud.storage import Blob, Bucket
from upath import UPath

# dcp-tools uploads only these file types and skips everything else in a bundle.
BUNDLE_SUFFIXES = {".csv", ".json", ".mcf"}


def ingest_bundle(
    bundle: UPath, *, import_name: str, settings: KGSettings, log: logging.Logger
) -> str:
    """Sync a bundle into the import's folder in the ingestion bucket and ingest it.

    The sync removes anything in the folder that the bundle does not contain, so
    the graph is built from what the export wrote rather than from that plus
    whatever an earlier bundle left behind. A bundle in GCS is copied within GCS,
    without passing through this machine. The workflow is only started: it runs
    on for as long as the ingestion takes, after this returns.

    Args:
        bundle: Directory the export wrote the bundle to, on local disk or in GCS.
        import_name: Name of the import, which names its folder in the bucket.
        settings: Knowledge graph the bundle is ingested into.
        log: Logger to use, e.g. an asset's `context.log`.

    Returns:
        str: URI of the folder the bundle was synced to.

    Raises:
        ValueError: If the bundle is neither on local disk nor in GCS, or holds no
            files to ingest.
        WorkflowContractError: If the workflow comes from a Data Commons Platform
            stack dcp-tools can't start, or its definition cannot be read.
    """
    if bundle.protocol not in ("", "file", "gs"):
        raise ValueError(f"The bundle must be on local disk or in GCS, not at {bundle}")
    client = get_gcs_client(settings.gcp_credentials, project=settings.gcp_project_id)
    if bundle.protocol == "gs":
        bundle_bucket, _, bundle_folder = bundle.path.partition("/")
        sources = {
            blob.name.removeprefix(f"{bundle_folder}/"): blob
            for blob in client.bucket(bundle_bucket).list_blobs(
                prefix=f"{bundle_folder}/"
            )
            if PurePosixPath(blob.name).suffix in BUNDLE_SUFFIXES
        }
        found = bool(sources)
    else:
        directory = Path(bundle.path)
        found = any(
            path.is_file() and path.suffix in BUNDLE_SUFFIXES
            for path in directory.rglob("*")
        )
    # Syncing nothing would leave the folder as it was, and the ingestion would
    # then publish the previous bundle as if it were this one.
    if not found:
        raise ValueError(f"Found no bundle to ingest at {bundle}")
    # Before the sync, so nothing uploads to a stack dcp-tools can't ingest into.
    check_ingestion_workflow_contract(settings)

    folder = f"{settings.gcs_input_folder_path}/{import_name}"
    bucket = client.bucket(settings.gcs_bucket_name)
    if bundle.protocol == "gs":
        _copy_into_folder(sources, bucket=bucket, folder=folder)
    else:
        sync_directory_to_gcs(bucket, directory, gcs_folder_name=folder)
    destination = f"gs://{settings.gcs_bucket_name}/{folder}"
    log.info(f"Synced {bundle} to {destination}")

    log.info(f"Starting the ingestion workflow for {import_name}")
    run_ingestion_workflow(
        settings, imports=import_name, skip_workflow_contract_check=True
    )
    return destination


def _copy_into_folder(sources: dict[str, Blob], *, bucket: Bucket, folder: str) -> None:
    """Copy each of `sources` into `folder` under its key, then delete what else the
    folder holds"""
    copied = set()
    for relative_name, source in sources.items():
        name = f"{folder}/{relative_name}"
        copied.add(name)
        existing = bucket.get_blob(name)
        # GCS leaves an object's hash unset in some cases, and then it can't be
        # known to be unchanged.
        if (
            existing is not None
            and source.crc32c is not None
            and existing.crc32c == source.crc32c
        ):
            continue
        # A rewrite copies large objects across locations in several calls.
        target = bucket.blob(name)
        token, _, _ = target.rewrite(source)
        while token is not None:
            token, _, _ = target.rewrite(source, token=token)

    stale = set(list_bucket_files(bucket, gcs_folder_name=folder)) - copied
    if stale:
        delete_bucket_files(bucket, sorted(stale))
