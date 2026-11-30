import logging
from collections.abc import Iterator, Mapping
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from dcp_tools.gcp_utilities.ingestion import WorkflowContractError
from dcp_tools.gcp_utilities.settings import KGSettings
from upath import UPath

from dfo_pipelines.data_commons.ingestion import ingest_bundle
from dfo_pipelines.resources.knowledge_graph import KnowledgeGraphResource

LOG = logging.getLogger(__name__)

IMPORT_NAME = "test_import"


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
    ):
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


def test_ingest_refuses_a_bundle_neither_on_local_disk_nor_in_gcs(
    gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test a bundle elsewhere fails before reaching dcp-tools' local upload"""
    with pytest.raises(ValueError, match="local disk or in GCS"):
        ingest_bundle(
            UPath("memory://bundle"),
            import_name=IMPORT_NAME,
            settings=knowledge_graph.settings,
            log=LOG,
        )

    gcp.sync_directory_to_gcs.assert_not_called()
    gcp.run_ingestion_workflow.assert_not_called()


class FakeBlob:
    """Object in a `FakeBucket`, whose checksum stands for its contents"""

    def __init__(self, bucket: "FakeBucket", name: str, crc32c: str | None) -> None:
        self.bucket = bucket
        self.name = name
        self.crc32c = crc32c

    def rewrite(
        self, source: "FakeBlob", token: str | None = None
    ) -> tuple[str | None, int, int]:
        """Copy `source` here in two calls, as GCS does for a large object"""
        if token is None:
            return "rewrite-token", 0, 1
        self.bucket.objects[self.name] = source.crc32c
        self.bucket.copied.append(self.name)
        return None, 1, 1

    def delete(self) -> None:
        del self.bucket.objects[self.name]


class FakeBucket:
    """GCS bucket holding `objects`, by name to checksum, recording what it copies"""

    def __init__(self, name: str, objects: Mapping[str, str | None]) -> None:
        self.name = name
        self.objects = dict(objects)
        self.copied: list[str] = []

    def list_blobs(self, prefix: str | None = None) -> list[FakeBlob]:
        return [
            FakeBlob(self, name, crc32c)
            for name, crc32c in sorted(self.objects.items())
            if name.startswith(prefix or "")
        ]

    def get_blob(self, name: str) -> FakeBlob | None:
        if name not in self.objects:
            return None
        return FakeBlob(self, name, self.objects[name])

    def blob(self, name: str) -> FakeBlob:
        return FakeBlob(self, name, self.objects.get(name))


class FakeClient:
    """GCS client reaching `buckets`"""

    def __init__(self, *buckets: FakeBucket) -> None:
        self.buckets = {bucket.name: bucket for bucket in buckets}

    def bucket(self, name: str) -> FakeBucket:
        return self.buckets[name]


GCS_BUNDLE = "gs://exports/test_import/20260101T000000Z"
BUNDLE_OBJECTS: dict[str, str | None] = {
    "test_import/20260101T000000Z/config.json": "config",
    "test_import/20260101T000000Z/nodes.mcf": "nodes",
    "test_import/20260101T000000Z/observations/observations_2020.csv": "2020",
    "test_import/20260101T000000Z/report.txt": "report",
    "test_import/20260102T000000Z/config.json": "later config",
}


def connect_buckets(
    gcp: MagicMock,
    settings: KGSettings,
    *,
    bundle_objects: Mapping[str, str | None],
    folder_objects: Mapping[str, str | None],
) -> FakeBucket:
    """Give the storage client an exports bucket holding `bundle_objects` and an
    ingestion bucket holding `folder_objects`, and return the ingestion bucket"""
    ingestion = FakeBucket(settings.gcs_bucket_name, folder_objects)
    gcp.get_gcs_client.return_value = FakeClient(
        FakeBucket("exports", bundle_objects), ingestion
    )
    return ingestion


def ingest_from_gcs(settings: KGSettings) -> str:
    """Ingest `GCS_BUNDLE` into the test knowledge graph"""
    return ingest_bundle(
        UPath(GCS_BUNDLE), import_name=IMPORT_NAME, settings=settings, log=LOG
    )


def test_ingest_copies_a_gcs_bundle_into_the_import_folder_then_ingests_it(
    gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test the bundle's files, and no others, land in the import's folder under
    their names in the bundle, and the workflow ingests them"""
    settings = knowledge_graph.settings
    folder = f"{settings.gcs_input_folder_path}/{IMPORT_NAME}"

    ingestion = connect_buckets(
        gcp, settings, bundle_objects=BUNDLE_OBJECTS, folder_objects={}
    )

    destination = ingest_from_gcs(settings)

    assert ingestion.objects == {
        f"{folder}/config.json": "config",
        f"{folder}/nodes.mcf": "nodes",
        f"{folder}/observations/observations_2020.csv": "2020",
    }
    assert destination == f"gs://{settings.gcs_bucket_name}/{folder}"
    gcp.run_ingestion_workflow.assert_called_once_with(
        settings, imports=IMPORT_NAME, skip_workflow_contract_check=True
    )


def test_ingest_skips_copying_a_file_the_import_folder_holds_unchanged(
    gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test only the files whose checksums differ are copied"""
    settings = knowledge_graph.settings
    folder = f"{settings.gcs_input_folder_path}/{IMPORT_NAME}"

    ingestion = connect_buckets(
        gcp,
        settings,
        bundle_objects=BUNDLE_OBJECTS,
        folder_objects={
            f"{folder}/config.json": "config",
            f"{folder}/nodes.mcf": "earlier nodes",
        },
    )

    ingest_from_gcs(settings)

    assert sorted(ingestion.copied) == [
        f"{folder}/nodes.mcf",
        f"{folder}/observations/observations_2020.csv",
    ]
    assert ingestion.objects[f"{folder}/nodes.mcf"] == "nodes"


@pytest.mark.parametrize(
    ("bundle_crc32c", "folder_crc32c"),
    [(None, "config"), ("config", None), (None, None)],
    ids=["bundle-unhashed", "folder-unhashed", "both-unhashed"],
)
def test_ingest_copies_a_file_whose_checksum_is_missing(
    gcp: MagicMock,
    knowledge_graph: KnowledgeGraphResource,
    bundle_crc32c: str | None,
    folder_crc32c: str | None,
) -> None:
    """Test a file is copied when it can't be shown to be unchanged"""
    settings = knowledge_graph.settings
    folder = f"{settings.gcs_input_folder_path}/{IMPORT_NAME}"

    ingestion = connect_buckets(
        gcp,
        settings,
        bundle_objects={"test_import/20260101T000000Z/config.json": bundle_crc32c},
        folder_objects={f"{folder}/config.json": folder_crc32c},
    )

    ingest_from_gcs(settings)

    assert ingestion.copied == [f"{folder}/config.json"]


def test_ingest_deletes_what_else_the_import_folder_holds_and_nothing_beyond_it(
    gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test the import's folder ends holding only this bundle, and other imports'
    folders, even one whose name starts with this import's, keep theirs"""
    settings = knowledge_graph.settings
    folder = f"{settings.gcs_input_folder_path}/{IMPORT_NAME}"
    elsewhere = {
        f"{settings.gcs_input_folder_path}/other_import/config.json": "other",
        f"{folder}_old/config.json": "old",
    }

    ingestion = connect_buckets(
        gcp,
        settings,
        bundle_objects=BUNDLE_OBJECTS,
        folder_objects={
            f"{folder}/config.json": "config",
            f"{folder}/observations/observations_2019.csv": "2019",
            f"{folder}/stale.mcf": "stale",
            **elsewhere,
        },
    )

    ingest_from_gcs(settings)

    assert ingestion.objects == {
        f"{folder}/config.json": "config",
        f"{folder}/nodes.mcf": "nodes",
        f"{folder}/observations/observations_2020.csv": "2020",
        **elsewhere,
    }


@pytest.mark.parametrize(
    "bundle_objects",
    [{}, {"test_import/20260101T000000Z/report.txt": "report"}],
    ids=["empty", "only-files-not-ingested"],
)
def test_ingest_refuses_a_gcs_bundle_with_no_files(
    gcp: MagicMock,
    knowledge_graph: KnowledgeGraphResource,
    bundle_objects: dict[str, str | None],
) -> None:
    """Test an empty bundle leaves the import's folder as it was and ingests nothing"""
    settings = knowledge_graph.settings
    folder_objects = {f"{settings.gcs_input_folder_path}/{IMPORT_NAME}/a.csv": "a"}
    ingestion = connect_buckets(
        gcp, settings, bundle_objects=bundle_objects, folder_objects=folder_objects
    )

    with pytest.raises(ValueError, match="Found no bundle"):
        ingest_from_gcs(settings)

    assert ingestion.objects == folder_objects
    gcp.run_ingestion_workflow.assert_not_called()


def test_ingest_copies_nothing_when_the_workflow_contract_fails(
    gcp: MagicMock, knowledge_graph: KnowledgeGraphResource
) -> None:
    """Test a workflow from an older stack stops a GCS bundle's ingestion before any
    write to the import's folder"""
    settings = knowledge_graph.settings
    folder_objects = {f"{settings.gcs_input_folder_path}/{IMPORT_NAME}/a.csv": "a"}
    ingestion = connect_buckets(
        gcp, settings, bundle_objects=BUNDLE_OBJECTS, folder_objects=folder_objects
    )
    gcp.check_ingestion_workflow_contract.side_effect = WorkflowContractError(
        "older stack"
    )

    with pytest.raises(WorkflowContractError, match="older stack"):
        ingest_from_gcs(settings)

    assert ingestion.objects == folder_objects
    gcp.run_ingestion_workflow.assert_not_called()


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
