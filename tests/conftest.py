from collections.abc import Iterator
from datetime import datetime, tzinfo
from pathlib import Path
from unittest.mock import PropertyMock, patch
from uuid import uuid4

import dagster as dg
import oda_reader
import pytest
from dagster._core.execution.context.invocation import DirectOpExecutionContext
from requests.adapters import HTTPAdapter
from upath import UPath

from dfo_pipelines.resources.knowledge_graph import KnowledgeGraphResource
from tests.helpers import DOWNLOADED_AT
from tests.oecd_hosts import OecdHosts


@pytest.fixture
def knowledge_graph() -> KnowledgeGraphResource:
    """Knowledge graph a test hands an ingestion, never reached"""
    return KnowledgeGraphResource(
        project_id="test-project",
        region="test-region",
        bucket_name="test-bucket",
        workflow_name="test-workflow",
    )


@pytest.fixture(scope="session", autouse=True)
def local_environment() -> Iterator[None]:
    """Load definitions for the local environment, whatever the shell holds"""
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setenv("DFO_ENVIRONMENT", "local")
        yield


@pytest.fixture(autouse=True)
def direct_invocation_run() -> Iterator[None]:
    """Give a directly invoked asset a run, as `build_asset_context` sets none"""
    with patch.object(
        DirectOpExecutionContext,
        "dagster_run",
        new_callable=PropertyMock,
        return_value=dg.DagsterRun(job_name="direct", run_id="direct-run"),
    ):
        yield


@pytest.fixture
def download_clock() -> Iterator[None]:
    """Stamp landing downloads with DOWNLOADED_AT, in the zone each reading names"""

    def now(tz: tzinfo) -> datetime:
        return DOWNLOADED_AT.astimezone(tz)

    with patch("dfo_pipelines.orchestration.landing.datetime") as mock_datetime:
        mock_datetime.now.side_effect = now
        yield


@pytest.fixture(params=["local", "memory"])
def landing_directory(request: pytest.FixtureRequest, tmp_path: Path) -> UPath:
    """A fetch's landing directory, on local disk and on an object store"""
    if request.param == "local":
        return UPath(tmp_path)
    return UPath(f"memory://{uuid4().hex}/landing")


@pytest.fixture
def oecd_hosts(
    monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[OecdHosts]:
    """The hosts the installed oda_reader reads, faked below `requests`, with a shared
    cache of the test's own"""
    # oda_reader keeps a manifest for five minutes by the mirror's URL.
    hosts = OecdHosts(mirror=f"https://mirror.test/{uuid4().hex}/")
    monkeypatch.setenv("ODA_READER_BULK_MIRROR", hosts.mirror)
    monkeypatch.setattr(
        HTTPAdapter,
        "send",
        lambda adapter, request, **options: hosts.send(adapter, request, **options),
    )
    monkeypatch.setattr("oda_reader._http_primitives._CACHE_ENABLED", False)
    monkeypatch.setattr(oda_reader.API_RATE_LIMITER, "wait", lambda: None)
    oda_reader.set_cache_dir(tmp_path_factory.mktemp("oda_reader"))
    yield hosts
    oda_reader.reset_cache_dir()
