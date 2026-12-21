import dagster as dg
import pytest

from dfo_pipelines.definitions import defs
from dfo_pipelines.orchestration.environment import Environment, dfo_environment
from dfo_pipelines.resources.warehouse import BigQueryWarehouseResource


@pytest.mark.parametrize("environment", list(Environment))
def test_dfo_environment_reads_each_environment(
    monkeypatch: pytest.MonkeyPatch, environment: Environment
) -> None:
    """Test each environment's value selects that environment"""
    monkeypatch.setenv("DFO_ENVIRONMENT", environment.value)

    assert dfo_environment() is environment


def test_dfo_environment_fails_when_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test an unset DFO_ENVIRONMENT fails, naming the variable"""
    monkeypatch.delenv("DFO_ENVIRONMENT", raising=False)

    with pytest.raises(ValueError, match="DFO_ENVIRONMENT"):
        dfo_environment()


def test_dfo_environment_fails_when_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test an unknown DFO_ENVIRONMENT fails, naming the allowed values"""
    monkeypatch.setenv("DFO_ENVIRONMENT", "production")

    with pytest.raises(ValueError, match=r"DFO_ENVIRONMENT.*local"):
        dfo_environment()


def test_defs_bind_the_local_file_stores_to_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test the local environment keeps landing and export files under data/"""
    monkeypatch.setenv("DFO_ENVIRONMENT", Environment.LOCAL.value)

    resources = defs().resources

    assert resources is not None
    assert resources["landing_file_store"].base_path == "data/landing"
    assert resources["export_file_store"].base_path == "data/exports"


REMOTE_ENVIRONMENTS = [Environment.DEV, Environment.PROD]


@pytest.mark.parametrize("environment", REMOTE_ENVIRONMENTS)
def test_defs_bind_the_remote_landing_store_to_its_variable(
    monkeypatch: pytest.MonkeyPatch, environment: Environment
) -> None:
    """Test each remote environment reads the landing store from LANDING_STORE_URI"""
    monkeypatch.setenv("DFO_ENVIRONMENT", environment.value)

    resources = defs().resources

    assert resources is not None
    assert resources["landing_file_store"].base_path == dg.EnvVar("LANDING_STORE_URI")


@pytest.mark.parametrize("environment", REMOTE_ENVIRONMENTS)
def test_defs_bind_the_remote_export_store_to_its_variable(
    monkeypatch: pytest.MonkeyPatch, environment: Environment
) -> None:
    """Test each remote environment reads the export store from EXPORT_STORE_URI"""
    monkeypatch.setenv("DFO_ENVIRONMENT", environment.value)

    resources = defs().resources

    assert resources is not None
    assert resources["export_file_store"].base_path == dg.EnvVar("EXPORT_STORE_URI")


@pytest.mark.parametrize("environment", REMOTE_ENVIRONMENTS)
def test_defs_bind_the_remote_warehouse_to_bigquery(
    monkeypatch: pytest.MonkeyPatch, environment: Environment
) -> None:
    """Test each remote environment reads the BigQuery project and location from
    their variables"""
    monkeypatch.setenv("DFO_ENVIRONMENT", environment.value)

    resources = defs().resources

    assert resources is not None
    assert resources["warehouse"] == BigQueryWarehouseResource(
        project=dg.EnvVar("BIGQUERY_PROJECT_ID"),
        location=dg.EnvVar("BIGQUERY_LOCATION"),
    )
