import json
import logging
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import patch

import dagster as dg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from upath import UPath

from dfo_pipelines.defs.iati.assets import (
    export_iati_bundle,
    iati_bulk_data_landing,
    iati_bulk_data_raw_tables,
    iati_bulk_data_source,
    iati_tables_landing,
    iati_tables_raw_tables,
    iati_tables_source,
)
from dfo_pipelines.extraction.iati import (
    DATASETS_INDEX_URL,
    REPORTING_ORGS_INDEX_URL,
    TABLES,
    TABLES_ZIP_URL,
)
from dfo_pipelines.extraction.metadata import read_extraction_metadata
from dfo_pipelines.resources.warehouse import DuckDBWarehouseResource
from tests.helpers import (
    check_outcomes,
    landed_directory,
    materialization,
    materialize_landing,
    record_observation,
    warehouse_with_tables,
)

ETAG = '"zip-etag"'

INDEX_ETAGS = {
    DATASETS_INDEX_URL: '"datasets-etag"',
    REPORTING_ORGS_INDEX_URL: '"reporting-orgs-etag"',
}


def _read_etag(client, url: str) -> str:
    return {TABLES_ZIP_URL: ETAG, **INDEX_ETAGS}[url]


def _observe(source: dg.SourceAsset) -> dg.ObserveResult:
    observe = source.observe_fn
    assert observe is not None
    with patch("dfo_pipelines.defs.iati.assets.read_etag", _read_etag):
        result = observe()
    assert isinstance(result, dg.ObserveResult)
    return result


def _record_observation(instance: dg.DagsterInstance, source: dg.SourceAsset) -> None:
    """Observe the source and record the observation, as its tick does"""
    result = _observe(source)
    assert result.data_version is not None
    assert result.metadata is not None
    metadata = {}
    for key, value in result.metadata.items():
        assert isinstance(value, dg.MetadataValue)
        metadata[key] = value.value
    record_observation(
        instance,
        source,
        data_version=result.data_version.value,
        metadata=metadata,
    )


def _fetch_tables(client, *, etag: str, directory: UPath) -> datetime:
    for table in TABLES:
        pq.write_table(pa.table({"id": ["a"]}), directory / f"{table}.parquet")
    return datetime(2026, 12, 1, 15, 29, 13, tzinfo=UTC)


def _fetch_bulk_data(*, empty: str | None = None):
    """A stand-in for `fetch_bulk_data` writing a one-entry list to each index's
    parquet, or none to the index named `empty`"""

    def fetch_bulk_data(
        client, *, datasets_etag: str, reporting_orgs_etag: str, directory: UPath
    ) -> datetime:
        for name in ("datasets", "reporting_orgs"):
            entries = [] if name == empty else ["entry"]
            pq.write_table(
                pa.table({"id": pa.array(entries, pa.string())}),
                directory / f"{name}.parquet",
            )
        return datetime(2026, 12, 2, 8, 51, 41, tzinfo=UTC)

    return fetch_bulk_data


def _materialize_tables(tmp_path: Path) -> tuple[dg.ExecuteInProcessResult, list[str]]:
    """Land the observed snapshot, returning the ETags `fetch_tables` was given"""
    instance = dg.DagsterInstance.ephemeral()
    _record_observation(instance, iati_tables_source)
    etags: list[str] = []

    def record_etag(client, *, etag: str, directory: UPath) -> datetime:
        etags.append(etag)
        return _fetch_tables(client, etag=etag, directory=directory)

    with patch("dfo_pipelines.defs.iati.assets.fetch_tables", record_etag):
        result = materialize_landing(iati_tables_landing, tmp_path, instance=instance)
    return result, etags


def _materialize_bulk_data(
    tmp_path: Path, *, fetch_bulk_data=None, raise_on_error: bool = True
) -> tuple[dg.ExecuteInProcessResult, list[dict[str, str]]]:
    """Land the observed indexes, returning the ETags `fetch_bulk_data` was given"""
    instance = dg.DagsterInstance.ephemeral()
    _record_observation(instance, iati_bulk_data_source)
    fetch = fetch_bulk_data or _fetch_bulk_data()
    etags: list[dict[str, str]] = []

    def record_etags(
        client, *, datasets_etag: str, reporting_orgs_etag: str, directory: UPath
    ) -> datetime:
        etags.append({"datasets": datasets_etag, "reporting_orgs": reporting_orgs_etag})
        return fetch(
            client,
            datasets_etag=datasets_etag,
            reporting_orgs_etag=reporting_orgs_etag,
            directory=directory,
        )

    with patch("dfo_pipelines.defs.iati.assets.fetch_bulk_data", record_etags):
        result = materialize_landing(
            iati_bulk_data_landing,
            tmp_path,
            instance=instance,
            raise_on_error=raise_on_error,
        )
    return result, etags


def test_tables_source_observes_the_zips_etag() -> None:
    """Test the source versions the data by the zip's ETag, and records it with the
    zip's URL"""
    result = _observe(iati_tables_source)

    assert result.data_version == dg.DataVersion(ETAG)
    assert result.metadata == {
        "dagster/uri": dg.MetadataValue.text(TABLES_ZIP_URL),
        "etag": dg.MetadataValue.text(ETAG),
    }


def test_tables_landing_lands_the_observed_snapshot(tmp_path: Path) -> None:
    """Test the landing pins the tables to the observed ETag, writes every declared
    file, and records the tables' release date and the landed ETag in its metadata"""
    result, etags = _materialize_tables(tmp_path)

    directory = landed_directory(result)
    metadata = materialization(result).metadata
    assert etags == [ETAG]
    assert sorted(path.name for path in directory.iterdir()) == sorted(
        [*(f"{table}.parquet" for table in TABLES), "metadata.json"]
    )
    assert check_outcomes(result) == {"files_not_empty": True}
    recorded = read_extraction_metadata(UPath(directory), release_names=("source",))
    assert recorded.release_dates == {"source": date(2026, 12, 1)}
    assert metadata["etag"] == dg.TextMetadataValue(ETAG)


def test_bulk_data_source_observes_both_indexes_etags() -> None:
    """Test the source versions the data by both indexes' ETags, and records each"""
    result = _observe(iati_bulk_data_source)

    assert result.data_version == dg.DataVersion(
        '"datasets-etag";"reporting-orgs-etag"'
    )
    assert result.metadata == {
        "datasets_etag": dg.MetadataValue.text('"datasets-etag"'),
        "reporting_orgs_etag": dg.MetadataValue.text('"reporting-orgs-etag"'),
    }


def test_bulk_data_landing_lands_the_observed_indexes(tmp_path: Path) -> None:
    """Test the landing pins each index to its observed ETag, writes every declared
    file, and records the indexes' release date and the landed ETags in its
    metadata"""
    result, etags = _materialize_bulk_data(tmp_path)

    directory = landed_directory(result)
    metadata = materialization(result).metadata
    assert etags == [
        {"datasets": '"datasets-etag"', "reporting_orgs": '"reporting-orgs-etag"'}
    ]
    assert sorted(path.name for path in directory.iterdir()) == [
        "datasets.parquet",
        "metadata.json",
        "reporting_orgs.parquet",
    ]
    assert check_outcomes(result) == {"files_not_empty": True}
    recorded = read_extraction_metadata(UPath(directory), release_names=("source",))
    assert recorded.release_dates == {"source": date(2026, 12, 2)}
    assert metadata["datasets_etag"] == dg.TextMetadataValue('"datasets-etag"')
    assert metadata["reporting_orgs_etag"] == dg.TextMetadataValue(
        '"reporting-orgs-etag"'
    )


@pytest.mark.parametrize("name", ["datasets", "reporting_orgs"])
def test_bulk_data_landing_check_fails_on_an_index_with_no_entries(
    tmp_path: Path, name: str
) -> None:
    """Test the landing's file check fails when either index lists nothing"""
    result, _ = _materialize_bulk_data(
        tmp_path, fetch_bulk_data=_fetch_bulk_data(empty=name), raise_on_error=False
    )

    assert check_outcomes(result) == {"files_not_empty": False}


@pytest.mark.parametrize(
    ("materialize", "raw_tables", "metadata_table", "release_date"),
    [
        (
            _materialize_tables,
            iati_tables_raw_tables,
            "raw_tables_landing_metadata",
            date(2026, 12, 1),
        ),
        (
            _materialize_bulk_data,
            iati_bulk_data_raw_tables,
            "raw_bulk_data_landing_metadata",
            date(2026, 12, 2),
        ),
    ],
)
def test_raw_tables_record_the_landings_release_date(
    tmp_path: Path, materialize, raw_tables, metadata_table: str, release_date: date
) -> None:
    """Test each landing's raw tables read the release the landing records"""
    landing_result, _ = materialize(tmp_path)
    directory = landed_directory(landing_result)
    warehouse = DuckDBWarehouseResource(database=str(tmp_path / "database.duckdb"))
    [landing_key] = raw_tables.keys_by_input_name.values()

    @dg.asset(key=landing_key)
    def landing() -> str:
        return str(directory)

    dg.materialize([landing, raw_tables], resources={"warehouse": warehouse})

    [metadata] = warehouse.get_rows(f"iati.{metadata_table}")
    assert metadata["source_release_date"] == release_date


EXPORT_MODELS_SQL = (
    "create schema iati",
    """
    create table iati.iati_source as select
        'source/Source1' as dcid, 'Source One' as name, 'About the source.' as description,
        'https://example.org/' as url, 'example.org' as domain
    """,
    """
    create table iati.iati_dataset as select
        'dcid:dataset/Dataset1' as dcid, 'Dataset One' as name,
        'About the dataset.' as description, 'https://example.org/dataset' as url,
        'dcid:source/Source1' as is_part_of
    """,
    """
    create table iati.dc_iati_provenance as
    select * from (values
        ('pub-a', 'IATIPublisherA', ['https://example.org/a.xml']),
        ('pub-b', 'IATIPublisherB', null)
    ) as publishers (prefix, dcid, source_data_url)
    cross join (select
        'IATI data' as name,
        'dcid:source/Source1' as source,
        'dcid:dataset/Dataset1' as is_part_of,
        'https://example.org/publisher' as url,
        '2026' as partial_observation_date
    )
    """,
    """
    create table iati.dc_iati_unresolved_parties as select
        'dcid:IATIUnresolvedParty/pub-a' as dcid,
        'dcid:IATIUnresolvedParty' as type_of,
        'unidentified provider named by Publisher A (IATI)' as name
    """,
    """
    create table iati.dc_iati_statvars as select
        'dcid:Variable1' as dcid, 'Variable One' as name,
        'dcid:FinancialFlow' as population_type, 'dcid:amount' as measured_property,
        'dcid:measuredValue' as stat_type,
        'iatiTransactionType' as constraint_properties,
        'dcid:IATITransactionType3' as iati_transaction_type,
        'financingExtender,financingRecipient' as observation_properties
    """,
    """
    create table iati.dc_iati_observations as select
        'dcid:Variable1' as variable, 2025 as date,
        'dcid:IATIUnresolvedParty/pub-a' as financing_extender,
        'dcid:country/KEN' as financing_recipient, 1.5::double as value,
        'dcid:CurrencyUSD' as unit,
        'dcid:AdministrativeData' as measurement_method, 'pub-a' as prefix
    """,
)


def test_export_writes_a_folder_per_publisher_under_one_dataset(
    tmp_path: Path,
) -> None:
    """Test each publisher gets its provenance, observations only where it has
    some, and the Dataset alone carries the conversion recipe"""
    out_dir = UPath(tmp_path / "bundle")
    out_dir.mkdir()
    with patch(
        "dfo_pipelines.defs.iati.assets.DOCS_DIR",
        Path(__file__).parents[2] / "data_commons" / "fixtures" / "docs",
    ):
        counts = export_iati_bundle(
            warehouse=warehouse_with_tables(tmp_path, *EXPORT_MODELS_SQL),
            out_dir=out_dir,
            log=logging.getLogger(__name__),
        )

    bundle = Path(str(out_dir))
    assert sorted(
        path.relative_to(bundle).as_posix() for path in bundle.rglob("*.*")
    ) == [
        "config.json",
        "custom_nodes.mcf",
        "provenance.mcf",
        "pub-a/observations.csv",
        "pub-a/provenance.mcf",
        "pub-b/provenance.mcf",
    ]
    assert counts == {"observation_count": 1, "statvar_count": 1, "provenance_count": 2}

    config = json.loads((bundle / "config.json").read_text())
    assert config["includeInputSubdirs"] is True
    assert [
        (entry["pattern"], entry["provenance"]) for entry in config["inputFiles"]
    ] == [
        ("pub-a/provenance.mcf", "dcid:provenance/IATIPublisherA"),
        ("pub-a/observations.csv", "dcid:provenance/IATIPublisherA"),
        ("pub-b/provenance.mcf", "dcid:provenance/IATIPublisherB"),
        ("*.mcf", "dcid:provenance/IATI"),
    ]
    # The loader rejects a file with a column its entry neither maps nor ignores.
    for entry in config["inputFiles"]:
        if entry["pattern"].endswith(".csv"):
            header = (bundle / entry["pattern"]).read_text().splitlines()[0]
            assert set(header.split(",")) <= {
                *entry["columnMappings"].values(),
                *entry.get("ignoreColumns", []),
            }

    root_nodes = (bundle / "provenance.mcf").read_text()
    assert (
        "conversionRecipe: dcid:ConversionRecipeDAC"
        in root_nodes.split("Node: dcid:dataset/Dataset1")[1].split("\n\n")[0]
    )
    for prefix in ("pub-a", "pub-b"):
        provenance = (bundle / prefix / "provenance.mcf").read_text()
        assert "dataTransformationDescription: " in provenance
        assert "conversionRecipe" not in provenance
