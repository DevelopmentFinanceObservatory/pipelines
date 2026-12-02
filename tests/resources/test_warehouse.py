from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from unittest.mock import DEFAULT, MagicMock, create_autospec
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from google.cloud import bigquery
from upath import UPath

from dfo_pipelines.resources.warehouse import (
    BigQueryWarehouseResource,
    DuckDBWarehouseResource,
    WarehouseResource,
)

COLUMNS = ("code", "name", "value")
DOWNLOADED_AT = datetime(2026, 8, 3, 23, 47, 5, tzinfo=UTC)
RELEASE_DATES = {"crs": date(2026, 8, 3), "multisystem": date(2026, 7, 15)}


@pytest.fixture(params=["duckdb"])
def warehouse(request: pytest.FixtureRequest, tmp_path: Path) -> WarehouseResource:
    """An empty warehouse of each implementation"""
    match request.param:
        case "duckdb":
            return DuckDBWarehouseResource(database=str(tmp_path / "database.duckdb"))
        case _:
            raise ValueError(request.param)


def _write(path: Path, rows: int, names: tuple[str, str, str] = COLUMNS) -> str:
    """Write a parquet file of `rows` rows with the three column `names`"""
    code, name, value = names
    pq.write_table(
        pa.table(
            {
                code: pa.array(range(rows), pa.int64()),
                name: pa.array([f"name {n}" for n in range(rows)], pa.string()),
                value: pa.array([n * 10 for n in range(rows)], pa.int64()),
            }
        ),
        path,
    )
    return str(path)


def _load_dated_rows(warehouse: WarehouseResource, tmp_path: Path) -> None:
    """Load `raw.t` with two rows for `date` 2001, out of order, and one for 2000"""
    path = tmp_path / "partitioned.parquet"
    pq.write_table(
        pa.table(
            {
                "date": [2001, 2000, 2001],
                "variable": ["b", "c", "a"],
                "value": [2, 3, 1],
            }
        ),
        path,
    )
    warehouse.load_parquet(path=str(path), schema="raw", table="t")


def test_load_parquet_loads_every_column_and_row(
    warehouse: WarehouseResource, tmp_path: Path
) -> None:
    """Test the whole file lands in the table, and the row count is returned"""
    rows = warehouse.load_parquet(
        path=_write(tmp_path / "data.parquet", 3), schema="raw", table="t"
    )

    assert rows == 3
    assert sorted(warehouse.get_rows("raw.t"), key=lambda row: row["code"]) == [
        {"code": 0, "name": "name 0", "value": 0},
        {"code": 1, "name": "name 1", "value": 10},
        {"code": 2, "name": "name 2", "value": 20},
    ]


def test_load_parquet_loads_an_empty_file_as_an_empty_table(
    warehouse: WarehouseResource, tmp_path: Path
) -> None:
    """Test a file with no rows gives an empty table with its columns, and 0"""
    rows = warehouse.load_parquet(
        path=_write(tmp_path / "empty.parquet", 0), schema="raw", table="t"
    )

    assert rows == 0
    assert isinstance(warehouse, DuckDBWarehouseResource)
    with duckdb.connect(warehouse.database) as connection:
        assert connection.sql("select * from raw.t").columns == list(COLUMNS)


def test_load_parquet_replaces_an_existing_table(
    warehouse: WarehouseResource, tmp_path: Path
) -> None:
    """Test a reload leaves only the rows of the new file"""
    warehouse.load_parquet(
        path=_write(tmp_path / "big.parquet", 5), schema="raw", table="t"
    )

    rows = warehouse.load_parquet(
        path=_write(tmp_path / "small.parquet", 2), schema="raw", table="t"
    )

    assert rows == 2
    assert len(warehouse.get_rows("raw.t")) == 2


def test_load_parquet_aliases_columns_by_position(
    warehouse: WarehouseResource, tmp_path: Path
) -> None:
    """Test renames reach columns whose names differ only by case, others keep
    their name and the order is unchanged"""
    warehouse.load_parquet(
        path=_write(tmp_path / "data.parquet", 2, ("DONOR", "Donor", "value")),
        schema="raw",
        table="t",
        renames={"DONOR": "donor_code", "Donor": "donor_name"},
    )

    assert sorted(warehouse.get_rows("raw.t"), key=lambda row: row["donor_code"]) == [
        {"donor_code": 0, "donor_name": "name 0", "value": 0},
        {"donor_code": 1, "donor_name": "name 1", "value": 10},
    ]


def test_load_rows_replaces_the_previous_rows(warehouse: WarehouseResource) -> None:
    """Test a reload leaves only the rows it was given"""
    warehouse.load_rows(
        [{"downloaded_at": DOWNLOADED_AT}, {"downloaded_at": DOWNLOADED_AT}],
        schema="raw",
        table="metadata",
    )
    later = datetime(2026, 9, 8, 11, 2, tzinfo=UTC)

    rows = warehouse.load_rows(
        [{"downloaded_at": later}], schema="raw", table="metadata"
    )

    assert rows == 1
    assert warehouse.get_rows("raw.metadata") == [{"downloaded_at": later}]


def test_load_rows_types_columns_from_their_values_in_the_order_given(
    warehouse: WarehouseResource,
) -> None:
    """Test a timezone-aware instant and a date keep their types, and the columns
    follow the row's keys"""
    row = {
        "downloaded_at": DOWNLOADED_AT,
        "multisystem_release_date": RELEASE_DATES["multisystem"],
        "crs_release_date": RELEASE_DATES["crs"],
    }

    warehouse.load_rows([row], schema="raw", table="metadata")

    [loaded] = warehouse.get_rows("raw.metadata")
    assert list(loaded.items()) == list(row.items())
    assert loaded["downloaded_at"].utcoffset() is not None
    assert type(loaded["crs_release_date"]) is date


def test_load_csv_as_strings_keeps_every_value_as_written(
    warehouse: WarehouseResource, tmp_path: Path
) -> None:
    """Test a numeric-looking column stays a string, with its leading zero"""
    path = tmp_path / "codes.csv"
    path.write_text("code,label\n007,Seven\n010,Ten\n")

    rows = warehouse.load_csv_as_strings(path=str(path), schema="raw", table="codes")

    assert rows == 2
    assert sorted(warehouse.get_rows("raw.codes"), key=lambda row: row["code"]) == [
        {"code": "007", "label": "Seven"},
        {"code": "010", "label": "Ten"},
    ]


def test_load_csv_as_strings_replaces_an_existing_table(
    warehouse: WarehouseResource, tmp_path: Path
) -> None:
    """Test a reload leaves only the rows of the new file"""
    path = tmp_path / "codes.csv"
    path.write_text("code\n1\n2\n3\n")
    warehouse.load_csv_as_strings(path=str(path), schema="raw", table="codes")
    path.write_text("code\n4\n")

    rows = warehouse.load_csv_as_strings(path=str(path), schema="raw", table="codes")

    assert rows == 1
    assert warehouse.get_rows("raw.codes") == [{"code": "4"}]


def test_write_csv_writes_each_partitions_rows_sorted_to_its_own_file(
    warehouse: WarehouseResource, tmp_path: Path
) -> None:
    """Test each value gets a file named for it holding only its rows, sorted, and
    the total row count is returned"""
    _load_dated_rows(warehouse, tmp_path)
    directory = tmp_path / "bundle"
    directory.mkdir()

    rows = warehouse.write_csv(
        "raw.t",
        directory=str(directory),
        file_stem="observations",
        partition_column="date",
    )

    assert rows == 3
    assert {path.name: path.read_text() for path in directory.iterdir()} == {
        "observations_2000.csv": "date,variable,value\n2000,c,3\n",
        "observations_2001.csv": "date,variable,value\n2001,a,1\n2001,b,2\n",
    }


@pytest.fixture
def uploaded() -> list[pa.Table]:
    """The parquet file each load from a file uploaded, in order"""
    return []


@pytest.fixture
def bigquery_client(
    monkeypatch: pytest.MonkeyPatch, uploaded: list[pa.Table]
) -> MagicMock:
    """The client every `BigQueryWarehouseResource` call opens, whose loads
    finish with no rows"""
    client = create_autospec(bigquery.Client, instance=True)
    client.__enter__.return_value = client
    client.load_table_from_uri.return_value.output_rows = 0
    client.load_table_from_file.return_value.output_rows = 0

    def read_upload(file: Any, *_: object, **__: object) -> object:
        # The file is a temporary one, gone once the call returns
        uploaded.append(pq.read_table(file))
        return DEFAULT

    client.load_table_from_file.side_effect = read_upload
    monkeypatch.setattr(BigQueryWarehouseResource, "_client", lambda _: client)
    return client


BIGQUERY_WAREHOUSE = BigQueryWarehouseResource(project="project", location="EU")


def _replaces(job_config: bigquery.LoadJobConfig, source_format: str) -> bool:
    """Whether a load with `job_config` reads `source_format` and replaces its
    table"""
    return (
        job_config.source_format == source_format
        and job_config.write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
    )


def test_bigquery_load_parquet_loads_the_file_from_its_path(
    bigquery_client: MagicMock, tmp_path: Path
) -> None:
    """Test a file without renames loads from its own path, replacing the table,
    and the job's row count is returned"""
    bigquery_client.load_table_from_uri.return_value.output_rows = 3
    path = _write(tmp_path / "data.parquet", 3)

    rows = BIGQUERY_WAREHOUSE.load_parquet(path=path, schema="raw", table="t")

    [load] = bigquery_client.load_table_from_uri.call_args_list
    assert load.args == (path, "raw.t")
    assert _replaces(load.kwargs["job_config"], bigquery.SourceFormat.PARQUET)
    assert rows == 3


def test_bigquery_load_parquet_uploads_a_copy_with_columns_renamed_by_position(
    bigquery_client: MagicMock, uploaded: list[pa.Table], tmp_path: Path
) -> None:
    """Test names differing only by case take their own new names, and every
    value and type is kept"""
    path = _write(tmp_path / "data.parquet", 2, ("DONOR", "Donor", "value"))

    BIGQUERY_WAREHOUSE.load_parquet(
        path=path,
        schema="raw",
        table="t",
        renames={"DONOR": "donor_code", "Donor": "donor_name"},
    )

    [load] = bigquery_client.load_table_from_file.call_args_list
    assert load.args[1] == "raw.t"
    assert _replaces(load.kwargs["job_config"], bigquery.SourceFormat.PARQUET)
    assert uploaded == [
        pq.read_table(path).rename_columns(["donor_code", "donor_name", "value"])
    ]


def test_bigquery_load_rows_uploads_the_rows_typed_by_their_values(
    bigquery_client: MagicMock, uploaded: list[pa.Table]
) -> None:
    """Test a timezone-aware instant and a date keep their types, and the columns
    follow the row's keys"""
    row = {
        "downloaded_at": DOWNLOADED_AT,
        "multisystem_release_date": RELEASE_DATES["multisystem"],
        "crs_release_date": RELEASE_DATES["crs"],
    }

    BIGQUERY_WAREHOUSE.load_rows([row], schema="raw", table="metadata")

    [load] = bigquery_client.load_table_from_file.call_args_list
    assert load.args[1] == "raw.metadata"
    assert _replaces(load.kwargs["job_config"], bigquery.SourceFormat.PARQUET)
    [table] = uploaded
    assert table.to_pylist() == [row]
    assert table.schema.types == [
        pa.timestamp("us", tz="UTC"),
        pa.date32(),
        pa.date32(),
    ]


def test_bigquery_load_csv_as_strings_loads_every_header_column_as_a_string(
    bigquery_client: MagicMock, tmp_path: Path
) -> None:
    """Test the header names every column, without a byte order mark, and is
    skipped as data, and a quoted cell may hold a line break"""
    path = tmp_path / "codes.csv"
    path.write_text('\ufeffcode,label\n007,"Seven\nor 7"\n', encoding="utf-8")

    BIGQUERY_WAREHOUSE.load_csv_as_strings(path=str(path), schema="raw", table="codes")

    [load] = bigquery_client.load_table_from_uri.call_args_list
    assert load.args == (str(path), "raw.codes")
    job_config = load.kwargs["job_config"]
    assert _replaces(job_config, bigquery.SourceFormat.CSV)
    assert [(field.name, field.field_type) for field in job_config.schema] == [
        ("code", "STRING"),
        ("label", "STRING"),
    ]
    assert job_config.skip_leading_rows == 1
    assert job_config.allow_quoted_newlines


def test_bigquery_load_counts_no_rows_when_the_job_reports_none(
    bigquery_client: MagicMock, tmp_path: Path
) -> None:
    """Test a finished load whose job gives no row count returns zero"""
    bigquery_client.load_table_from_uri.return_value.output_rows = None

    rows = BIGQUERY_WAREHOUSE.load_parquet(
        path=_write(tmp_path / "data.parquet", 0), schema="raw", table="t"
    )

    assert rows == 0


ROWS_BY_DATE = {
    2000: pa.table(
        {
            "date": pa.array([2000], pa.int64()),
            "day": pa.array([date(2000, 1, 2)]),
            "value": pa.array([1.5]),
            "count": pa.array([7], pa.int64()),
            "flag": pa.array([True]),
        }
    ),
    2001: pa.table(
        {
            "date": pa.array([2001, 2001], pa.int64()),
            "day": pa.array([date(2001, 3, 4), None]),
            "value": pa.array([0.1, None]),
            "count": pa.array([5, None], pa.int64()),
            "flag": pa.array([False, None]),
        }
    ),
}


def _write_from_bigquery(bigquery_client: MagicMock, directory: str) -> int:
    """Write `raw.t` from BigQuery, which returns `ROWS_BY_DATE` sorted"""
    bigquery_client.get_table.return_value = bigquery.Table(
        "project.raw.t",
        schema=[
            bigquery.SchemaField("date", "INTEGER"),
            bigquery.SchemaField("day", "DATE"),
            bigquery.SchemaField("value", "FLOAT"),
            bigquery.SchemaField("count", "INTEGER"),
            bigquery.SchemaField("flag", "BOOLEAN"),
        ],
    )
    values = MagicMock()
    values.result.return_value = [
        bigquery.Row((value,), {"date": 0}) for value in ROWS_BY_DATE
    ]
    partitions = [
        MagicMock(**{"to_arrow.return_value": rows}) for rows in ROWS_BY_DATE.values()
    ]
    bigquery_client.query.side_effect = [values, *partitions]
    return BIGQUERY_WAREHOUSE.write_csv(
        "raw.t", directory=directory, file_stem="observations", partition_column="date"
    )


def test_bigquery_write_csv_writes_the_bytes_duckdb_writes(
    bigquery_client: MagicMock, tmp_path: Path
) -> None:
    """Test each partition is written to its own file, to a remote directory, byte for
    byte as DuckDB writes the same rows, with dates, floats, booleans and nulls in
    an integer column, and the total row count is returned"""
    duckdb_warehouse = DuckDBWarehouseResource(database=str(tmp_path / "db.duckdb"))
    pq.write_table(pa.concat_tables(ROWS_BY_DATE.values()), tmp_path / "t.parquet")
    duckdb_warehouse.load_parquet(
        path=str(tmp_path / "t.parquet"), schema="raw", table="t"
    )
    duckdb_directory = tmp_path / "duckdb"
    duckdb_directory.mkdir()
    duckdb_warehouse.write_csv(
        "raw.t",
        directory=str(duckdb_directory),
        file_stem="observations",
        partition_column="date",
    )
    bigquery_directory = UPath(f"memory://{uuid4().hex}/bundle")

    rows = _write_from_bigquery(bigquery_client, str(bigquery_directory))

    assert rows == 3
    assert {path.name: path.read_bytes() for path in bigquery_directory.iterdir()} == {
        path.name: path.read_bytes() for path in duckdb_directory.iterdir()
    }


def test_bigquery_write_csv_reads_each_partition_by_parameter_sorted_nulls_last(
    bigquery_client: MagicMock,
) -> None:
    """Test each partition's rows are selected by a typed parameter and sorted on
    every column in table order, nulls last"""
    _write_from_bigquery(bigquery_client, f"memory://{uuid4().hex}/bundle")

    [_, *reads] = bigquery_client.query.call_args_list
    for value, read in zip(ROWS_BY_DATE, reads, strict=True):
        assert read.args[0] == (
            "select * from raw.t where `date` = @value order by `date` asc nulls last,"
            " `day` asc nulls last, `value` asc nulls last, `count` asc nulls last,"
            " `flag` asc nulls last"
        )
        assert read.kwargs["job_config"].query_parameters == [
            bigquery.ScalarQueryParameter("value", "INTEGER", value)
        ]
