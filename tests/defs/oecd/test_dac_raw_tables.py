from pathlib import Path
from typing import Literal

import dagster as dg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from upath import UPath

from dfo_pipelines.defs.oecd.dac1.assets import oecd_dac1_raw_tables
from dfo_pipelines.defs.oecd.dac2a.assets import oecd_dac2a_raw_tables
from dfo_pipelines.defs.oecd.dac2b.assets import oecd_dac2b_raw_tables
from dfo_pipelines.extraction.oecd import fetch_bulk_file
from dfo_pipelines.resources.warehouse import DuckDBWarehouseResource
from tests.helpers import load_raw_tables, write_landing_directory
from tests.oecd_hosts import FILE_HOST, BulkFile, OecdHosts, zipped_csv

VERSION = "0x8DF2533665E7CB7"

DAC1_COLUMNS = [
    *("donor_code", "donor_name", "part_code", "part_name"),
    *("AIDTYPE", "FLOWS", "AMOUNTTYPE", "Year", "Value"),
]
DAC2_COLUMNS = [
    *("recipient_code", "recipient_name", "donor_code", "donor_name"),
    *("part_code", "part_name", "AIDTYPE", "DATATYPE", "Year", "Value"),
]


@pytest.mark.parametrize(
    ("dataset", "raw_tables", "columns"),
    [
        ("dac1", oecd_dac1_raw_tables, DAC1_COLUMNS),
        ("dac2a", oecd_dac2a_raw_tables, DAC2_COLUMNS),
        ("dac2b", oecd_dac2b_raw_tables, DAC2_COLUMNS),
    ],
)
def test_dac_raw_tables_load_a_converted_file_as_one_under_the_published_names(
    dataset: Literal["dac1", "dac2a", "dac2b"],
    raw_tables: dg.AssetsDefinition,
    columns: list[str],
    tmp_path: Path,
    oecd_hosts: OecdHosts,
) -> None:
    """Test a file as oda_reader converts it loads the same rows, under the same column
    names, as one landed under the names the OECD publishes"""
    published = pq.read_table(
        Path(__file__).parent / dataset / "fixtures" / "data.parquet"
    )
    csv = published.to_pandas().to_csv(sep="|", index=False)
    url = f"{FILE_HOST}{dataset}.zip"
    oecd_hosts.publish(url, BulkFile(zipped_csv(csv), VERSION), dataset=dataset)
    converted = tmp_path / "converted.parquet"
    fetch_bulk_file(UPath(converted), dataset=dataset, observed_version=VERSION)
    warehouse = DuckDBWarehouseResource(database=str(tmp_path / "database.duckdb"))

    def load(name: str, table: pa.Table) -> list[list[object]]:
        directory = write_landing_directory(tmp_path / name, tables={dataset: table})
        load_raw_tables(raw_tables, warehouse=warehouse, directory=directory)
        rows = warehouse.get_rows(f"oecd_{dataset}.raw_{dataset}")
        return [[row[column] for column in columns] for row in rows]

    loaded = load("converted", pq.read_table(converted))
    assert loaded
    assert loaded == load("published", published)
