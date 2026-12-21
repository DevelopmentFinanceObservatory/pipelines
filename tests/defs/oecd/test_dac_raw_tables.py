import io
import zipfile
from collections.abc import Callable, Iterator
from datetime import date
from pathlib import Path
from typing import Literal

import dagster as dg
import oda_reader
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from oda_reader.dac1 import DAC1_BULK_LABEL
from oda_reader.dac2a import DAC2A_BULK_LABEL
from oda_reader.dac2b import DAC2B_BULK_LABEL
from requests.adapters import HTTPAdapter
from upath import UPath
from urllib3 import HTTPResponse

from dfo_pipelines.defs.oecd.dac1.assets import oecd_dac1_raw_tables
from dfo_pipelines.defs.oecd.dac2a.assets import oecd_dac2a_raw_tables
from dfo_pipelines.defs.oecd.dac2b.assets import oecd_dac2b_raw_tables
from dfo_pipelines.extraction.oecd import fetch_bulk_file
from dfo_pipelines.resources.warehouse import DuckDBWarehouseResource
from tests.helpers import load_raw_tables, write_landing_directory

BULK_FILE_URL = "https://webfs-dcd.oecd.org/data.zip"
VERSION = "0x8DF2533665E7CB7"

DAC1_COLUMNS = [
    *("donor_code", "donor_name", "part_code", "part_name"),
    *("AIDTYPE", "FLOWS", "AMOUNTTYPE", "Year", "Value"),
]
DAC2_COLUMNS = [
    *("recipient_code", "recipient_name", "donor_code", "donor_name"),
    *("part_code", "part_name", "AIDTYPE", "DATATYPE", "Year", "Value"),
]


@pytest.fixture
def publish(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Iterator[Callable[[str, pa.Table], None]]:
    """Publish a table as the OECD does a DAC bulk file, a zipped CSV under a label in
    the dataflow annotations, on hosts faked below the installed oda_reader"""
    oda_reader.set_cache_dir(tmp_path / "oda_reader")
    monkeypatch.setenv("ODA_READER_BULK_MIRROR", "off")
    monkeypatch.setattr(oda_reader.API_RATE_LIMITER, "wait", lambda: None)

    def publish(label: str, table: pa.Table) -> None:
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("data.csv", table.to_pandas().to_csv(sep="|", index=False))
        annotations = (
            f'<AnnotationText xml:lang="en">{label}|{BULK_FILE_URL}</AnnotationText>'
        )

        def send(
            adapter: HTTPAdapter, request: requests.PreparedRequest, **_: object
        ) -> requests.Response:
            # oda_reader adds a query to get past the OECD's cache, which its server ignores.
            is_file = (request.url or "").partition("?")[0] == BULK_FILE_URL
            return adapter.build_response(
                request,
                HTTPResponse(
                    body=io.BytesIO(
                        buffer.getvalue() if is_file else annotations.encode()
                    ),
                    headers={
                        "ETag": VERSION,
                        "Last-Modified": "Tue, 07 Jul 2026 13:06:08 GMT",
                    }
                    if is_file
                    else {},
                    status=200,
                    preload_content=False,
                ),
            )

        monkeypatch.setattr(HTTPAdapter, "send", send)

    yield publish
    oda_reader.reset_cache_dir()


@pytest.mark.parametrize(
    ("dataset", "label", "raw_tables", "columns"),
    [
        ("dac1", DAC1_BULK_LABEL, oecd_dac1_raw_tables, DAC1_COLUMNS),
        ("dac2a", DAC2A_BULK_LABEL, oecd_dac2a_raw_tables, DAC2_COLUMNS),
        ("dac2b", DAC2B_BULK_LABEL, oecd_dac2b_raw_tables, DAC2_COLUMNS),
    ],
)
def test_a_dac_file_the_installed_oda_reader_delivers_loads_as_published(
    dataset: Literal["dac1", "dac2a", "dac2b"],
    label: str,
    raw_tables: dg.AssetsDefinition,
    columns: list[str],
    tmp_path: Path,
    publish: Callable[[str, pa.Table], None],
) -> None:
    """Test the contract with oda_reader that the other tests stub: it gives the
    version and date the OECD sends with a file, and converts the file to columns that
    load the same rows as a file landed under the published names"""
    published = pq.read_table(
        Path(__file__).parent / dataset / "fixtures" / "data.parquet"
    )
    publish(label, published)
    landed = tmp_path / "landed.parquet"

    fetched = fetch_bulk_file(UPath(landed), dataset=dataset, observed_version=VERSION)

    assert fetched.release_dates == {"source": date(2026, 7, 7)}
    warehouse = DuckDBWarehouseResource(database=str(tmp_path / "database.duckdb"))

    def load(name: str, table: pa.Table) -> list[list[object]]:
        directory = write_landing_directory(tmp_path / name, tables={dataset: table})
        load_raw_tables(raw_tables, warehouse=warehouse, directory=directory)
        rows = warehouse.get_rows(f"oecd_{dataset}.raw_{dataset}")
        return [[row[column] for column in columns] for row in rows]

    loaded = load("converted", pq.read_table(landed))
    assert loaded
    assert loaded == load("published", published)
