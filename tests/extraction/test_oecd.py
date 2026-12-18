from datetime import date
from http import HTTPStatus
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import oda_reader
import pyarrow.parquet as pq
import pytest
from upath import UPath

from dfo_pipelines.extraction.oecd import (
    DAC_COLUMN_RENAMES,
    fetch_bulk_file,
    fetch_label_release_date,
    observed_release_date,
    parse_release_date,
    resolve_bulk_file,
)
from dfo_pipelines.resources.warehouse import DuckDBWarehouseResource
from tests.oecd_hosts import FILE_HOST, BulkFile, OecdHosts, zipped_csv

# Stand-in for a resolved bulk-download URL: never fetched, the GET is mocked.
BULK_FILE_URL = "https://webfs-dcd.oecd.org/data/dac1/DAC1.parquet"

FLOW_URL = "https://sdmx.oecd.org/public/rest/dataflow/OECD.DCD.FSD/DSD_DAC1@DF_DAC1"


def test_parse_release_date_reads_the_date_from_the_release_id() -> None:
    """Test the publication date is read out of a vYYYYMMDD release id"""
    assert parse_release_date("v20260801", label="CRS") == date(2026, 8, 1)


def test_parse_release_date_reads_the_date_from_a_same_day_republish_id() -> None:
    """Test a vYYYYMMDD-N same-day republish id resolves to the bare date

    oda_reader appends a within-day sequence number when OECD republishes a
    bulk file twice in the same day; it carries no date information of its
    own, so it must resolve to the same date as the bare id.
    """
    assert parse_release_date("v20260801-1", label="CRS") == date(2026, 8, 1)


@pytest.mark.parametrize(
    "release_id",
    ["20260801", "v2026080", "vYYYYMMDD", "v20260801\n"],
    ids=["no prefix", "wrong length", "not digits", "trailing newline"],
)
def test_parse_release_date_raises_when_the_release_id_carries_no_date(
    release_id: str,
) -> None:
    """Test a changed release id format fails rather than recording a wrong release date"""
    with pytest.raises(ValueError, match="CRS release id carries no release date"):
        parse_release_date(release_id, label="CRS")


def _label_release(release_id: str | None):
    """Patch the annotation label lookup oda_reader makes"""
    return patch(
        "dfo_pipelines.extraction.oecd.label_release",
        autospec=True,
        return_value=release_id,
    )


def test_fetch_label_release_date_reads_the_label_bypassing_the_cache() -> None:
    """Test the release date comes from the annotation label, read past oda_reader's
    annotation cache"""
    with _label_release("v20260801-1") as lookup:
        assert fetch_label_release_date("crs") == date(2026, 8, 1)

    lookup.assert_called_once_with("crs", refresh=True)


@pytest.mark.parametrize("release_id", [None, "0x8DF2533665E7CB7"])
def test_fetch_label_release_date_raises_when_the_label_carries_no_date(
    release_id: str | None,
) -> None:
    """Test a label with no dated release id refuses rather than guessing"""
    with (
        _label_release(release_id),
        pytest.raises(ValueError, match="carries no release"),
    ):
        fetch_label_release_date("crs")


def test_observed_release_date_raises_when_the_observation_recorded_none() -> None:
    """Test an observation made before its source recorded release dates is refused"""
    with pytest.raises(ValueError, match="observe the source again"):
        observed_release_date({"version": "0x8DF2533665E7CB7"}, key="release_date")


def _version_lookup(version: str | None):
    """Patch the bulk file lookup oda_reader makes"""
    return patch(
        "dfo_pipelines.extraction.oecd.get_bulk_file_url_with_version",
        autospec=True,
        return_value=(BULK_FILE_URL, version),
    )


def test_resolve_bulk_file_returns_the_url_and_version_bypassing_the_cache() -> None:
    """Test the bulk file is looked up by flow and label, bypassing oda_reader's
    annotation cache so a daily observation sees a republish"""
    with _version_lookup("0x8DEDC2882EAC20B") as lookup:
        assert resolve_bulk_file(flow_url=FLOW_URL, label="DAC1 full dataset") == (
            BULK_FILE_URL,
            "0x8DEDC2882EAC20B",
        )

    lookup.assert_called_once_with(
        flow_url=FLOW_URL, label="DAC1 full dataset", bypass_annotation_cache=True
    )


def test_resolve_bulk_file_raises_without_a_version() -> None:
    """Test a lookup with no version token raises, since nothing could gate a rerun"""
    with (
        _version_lookup(None),
        pytest.raises(ValueError, match="Bulk file version check"),
    ):
        resolve_bulk_file(flow_url=FLOW_URL, label="DAC1 full dataset")


VERSION = "0x8DF2533665E7CB7"
OTHER_VERSION = "0x8DEDC2882EAC20B"

DAC1_URL = f"{FILE_HOST}DAC1.zip"
DAC1_HEADER = (
    "DONOR|Donor|PART|Part|AIDTYPE|Aid type|FLOWS|Fund flows|AMOUNTTYPE|Amount type"
    "|TIME|Year|Value|Flags\n"
)


def _dac1_file(value: float) -> bytes:
    """A DAC1 bulk file of one row"""
    return zipped_csv(
        f"{DAC1_HEADER}4|France|1|Part I|1010|ODA|1140|Net|A|Current|2024|2024|{value}|\n"
    )


OBSERVED_FILE = _dac1_file(1.5)
OTHER_FILE = _dac1_file(9.5)


def test_fetch_bulk_file_lands_a_dac_file_as_oda_reader_converts_it(
    landing_directory: UPath, oecd_hosts: OecdHosts
) -> None:
    """Test a DAC file is landed under oda_reader's column names, is dated by its
    Last-Modified date, and leaves nothing in oda_reader's shared cache"""
    oecd_hosts.publish(DAC1_URL, BulkFile(OBSERVED_FILE, VERSION))
    file_path = landing_directory / "dac1.parquet"

    release_dates, metadata = fetch_bulk_file(
        file_path, dataset="dac1", observed_version=VERSION
    )

    with file_path.open("rb") as handle:
        landed = pq.read_table(handle)
    assert landed.to_pylist() == [
        {
            "donor_code": 4,
            "donor_name": "France",
            "part_code": 1,
            "part_name": "Part I",
            "aidtype_code": 1010,
            "aid_type": "ODA",
            "flows_code": 1140,
            "fund_flows": "Net",
            "amounttype_code": "A",
            "amount_type": "Current",
            "year": 2024,
            "value": 1.5,
            "flags": None,
        }
    ]
    assert release_dates == {"source": date(2026, 7, 7)}
    assert metadata == {"version": VERSION}
    assert oda_reader.cache_info() == []


def test_fetch_bulk_file_refuses_an_older_file_cached_from_another_url(
    tmp_path: Path, oecd_hosts: OecdHosts
) -> None:
    """Test a 404 on the URL observed lands nothing, though the shared cache holds an
    older file at the URL the annotations then list, and the release observed at a
    third"""
    older_url, earlier_url = f"{FILE_HOST}older.zip", f"{FILE_HOST}earlier.zip"
    oecd_hosts.publish(older_url, BulkFile(OTHER_FILE, OTHER_VERSION))
    oda_reader.scan("dac1")
    oecd_hosts.publish(earlier_url, BulkFile(OBSERVED_FILE, VERSION))
    oda_reader.scan("dac1")
    oecd_hosts.publish(
        DAC1_URL,
        BulkFile(OBSERVED_FILE, VERSION, download_status=HTTPStatus.NOT_FOUND),
    )
    oecd_hosts.annotated_after_404 = older_url

    with pytest.raises(ValueError, match=f"delivered is {OTHER_VERSION}"):
        fetch_bulk_file(
            UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
        )

    assert list(tmp_path.iterdir()) == []


def test_fetch_bulk_file_does_not_download_another_release(
    tmp_path: Path, oecd_hosts: OecdHosts
) -> None:
    """Test a file republished since the observation is refused before the download"""
    oecd_hosts.publish(DAC1_URL, BulkFile(OTHER_FILE, OTHER_VERSION))

    with pytest.raises(ValueError, match=f"available is {OTHER_VERSION}"):
        fetch_bulk_file(
            UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
        )

    assert oecd_hosts.downloads == []


def test_fetch_bulk_file_lands_the_release_observed_when_the_version_request_fails(
    tmp_path: Path, oecd_hosts: OecdHosts
) -> None:
    """Test a version request the OECD answers with a server error leaves the decision
    to the version delivered"""
    oecd_hosts.publish(
        DAC1_URL,
        BulkFile(OBSERVED_FILE, VERSION, probe_status=HTTPStatus.SERVICE_UNAVAILABLE),
    )

    fetch_bulk_file(
        UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
    )

    assert (tmp_path / "dac1.parquet").exists()


@pytest.mark.parametrize("delivered_by", ["the OECD", "the mirror"])
def test_fetch_bulk_file_refuses_another_release_delivered(
    tmp_path: Path, oecd_hosts: OecdHosts, delivered_by: str
) -> None:
    """Test another release delivered after the OECD announced the one observed lands
    nothing, whether republished in between or an older copy of the mirror's"""
    file = BulkFile(OTHER_FILE, VERSION, delivered=OTHER_VERSION)
    if delivered_by == "the mirror":
        file.download_status = HTTPStatus.FORBIDDEN
        oecd_hosts.mirrored[DAC1_URL] = BulkFile(OTHER_FILE, OTHER_VERSION)
    oecd_hosts.publish(DAC1_URL, file)

    with pytest.raises(ValueError, match=f"delivered is {OTHER_VERSION}"):
        fetch_bulk_file(
            UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
        )

    assert list(tmp_path.iterdir()) == []


def _refuse_requests(hosts: OecdHosts) -> None:
    """Publish the DAC1 file where the OECD refuses its probe and its download"""
    hosts.publish(
        DAC1_URL,
        BulkFile(
            OBSERVED_FILE,
            VERSION,
            probe_status=HTTPStatus.FORBIDDEN,
            download_status=HTTPStatus.FORBIDDEN,
        ),
    )


def test_fetch_bulk_file_lands_the_mirror_copy_of_the_release_observed(
    tmp_path: Path, oecd_hosts: OecdHosts
) -> None:
    """Test the mirror's copy is landed when the OECD refuses its requests and the
    copy is the release observed"""
    _refuse_requests(oecd_hosts)
    oecd_hosts.mirrored[DAC1_URL] = BulkFile(OBSERVED_FILE, VERSION)
    file_path = tmp_path / "dac1.parquet"

    release_dates, _ = fetch_bulk_file(
        UPath(file_path), dataset="dac1", observed_version=VERSION
    )

    assert pq.read_table(file_path).column("value").to_pylist() == [1.5]
    assert release_dates == {"source": date(2026, 7, 7)}


def test_fetch_bulk_file_refuses_the_mirror_copy_of_another_release(
    tmp_path: Path, oecd_hosts: OecdHosts
) -> None:
    """Test the mirror's copy of another release is refused when the OECD refuses its
    requests"""
    _refuse_requests(oecd_hosts)
    oecd_hosts.mirrored[DAC1_URL] = BulkFile(OTHER_FILE, OTHER_VERSION)

    with pytest.raises(ValueError, match=f"available is {OTHER_VERSION}"):
        fetch_bulk_file(
            UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
        )

    assert list(tmp_path.iterdir()) == []


def test_fetch_bulk_file_refuses_a_file_it_cannot_date(
    tmp_path: Path, oecd_hosts: OecdHosts
) -> None:
    """Test a file delivered without a Last-Modified date lands nothing"""
    oecd_hosts.publish(DAC1_URL, BulkFile(OBSERVED_FILE, VERSION, last_modified=None))

    with pytest.raises(ValueError, match="without a Last-Modified date"):
        fetch_bulk_file(
            UPath(tmp_path / "dac1.parquet"), dataset="dac1", observed_version=VERSION
        )

    assert list(tmp_path.iterdir()) == []


OECD_TESTS = Path(__file__).parents[1] / "defs" / "oecd"
DAC2_COLUMNS = {"recipient_code", "donor_code", "part_code", "AIDTYPE", "DATATYPE"}


@pytest.mark.parametrize(
    ("dataset", "code_columns"),
    [
        ("dac1", {"donor_code", "AIDTYPE", "FLOWS", "AMOUNTTYPE"}),
        ("dac2a", DAC2_COLUMNS),
        ("dac2b", DAC2_COLUMNS),
    ],
)
def test_dac_column_renames_load_both_landing_formats_into_the_same_columns(
    dataset: Literal["dac1", "dac2a", "dac2b"],
    code_columns: set[str],
    tmp_path: Path,
    oecd_hosts: OecdHosts,
) -> None:
    """Test a file as oda_reader converts it loads the rows a file landed under the
    published names does, in the columns staging reads"""
    published = OECD_TESTS / dataset / "fixtures" / "data.parquet"
    url = f"{FILE_HOST}{dataset}.zip"
    csv = pq.read_table(published).to_pandas().to_csv(sep="|", index=False)
    oecd_hosts.publish(url, BulkFile(zipped_csv(csv), VERSION), dataset=dataset)
    converted = tmp_path / "converted.parquet"
    fetch_bulk_file(UPath(converted), dataset=dataset, observed_version=VERSION)
    warehouse = DuckDBWarehouseResource(database=str(tmp_path / "database.duckdb"))

    for table, path in (("published", published), ("converted", converted)):
        warehouse.load_parquet(
            path=str(path), schema="oecd", table=table, renames=DAC_COLUMN_RENAMES
        )

    columns = [*sorted(code_columns), "Year", "Value"]
    loaded, expected = (
        [[row[column] for column in columns] for row in warehouse.get_rows(table)]
        for table in ("oecd.converted", "oecd.published")
    )
    assert loaded == expected
    assert loaded
