import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import dagster as dg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from upath import UPath

from dfo_pipelines.defs.iati.assets import (
    OBSERVATION_CRON,
    iati_landing,
    iati_source,
)
from dfo_pipelines.extraction.iati import (
    DATASETS_INDEX_URL,
    REPORTING_ORGS_INDEX_URL,
    TABLES,
    TABLES_ZIP_URL,
    LandedTable,
    TablesSnapshot,
    TablesZipChangedError,
)
from dfo_pipelines.extraction.metadata import read_extraction_metadata
from tests.helpers import (
    check_outcomes,
    landed_directory,
    materialization,
    materialize_landing,
    record_observation,
)

ETAG = '"zip-etag"'
SNAPSHOT = TablesSnapshot(
    etag=ETAG,
    data_dump_updated_at=datetime(2026, 12, 1, 15, 29, 13, tzinfo=UTC),
    iati_tables_updated_at=datetime(2026, 12, 1, 22, 36, 43, tzinfo=UTC),
)
INDEX_CREATED = {
    DATASETS_INDEX_URL: datetime(2026, 12, 2, 8, 51, 41, tzinfo=UTC),
    REPORTING_ORGS_INDEX_URL: datetime(2026, 12, 2, 9, 5, 0, tzinfo=UTC),
}
INDEX_LISTS = {
    DATASETS_INDEX_URL: "datasets",
    REPORTING_ORGS_INDEX_URL: "reporting_orgs",
}


def _observe() -> dg.ObserveResult:
    observe = iati_source.observe_fn
    assert observe is not None
    with patch("dfo_pipelines.defs.iati.assets.read_snapshot", return_value=SNAPSHOT):
        result = observe()
    assert isinstance(result, dg.ObserveResult)
    return result


def _record_observation(instance: dg.DagsterInstance) -> None:
    """Observe the source and record the observation, as its tick does"""
    result = _observe()
    assert result.data_version is not None
    assert result.metadata is not None
    metadata = {}
    for key, value in result.metadata.items():
        assert isinstance(value, dg.MetadataValue)
        metadata[key] = value.value
    record_observation(
        instance,
        iati_source,
        data_version=result.data_version.value,
        metadata=metadata,
    )


def _land_tables(client, *, etag: str, directory: UPath) -> list[LandedTable]:
    for table in TABLES:
        pq.write_table(pa.table({"id": ["a"]}), directory / f"{table}.parquet")
    return [
        LandedTable(table=table, crc32=index, compressed_size=10, size=20)
        for index, table in enumerate(TABLES)
    ]


def _land_index(*, empty: str | None = None):
    """A stand-in for `land_index` writing a one-entry list, or none for the index
    at the `empty` URL"""

    def land_index(client, url: str, path: UPath) -> datetime:
        entries = [] if url == empty else ["entry"]
        path.write_text(json.dumps({INDEX_LISTS[url]: entries}))
        return INDEX_CREATED[url]

    return land_index


def _materialize(
    tmp_path: Path,
    *,
    land_index=None,
    land_tables=_land_tables,
    raise_on_error: bool = True,
) -> tuple[dg.ExecuteInProcessResult, list[str]]:
    """Land the observed snapshot, returning the ETags `land_tables` was given"""
    instance = dg.DagsterInstance.ephemeral()
    _record_observation(instance)
    etags: list[str] = []

    def record_etag(client, *, etag: str, directory: UPath) -> list[LandedTable]:
        etags.append(etag)
        return land_tables(client, etag=etag, directory=directory)

    with (
        patch("dfo_pipelines.defs.iati.assets.land_tables", record_etag),
        patch("dfo_pipelines.defs.iati.assets.land_index", land_index or _land_index()),
    ):
        result = materialize_landing(
            iati_landing, tmp_path, instance=instance, raise_on_error=raise_on_error
        )
    return result, etags


def test_source_is_observed_clear_of_the_tables_upload() -> None:
    """Test no observation falls in an hour the Tables upload touches, between 22:30
    and 00:30 UTC"""
    hours = {int(hour) for hour in OBSERVATION_CRON.split()[1].split(",")}

    assert hours
    assert not hours & {22, 23, 0}


def test_source_observes_the_snapshot_date_and_etag() -> None:
    """Test the source versions the data by the dump date and ETag, and records
    both with the zip's URL and the Tables upload time"""
    result = _observe()

    assert result.data_version == dg.DataVersion(f"2026-12-01T15:29:13+00:00;{ETAG}")
    assert result.metadata == {
        "dagster/uri": dg.MetadataValue.text(TABLES_ZIP_URL),
        "etag": dg.MetadataValue.text(ETAG),
        "data_dump_updated_at": dg.MetadataValue.text("2026-12-01T15:29:13+00:00"),
        "iati_tables_updated_at": dg.MetadataValue.text("2026-12-01T22:36:43+00:00"),
    }


def test_landing_lands_the_observed_snapshot_and_both_indexes(tmp_path: Path) -> None:
    """Test the landing pins the tables to the observed ETag, writes every declared
    file, and records the three release dates and the snapshot in its metadata"""
    result, etags = _materialize(tmp_path)

    directory = landed_directory(result)
    metadata = materialization(result).metadata
    assert etags == [ETAG]
    assert sorted(path.name for path in directory.iterdir()) == sorted(
        [
            *(f"{table}.parquet" for table in TABLES),
            "datasets_index.json",
            "reporting_orgs_index.json",
            "metadata.json",
        ]
    )
    assert check_outcomes(result) == {
        "files_not_empty": True,
        "datasets_index_lists_datasets": True,
        "reporting_orgs_index_lists_organisations": True,
    }
    recorded = read_extraction_metadata(
        UPath(directory),
        release_names=("snapshot", "datasets_index", "reporting_orgs_index"),
    )
    assert {
        name: release_date.isoformat()
        for name, release_date in recorded.release_dates.items()
    } == {
        "snapshot": "2026-12-01",
        "datasets_index": "2026-12-02",
        "reporting_orgs_index": "2026-12-02",
    }
    assert metadata["etag"] == dg.TextMetadataValue(ETAG)
    assert metadata["data_dump_updated_at"] == dg.TextMetadataValue(
        "2026-12-01T15:29:13+00:00"
    )
    assert metadata["iati_tables_updated_at"] == dg.TextMetadataValue(
        "2026-12-01T22:36:43+00:00"
    )
    assert metadata["datasets_index_created"] == dg.TextMetadataValue(
        "2026-12-02T08:51:41+00:00"
    )
    assert metadata["reporting_orgs_index_created"] == dg.TextMetadataValue(
        "2026-12-02T09:05:00+00:00"
    )
    assert metadata["tables"] == dg.JsonMetadataValue(
        {
            table: {"crc32": index, "compressed_size": 10, "size": 20}
            for index, table in enumerate(TABLES)
        }
    )


@pytest.mark.parametrize(
    ("url", "check"),
    [
        (DATASETS_INDEX_URL, "datasets_index_lists_datasets"),
        (REPORTING_ORGS_INDEX_URL, "reporting_orgs_index_lists_organisations"),
    ],
)
def test_landing_check_fails_on_an_index_with_no_entries(
    tmp_path: Path, url: str, check: str
) -> None:
    """Test each index's check fails when its own list is empty and the other
    passes"""
    result, _ = _materialize(
        tmp_path, land_index=_land_index(empty=url), raise_on_error=False
    )

    outcomes = check_outcomes(result)
    assert not outcomes[check]
    assert [name for name, passed in outcomes.items() if not passed] == [check]


def test_landing_fails_without_retries_when_the_zip_changed(tmp_path: Path) -> None:
    """Test a zip whose ETag differs from the observed one fails the landing on its
    first attempt, since a retry would meet the same changed zip"""

    def land_tables(client, *, etag: str, directory: UPath) -> list[LandedTable]:
        raise TablesZipChangedError("moved")

    result, _ = _materialize(tmp_path, land_tables=land_tables, raise_on_error=False)

    assert not result.success
    assert [event.event_type for event in result.all_events].count(
        dg.DagsterEventType.STEP_UP_FOR_RETRY
    ) == 0
    [failure] = result.get_step_failure_events()
    error = failure.step_failure_data.error
    assert error is not None
    assert error.cls_name == "Failure"
