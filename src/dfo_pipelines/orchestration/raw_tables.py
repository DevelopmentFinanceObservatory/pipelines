import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass

import dagster as dg
from upath import UPath

from dfo_pipelines.extraction.metadata import read_extraction_metadata
from dfo_pipelines.orchestration.automation import EAGER_WHEN_CHECKS_PASS
from dfo_pipelines.resources.warehouse import WarehouseResource

_RELEASE_NAME_PATTERN = re.compile(r"[a-z][a-z0-9_]*")


def raw_table_result(
    table_name: str, rows: int, *, asset_key: dg.AssetKey | None = None
) -> dg.MaterializeResult:
    """Result of loading `table_name`, with a check that it holds rows"""
    return dg.MaterializeResult(
        asset_key=asset_key,
        metadata=_table_metadata(table_name, rows),
        check_results=[
            dg.AssetCheckResult(
                asset_key=asset_key, check_name="table_not_empty", passed=(rows > 0)
            )
        ],
    )


def metadata_table_result(
    table_name: str, rows: int, *, asset_key: dg.AssetKey | None = None
) -> dg.MaterializeResult:
    """Result of loading the extraction metadata into `table_name`"""
    return dg.MaterializeResult(
        asset_key=asset_key, metadata=_table_metadata(table_name, rows)
    )


def _table_metadata(table_name: str, rows: int) -> dict[str, dg.MetadataValue]:
    return {
        "dagster/table_name": dg.MetadataValue.text(table_name),
        "dagster/row_count": dg.MetadataValue.int(rows),
    }


@dataclass(frozen=True, kw_only=True)
class RawTableSpec:
    """A file in a source's landing directory and the database table it loads into

    Attributes:
        asset: Name of the table's asset.
        file_stem: Stem of the parquet file in the landing directory.
        table: Name of the database table, in the source group's schema.
        renames: New name of each column renamed on loading, by its name in the file.
    """

    asset: str
    file_stem: str
    table: str
    renames: Mapping[str, str] | None = None


def build_raw_table_assets(
    *,
    landing: dg.AssetsDefinition,
    dataset: str,
    group: str,
    title: str,
    tables: Sequence[RawTableSpec],
    release_names: Collection[str] = ("source",),
) -> dg.AssetsDefinition:
    """Assets loading the `landing` asset into database tables

    Validates the extraction metadata's release names, loads each of `tables`, whose
    asset has a blocking check that the table holds rows, then loads the metadata into
    `raw_<dataset>_landing_metadata`, with asset `<name>_raw_landing_metadata`.

    Args:
        landing: The asset the tables load from, keyed `<name>_landing`, whose
            `<name>` prefixes the metadata asset and the op.
        dataset: Dataset of the landing, naming its metadata table.
        group: Group of the source, naming the schema.
        title: Name of the source in the descriptions, such as "OECD DAC1".
        tables: The landing directory's files and the tables they load into.
        release_names: Names of the releases the metadata records a date for.

    Raises:
        ValueError: If a release name is not lowercase letters, digits and
            underscores, starting with a letter, since it names a column in the
            metadata table.
    """
    for name in release_names:
        if not _RELEASE_NAME_PATTERN.fullmatch(name):
            raise ValueError(
                f"Invalid release name {name!r}: must match "
                f"{_RELEASE_NAME_PATTERN.pattern!r}"
            )
    landing_key = landing.key
    landing_name = landing_key.to_user_string().removesuffix("_landing")
    metadata_key = dg.AssetKey(f"{landing_name}_raw_landing_metadata")
    metadata_table = f"raw_{dataset}_landing_metadata"

    @dg.multi_asset(
        name=f"{landing_name}_raw_tables",
        specs=[
            *(
                dg.AssetSpec(
                    raw_table.asset,
                    description=f"Raw {title} table loaded from {raw_table.file_stem}.parquet",
                    group_name=group,
                    kinds={"duckdb"},
                    automation_condition=EAGER_WHEN_CHECKS_PASS,
                    deps=[landing_key],
                )
                for raw_table in tables
            ),
            dg.AssetSpec(
                metadata_key,
                description=f"Extraction metadata for the {title} raw data",
                group_name=group,
                kinds={"duckdb"},
                automation_condition=EAGER_WHEN_CHECKS_PASS,
                deps=[landing_key],
            ),
        ],
        ins={"landing_directory": dg.AssetIn(landing_key)},
        check_specs=[
            dg.AssetCheckSpec(
                name="table_not_empty", asset=raw_table.asset, blocking=True
            )
            for raw_table in tables
        ],
    )
    def raw_tables(warehouse: WarehouseResource, landing_directory: str):
        directory = UPath(landing_directory)
        try:
            metadata = read_extraction_metadata(directory, release_names=release_names)
        except FileNotFoundError as error:
            raise FileNotFoundError(
                f"{directory} was never completed; materialize "
                f"{landing_key.to_user_string()}"
            ) from error
        for raw_table in tables:
            rows = warehouse.load_parquet(
                path=str(directory / f"{raw_table.file_stem}.parquet"),
                schema=group,
                table=raw_table.table,
                renames=raw_table.renames,
            )
            yield raw_table_result(
                f"{group}.{raw_table.table}",
                rows,
                asset_key=dg.AssetKey(raw_table.asset),
            )
        rows = warehouse.load_rows(
            [metadata.as_row()], schema=group, table=metadata_table
        )
        yield metadata_table_result(
            f"{group}.{metadata_table}", rows, asset_key=metadata_key
        )

    return raw_tables
