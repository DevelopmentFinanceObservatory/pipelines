"""Export a pipeline's Data Commons models as a custom import bundle.

A bundle is what Data Commons ingests: MCF files defining the nodes, CSV files
carrying the observations, and a `config.json` registering both against a
provenance. The dbt models are the interface — every column a model emits is
handed to the dcp-tools call that serialises it, so a pipeline publishes another
property by adding a column rather than by changing this module.

The module itself writes three properties onto every provenance: the pipeline
documentation from the repository's docs directory, as markdown;
`lastDataRefreshDate`, the export's UTC date, unless the provenance model supplies
one; and `conversionRecipe`, from `ExportSpec.conversion_recipe`. The recipe is a
platform contract. dfo-apis refuses to convert a series whose provenance declares no
recipe, so every export states its recipe, or that it has none, on its spec.
"""

import hashlib
import logging
import re
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from fnmatch import fnmatchcase
from itertools import permutations
from pathlib import Path
from typing import Any

import pandas as pd
from dcp_tools import CustomDataManager
from dcp_tools.custom_data.models.common import mint_dcid
from upath import UPath

from dfo_pipelines.data_commons.mcf import escape_markdown
from dfo_pipelines.resources.warehouse import WarehouseResource

# The observations are written one file per distinct value of this column. Every
# pipeline's observation model carries the observation date in `date`, so the split
# is a convention of the Data Commons layer rather than a pipeline's choice.
PARTITION_COLUMN = "date"

# Stem of an observation model's files unless its input names another; the files'
# `config.json` pattern derives from it.
OBSERVATION_FILE_STEM = "observations"

# The pipeline documentation kept in the repository, one directory per dataset.
DOCS_ROOT = Path(__file__).resolve().parents[3] / "docs"
# The documentation files every pipeline keeps in its docs directory, keyed on the
# provenance property that carries each one's text.
DOCUMENTATION_FILES = {
    "dataTransformationDescription": "transformations.md",
    "dataTransformationChangelog": "changelog.md",
}


def without_unreleased(markdown: str) -> str:
    """`markdown` without its `## Unreleased` sections, which the release to `main` dates

    The graph's readers accept only dated releases in a changelog.
    """
    sections = re.split(r"(?m)^(?=## )", markdown)
    return "".join(
        section for section in sections if not section.startswith("## Unreleased")
    )


def documentation_hash(docs_dir: Path) -> str:
    """Hex sha256 of the `DOCUMENTATION_FILES` in `docs_dir`"""
    digest = hashlib.sha256()
    for file_name in DOCUMENTATION_FILES.values():
        content = (docs_dir / file_name).read_bytes()
        # The length prefix keeps text moved between files from hashing the same.
        digest.update(len(content).to_bytes(8, "big") + content)
    return digest.hexdigest()


def documentation_properties(docs_dir: Path) -> dict[str, str]:
    """The `DOCUMENTATION_FILES` in `docs_dir` as MCF values, keyed on their property"""
    return {
        name: escape_markdown(without_unreleased((docs_dir / file_name).read_text()))
        for name, file_name in DOCUMENTATION_FILES.items()
    }


# The provenance property `ExportSpec.conversion_recipe` is written onto.
CONVERSION_RECIPE_PROPERTY = "conversionRecipe"


class ConversionRecipe(StrEnum):
    """The members of the ontology's `ConversionRecipeEnum`, as MCF references.

    dfo-apis selects the conversion tables for a series by the `conversionRecipe`
    arc on its provenance.
    """

    DAC = "dcid:ConversionRecipeDAC"
    IMF = "dcid:ConversionRecipeIMF"
    IDS = "dcid:ConversionRecipeIDS"


@dataclass(frozen=True, kw_only=True)
class ObservationInput:
    """An observation model the export writes, registered as one input file.

    Attributes:
        model: Schema-qualified name of the model holding one row per
            observation, written out as one file per distinct value of
            `PARTITION_COLUMN`.
        property_to_column: Maps a Data Commons observation property to the
            model column carrying it.
        file_stem: Stem of the files the model is written to.
    """

    model: str
    property_to_column: dict[str, str]
    file_stem: str = OBSERVATION_FILE_STEM


@dataclass(frozen=True, kw_only=True)
class ExportSpec:
    """What a pipeline supplies to export its Data Commons models as a bundle.

    Attributes:
        import_name: Name of the import, recorded in `config.json`.
        provenance_dcid: Bare token naming the provenance node, e.g.
            `OECDCreditorReportingSystem`, which dcp-tools mints to
            `dcid:provenance/<token>`.
        provenance_model: Schema-qualified name of the model holding exactly one
            row, whose columns are the provenance node's other properties.
        conversion_recipe: Recipe dfo-apis converts the export's series by,
            written onto the provenance as its `conversionRecipe`. None when the
            series are never converted, as for the conversion tables themselves.
            Required, so a new export cannot omit its recipe by accident.
        statvar_model: Schema-qualified name of the model holding one row per
            StatVar, whose columns are the variable's properties.
        observation_inputs: The observation models the export writes, each to
            files of its own, since every observation in an input file shares
            one column mapping.
        source_model: Schema-qualified name of a model holding exactly one row,
            whose columns are the properties of a Source node the import defines.
            Omitted when the provenance's source already exists in Data Commons.
        statvar_column_to_property: Maps a StatVar model column to the ontology
            property whose value it carries.
        docs_dir: Directory holding the pipeline's `DOCUMENTATION_FILES`.
        statvar_ignore_columns: StatVar model columns to leave out of the bundle —
            a column carried for a test or for pipeline bookkeeping rather than
            for publication. Anything not ignored is published, so an internal
            column must be named here.
        statvar_csv_options: Extra keyword arguments passed verbatim to the CSV
            read that serialises the StatVars, e.g. `{"dtype": str}` to keep a
            numeric-looking string column from being coerced to a number.
        constant_observation_properties: Observation properties every observation
            takes the same value of, keyed on the name Data Commons reads (e.g.
            `observationPeriod`), written to `config.json` instead of a column.
        provenance_column_to_property: Maps a provenance model column to an
            ontology property `add_provenance` has no keyword argument for, e.g.
            `deflator_base_year` to `deflatorBaseYear`. The column must hold an
            integer, a string or NULL, which leaves the property off;
            `export_bundle` raises `ValueError` for anything else, since
            `add_provenance` writes the value into the MCF as given.
            Every other provenance column must be an `add_provenance` keyword.

    Raises:
        ValueError: If `provenance_column_to_property` maps a column onto
            `conversionRecipe`, `lastDataRefreshDate` or a property the export
            writes from `DOCUMENTATION_FILES`, if there is no observation input,
            or if one input's file pattern would match another's files.
    """

    import_name: str
    provenance_dcid: str
    provenance_model: str
    conversion_recipe: ConversionRecipe | None
    statvar_model: str
    observation_inputs: tuple[ObservationInput, ...]
    source_model: str | None = None
    statvar_column_to_property: dict[str, str]
    docs_dir: Path
    statvar_ignore_columns: tuple[str, ...] = ()
    statvar_csv_options: dict[str, Any] | None = None
    constant_observation_properties: dict[str, str] | None = None
    provenance_column_to_property: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        reserved = DOCUMENTATION_FILES.keys() | {
            CONVERSION_RECIPE_PROPERTY,
            "lastDataRefreshDate",
        }
        clashes = sorted(set(self.provenance_column_to_property.values()) & reserved)
        if clashes:
            raise ValueError(
                f"{self.import_name}: provenance_column_to_property maps onto "
                f"{clashes}, which the export writes from conversion_recipe, the "
                "export date and the documentation files"
            )
        if not self.observation_inputs:
            raise ValueError(f"{self.import_name}: no observation inputs")
        stems = [observations.file_stem for observations in self.observation_inputs]
        for stem, other in permutations(stems, 2):
            if other == stem or other.startswith(f"{stem}_"):
                raise ValueError(
                    f"{self.import_name}: the file pattern {_file_pattern(stem)!r} "
                    f"would match the files of {other!r}"
                )

    @property
    def minted_provenance_dcid(self) -> str:
        """The provenance node's dcid as the MCF references it.

        Minted from `provenance_dcid` by the rule `add_provenance` applies, e.g.
        `dcid:provenance/OECDCreditorReportingSystem`.
        """
        return mint_dcid(prefix="provenance", token=self.provenance_dcid)

    @property
    def documentation_version(self) -> str:
        """Hex sha256 of the `DOCUMENTATION_FILES` alone, not of the export code"""
        return documentation_hash(self.docs_dir)


@dataclass(frozen=True, kw_only=True)
class ExportMetadata:
    """Metadata about the exported bundle.

    Attributes:
        observation_count: Count of observations written across every file.
        statvar_count: Count of StatVars declared in the MCF.
        observation_file_count: Count of files the observations were partitioned into.
    """

    observation_count: int
    statvar_count: int
    observation_file_count: int


def _provenance_property_value(column: str, value: Any) -> str:
    """The MCF text of a `provenance_column_to_property` column's value.

    Raises:
        ValueError: If `value` is neither an integer nor a string.
    """
    # bool is a subclass of int, and True would otherwise be written as "True".
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, str):
        return escape_markdown(value)
    raise ValueError(
        f"Provenance column {column!r} must hold an integer or a string, got {value!r}"
    )


def _file_pattern(stem: str) -> str:
    """Pattern registering every partition file of one observation model"""
    return f"{stem}_*.csv"


def write_statvars_csv(rows: list[dict[str, Any]], path: Path) -> None:
    """Write `rows` to `path` as CSV, sorted ascending on every column in order,
    nulls last"""
    statvars = pd.DataFrame(rows)
    statvars.sort_values(list(statvars.columns)).to_csv(path, index=False)


def export_manager(
    manager: CustomDataManager, out_dir: UPath, *, validate_data: bool = False
) -> None:
    """Write `manager`'s config, MCF and data into `out_dir`, which may be remote

    `export_all` writes only to local disk, so the files are staged in a temporary
    directory and then copied across.

    For a manager built by hand. `export_bundle` builds one from an `ExportSpec` and
    writes it through this function.
    """
    with tempfile.TemporaryDirectory() as staging_dir:
        manager.export_all(staging_dir, validate_data=validate_data)
        for path in Path(staging_dir).rglob("*"):
            if path.is_file():
                target = out_dir / path.relative_to(staging_dir).as_posix()
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(path.read_bytes())


def export_bundle(
    spec: ExportSpec,
    *,
    warehouse: WarehouseResource,
    out_dir: UPath,
    log: logging.Logger,
) -> ExportMetadata:
    """Write the models named by `spec` to `out_dir` as a Data Commons import bundle.

    Args:
        spec: Models to read, and how their columns map onto Data Commons
            properties.
        warehouse: Warehouse holding the models.
        out_dir: Existing directory the bundle is written to.
        log: Logger to use, e.g. an asset's `context.log`.

    Returns:
        ExportMetadata: Metadata for the exported bundle.

    Raises:
        ValueError: If the provenance or source model does not hold exactly one
            row, the provenance model lacks a column
            `spec.provenance_column_to_property` maps or holds a value in one
            that `_provenance_property_value` refuses, or a written observation
            file matches other than exactly one observation input's pattern.
        FileNotFoundError: If `spec.docs_dir` is missing a documentation file.
    """
    log.info("Generating Data Commons export...")

    manager = CustomDataManager()
    manager.set_import_name(spec.import_name)

    if spec.source_model is not None:
        log.info("Registering Source nodes")
        (source,) = warehouse.get_rows(spec.source_model)
        manager.add_source(**source)

    log.info("Registering Provenance nodes")
    (provenance,) = warehouse.get_rows(spec.provenance_model)
    if missing := spec.provenance_column_to_property.keys() - provenance.keys():
        raise ValueError(
            f"{spec.provenance_model} lacks the mapped columns {sorted(missing)}"
        )
    mapped_properties = {
        property_name: _provenance_property_value(column, value)
        for column, property_name in spec.provenance_column_to_property.items()
        if (value := provenance.pop(column)) is not None
    }
    recipe = (
        {}
        if spec.conversion_recipe is None
        else {CONVERSION_RECIPE_PROPERTY: spec.conversion_recipe.value}
    )
    documentation = documentation_properties(spec.docs_dir)
    provenance.setdefault(
        "last_data_refresh_date", datetime.now(UTC).strftime("%Y-%m-%d")
    )
    manager.add_provenance(
        **provenance,
        dcid=spec.provenance_dcid,
        additional_properties=recipe | mapped_properties | documentation,
    )

    log.info("Registering StatisticalVariable nodes")
    with tempfile.TemporaryDirectory() as staging_dir:
        statvars = warehouse.get_rows(spec.statvar_model)
        # A model with no rows gives no columns to write a header from.
        if statvars:
            statvars_csv = Path(staging_dir) / "statvars.csv"
            write_statvars_csv(statvars, statvars_csv)
            manager.add_variables_to_mcf_from_csv(
                statvars_csv,
                column_to_property_mapping=spec.statvar_column_to_property,
                csv_options=spec.statvar_csv_options,
                ignore_columns=list(spec.statvar_ignore_columns),
            )
        manager.add_mcf_file(
            file_name="*.mcf",
            provenance=spec.provenance_dcid,
        )

    log.info("Registering the observation files")
    for observations in spec.observation_inputs:
        manager.add_input_file(
            pattern=_file_pattern(observations.file_stem),
            provenance=spec.provenance_dcid,
            column_mappings=observations.property_to_column,
            observation_properties=spec.constant_observation_properties,
        )

    log.info("Writing MCF files")
    export_manager(manager, out_dir, validate_data=True)

    log.info("Writing observations")
    observation_count = 0
    for observations in spec.observation_inputs:
        rows = warehouse.write_csv(
            observations.model,
            directory=str(out_dir),
            file_stem=observations.file_stem,
            partition_column=PARTITION_COLUMN,
        )
        log.debug(f"Wrote {rows} observations of {observations.model}")
        observation_count += rows
    written_files = sorted(path.name for path in out_dir.glob("*.csv"))

    # Each file must be imported once, under its own input's column mapping.
    patterns = [_file_pattern(inputs.file_stem) for inputs in spec.observation_inputs]
    for file_name in written_files:
        matches = [pattern for pattern in patterns if fnmatchcase(file_name, pattern)]
        if len(matches) != 1:
            raise ValueError(
                f"{spec.import_name}: {file_name} matches {matches}, "
                "not exactly one observation pattern"
            )
    log.info(f"Exported to {out_dir}")

    return ExportMetadata(
        observation_count=observation_count,
        statvar_count=len(statvars),
        observation_file_count=len(written_files),
    )
