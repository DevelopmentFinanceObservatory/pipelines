import re
import shutil
import tempfile
from collections.abc import Mapping
from datetime import date
from importlib.metadata import version as installed_version
from typing import Any, Literal

from oda_reader import BulkFileNotCachedError, label_release, release, scan
from oda_reader.download.download_tools import get_bulk_file_url_with_version
from upath import UPath

from dfo_pipelines.extraction.metadata import FetchedRelease

CRS_BULK_LABEL = "CRS-Parquet"

# The raw tables' names for the DAC1, DAC2a and DAC2b columns staging reads, and for
# the donor, recipient and part names.
DAC_COLUMN_RENAMES = {
    # Files as oda_reader converts them
    "aidtype_code": "AIDTYPE",
    "flows_code": "FLOWS",
    "amounttype_code": "AMOUNTTYPE",
    "data_type_code": "DATATYPE",
    "year": "Year",
    "value": "Value",
    # Files landed under the published names, whose column pairs differ only in case,
    # which DuckDB and BigQuery can't hold
    "DONOR": "donor_code",
    "Donor": "donor_name",
    "RECIPIENT": "recipient_code",
    "Recipient": "recipient_name",
    "PART": "part_code",
    "Part": "part_name",
}


def resolve_bulk_file(*, flow_url: str, label: str) -> tuple[str, str]:
    """The URL and version token of the OECD bulk file `label` lists at `flow_url`

    Raises:
        ValueError: If the lookup returns no version token.
    """
    # bypass_annotation_cache defeats oda_reader's 7-day on-disk HTTP cache,
    # which would otherwise let a daily observation serve a version token up to
    # a week old.
    url, version = get_bulk_file_url_with_version(
        flow_url=flow_url, label=label, bypass_annotation_cache=True
    )
    if version is None:
        raise ValueError(
            f"Bulk file version check: could not get the version of {label!r} at {url}"
        )
    return url, version


def parse_release_date(release_id: str, *, label: str) -> date:
    """Parse the date out of a `vYYYYMMDD` or `vYYYYMMDD-N` release id.

    The optional `-N` suffix is `oda_reader`'s within-day sequence number for
    a same-day republish; it carries no date information, so it is dropped.

    Args:
        release_id: Release id as `oda_reader` read it from the annotation label.
        label: What the release id is for, used only in the error message.

    Returns:
        date: The parsed date.

    Raises:
        ValueError: If the release id does not carry a date.
    """
    matched = re.fullmatch(
        r"v(?P<year>\d{4})(?P<month>\d{2})(?P<day>\d{2})(?:-\d+)?", release_id
    )
    if matched is None:
        raise ValueError(
            f"{label} release id carries no release date, expected "
            f"vYYYYMMDD or vYYYYMMDD-N: {release_id}"
        )
    return date(int(matched["year"]), int(matched["month"]), int(matched["day"]))


def fetch_label_release_date(dataset: Literal["crs", "multisystem"]) -> date:
    """The date OECD last released a bulk file, from its annotation label

    Raises:
        ValueError: If the label carries no release id, or one without a date.
    """
    # refresh bypasses oda_reader's 7-day on-disk HTTP cache.
    release_id = label_release(dataset, refresh=True)
    if release_id is None:
        raise ValueError(f"The annotation label of {dataset!r} carries no release id")
    return parse_release_date(release_id, label=dataset)


def observed_release_date(metadata: Mapping[str, Any], *, key: str) -> date:
    """The release date a source's observation recorded under `key`

    Raises:
        ValueError: If the observation recorded none, as those made before the
            source recorded release dates.
    """
    if key not in metadata:
        raise ValueError(
            f"The observation records no {key}, so the release observed cannot be "
            "dated: observe the source again"
        )
    return date.fromisoformat(metadata[key])


def _refuse_another_release(
    dataset: str, version: str, *, observed_version: str, stage: str
) -> None:
    """Raise when `version`, the one available or delivered as `stage` says, is not the
    one observed"""
    if version != observed_version:
        raise ValueError(
            f"The {dataset!r} release {stage} is {version}, but {observed_version} was "
            "observed. Observe the source again if the OECD has republished it, or "
            "rerun the landing later if the mirror lags"
        )


def verify_release_available(
    dataset: Literal["crs", "dac1", "dac2a", "dac2b", "multisystem"],
    *,
    observed_version: str,
) -> None:
    """Refuse when the release a download would deliver is not the one observed

    An observation records only a token the OECD itself announces, because the mirror
    can lag and would move the data version backwards. A landing accepts a copy from
    the OECD or from oda_reader's mirror when its token is the one observed: the token
    names the bytes, and oda_reader checks a mirror copy's SHA-256. oda_reader gives
    the mirror's token only when the OECD refuses to give its own.

    Nothing is downloaded, so the release delivered still has to be checked. That
    check alone decides when no version is available to compare, as when the version
    request times out.

    Args:
        dataset: oda_reader's name for the bulk file.
        observed_version: The bulk file's version when its source was observed.

    Raises:
        ValueError: If the version available is not the one observed.
    """
    # An empty cache has no copy whose token could stand in for the one available.
    # refresh also renews the cached annotations that oda_data resolves the URL from.
    with tempfile.TemporaryDirectory() as cache_directory:
        try:
            available = release(dataset, cache_dir=cache_directory, refresh=True)
        except BulkFileNotCachedError:
            return
    _refuse_another_release(
        dataset, available, observed_version=observed_version, stage="available"
    )


def fetch_bulk_file(
    file_path: UPath,
    *,
    dataset: Literal["crs", "dac1", "dac2a", "dac2b"],
    observed_version: str,
    release_date: date | None = None,
) -> FetchedRelease:
    """Write the release of an OECD bulk file that was observed to `file_path`

    The file is written as oda_reader delivers it: the CRS as published, and DAC1,
    DAC2a and DAC2b as the parquet file oda_reader converts the published CSV to, under
    its column names. The metadata records the oda_reader version that delivered it.

    Args:
        file_path: Path in the landing directory the bulk file is written to.
        dataset: oda_reader's name for the bulk file.
        observed_version: The bulk file's version when its source was observed.
        release_date: Date of the release, from its observation. By default, the
            Last-Modified date delivered with the file, for the DAC1, DAC2a and
            DAC2b files, whose annotation labels carry no date.

    Raises:
        ValueError: If the version available or delivered is not the one observed, or
            the release has no date.
    """
    verify_release_available(dataset, observed_version=observed_version)
    # A cache of its own holds no file of an older release or URL for oda_reader to
    # fall back on, and no other download writes to it.
    with tempfile.TemporaryDirectory() as cache_directory:
        table = scan(dataset, cache_dir=cache_directory)
        _refuse_another_release(
            dataset, table.release, observed_version=observed_version, stage="delivered"
        )
        released = release_date or table.published
        if released is None:
            raise ValueError(
                f"The {dataset!r} file was delivered without a Last-Modified date, "
                "so its release cannot be dated"
            )
        with table.path.open("rb") as delivered, file_path.open("wb") as landed:
            shutil.copyfileobj(delivered, landed)
    return FetchedRelease(
        release_dates={"source": released},
        metadata={
            "version": observed_version,
            "package_version": installed_version("oda-reader"),
        },
    )
