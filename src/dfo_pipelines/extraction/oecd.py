import logging
import re
import shutil
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from importlib.metadata import version as installed_version
from typing import Any, Literal

from oda_reader import BulkFileNotCachedError, label_release, release, scan
from oda_reader.download.download_tools import get_bulk_file_url_with_version
from oda_reader.download.mirror import MirrorFile, fetch_manifest, mirror_base_url
from upath import UPath

from dfo_pipelines.extraction.metadata import FetchedRelease

logger = logging.getLogger(__name__)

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


@dataclass(frozen=True)
class ObservedBulkFile:
    """An OECD bulk file as an observation saw it

    Attributes:
        url: Where the OECD publishes the file.
        version: The file's version token.
        published_by: A UTC instant the file was published no later than.
        release_date: Date of the release, for the CRS and multisystem files, and
            None for the DAC files.
        version_source: Where the version came from: the OECD, oda_reader's mirror,
            or the previous observation when the mirror lags it.
    """

    url: str
    version: str
    published_by: datetime
    release_date: date | None
    version_source: Literal["oecd", "mirror", "previous"]


@dataclass(frozen=True)
class RecordedBulkFile:
    """What an earlier observation recorded of an OECD bulk file

    `published_by` and `release_date` are None when the observation recorded none.
    """

    version: str
    published_by: datetime | None
    release_date: date | None


def recorded_bulk_file(
    metadata: Mapping[str, Any], *, prefix: str = ""
) -> RecordedBulkFile | None:
    """The bulk file an observation's metadata records under `prefix`, or None when
    it records no version"""
    version = metadata.get(f"{prefix}version")
    if version is None:
        return None
    published_by = metadata.get(f"{prefix}published_by")
    release_date = metadata.get(f"{prefix}release_date")
    return RecordedBulkFile(
        version=version,
        published_by=datetime.fromisoformat(published_by) if published_by else None,
        release_date=date.fromisoformat(release_date) if release_date else None,
    )


def bulk_file_metadata(
    observed: ObservedBulkFile, *, prefix: str = ""
) -> dict[str, str]:
    """The observation metadata recording `observed`, each key under `prefix`"""
    metadata = {
        f"{prefix}version": observed.version,
        f"{prefix}published_by": observed.published_by.isoformat(),
        f"{prefix}version_source": observed.version_source,
    }
    if observed.release_date is not None:
        metadata[f"{prefix}release_date"] = observed.release_date.isoformat()
    return metadata


def observe_bulk_file(
    dataset: Literal["crs", "dac1", "dac2a", "dac2b", "multisystem"],
    *,
    flow_url: str,
    label: str,
    previous: RecordedBulkFile | None,
) -> ObservedBulkFile:
    """The bulk file `label` lists at `flow_url`, never older than the one recorded

    The OECD's own version is always accepted. When the OECD gives none, the version
    comes from oda_reader's mirror, which holds the OECD's bytes under its tokens but
    can lag. A mirror copy is accepted when nothing is recorded, when it is the file
    recorded, or when the OECD last modified it after `previous.published_by`.
    Otherwise the previous observation stands.

    `published_by` is the time of observation for the OECD's answer: a file published
    after it was served has a later Last-Modified. For a mirror copy it is the copy's
    Last-Modified, since a newer file can be published before the mirror catches up.

    Args:
        dataset: oda_reader's name for the bulk file.
        flow_url: The OECD dataflow that lists the file.
        label: The annotation label the file is listed under.
        previous: What the latest observation recorded, or None.

    Raises:
        ValueError: If the OECD gives no version and the mirror's copy cannot be
            read, dated or compared with the one recorded.
    """
    observed_at = datetime.now(UTC)
    # bypass_annotation_cache defeats oda_reader's 7-day on-disk HTTP cache,
    # which would otherwise let a daily observation serve a version token up to
    # a week old.
    url, version = get_bulk_file_url_with_version(
        flow_url=flow_url, label=label, bypass_annotation_cache=True
    )
    if version is not None:
        return ObservedBulkFile(
            url=url,
            version=version,
            published_by=observed_at,
            release_date=fetch_label_release_date(dataset)
            if dataset in ("crs", "multisystem")
            else None,
            version_source="oecd",
        )

    entry, modified = _mirror_entry(url, label=label)
    observed = _compare_mirror_entry(
        entry,
        modified=modified,
        url=url,
        label=label,
        dated=dataset in ("crs", "multisystem"),
        previous=previous,
    )
    if dataset in ("crs", "multisystem") and observed.release_date is None:
        raise ValueError(
            f"Neither the mirror nor the previous observation gives a release date "
            f"for {label!r} at {url}"
        )
    return observed


def _mirror_entry(url: str, *, label: str) -> tuple[MirrorFile, datetime]:
    """The mirror's manifest entry for `url`, and when the OECD last modified it

    Raises:
        ValueError: If the mirror is off, its manifest is unreadable, or it holds no
            dated copy of the file.
    """
    unavailable = f"The OECD gave no version of {label!r} at {url}, and"
    base = mirror_base_url()
    if base is None:
        raise ValueError(f"{unavailable} the mirror is off")
    manifest = fetch_manifest(base=base)
    if manifest is None:
        raise ValueError(f"{unavailable} the mirror's manifest cannot be read")
    entry = manifest.files.get(url)
    if entry is None:
        raise ValueError(f"{unavailable} the mirror has no entry for it")
    if entry.last_modified is None:
        raise ValueError(f"{unavailable} the mirror's entry has no last_modified")
    modified = parsedate_to_datetime(entry.last_modified)
    # An HTTP date is in GMT, which the parser leaves unmarked when written -0000.
    return entry, modified.replace(tzinfo=modified.tzinfo or UTC).astimezone(UTC)


def _compare_mirror_entry(
    entry: MirrorFile,
    *,
    modified: datetime,
    url: str,
    label: str,
    dated: bool,
    previous: RecordedBulkFile | None,
) -> ObservedBulkFile:
    """The mirror's copy, or the previous observation when the copy is not newer

    Raises:
        ValueError: If the copy differs from a file recorded without `published_by`.
    """
    # The mirror's own label, since OECD's can name a release the mirror lacks.
    mirrored_date = (
        parse_release_date(entry.label_release, label=label)
        if dated and entry.label_release is not None
        else None
    )
    published_by = modified
    release_date = mirrored_date
    if previous is not None and entry.token == previous.version:
        published_by = previous.published_by or modified
        release_date = max(
            filter(None, (previous.release_date, mirrored_date)), default=None
        )
    elif previous is not None:
        if previous.published_by is None:
            raise ValueError(
                f"The mirror holds {entry.token} of {label!r} at {url}, but the "
                f"observation of {previous.version} records no published_by to "
                "compare it with: observe the source from somewhere the OECD answers"
            )
        if modified <= previous.published_by:
            logger.warning(
                f"The mirror lags on {label!r} at {url}: it holds {entry.token}, no "
                f"newer than {previous.version} already observed, which stands"
            )
            return ObservedBulkFile(
                url=url,
                version=previous.version,
                published_by=previous.published_by,
                release_date=previous.release_date,
                version_source="previous",
            )
    return ObservedBulkFile(
        url=url,
        version=entry.token,
        published_by=published_by,
        release_date=release_date,
        version_source="mirror",
    )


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

    An observation takes the mirror's token only when the OECD gives none, and only
    for a file no older than the one recorded, as `observe_bulk_file` says. A landing
    accepts a copy from the OECD or from oda_reader's mirror when its token is the one
    observed: the token names the bytes, and oda_reader checks a mirror copy's
    SHA-256. oda_reader gives the mirror's token only when the OECD refuses to give
    its own.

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
