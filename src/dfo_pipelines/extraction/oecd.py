import logging
import re
import shutil
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from importlib.metadata import version as installed_version
from typing import Any, Literal
from zoneinfo import ZoneInfo

from oda_reader import (
    BulkFileNotCachedError,
    ReleaseInfo,
    release,
    release_info,
    scan,
)
from upath import UPath

from dfo_pipelines.extraction.metadata import FetchedRelease

logger = logging.getLogger(__name__)

_OECD_TIMEZONE = ZoneInfo("Europe/Paris")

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
        url: Where the OECD publishes the file, the recorded address when the
            previous observation stands.
        version: The file's version token.
        published_by: A UTC instant the file was published no later than.
        release_date: Date of the release, for the CRS and multisystem files, and
            None for the DAC files.
        version_source: Where the version came from: the OECD, oda_reader's mirror,
            or the previous observation when the file given is no newer.
    """

    url: str
    version: str
    published_by: datetime
    release_date: date | None
    version_source: Literal["oecd", "mirror", "previous"]


@dataclass(frozen=True)
class RecordedBulkFile:
    """What an earlier observation recorded of an OECD bulk file

    `published_by`, `release_date` and `url` are None when the observation recorded
    none.
    """

    version: str
    published_by: datetime | None
    release_date: date | None
    url: str | None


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
        url=metadata.get(f"{prefix}url"),
    )


def bulk_file_metadata(
    observed: ObservedBulkFile, *, prefix: str = ""
) -> dict[str, str]:
    """The observation metadata recording `observed`, each key under `prefix`"""
    metadata = {
        f"{prefix}url": observed.url,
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
    previous: RecordedBulkFile | None,
) -> ObservedBulkFile:
    """The bulk file of `dataset`, never older than the one recorded

    The version comes from the OECD, or from oda_reader's mirror when the OECD refuses
    the request, with a Cloudflare challenge, a 403 or a 429. The mirror holds the
    OECD's bytes under its tokens but can lag, and a cache in front of either can give
    an older file. A file is accepted when nothing is recorded, when it is the file
    recorded, or when the OECD last modified it after `previous.published_by`.
    Otherwise the previous observation stands, under its recorded URL. An answer from
    the OECD that cannot be compared with the record is accepted.

    `published_by` for the OECD's answer is the file's Last-Modified time, or the time
    after the answer when it carries none. For a mirror copy it is the copy's
    Last-Modified time, since a newer file can be published before the mirror catches
    up.

    Args:
        dataset: oda_reader's name for the bulk file.
        previous: What the latest observation recorded, or None.

    Raises:
        ConnectionError: If neither the OECD nor the mirror gives a version.
        ValueError: If the mirror's copy cannot be dated or compared with the one
            recorded, or a CRS or multisystem file has no release date.
    """
    info = release_info(dataset)
    dated = dataset in ("crs", "multisystem")
    recorded = previous if previous and previous.version == info.release else None

    if info.source == "mirror" and info.last_modified is None:
        raise ValueError(
            f"The mirror's copy of {dataset!r} at {info.url} has no Last-Modified time"
        )
    published_by = info.last_modified or datetime.now(UTC)

    if recorded is not None:
        if info.source == "mirror":
            published_by = recorded.published_by or published_by
    elif previous is not None:
        if previous.published_by is None or previous.url is None:
            if info.source == "mirror":
                raise ValueError(
                    f"The mirror holds {info.release} of {dataset!r} at {info.url}, "
                    f"but the observation of {previous.version} lacks the published_by "
                    "or url needed to keep it: observe the source from somewhere the "
                    "OECD answers"
                )
        elif published_by <= previous.published_by:
            logger.warning(
                f"The {info.source} file of {dataset!r} at {info.url} is "
                f"{info.release}, no newer than {previous.version} already observed, "
                "which stands"
            )
            if dated and previous.release_date is None:
                raise ValueError(
                    f"The observation of {previous.version} of {dataset!r} that "
                    "stands records no release date"
                )
            return ObservedBulkFile(
                url=previous.url,
                version=previous.version,
                published_by=previous.published_by,
                release_date=previous.release_date,
                version_source="previous",
            )

    return ObservedBulkFile(
        url=info.url,
        version=info.release,
        published_by=published_by,
        release_date=_release_date(info, dataset=dataset, recorded=recorded)
        if dated
        else None,
        version_source=info.source,
    )


def _release_date(
    info: ReleaseInfo, *, dataset: str, recorded: RecordedBulkFile | None
) -> date:
    """The release date of the file `info` names

    The label is read apart from the file, so it dates the file only when its date is
    no later than the date in Paris, where the OECD publishes, when the file was last
    modified: a later one announces a file not yet published. Without a Last-Modified time the label cannot be checked and is
    accepted. A mirror copy of the file recorded never moves its date back.

    Args:
        info: The release as oda_reader read it.
        dataset: oda_reader's name for the bulk file.
        recorded: The observation of this same version, or None.

    Raises:
        ValueError: If the label does not date the file and no date is recorded for it,
            or its release id carries no date.
    """
    recorded_date = recorded.release_date if recorded else None
    if info.label_release is not None:
        labelled = parse_release_date(info.label_release, label=dataset)
        modified = info.last_modified
        if modified is None or labelled <= modified.astimezone(_OECD_TIMEZONE).date():
            if info.source == "mirror" and recorded_date is not None:
                return max(recorded_date, labelled)
            return labelled
    if recorded_date is None:
        raise ValueError(
            f"The label of {dataset!r}, {info.label_release!r}, does not date the file "
            f"{info.release} at {info.url}, and no observation of it records a release "
            "date"
        )
    return recorded_date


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

    An observation takes the mirror's token only when the OECD refuses the request,
    and only for a file no older than the one recorded, as `observe_bulk_file` says. A
    landing accepts a copy from the OECD or from oda_reader's mirror when its token is
    the one observed: the token names the bytes, and oda_reader checks a mirror copy's
    SHA-256. oda_reader gives the mirror's token only when the OECD refuses to give its
    own.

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
