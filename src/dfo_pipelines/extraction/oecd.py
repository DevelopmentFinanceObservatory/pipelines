import re
import shutil
import tempfile
from collections.abc import Callable
from datetime import date
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Literal

import httpx
from oda_reader import cache_info, label_release
from oda_reader.download.download_tools import (
    DEFAULT_HEADERS,
    get_bulk_file_url_with_version,
)
from upath import UPath

from dfo_pipelines.extraction.metadata import FetchedRelease

RELEASE_DATE_TIMEOUT_SECONDS = 30

CRS_BULK_LABEL = "CRS-Parquet"

# DAC parquet column pairs differ only in case, which DuckDB and BigQuery can't hold.
DAC_COLUMN_RENAMES = {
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


def fetch_bulk_file_release_date(url: str) -> date:
    """The date OECD last published a bulk file, from its Last-Modified header

    The DAC1, DAC2a and DAC2b annotation labels carry no date, unlike the CRS one.
    A one-byte ranged GET reads the header, since the host refuses HEAD requests.

    Raises:
        ValueError: If the response carries no Last-Modified header.
    """
    response = httpx.get(
        url,
        headers={**DEFAULT_HEADERS, "Range": "bytes=0-0"},
        timeout=RELEASE_DATE_TIMEOUT_SECONDS,
        follow_redirects=True,
    )
    response.raise_for_status()
    last_modified = response.headers.get("Last-Modified")
    if last_modified is None:
        raise ValueError(f"Bulk file release date: no Last-Modified header for {url}")
    return parsedate_to_datetime(last_modified).date()


def verify_delivered_release(dataset: str, *, observed_version: str) -> None:
    """Refuse a downloaded bulk file that is not the release observed

    oda_reader serves an older copy from its mirror, with only a warning, when the
    OECD refuses the download, and the OECD can republish between the observation and
    the download. oda_reader's raw cache records the version of the bytes delivered.
    Call this after the download, in the same process, since oda_data repoints that
    cache.

    Args:
        dataset: oda_reader's name for the bulk file, such as "crs".
        observed_version: The bulk file's version when its source was observed.

    Raises:
        ValueError: If the cache holds no file of the dataset, or the newest one is
            not the observed version.
    """
    delivered = max(
        (file for file in cache_info() if file.dataset == dataset),
        key=lambda file: file.downloaded,
        default=None,
    )
    if delivered is None:
        raise ValueError(
            f"oda_reader's cache records no {dataset!r} file, so the release "
            "delivered is unknown: rerun the landing"
        )
    if delivered.release != observed_version:
        raise ValueError(
            f"The {dataset!r} file delivered (source: {delivered.source}) is another "
            f"release: {delivered.release} was delivered and {observed_version} "
            "observed. Rerun the landing"
        )


def fetch_bulk_file(
    file_path: UPath,
    *,
    dataset: str,
    flow_url: str,
    label: str,
    observed_url: str,
    observed_version: str,
    download: Callable[..., object],
    downloaded_name: str,
    release_date: Callable[[str], date],
) -> FetchedRelease:
    """Download the bulk file `label` lists at `flow_url` to `file_path`, as observed

    Args:
        file_path: Path in the landing directory the bulk file is written to.
        dataset: oda_reader's name for the bulk file, such as "crs".
        flow_url: The OECD dataflow URL listing the bulk file.
        label: The bulk file's label in the dataflow's annotations.
        observed_url: The bulk file's URL when its source was observed.
        observed_version: The bulk file's version when its source was observed.
        download: oda_reader's bulk download function for the file.
        downloaded_name: Name of the file `download` writes.
        release_date: Date the OECD released the bulk file, from its URL.

    Raises:
        ValueError: If the bulk file's URL or version differs from the observed one
            before the download, or the file delivered is not the observed version.
    """
    # Read the date before the version check, which then refuses a date that
    # belongs to a release published since the observation.
    released = release_date(observed_url)
    # Check before downloading. The cache-bypassing resolve refreshes
    # oda_reader's cached annotation, so the download, which re-resolves the URL
    # without a bypass, sees the version observed.
    url, version = resolve_bulk_file(flow_url=flow_url, label=label)
    if (url, version) != (observed_url, observed_version):
        raise ValueError(
            f"Bulk file {label!r} moved from {observed_url} at {observed_version} "
            f"to {url} at {version} after it was observed: observe it again"
        )
    # oda_reader writes only to local disk.
    with tempfile.TemporaryDirectory() as working_directory:
        # The raw cache records the version delivered, which the check below reads.
        download(save_to_path=working_directory, use_raw_cache=True)
        verify_delivered_release(dataset, observed_version=observed_version)
        with (
            (Path(working_directory) / downloaded_name).open("rb") as downloaded,
            file_path.open("wb") as landed,
        ):
            shutil.copyfileobj(downloaded, landed)
    return FetchedRelease(
        release_dates={"source": released}, metadata={"version": observed_version}
    )
