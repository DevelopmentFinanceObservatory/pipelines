import hashlib
import io
import zipfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http import HTTPStatus
from urllib.parse import urlsplit
from xml.sax.saxutils import escape

import requests
from oda_reader.download.download_tools import BULK_DATASETS
from oda_reader.download.mirror import MirrorFile, MirrorManifest, dump_manifest
from requests.adapters import HTTPAdapter
from urllib3 import HTTPResponse

FILE_HOST = "https://webfs-dcd.oecd.org/"
LAST_MODIFIED = "Tue, 07 Jul 2026 13:06:08 GMT"


def zipped_csv(text: str) -> bytes:
    """A bulk file as the OECD publishes DAC1, DAC2a and DAC2b: a CSV in a zip"""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("data.csv", text)
    return buffer.getvalue()


@dataclass
class BulkFile:
    """What the OECD's file host answers for one URL

    `announced` is the token a version probe gets, and `delivered` the token sent with
    the file, where the OECD republishes between the two requests.
    """

    body: bytes
    announced: str
    delivered: str | None = None
    last_modified: str | None = LAST_MODIFIED
    probe_status: HTTPStatus = HTTPStatus.PARTIAL_CONTENT
    download_status: HTTPStatus = HTTPStatus.OK


@dataclass
class OecdHosts:
    """The OECD's annotation and file hosts, and oda_reader's mirror, answering the
    requests the installed oda_reader makes

    `files` and `mirrored` hold the files by URL, and `annotated` the URL the
    annotations list for `dataset`. `annotated_after_404` replaces it once a download
    gets a 404.
    """

    mirror: str
    dataset: str = "dac1"
    annotated: str = ""
    annotated_after_404: str | None = None
    label_release: str | None = None
    files: dict[str, BulkFile] = field(default_factory=dict)
    mirrored: dict[str, BulkFile] = field(default_factory=dict)
    downloads: list[str] = field(default_factory=list)

    def publish(self, url: str, file: BulkFile, *, dataset: str = "dac1") -> None:
        """Serve `file` at `url` and list it in the annotations of `dataset`"""
        self.dataset = dataset
        self.files[url] = file
        self.annotated = url

    def send(
        self, adapter: HTTPAdapter, request: requests.PreparedRequest, **_: object
    ) -> requests.Response:
        """Stand in for `HTTPAdapter.send`"""
        status, headers, body = self._answer(request)
        return adapter.build_response(
            request,
            HTTPResponse(
                body=io.BytesIO(body),
                headers=headers,
                status=status,
                preload_content=False,
            ),
        )

    def _answer(
        self, request: requests.PreparedRequest
    ) -> tuple[HTTPStatus, dict[str, str], bytes]:
        url = request.url
        assert url is not None
        if url == f"{self.mirror}manifest.json":
            return HTTPStatus.OK, {}, self._manifest().encode()
        if url.startswith(self.mirror):
            return HTTPStatus.OK, {}, self._mirror_objects()[url]
        if urlsplit(url).hostname == "sdmx.oecd.org":
            return HTTPStatus.OK, {}, self._annotations().encode()

        file = self.files[url]
        is_probe = "Range" in request.headers
        status = file.probe_status if is_probe else file.download_status
        if not is_probe:
            self.downloads.append(url)
            if status == HTTPStatus.NOT_FOUND and self.annotated_after_404:
                self.annotated = self.annotated_after_404
        if not status.is_success:
            return status, {}, b""
        token = file.announced if is_probe else file.delivered or file.announced
        headers = {"ETag": token}
        if file.last_modified:
            headers["Last-Modified"] = file.last_modified
        return status, headers, b"" if is_probe else file.body

    def _annotations(self) -> str:
        _, label = BULK_DATASETS[self.dataset]
        if self.label_release:
            label = f"{label}-{self.label_release}"
        text = escape(f"{label}|{self.annotated}")
        return f'<AnnotationText xml:lang="en">{text}</AnnotationText>'

    def _object_path(self, file: BulkFile) -> str:
        suffix = ".parquet" if self.dataset == "crs" else ".zip"
        return f"{self.dataset}/{hashlib.sha256(file.body).hexdigest()}{suffix}"

    def _mirror_objects(self) -> dict[str, bytes]:
        return {
            f"{self.mirror}{self._object_path(file)}": file.body
            for file in self.mirrored.values()
        }

    def _manifest(self) -> str:
        now = datetime.now(UTC)
        return dump_manifest(
            MirrorManifest(
                generated_at=now,
                attribution="OECD",
                files={
                    url: MirrorFile(
                        token=file.announced,
                        token_kind="etag",
                        label_release=None,
                        object=f"oecd/{self._object_path(file)}",
                        size=len(file.body),
                        sha256=hashlib.sha256(file.body).hexdigest(),
                        checked_at=now,
                        last_modified=file.last_modified,
                    )
                    for url, file in self.mirrored.items()
                },
            )
        )
