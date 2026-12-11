"""Discover and download one GDELT 2.0 GKG batch."""

import hashlib
import http.client
import logging
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

ORIGIN = "https://data.gdeltproject.org/gdeltv2/"
BATCH_NAME = re.compile(r"([0-9]{14})\.gkg\.csv\.zip")
MANIFEST_ENTRY = re.compile(
    r"([0-9]+)\s+([0-9a-fA-F]{32})\s+https?://data\.gdeltproject\.org/gdeltv2/([^\s]+)"
)
MAX_ARCHIVE_BYTES = 64 * 1024 * 1024
LOGGER = logging.getLogger(__name__)


class IngestError(Exception):
    """The source could not provide a usable batch."""


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


OPENER = build_opener(NoRedirects())


@dataclass(frozen=True)
class Batch:
    name: str
    time: datetime
    size: int
    checksum: str


def parse_batch_time(stamp: str) -> datetime:
    time = datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    if time.minute % 15 or time.second:
        raise ValueError("GKG batch time must be on a 15-minute boundary")
    return time


def parse_manifest(manifest: str) -> Batch:
    entries = []
    for line in manifest.splitlines():
        entry = MANIFEST_ENTRY.fullmatch(line.strip())
        if not entry:
            continue
        size, checksum, name = entry.groups()
        match = BATCH_NAME.fullmatch(name)
        if match and 0 < int(size) <= MAX_ARCHIVE_BYTES:
            entries.append(Batch(name, parse_batch_time(match[1]), int(size), checksum.lower()))
    if len(entries) != 1:
        raise IngestError("Expected exactly one valid GKG archive in the GDELT manifest")
    return entries[0]


def _retry(operation):
    for attempt in range(3):
        try:
            return operation()
        except (HTTPError, URLError, TimeoutError, ConnectionError, http.client.HTTPException, IngestError) as error:
            if isinstance(error, HTTPError) and error.code not in {408, 429, 500, 502, 503, 504}:
                raise IngestError(f"GDELT returned HTTP {error.code}") from error
            if attempt == 2:
                raise IngestError(f"GDELT request failed after 3 attempts: {error}") from error
            LOGGER.warning("GDELT request failed (attempt %d/3): %s", attempt + 1, error)
            sleep(2 ** attempt)


def _chunks(url: str, limit: int):
    deadline = monotonic() + 90
    size = 0
    request = Request(url, headers={"User-Agent": "Global-Pulse/0.1"})
    with OPENER.open(request, timeout=20) as response:
        while chunk := response.read1(64 * 1024):
            size += len(chunk)
            if size > limit or monotonic() > deadline:
                raise IngestError("GDELT response exceeded the size or time limit")
            yield chunk


def discover_batch() -> Batch:
    manifest = _retry(lambda: b"".join(_chunks(ORIGIN + "lastupdate.txt", 16 * 1024)))
    return parse_manifest(manifest.decode("ascii"))


def download_batch(batch: Batch, destination: Path) -> Path:
    archive = destination / batch.name

    def download():
        # MD5 is the checksum GDELT supplies for transfer integrity.
        digest = hashlib.md5(usedforsecurity=False)
        size = 0
        with archive.open("wb") as file:
            for chunk in _chunks(ORIGIN + batch.name, batch.size):
                file.write(chunk)
                digest.update(chunk)
                size += len(chunk)
        if size != batch.size or digest.hexdigest() != batch.checksum:
            raise IngestError("GKG archive size or checksum did not match the manifest")
        return archive

    return _retry(download)
