"""Discover and download one GDELT 2.0 GKG batch."""

import hashlib
import http.client
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

ORIGIN = "https://data.gdeltproject.org/gdeltv2/"
BATCH_NAME = re.compile(r"([0-9]{14})\.gkg\.csv\.zip")
MANIFEST_ENTRY = re.compile(
    r"([0-9]+)\s+([0-9a-fA-F]{32})\s+https?://data\.gdeltproject\.org/gdeltv2/([^\s]+)"
)
MAX_ARCHIVE_BYTES = 64 * 1024 * 1024
MAX_ATTEMPTS = 3
ARCHIVE_404_BACKOFF_SECONDS = 15
TRANSIENT_HTTP_STATUSES = {408, 429, 500, 502, 503, 504}
LOGGER = logging.getLogger(__name__)


class IngestError(Exception):
    """The source could not provide a usable batch."""


REQUEST_ERRORS = (URLError, TimeoutError, ConnectionError, http.client.HTTPException, IngestError)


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


def _attempt_context(stage: str, attempt: int, batch: Batch | None = None) -> str:
    batch_time = batch.time.isoformat() if batch is not None else "unknown"
    return f"GDELT stage={stage} batch_time_utc={batch_time} attempt={attempt}/{MAX_ATTEMPTS}"


def _backoff(context: str, attempt: int, error: Exception, *, archive_missing: bool = False) -> None:
    detail = str(error)
    retryable = True
    if isinstance(error, HTTPError):
        error.close()
        detail = f"HTTP {error.code}"
        retryable = archive_missing or error.code in TRANSIENT_HTTP_STATUSES
    if attempt == MAX_ATTEMPTS or not retryable:
        raise IngestError(f"{context} failed ({detail})") from error

    base_delay = ARCHIVE_404_BACKOFF_SECONDS if archive_missing else 1
    delay = base_delay * 2 ** (attempt - 1)
    LOGGER.warning("%s failed (%s). Retrying in %ds.", context, detail, delay)
    sleep(delay)


def _chunks(url: str, limit: int):
    deadline = monotonic() + 90
    size = 0
    request = Request(url, headers={"User-Agent": "Global-Pulse/0.1", "Cache-Control": "no-cache"})
    with OPENER.open(request, timeout=20) as response:
        while chunk := response.read1(64 * 1024):
            size += len(chunk)
            if size > limit or monotonic() > deadline:
                raise IngestError("GDELT response exceeded the size or time limit")
            yield chunk


def discover_batch() -> Batch:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        context = _attempt_context("manifest", attempt)
        try:
            manifest = b"".join(_chunks(ORIGIN + "lastupdate.txt", 16 * 1024))
        except REQUEST_ERRORS as error:
            _backoff(context, attempt, error)
        else:
            try:
                return parse_manifest(manifest.decode("ascii"))
            except (IngestError, ValueError) as error:
                raise IngestError(f"{context} failed ({error})") from error


def _download_archive(batch: Batch, destination: Path) -> Path:
    archive = destination / batch.name
    # MD5 is the checksum GDELT supplies for transfer integrity.
    digest = hashlib.md5(usedforsecurity=False)
    size = 0
    with NamedTemporaryFile(dir=destination, delete=False) as file:
        temporary = Path(file.name)
        try:
            for chunk in _chunks(ORIGIN + batch.name, batch.size):
                file.write(chunk)
                digest.update(chunk)
                size += len(chunk)
            if size != batch.size or digest.hexdigest() != batch.checksum:
                raise IngestError("GKG archive size or checksum did not match the manifest")
            file.close()
            temporary.replace(archive)
        finally:
            temporary.unlink(missing_ok=True)
    return archive


def download_batch(
    batch: Batch, destination: Path, *, rediscover: Callable[[], Batch]
) -> tuple[Batch, Path]:
    """Download a verified archive and return the batch actually retrieved."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return batch, _download_archive(batch, destination)
        except REQUEST_ERRORS as error:
            archive_missing = isinstance(error, HTTPError) and error.code == 404
            _backoff(_attempt_context("archive", attempt, batch), attempt, error, archive_missing=archive_missing)
        if archive_missing:
            refreshed = rediscover()
            if refreshed.time < batch.time:
                LOGGER.warning(
                    "GDELT stage=manifest batch_time_utc=%s is older than archive target %s. Keeping the target.",
                    refreshed.time.isoformat(), batch.time.isoformat(),
                )
            else:
                batch = refreshed
