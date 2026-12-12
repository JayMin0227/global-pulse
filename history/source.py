"""Bounded GDELT downloads for history and manual measurements."""

import hashlib
import http.client
import io
import re
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile

from pipeline.ingest import (
    BATCH_NAME, MANIFEST_ENTRY, MAX_ARCHIVE_BYTES, OPENER, ORIGIN,
    TRANSIENT_HTTP_STATUSES, Batch, IngestError, parse_batch_time, parse_manifest,
)
from pipeline.transform import utc_iso

TOTAL_BYTES = 128 * 1024 * 1024
MASTER_BYTES = 2 * 1024 * 1024
LATEST_BYTES = 16 * 1024
ATTEMPTS = 2
# The original five requests (two indexes, two ZIPs and a replay), with one retry each.
MAX_REQUESTS = 10
SOCKET_TIMEOUT = 10
REQUEST_SECONDS = 30
CHUNK_BYTES = 64 * 1024


class FetchError(Exception):
    """A fixed, safe-to-report download failure code."""

    def __init__(self, reason, *, http_status=None):
        super().__init__(reason)
        self.http_status = http_status

    @property
    def unavailable(self):
        if str(self) == "http_error":
            return self.http_status in {404, 410} or self.http_status in TRANSIENT_HTTP_STATUSES
        return str(self) in {"network_error", "response_timeout", "truncated_response"}


def _http_time(value):
    """Keep only a canonical timestamp from an untrusted HTTP header."""
    if value:
        try:
            parsed = parsedate_to_datetime(value)
            if parsed.tzinfo is not None:
                return utc_iso(parsed)
        except (ValueError, OverflowError):
            pass
    return None


def _master_entries(data):
    entries = set()
    for line in data.decode("ascii", errors="replace").splitlines():
        entry = MANIFEST_ENTRY.fullmatch(line.strip())
        if not entry:
            continue
        size, md5, name = entry.groups()
        match = BATCH_NAME.fullmatch(name)
        if not match or len(size) > len(str(MAX_ARCHIVE_BYTES)) or not 0 < int(size) <= MAX_ARCHIVE_BYTES:
            continue
        try:
            start = parse_batch_time(match[1])
        except ValueError:
            continue
        entries.add(Batch(name, start, int(size), md5.lower()))
    return entries


def select_batch(entries: set[Batch], cutoff: datetime, *, since: datetime | None = None) -> Batch:
    """Choose the newest listing in the inclusive interval, independent of file order."""
    eligible = [batch for batch in entries if batch.time <= cutoff and (since is None or batch.time >= since)]
    role = "historical" if since is None else "fallback"
    if since == cutoff:
        role = "exact"
    if not eligible:
        raise FetchError(f"{role}_entry_not_in_probe")
    candidate = max(eligible, key=lambda batch: batch.time)
    if any(batch != candidate and batch.time == candidate.time for batch in eligible):
        raise FetchError(f"conflicting_{role}_entries")
    return candidate


def expand_archive(archive, directory, batch, limit):
    text_path = directory / "input.tsv"
    with ZipFile(archive) as zipped:
        members = zipped.infolist()
        if len(members) != 1 or members[0].filename != batch.name.removesuffix(".zip"):
            raise ValueError("Unexpected ZIP member")
        member = members[0]
        if (not 0 < member.file_size <= limit
                or member.compress_type not in {ZIP_STORED, ZIP_DEFLATED} or member.flag_bits & 1):
            raise ValueError("ZIP member outside supported limits")
        length = 0
        with zipped.open(member) as source, text_path.open("wb") as output:
            while chunk := source.read(CHUNK_BYTES):
                length += len(chunk)
                if length > limit:
                    raise ValueError("ZIP expansion limit exceeded")
                output.write(chunk)
        if length != member.file_size:
            raise ValueError("ZIP member length mismatch")
    return text_path, length


class GdeltSource:
    def __init__(self):
        self.received_bytes = 0
        self.events = []
        self.master_mode = None
        self.paused = False

    def _request(self, stage, name, consume, *, headers=None):
        if self.paused:
            raise FetchError("stopped_for_upstream_rate_limit")
        request = Request(ORIGIN + name, headers={
            "User-Agent": "Global-Pulse/history-benchmark", "Cache-Control": "no-cache",
            "Accept-Encoding": "identity", **(headers or {}),
        })
        for attempt in range(1, ATTEMPTS + 1):
            if len(self.events) >= MAX_REQUESTS:
                raise FetchError("request_limit")
            if self.received_bytes >= TOTAL_BYTES:
                raise FetchError("total_transfer_limit")
            began, received = monotonic(), self.received_bytes
            status, result, failure, retryable = None, None, None, False
            observed_at = modified_at = None
            try:
                with OPENER.open(request, timeout=SOCKET_TIMEOUT) as response:
                    observed_at = utc_iso(datetime.now(UTC))
                    modified_at = _http_time(response.headers.get("Last-Modified"))
                    status = response.status
                    if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                        raise FetchError("unexpected_content_encoding")
                    result = consume(response, began + REQUEST_SECONDS)
            except HTTPError as error:
                observed_at = utc_iso(datetime.now(UTC))
                status = error.code
                # End the run's requests instead of retrying before an upstream wait expires.
                self.paused = status == 429 or bool(error.headers and error.headers.get("Retry-After"))
                failure = "upstream_rate_limit" if self.paused else "http_error"
                retryable = not self.paused and status in TRANSIENT_HTTP_STATUSES
                error.close()
            except (URLError, TimeoutError, ConnectionError, http.client.HTTPException):
                failure, retryable = "network_error", True
            except FetchError as error:
                failure = str(error)
                retryable = failure in {"response_timeout", "truncated_response"}
            self.events.append({
                "stage": stage, "attempt": attempt, "http": status, "bytes": self.received_bytes - received,
                "observed_at_utc": observed_at, "last_modified_utc": modified_at,
                "seconds": monotonic() - began, "result": failure or "ok",
            })
            if failure is None:
                return result
            if not retryable or attempt == ATTEMPTS:
                raise FetchError(failure, http_status=status)
            sleep(1)

    def _copy(self, response, output, deadline, limit, *, prefix=False):
        header = response.headers.get("Content-Length")
        if header is not None and not re.fullmatch(r"[0-9]{1,20}", header):
            raise FetchError("invalid_content_length")
        length = int(header) if header is not None else None
        if length is not None and length > limit and not prefix:
            raise FetchError("response_too_large")
        # An extra byte detects oversized unframed responses, within the global transfer budget.
        target = min(length, limit) if length is not None else limit + (not prefix)
        written = 0
        while written < target:
            remaining = TOTAL_BYTES - self.received_bytes
            if not remaining:
                raise FetchError("total_transfer_limit")
            if monotonic() >= deadline:
                raise FetchError("response_timeout")
            try:
                chunk = response.read1(min(CHUNK_BYTES, remaining, target - written))
            except http.client.IncompleteRead as error:
                self.received_bytes += len(error.partial)
                raise FetchError("truncated_response") from None
            if not chunk:
                break
            written += len(chunk)
            self.received_bytes += len(chunk)
            output.write(chunk)
        if monotonic() > deadline:
            raise FetchError("response_timeout")
        if written > limit:
            raise FetchError("response_too_large")
        if length is not None and written != target:
            raise FetchError("truncated_response")

    def latest(self):
        def consume(response, deadline):
            if response.status != 200:
                raise FetchError("unexpected_http_status")
            body = io.BytesIO()
            self._copy(response, body, deadline, LATEST_BYTES)
            try:
                return parse_manifest(body.getvalue().decode("ascii"))
            except (ValueError, IngestError):
                raise FetchError("invalid_latest_manifest") from None

        return self._request("latest_manifest", "lastupdate.txt", consume)

    def master_entries(self) -> set[Batch]:
        """Read one bounded probe for both historical and recent selections."""
        def consume(response, deadline):
            body = io.BytesIO()
            if response.status == 206:
                self.master_mode = "suffix_range"
                span = re.fullmatch(r"bytes ([0-9]{1,20})-([0-9]{1,20})/([0-9]{1,20})",
                                    response.headers.get("Content-Range", ""))
                if not span:
                    raise FetchError("invalid_content_range")
                start, end, total = map(int, span.groups())
                if not total or end != total - 1 or start != max(0, total - MASTER_BYTES):
                    raise FetchError("invalid_content_range")
                self._copy(response, body, deadline, end - start + 1)
                data = body.getvalue()
                if len(data) != end - start + 1:
                    raise FetchError("truncated_response")
                return _master_entries(data.partition(b"\n")[2] if start else data)
            if response.status == 200:
                self.master_mode = "bounded_prefix"
                self._copy(response, body, deadline, MASTER_BYTES, prefix=True)
                data = body.getvalue()
                return _master_entries(data.rpartition(b"\n")[0] if len(data) == MASTER_BYTES else data)
            raise FetchError("unexpected_http_status")

        return self._request("master_probe", "masterfilelist.txt", consume, headers={"Range": f"bytes=-{MASTER_BYTES}"})

    def download(self, batch, path, *, stage):
        name = BATCH_NAME.fullmatch(batch.name)
        if not name or name[1] != batch.time.strftime("%Y%m%d%H%M%S") or not 0 < batch.size <= MAX_ARCHIVE_BYTES:
            raise FetchError("invalid_archive_entry")

        def consume(response, deadline):
            if response.status != 200:
                raise FetchError("unexpected_http_status")
            if batch.size > TOTAL_BYTES - self.received_bytes:
                raise FetchError("total_transfer_limit")
            with path.open("wb") as output:
                self._copy(response, output, deadline, batch.size)
            if path.stat().st_size != batch.size:
                raise FetchError("archive_size_mismatch")
            with path.open("rb") as file:
                if hashlib.file_digest(file, lambda: hashlib.md5(usedforsecurity=False)).hexdigest() != batch.checksum:
                    raise FetchError("archive_md5_mismatch")
                file.seek(0)
                return hashlib.file_digest(file, "sha256").hexdigest()

        try:
            if batch.size > TOTAL_BYTES - self.received_bytes:
                raise FetchError("total_transfer_limit")
            return self._request(stage, batch.name, consume)
        except (FetchError, OSError):
            path.unlink(missing_ok=True)
            raise
