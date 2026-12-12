"""Bounded GDELT downloads for the manual benchmark."""

import hashlib
import http.client
import io
import re
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request

from pipeline.ingest import (
    BATCH_NAME, MANIFEST_ENTRY, MAX_ARCHIVE_BYTES, OPENER, ORIGIN,
    TRANSIENT_HTTP_STATUSES, Batch, IngestError, parse_batch_time, parse_manifest,
)

TOTAL_BYTES = 128 * 1024 * 1024
MASTER_BYTES = 2 * 1024 * 1024
LATEST_BYTES = 16 * 1024
ATTEMPTS = 2
SOCKET_TIMEOUT = 10
REQUEST_SECONDS = 30
CHUNK_BYTES = 64 * 1024


class FetchError(Exception):
    """A fixed, safe-to-report download failure code."""


def _historical_entry(data, cutoff):
    candidate = None
    conflict = False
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
        if start > cutoff:
            continue
        batch = Batch(name, start, int(size), md5.lower())
        if candidate is None or batch.time > candidate.time:
            candidate, conflict = batch, False
        elif batch.time == candidate.time and batch != candidate:
            conflict = True
    if candidate is None:
        raise FetchError("historical_entry_not_in_probe")
    if conflict:
        raise FetchError("conflicting_historical_entries")
    return candidate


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
            began, received = monotonic(), self.received_bytes
            status, result, failure, retryable = None, None, None, False
            try:
                with OPENER.open(request, timeout=SOCKET_TIMEOUT) as response:
                    status = response.status
                    if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                        raise FetchError("unexpected_content_encoding")
                    result = consume(response, began + REQUEST_SECONDS)
            except HTTPError as error:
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
                "seconds": monotonic() - began, "result": failure or "ok",
            })
            if failure is None:
                return result
            if not retryable or attempt == ATTEMPTS:
                raise FetchError(failure)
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

    def historical(self, cutoff):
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
                return _historical_entry(data.partition(b"\n")[2] if start else data, cutoff)
            if response.status == 200:
                self.master_mode = "bounded_prefix"
                self._copy(response, body, deadline, MASTER_BYTES, prefix=True)
                data = body.getvalue()
                return _historical_entry(data.rpartition(b"\n")[0] if len(data) == MASTER_BYTES else data, cutoff)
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
