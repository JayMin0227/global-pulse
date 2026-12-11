"""Prepare the static site and atomically update its data files."""

import argparse
import csv
import json
import logging
import os
import re
import shutil
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import Request
from zipfile import BadZipFile, ZIP_DEFLATED, ZipFile

import duckdb

from .ingest import IngestError, OPENER, discover_batch, download_batch, parse_batch_time
from .transform import WINDOW, aggregate, normalize_url, utc_iso

WEB = Path(__file__).resolve().parents[1] / "web"
MAX_SNAPSHOT_BYTES = 10 * 1024 * 1024
LOGGER = logging.getLogger(__name__)


def _atomic_write(path: Path, content: bytes) -> None:
    with NamedTemporaryFile(dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            file.write(content)
            file.close()
            temporary.chmod(0o644)
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def _json_write(path: Path, data: dict) -> None:
    _atomic_write(path, (json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))


def _utc_time(value) -> datetime:
    if not isinstance(value, str):
        raise ValueError("Snapshot timestamp is missing")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or value != utc_iso(parsed):
        raise ValueError("Snapshot timestamp must be canonical UTC")
    return parsed


def _validate_country(country, batch: datetime, window_end: datetime) -> None:
    if not isinstance(country, dict):
        raise ValueError("Invalid country aggregate in previous snapshot")
    count, links = country.get("unique_article_count"), country.get("article_links")
    if type(count) is not int or count < 1 or not isinstance(links, list) or len(links) != min(count, 8):
        raise ValueError("Invalid count or link list in previous snapshot")
    ids = set()
    for link in links:
        if not isinstance(link, dict):
            raise ValueError("Invalid article in previous snapshot")
        article_id, url = link.get("article_id"), link.get("source_url")
        observed = _utc_time(link.get("observed_at_utc"))
        if (
            not isinstance(article_id, str) or not re.fullmatch(r"[0-9a-f]{64}", article_id)
            or article_id in ids or not isinstance(url, str) or normalize_url(url) != url
            or not batch <= observed < window_end
        ):
            raise ValueError("Invalid article ID, URL or time in previous snapshot")
        ids.add(article_id)


def _snapshot(data: bytes) -> dict:
    if len(data) > MAX_SNAPSHOT_BYTES:
        raise ValueError("Previous snapshot exceeds the size limit")
    snapshot = json.loads(data)
    if (
        not isinstance(snapshot, dict)
        or snapshot.get("schema_version") != 1
        or snapshot.get("status") not in ("ok", "sample")
        or not isinstance(snapshot.get("countries"), dict)
    ):
        raise ValueError("Previous snapshot does not match schema version 1")
    batch = _utc_time(snapshot.get("source_batch_time_utc"))
    _utc_time(snapshot.get("generated_at_utc"))
    start = _utc_time(snapshot.get("window_start_utc"))
    end = _utc_time(snapshot.get("window_end_utc"))
    if batch.minute % 15 or batch.second or start != batch or end != batch + WINDOW:
        raise ValueError("Invalid previous snapshot window")
    for code, country in snapshot["countries"].items():
        if not re.fullmatch(r"[A-Z]{2}", code):
            raise ValueError("Invalid country code in previous snapshot")
        _validate_country(country, batch, end)
    return snapshot


def load_previous(output: Path, site_url: str | None, now: datetime) -> None:
    if not site_url:
        return
    url = f"{site_url.rstrip('/')}/snapshot.json?v={int(now.timestamp())}"
    if not url.startswith("https://"):
        raise ValueError("Previous Pages snapshot must use HTTPS")
    request = Request(url, headers={"Cache-Control": "no-cache"})
    try:
        with OPENER.open(request, timeout=15) as response:
            data = response.read(MAX_SNAPSHOT_BYTES + 1)
    except HTTPError as error:
        if error.code == 404:
            return
        raise
    if _snapshot(data)["status"] != "ok":
        raise ValueError("Published snapshot must contain live data")
    _atomic_write(output / "snapshot.json", data)


def _sample(fixture: Path, temporary: Path) -> dict:
    suffix = ".gkg.tsv"
    if not fixture.name.endswith(suffix):
        raise ValueError("Sample file name must be YYYYMMDDHHMMSS.gkg.tsv")
    stamp = fixture.name.removesuffix(suffix)
    batch_time = parse_batch_time(stamp)
    archive = temporary / "sample.zip"
    with ZipFile(archive, "w", compression=ZIP_DEFLATED) as compressed:
        compressed.write(fixture, stamp + ".gkg.csv")
    return aggregate(archive, batch_time, batch_time + WINDOW, sample=True)


def _live(temporary: Path, previous: dict | None, attempted_at: datetime) -> dict:
    def discover_candidate():
        batch = discover_batch()
        if batch.time > attempted_at + WINDOW:
            raise ValueError(f"GDELT manifest batch time {utc_iso(batch.time)} is in the future")
        return batch

    batch = discover_candidate()
    if previous and previous["status"] == "ok":
        last = previous["source_batch_time_utc"]
        if utc_iso(batch.time) < last:
            raise ValueError("GDELT manifest is older than the published snapshot")
        if utc_iso(batch.time) == last:
            return previous
    batch, archive = download_batch(batch, temporary, rediscover=discover_candidate)
    return aggregate(archive, batch.time, datetime.now(UTC))


def refresh(output: Path, fixture: Path | None = None, *, now: datetime | None = None) -> bool:
    snapshot_path = output / "snapshot.json"
    status_path = output / "status.json"
    attempted_at = now or datetime.now(UTC)
    previous = _snapshot(snapshot_path.read_bytes()) if snapshot_path.exists() else None
    state = {"schema_version": 1, "checked_at_utc": utc_iso(attempted_at)}
    try:
        with TemporaryDirectory(prefix="global-pulse-") as folder:
            temporary = Path(folder)
            if fixture:
                if previous and previous["status"] == "ok":
                    raise ValueError("Use a separate output directory for sample data")
                snapshot = _sample(fixture, temporary)
            else:
                snapshot = _live(temporary, previous, attempted_at)
        if snapshot != previous:
            _json_write(snapshot_path, snapshot)
    except (IngestError, OSError, BadZipFile, ValueError, csv.Error, duckdb.Error) as error:
        LOGGER.error("Refresh failed: %s", error)
        _json_write(status_path, {**state, "status": "error"})
        return False

    _json_write(status_path, {**state, "status": snapshot["status"]})
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("public"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--sample", type=Path, metavar="GKG_TSV")
    mode.add_argument("--previous-site", metavar="PAGES_URL")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    try:
        shutil.copytree(WEB, args.output, dirs_exist_ok=True)
        load_previous(args.output, args.previous_site, datetime.now(UTC))
        return 0 if refresh(args.output, args.sample) else 1
    except (OSError, ValueError) as error:
        LOGGER.error("Could not prepare site: %s", error)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
