"""Stage verified GKG batches, commit once, and query only committed history."""

import hashlib
import json
import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from pipeline.ingest import ORIGIN, Batch, parse_batch_time
from pipeline.transform import COUNTRY_CODES, MAX_UNCOMPRESSED_BYTES, WINDOW, aggregate, utc_iso

from .data import COUNTRY_MAPPING_SHA256, TABLE_ORDERS, country_counts, encode_json, sha256_file, write_parquet
from .source import expand_archive
from .storage import HistoryError, Store

MAX_SPAN = timedelta(days=7)
PROCESSING = "gkg-v1"
ROOT = Path(__file__).resolve().parents[1]


def stamp(time):
    value = time.strftime("%Y%m%d%H%M%S")
    if parse_batch_time(value) != time:
        raise HistoryError("invalid_utc_window")
    return value


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _seal(record):
    return encode_json({"record": record, "sha256": _digest(encode_json(record))})


def _open(data):
    try:
        record = json.loads(data)["record"]
    except (ValueError, KeyError, TypeError):
        raise HistoryError("invalid_ledger") from None
    if _seal(record) != data:
        raise HistoryError("ledger_hash_mismatch")
    return record


def _stage(directory, batch, archive, retrieved_at):
    tsv, _ = expand_archive(archive, directory, batch, MAX_UNCOMPRESSED_BYTES)
    with tsv.open(encoding="utf-8", errors="replace", newline="") as rows:
        files, quality = write_parquet(directory, rows, batch.time)
    counts = country_counts([directory])
    snapshot = aggregate(archive, batch.time, retrieved_at)
    baseline = {code: row["unique_article_count"] for code, row in snapshot["countries"].items()}
    if counts != baseline:
        raise HistoryError("v1_counts_differ")
    return {"files": files, "quality": quality, "unique_articles_by_country": counts, "v1_match": True}


class History:
    def __init__(self, store: Store, *, sample=False):
        self.store = store
        self.kind = "sample" if sample else "live"
        self.prefix = f"gdelt-v2-gkg/{self.kind}/"

    def _check_span(self, time):
        # Include unfinished batches and older processing versions.
        for key in self.store.sizes:
            match = re.match(r"([0-9]{14})/", key.removeprefix(self.prefix))
            if key.startswith(self.prefix) and match and abs(time - parse_batch_time(match[1])) >= MAX_SPAN:
                raise HistoryError("retention_span_limit")

    def _receipt(self, batch_id):
        receipt = _open(self.store.read(batch_id + "/input.json"))
        if receipt["batch_id"] != batch_id or not re.fullmatch("[a-f0-9]{64}", receipt["raw_sha256"]):
            raise HistoryError("invalid_input_record")
        return receipt

    def _restore(self, batch_id, directory, receipt=None):
        """Use only locally derived paths, never paths supplied by a manifest."""
        prefix = f"{batch_id}/{PROCESSING}/"
        if prefix + "commit.json" not in self.store.sizes:
            return None
        manifest = _open(self.store.read(prefix + "commit.json"))
        receipt = receipt or self._receipt(batch_id)
        if (manifest["batch_id"] != batch_id or manifest["processing_version"] != PROCESSING
                or manifest["schema_version"] != 1 or manifest["country_mapping_sha256"] != COUNTRY_MAPPING_SHA256
                or manifest["input_digest"] != _digest(_seal(receipt)) or manifest["v1_match"] is not True
                or set(manifest["files"]) != {f"{table}.parquet" for table in TABLE_ORDERS}):
            raise HistoryError("incompatible_commit")
        directory.mkdir()
        for name, info in manifest["files"].items():
            data = self.store.read(prefix + name)
            if len(data) != info["bytes"] or _digest(data) != info["sha256"]:
                raise HistoryError("parquet_hash_mismatch")
            (directory / name).write_bytes(data)
        return manifest

    def ingest(self, batch: Batch, index, download, *, listed_at=None, refetch=False):
        """download(path) verifies the listing's size and MD5 and returns the ZIP SHA-256."""
        batch_id = self.prefix + stamp(batch.time)
        input_key = batch_id + "/input.json"
        prefix = f"{batch_id}/{PROCESSING}/"
        receipt = self._receipt(batch_id) if input_key in self.store.sizes else None
        if receipt is None and any(
            key.startswith(batch_id + "/") and key.endswith((".parquet", "/commit.json"))
            for key in self.store.sizes
        ):
            raise HistoryError("missing_input_record")
        if receipt and (receipt["raw_bytes"], receipt["raw_md5"]) != (batch.size, batch.checksum):
            raise HistoryError("input_version_conflict")
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            previous = self._restore(batch_id, directory / "previous", receipt)
            if previous and not refetch:
                return "reused", previous["quality"]
            self._check_span(batch.time)
            archive = directory / "input.zip"
            raw_hash = download(archive)
            retrieved = datetime.now(UTC)
            if receipt and receipt["raw_sha256"] != raw_hash:
                raise HistoryError("input_version_conflict")
            if archive.stat().st_size != batch.size or sha256_file(archive) != raw_hash:
                raise HistoryError("stage_input_mismatch")
            staged = _stage(directory, batch, archive, retrieved)
            if previous:
                if any(previous[key] != value for key, value in staged.items()):
                    raise HistoryError("replay_mismatch")
                return "reproduced", previous["quality"]

            receipt = receipt or {
                "batch_id": batch_id, "batch_start_utc": utc_iso(batch.time),
                "window_end_utc": utc_iso(batch.time + WINDOW), "retrieved_at_utc": utc_iso(retrieved),
                "index": index, "listed_at_utc": listed_at,
                "url": ORIGIN + batch.name if self.kind == "live" else None,
                "raw_bytes": batch.size, "raw_md5": batch.checksum, "raw_sha256": raw_hash,
            }
            objects = {input_key: _seal(receipt)}
            for name, info in staged["files"].items():
                data = (directory / name).read_bytes()
                if len(data) != info["bytes"] or _digest(data) != info["sha256"]:
                    raise HistoryError("stage_hash_mismatch")
                objects[prefix + name] = data
            commit_key = prefix + "commit.json"
            manifest = _seal({
                "batch_id": batch_id, "input_digest": _digest(objects[input_key]),
                "schema_version": 1, "processing_version": PROCESSING,
                "processed_at_utc": utc_iso(datetime.now(UTC)), "duckdb": duckdb.__version__,
                "lock_sha256": sha256_file(ROOT / "uv.lock"),
                "normalization_sha256": sha256_file(ROOT / "history/data.py"),
                "transform_sha256": sha256_file(ROOT / "pipeline/transform.py"),
                "country_mapping_sha256": COUNTRY_MAPPING_SHA256, **staged,
            })
            self.store.publish(objects, commit_key, manifest)
            return "committed", staged["quality"]

    def query(self, start, end):
        """Rebuild period counts from Silver, with explicit coverage and quality."""
        if not timedelta(0) < end - start <= MAX_SPAN:
            raise HistoryError("invalid_range")
        stamp(start)
        stamp(end)
        missing, directories = [], []
        unknown = Counter()
        unmapped = 0
        latest = None
        with TemporaryDirectory() as temp:
            time = start
            while time < end:
                directory = Path(temp) / stamp(time)
                manifest = self._restore(self.prefix + stamp(time), directory)
                if manifest is None:
                    missing.append(utc_iso(time))
                else:
                    directories.append(directory)
                    latest = utc_iso(time)
                    unknown.update(manifest["quality"]["unknown_country_codes"])
                    unmapped += manifest["quality"]["observations_without_mapped_country"]
                time += WINDOW
            counts = country_counts(directories) if directories else None
            if not missing:
                counts = {country: counts.get(country, 0) for country in sorted(set(COUNTRY_CODES.values()))}
            return {
                "data_kind": self.kind, "processing_version": PROCESSING, "window_start_utc": utc_iso(start),
                "window_end_utc": utc_iso(end), "expected_batches": (end - start) // WINDOW,
                "available_batches": len(directories), "missing_utc": missing,
                "latest_available_utc": latest, "generated_at_utc": utc_iso(datetime.now(UTC)),
                "coverage": "missing" if not directories else "partial" if missing else "complete",
                "unknown_country_codes": dict(unknown), "observations_without_mapped_country": unmapped,
                "unique_articles_by_country": counts,
            }
