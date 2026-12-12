"""Measure a local history store with the fixed GKG fixture and no network."""

import argparse
import hashlib
import io
import json
from datetime import datetime, timedelta
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

import duckdb

from pipeline.ingest import parse_batch_time
from pipeline.transform import WINDOW, utc_iso

from .history_data import COUNTRY_MAPPING_SHA256, TABLE_ORDERS, country_counts, encode_json, sha256_file, write_parquet

FIXTURE = Path(__file__).resolve().parents[1] / "tests/fixtures/20260501120000.gkg.tsv"
SOURCE = "fixture-gdelt-gkg"
SCHEMA_VERSION = 1
PROCESSING_VERSION = "poc-1"


def _batch_path(root, start):
    if start.utcoffset() != timedelta(0) or start.minute % 15 or start.second or start.microsecond:
        raise ValueError("Expected a UTC time aligned to a 15-minute boundary")
    return root / SOURCE / f"v{SCHEMA_VERSION}-{PROCESSING_VERSION}" / start.strftime("%Y%m%d%H%M%S")


def _read_commit(directory, start):
    commit = json.loads((directory / "batch.json").read_bytes())
    if (
        commit["schema_version"] != SCHEMA_VERSION or commit["processing_version"] != PROCESSING_VERSION
        or commit["source"] != SOURCE or commit["batch_start_utc"] != utc_iso(start)
        or commit["window_end_utc"] != utc_iso(start + WINDOW)
        or commit["country_mapping_sha256"] != COUNTRY_MAPPING_SHA256
        or set(commit["files"]) != {f"{table}.parquet" for table in TABLE_ORDERS}
    ):
        raise ValueError("History commit does not match its batch or schema")
    for name, info in commit["files"].items():
        path = directory / name
        if path.stat().st_size != info["bytes"] or sha256_file(path) != info["sha256"]:
            raise ValueError("History Parquet differs from its recorded digest")
    return commit


def store_batch(root: Path, start: datetime, data: bytes) -> dict:
    """Commit one local fixture batch atomically and verify same-input replays."""
    target = _batch_path(root, start)
    input_sha256 = hashlib.sha256(data).hexdigest()
    if target.exists():
        commit = _read_commit(target, start)
        if commit["input_sha256"] != input_sha256:
            raise ValueError("Different fixture bytes for an already committed batch")
        return commit

    example = io.BytesIO()
    with ZipFile(example, "w") as archive:
        entry = ZipInfo(start.strftime("%Y%m%d%H%M%S") + ".gkg.csv")
        archive.writestr(entry, data, compress_type=ZIP_DEFLATED)
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent, prefix=".staging-") as folder:
        staged = Path(folder) / "batch"
        staged.mkdir()
        with io.StringIO(data.decode("utf-8"), newline="") as rows:
            files, quality = write_parquet(staged, rows, start)
        # Keep the fixture manifest's existing quality fields and buckets.
        skipped = dict(quality["skipped"])
        unsupported = sum(skipped.pop(reason, 0) for reason in ("missing_columns", "non_web_record", "invalid_record_id"))
        if unsupported:
            skipped["unsupported_record"] = unsupported
        commit = {
            "source": SOURCE, "schema_version": SCHEMA_VERSION, "processing_version": PROCESSING_VERSION,
            "batch_start_utc": utc_iso(start), "window_end_utc": utc_iso(start + WINDOW),
            "input_sha256": input_sha256, "country_mapping_sha256": COUNTRY_MAPPING_SHA256,
            "example_zip_bytes": example.getbuffer().nbytes,
            "example_zip_sha256": hashlib.sha256(example.getbuffer()).hexdigest(),
            "files": files, "quality": {"skipped": skipped, "unknown_country_codes": quality["unknown_country_codes"]},
        }
        (staged / "batch.json").write_bytes(encode_json(commit))
        staged.rename(target)
    return commit


def aggregate_range(root: Path, start: datetime, end: datetime) -> dict:
    """Return sample distinct-URL counts over the half-open range and its coverage."""
    _batch_path(root, start)
    _batch_path(root, end)
    if end <= start:
        raise ValueError("Expected a non-empty UTC range")
    present, missing = [], []
    for offset in range((end - start) // WINDOW):
        time = start + offset * WINDOW
        directory = _batch_path(root, time)
        if directory.exists():
            _read_commit(directory, time)
            present.append(directory)
        else:
            missing.append(utc_iso(time))

    counts = country_counts(present) if present else None
    return {
        "schema_version": 1, "data_kind": "sample",
        "window_start_utc": utc_iso(start), "window_end_utc": utc_iso(end),
        "expected_batches": len(present) + len(missing), "available_batches": len(present),
        "missing_batch_times_utc": missing, "unique_articles_by_country": counts,
    }


def _milliseconds(samples):
    return {
        "median": round(median(samples) * 1000, 2),
        "min": round(min(samples) * 1000, 2),
        "max": round(max(samples) * 1000, 2),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=7, help="Number of independent fixture runs")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    start = parse_batch_time(FIXTURE.name.split(".")[0])
    data = FIXTURE.read_bytes()
    writes, reads = [], []
    for _ in range(args.runs):
        with TemporaryDirectory(prefix="global-pulse-history-") as folder:
            root = Path(folder)
            before = perf_counter()
            commit = store_batch(root, start, data)
            writes.append(perf_counter() - before)
            before = perf_counter()
            output = encode_json(aggregate_range(root, start, start + WINDOW))
            reads.append(perf_counter() - before)
    print(json.dumps({
        "runs": args.runs, "duckdb": duckdb.__version__, "duckdb_threads": 1,
        "fixture_bytes": len(data), "fixture_rows": len(data.splitlines()),
        "zip_bytes": commit["example_zip_bytes"], "aggregate_json_bytes": len(output),
        "parquet_bytes": {name: info["bytes"] for name, info in commit["files"].items()},
        "batch_json_bytes": len(encode_json(commit)),
        "store_ms": _milliseconds(writes), "aggregate_ms": _milliseconds(reads),
    }, indent=2))


if __name__ == "__main__":
    main()
