"""Measure a local history store with the fixed GKG fixture and no network."""

import argparse
import csv
import hashlib
import io
import json
import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

import duckdb

from pipeline.ingest import parse_batch_time
from pipeline.transform import COUNTRY_CODES, WINDOW, _country_mentions, normalize_url, utc_iso

FIXTURE = Path(__file__).resolve().parents[1] / "tests/fixtures/20260501120000.gkg.tsv"
SOURCE = "fixture-gdelt-gkg"
SCHEMA_VERSION = 1
PROCESSING_VERSION = "poc-1"
TABLE_ORDERS = {
    "article": "article_id",
    "observation": "record_id",
    "location_mention": "record_id, country_iso2",
}


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


COUNTRY_MAPPING_SHA256 = hashlib.sha256(_encode(COUNTRY_CODES)).hexdigest()


def _sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def _batch_path(root, start):
    if start.utcoffset() != timedelta(0) or start.minute % 15 or start.second or start.microsecond:
        raise ValueError("Expected a UTC time aligned to a 15-minute boundary")
    return root / SOURCE / f"v{SCHEMA_VERSION}-{PROCESSING_VERSION}" / start.strftime("%Y%m%d%H%M%S")


def _normalise(data, start):
    records = {}
    invalid, unknown = Counter(), Counter()
    file = io.StringIO(data.decode("utf-8"), newline="")
    for row in csv.reader(file, delimiter="\t", quoting=csv.QUOTE_NONE):
        if len(row) < 11 or row[2] != "1" or not re.fullmatch(r"[0-9]{14}-[0-9]+", row[0]):
            invalid["unsupported_record"] += 1
            continue
        url = normalize_url(row[4])
        if url is None:
            invalid["invalid_url"] += 1
            continue
        try:
            if not re.fullmatch(r"[0-9]{14}", row[1]):
                raise ValueError("Invalid GKG timestamp")
            observed = datetime.strptime(row[1], "%Y%m%d%H%M%S").replace(tzinfo=UTC)
        except ValueError:
            invalid["invalid_time"] += 1
            continue
        if not start <= observed < start + WINDOW:
            invalid["outside_window"] += 1
            continue
        countries = _country_mentions(row[10] or row[9], unknown)
        record = (url, observed, countries)
        if row[0] in records:
            if records[row[0]] != record:
                raise ValueError("Conflicting observations for one GKG record ID")
            invalid["duplicate_record"] += 1
        records[row[0]] = record
    if not records:
        raise ValueError("No valid observations in the fixture batch")
    return records, {"skipped": dict(invalid), "unknown_country_codes": dict(unknown)}


def _write_parquet(directory, data, start):
    records, quality = _normalise(data, start)
    articles, observations, mentions = {}, [], []
    for record_id, (url, observed, countries) in records.items():
        article_id = hashlib.sha256(url.encode("utf-8")).hexdigest()
        articles[article_id] = url
        observations.append((start, record_id, article_id, observed))
        mentions.extend((start, record_id, country) for country in countries)
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute("CREATE TABLE article (article_id VARCHAR PRIMARY KEY, source_url VARCHAR NOT NULL)")
        db.execute("""CREATE TABLE observation (
            batch_start_utc TIMESTAMPTZ, record_id VARCHAR PRIMARY KEY,
            article_id VARCHAR NOT NULL, observed_at_utc TIMESTAMPTZ NOT NULL)""")
        db.execute("""CREATE TABLE location_mention (
            batch_start_utc TIMESTAMPTZ, record_id VARCHAR, country_iso2 VARCHAR,
            PRIMARY KEY (record_id, country_iso2))""")
        db.executemany("INSERT INTO article VALUES (?, ?)", list(articles.items()))
        db.executemany("INSERT INTO observation VALUES (?, ?, ?, ?)", observations)
        if mentions:
            db.executemany("INSERT INTO location_mention VALUES (?, ?, ?)", mentions)
        files = {}
        for table, order in TABLE_ORDERS.items():
            path = directory / f"{table}.parquet"
            db.execute(f"COPY (SELECT * FROM {table} ORDER BY {order}) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(path)])
            files[path.name] = {"bytes": path.stat().st_size, "sha256": _sha256(path)}
    return files, quality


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
        if path.stat().st_size != info["bytes"] or _sha256(path) != info["sha256"]:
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
        files, quality = _write_parquet(staged, data, start)
        commit = {
            "source": SOURCE, "schema_version": SCHEMA_VERSION, "processing_version": PROCESSING_VERSION,
            "batch_start_utc": utc_iso(start), "window_end_utc": utc_iso(start + WINDOW),
            "input_sha256": input_sha256, "country_mapping_sha256": COUNTRY_MAPPING_SHA256,
            "example_zip_bytes": example.getbuffer().nbytes,
            "example_zip_sha256": hashlib.sha256(example.getbuffer()).hexdigest(),
            "files": files, "quality": quality,
        }
        (staged / "batch.json").write_bytes(_encode(commit))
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

    counts = None
    if present:
        observation = [str(path / "observation.parquet") for path in present]
        mention = [str(path / "location_mention.parquet") for path in present]
        with duckdb.connect(config={"threads": 1}) as db:
            counts = dict(db.execute("""
                SELECT country_iso2, COUNT(DISTINCT article_id)
                FROM read_parquet(?) JOIN read_parquet(?) USING (batch_start_utc, record_id)
                GROUP BY country_iso2 ORDER BY country_iso2
            """, [observation, mention]).fetchall())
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
            output = _encode(aggregate_range(root, start, start + WINDOW))
            reads.append(perf_counter() - before)
    print(json.dumps({
        "runs": args.runs, "duckdb": duckdb.__version__, "duckdb_threads": 1,
        "fixture_bytes": len(data), "fixture_rows": len(data.splitlines()),
        "zip_bytes": commit["example_zip_bytes"], "aggregate_json_bytes": len(output),
        "parquet_bytes": {name: info["bytes"] for name, info in commit["files"].items()},
        "batch_json_bytes": len(_encode(commit)),
        "store_ms": _milliseconds(writes), "aggregate_ms": _milliseconds(reads),
    }, indent=2))


if __name__ == "__main__":
    main()
