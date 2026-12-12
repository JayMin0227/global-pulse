"""Normalise GKG observations and write the experiment's Parquet tables."""

import csv
import hashlib
import json
import re
from collections import Counter
from datetime import UTC, datetime

import duckdb

from pipeline.transform import COUNTRY_CODES, MAX_UNCOMPRESSED_BYTES, WINDOW, _country_mentions, normalize_url

TABLE_ORDERS = {
    "article": "article_id",
    "observation": "record_id",
    "location_mention": "record_id, country_iso2",
}


def encode_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


COUNTRY_MAPPING_SHA256 = hashlib.sha256(encode_json(COUNTRY_CODES)).hexdigest()


def sha256_file(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


class DataQualityError(ValueError):
    """A batch could not be accepted, with numeric quality diagnostics."""

    def __init__(self, reason, quality):
        super().__init__(reason)
        self.quality = quality


def _normalise(text, start):
    records = {}
    invalid, unknown = Counter(), Counter()
    row_count = 0
    csv.field_size_limit(MAX_UNCOMPRESSED_BYTES)
    for row in csv.reader(text, delimiter="\t", quoting=csv.QUOTE_NONE):
        row_count += 1
        if len(row) < 11:
            invalid["missing_columns"] += 1
            continue
        if row[2] != "1":
            invalid["non_web_record"] += 1
            continue
        if not re.fullmatch(r"[0-9]{14}-[0-9]+", row[0]):
            invalid["invalid_record_id"] += 1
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
                invalid["conflicting_record_id"] += 1
            else:
                invalid["duplicate_record"] += 1
            continue
        records[row[0]] = record
    quality = {
        "input_rows": row_count, "accepted_rows": len(records),
        "skipped": dict(invalid), "unknown_country_codes": dict(unknown),
        "observations_without_mapped_country": sum(not record[2] for record in records.values()),
    }
    if invalid["conflicting_record_id"]:
        raise DataQualityError("Conflicting observations for one GKG record ID", quality)
    if not records:
        raise DataQualityError("No valid observations in the batch", quality)
    return records, quality


def write_parquet(directory, text, start):
    records, quality = _normalise(text, start)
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
            files[path.name] = {"bytes": path.stat().st_size, "sha256": sha256_file(path)}
    quality.update(articles=len(articles), observations=len(observations), mentions=len(mentions))
    return files, quality


def country_counts(directories):
    observation = [str(path / "observation.parquet") for path in directories]
    mention = [str(path / "location_mention.parquet") for path in directories]
    with duckdb.connect(config={"threads": 1}) as db:
        return dict(db.execute("""
            SELECT country_iso2, COUNT(DISTINCT article_id)
            FROM read_parquet(?) JOIN read_parquet(?) USING (batch_start_utc, record_id)
            GROUP BY country_iso2 ORDER BY country_iso2
        """, [observation, mention]).fetchall())
