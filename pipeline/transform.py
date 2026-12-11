"""Normalize GKG article records and call the country aggregation query."""

import csv
import hashlib
import io
import json
import logging
import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import unquote_plus, urlsplit, urlunsplit
from zipfile import ZipFile

import duckdb

ROOT = Path(__file__).parent
COUNTRY_CODES = json.loads((ROOT / "country-codes.json").read_text(encoding="utf-8"))
AGGREGATION_SQL = (ROOT / "aggregate.sql").read_text(encoding="utf-8")
EXCLUDED_QUERY_PARAMS = {
    "fbclid", "gclid", "dclid", "msclkid", "mc_cid", "mc_eid",
    "access_token", "api_key", "apikey", "auth", "email", "password", "sessionid", "token",
}
MAX_UNCOMPRESSED_BYTES = 256 * 1024 * 1024
WINDOW = timedelta(minutes=15)
LOGGER = logging.getLogger(__name__)


def normalize_url(raw: str) -> str | None:
    if len(raw) > 4096 or re.search(r"[\x00-\x20\x7f\\]", raw):
        return None
    try:
        parts = urlsplit(raw)
        if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None:
            return None
        host = parts.hostname.encode("idna").decode("ascii").rstrip(".")
        labels = host.split(".")
        if len(labels) < 2 or not all(
            re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label) for label in labels
        ):
            return None
        port = parts.port
    except (ValueError, UnicodeError):
        return None

    default_port = 443 if parts.scheme == "https" else 80
    authority = f"{host}:{port}" if port is not None and port != default_port else host
    query = []
    for param in parts.query.split("&"):
        key = unquote_plus(param.partition("=")[0]).lower()
        if not key.startswith("utm_") and key not in EXCLUDED_QUERY_PARAMS:
            query.append(param)
    return urlunsplit((parts.scheme, authority, parts.path or "/", "&".join(query), ""))


def _country_mentions(locations: str, unknown: Counter) -> set[str]:
    countries = set()
    for location in locations.split(";"):
        fields = location.split("#", 3)
        if len(fields) < 3 or not fields[2]:
            continue
        fips = fields[2].upper()
        if fips in COUNTRY_CODES:
            countries.add(COUNTRY_CODES[fips])
        else:
            # Keep raw text and URLs out of the logs.
            unknown[fips if re.fullmatch(r"[A-Z0-9]{2}", fips) else "<invalid>"] += 1
    return countries


def _article_rows(reader, batch_time: datetime, invalid: Counter, unknown: Counter):
    for row in reader:
        if len(row) < 11 or row[2] != "1":
            invalid["missing_columns_or_non_web"] += 1
            continue
        url = normalize_url(row[4])
        if not url:
            invalid["invalid_url"] += 1
            continue
        try:
            if not re.fullmatch(r"[0-9]{14}", row[1]):
                raise ValueError("invalid date length")
            observed = datetime.strptime(row[1], "%Y%m%d%H%M%S").replace(tzinfo=UTC)
        except ValueError:
            invalid["invalid_date"] += 1
            continue
        if not batch_time <= observed < batch_time + WINDOW:
            invalid["date_outside_window"] += 1
            continue

        article_id = hashlib.sha256(url.encode("utf-8")).hexdigest()
        locations = row[10] or row[9]
        countries = _country_mentions(locations, unknown)
        if not countries:
            invalid["no_mapped_location"] += 1
        for country in sorted(countries):
            yield (article_id, url, observed.replace(tzinfo=None), country)


def utc_iso(time: datetime) -> str:
    return time.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def aggregate(archive: Path, batch_time: datetime, retrieved_at: datetime, *, sample: bool = False) -> dict:
    invalid: Counter = Counter()
    unknown: Counter = Counter()
    expected_name = batch_time.strftime("%Y%m%d%H%M%S") + ".gkg.csv"
    with ZipFile(archive) as compressed, duckdb.connect(":memory:") as database:
        members = compressed.infolist()
        if len(members) != 1 or members[0].filename != expected_name:
            raise ValueError("GKG ZIP must contain exactly the matching .gkg.csv file")
        member = members[0]
        if not 0 < member.file_size <= MAX_UNCOMPRESSED_BYTES:
            raise ValueError("Uncompressed GKG file size is out of bounds")

        database.execute("SET TimeZone='UTC'")
        database.execute("""
            CREATE TABLE mentions (
                article_id VARCHAR, source_url VARCHAR, observed_at_utc TIMESTAMP, country_iso2 VARCHAR
            )
        """)
        csv.field_size_limit(MAX_UNCOMPRESSED_BYTES)
        with compressed.open(member) as binary, io.TextIOWrapper(binary, encoding="utf-8", errors="replace") as file:
            # The GKG file is tab-separated and does not use CSV quoting.
            reader = csv.reader(file, delimiter="\t", quoting=csv.QUOTE_NONE)
            pending = []
            for row in _article_rows(reader, batch_time, invalid, unknown):
                pending.append(row)
                if len(pending) == 2_000:
                    database.executemany("INSERT INTO mentions VALUES (?, ?, ?, ?)", pending)
                    pending.clear()
            if pending:
                database.executemany("INSERT INTO mentions VALUES (?, ?, ?, ?)", pending)

        LOGGER.info("Skipped GKG rows: %s", dict(sorted(invalid.items())))
        if unknown:
            LOGGER.warning("Unknown GDELT FIPS codes: %s", dict(sorted(unknown.items())[:50]))
        results = database.execute(AGGREGATION_SQL).fetchall()
    if not results and sum(invalid.values()) > invalid["no_mapped_location"]:
        raise ValueError("No usable GKG rows remained after validation")

    return {
        "schema_version": 1,
        "status": "sample" if sample else "ok",
        "generated_at_utc": utc_iso(retrieved_at),
        "source_batch_time_utc": utc_iso(batch_time),
        "window_start_utc": utc_iso(batch_time),
        "window_end_utc": utc_iso(batch_time + WINDOW),
        "countries": {
            iso: {
                "unique_article_count": count,
                "article_links": [
                    {**link, "observed_at_utc": utc_iso(link["observed_at_utc"].replace(tzinfo=UTC))} for link in links
                ],
            }
            for iso, count, links in results
        },
    }
