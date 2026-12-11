import hashlib
import io
import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from zipfile import ZipFile

from pipeline import ingest, site, transform

FIXTURE = Path(__file__).parent / "fixtures/20260501120000.gkg.tsv"
TIME = datetime(2026, 5, 1, 12, tzinfo=UTC)
NOW = TIME + timedelta(minutes=20)
BATCH_NAME = "20260501120000.gkg.csv.zip"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


class IngestTests(unittest.TestCase):
    def test_manifest_uses_gkg_and_checks_origin_and_batch_boundary(self):
        digest = "a" * 32
        url = "http://data.gdeltproject.org/gdeltv2/"
        batch = ingest.parse_manifest(
            f"100 {digest} {url}20260501120000.export.CSV.zip\n"
            f"200 {digest} {url}{BATCH_NAME}\n"
        )
        self.assertEqual(batch, ingest.Batch(BATCH_NAME, TIME, 200, digest))
        with self.assertRaises(ingest.IngestError):
            ingest.parse_manifest(f"200 {digest} https://example.org/gdeltv2/{BATCH_NAME}")
        with self.assertRaises(ValueError):
            ingest.parse_manifest(f"200 {digest} {url}20260501121100.gkg.csv.zip")

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open")
    def test_download_retries_and_validates_zip_bytes(self, opener, sleep):
        expected = b"compressed test bytes"
        opener.side_effect = [
            URLError("temporary"),
            io.BytesIO(b"wrong"),
            io.BytesIO(expected),
        ]
        batch = ingest.Batch(BATCH_NAME, TIME, len(expected), hashlib.md5(expected).hexdigest())
        with tempfile.TemporaryDirectory() as folder:
            archive = ingest.download_batch(batch, Path(folder))
            self.assertEqual(archive.read_bytes(), expected)
        self.assertEqual(opener.call_count, 3)
        self.assertEqual([call.args for call in sleep.call_args_list], [(1,), (2,)])
        self.assertEqual(opener.call_args.args[0].full_url, ingest.ORIGIN + BATCH_NAME)
        self.assertEqual(opener.call_args.kwargs["timeout"], 20)

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open", side_effect=URLError("temporary"))
    def test_retry_limit(self, opener, sleep):
        with self.assertRaises(ingest.IngestError):
            ingest.discover_batch()
        self.assertEqual(opener.call_count, 3)
        self.assertEqual(sleep.call_count, 2)


class TransformTests(unittest.TestCase):
    def test_url_normalization_and_rejected_links(self):
        self.assertEqual(
            transform.normalize_url("HTTPS://ExAmple.org:443/path?chapter=1&utm_medium=x&chapter=2#top"),
            "https://example.org/path?chapter=1&chapter=2",
        )
        for url in (
            "javascript:alert(1)", "https://example.org@elsewhere.org/",
            "https://example.org\\@elsewhere.org/", "https://example.org:invalid/", "https://example.org/a\nb",
        ):
            with self.subTest(url=url):
                self.assertIsNone(transform.normalize_url(url))

    def test_sample_deduplicates_by_country_and_validates_rows(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            with self.assertLogs("pipeline.transform", level="INFO") as logs:
                self.assertTrue(site.refresh(output, FIXTURE, now=NOW))
            snapshot_file = output / "snapshot.json"
            first = snapshot_file.read_bytes()
            snapshot = json.loads(first)
            self.assertEqual(snapshot["status"], "sample")
            self.assertEqual(snapshot["source_batch_time_utc"], "2026-05-01T12:00:00Z")
            self.assertEqual(snapshot["window_end_utc"], "2026-05-01T12:15:00Z")
            countries = snapshot["countries"]
            self.assertEqual(countries["JP"]["unique_article_count"], 9)
            self.assertEqual(countries["US"]["unique_article_count"], 8)
            self.assertEqual(countries["GB"]["unique_article_count"], 7)
            self.assertEqual(countries["IL"]["unique_article_count"], 1)
            self.assertEqual(countries["KE"]["unique_article_count"], 1)  # V1 fallback
            self.assertNotIn("ZZ", countries)
            self.assertNotIn("AQ", countries)  # no mentions, interpreted as zero by the UI
            self.assertEqual(len(countries["JP"]["article_links"]), 8)
            for code in ("JP", "GB", "US"):
                links = countries[code]["article_links"]
                pacific = [link for link in links if link["source_url"].endswith("/pacific")]
                self.assertEqual(len(pacific), 1)
                self.assertEqual(len({link["article_id"] for link in links}), len(links))
                observed = "2026-05-01T12:01:00Z" if code == "GB" else "2026-05-01T12:00:00Z"
                self.assertEqual(pacific[0]["observed_at_utc"], observed)
            self.assertIn("'ZZ': 1", "\n".join(logs.output))
            self.assertIn("'invalid_url': 1", "\n".join(logs.output))
            self.assertIn("'invalid_date': 1", "\n".join(logs.output))
            self.assertIn("'date_outside_window': 1", "\n".join(logs.output))
            self.assertTrue(site.refresh(output, FIXTURE, now=NOW + timedelta(minutes=15)))
            self.assertEqual(snapshot_file.read_bytes(), first)

    def test_map_contains_all_supported_codes_and_does_not_guess_ambiguities(self):
        data = read_json(site.WEB / "map.json")
        coverage = set(transform.COUNTRY_CODES.values())
        shapes = {entry["code"] for entry in data["shapes"] if entry["code"]}
        self.assertEqual(len(shapes), 249)
        self.assertEqual(set(data["coveredCodes"]), coverage)
        self.assertLessEqual(coverage, shapes)
        self.assertEqual(transform.COUNTRY_CODES["GZ"], "PS")
        self.assertEqual(transform.COUNTRY_CODES["WE"], "PS")
        self.assertEqual(transform.COUNTRY_CODES["OD"], "SS")
        self.assertNotIn("NT", transform.COUNTRY_CODES)


class PublishingTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.output = Path(folder.name)
        self.snapshot_path = self.output / "snapshot.json"
        self.status_path = self.output / "status.json"
        self.batch = ingest.Batch(BATCH_NAME, TIME, 200, "a" * 32)

    def publish_live_fixture(self):
        archive = self.output / BATCH_NAME
        with ZipFile(archive, "w") as zipped:
            zipped.write(FIXTURE, BATCH_NAME.removesuffix(".zip"))
        with (
            patch("pipeline.site.discover_batch", return_value=self.batch),
            patch("pipeline.site.download_batch", return_value=archive),
        ):
            self.assertTrue(site.refresh(self.output, now=NOW))
        return self.snapshot_path.read_bytes()

    def test_failure_preserves_snapshot_and_marks_health(self):
        first = self.publish_live_fixture()
        with (
            patch("pipeline.site.discover_batch", side_effect=ingest.IngestError("unavailable")),
            self.assertLogs("pipeline.site", level="ERROR"),
        ):
            self.assertFalse(site.refresh(self.output, now=NOW))
        self.assertEqual(self.snapshot_path.read_bytes(), first)
        self.assertEqual(read_json(self.status_path), {
            "schema_version": 1, "checked_at_utc": "2026-05-01T12:20:00Z", "status": "error",
        })

    def test_initial_failure_only_writes_error_status(self):
        with (
            patch("pipeline.site.discover_batch", side_effect=ingest.IngestError("unavailable")),
            self.assertLogs("pipeline.site", level="ERROR"),
        ):
            self.assertFalse(site.refresh(self.output, now=NOW))
        self.assertFalse(self.snapshot_path.exists())
        self.assertEqual(read_json(self.status_path)["status"], "error")

    def test_same_batch_reuses_snapshot_and_clears_error(self):
        first = self.publish_live_fixture()
        self.status_path.write_text('{"status":"error"}', encoding="utf-8")
        with (
            patch("pipeline.site.discover_batch", return_value=self.batch),
            patch("pipeline.site.download_batch") as download,
        ):
            self.assertTrue(site.refresh(self.output, now=NOW))
            download.assert_not_called()
        self.assertEqual(self.snapshot_path.read_bytes(), first)
        self.assertEqual(read_json(self.status_path)["status"], "ok")

    def test_old_manifest_cannot_roll_back_the_snapshot(self):
        first = self.publish_live_fixture()
        old = ingest.Batch("20260501114500.gkg.csv.zip", TIME - transform.WINDOW, 200, "b" * 32)
        with (
            patch("pipeline.site.discover_batch", return_value=old),
            patch("pipeline.site.download_batch") as download,
            self.assertLogs("pipeline.site", level="ERROR"),
        ):
            self.assertFalse(site.refresh(self.output, now=NOW))
            download.assert_not_called()
        self.assertEqual(self.snapshot_path.read_bytes(), first)

    def test_pages_snapshot_is_restored_byte_for_byte(self):
        first = self.publish_live_fixture()
        self.snapshot_path.unlink()
        with patch("pipeline.site.OPENER.open", return_value=io.BytesIO(first)):
            site.load_previous(self.output, "https://example.org/pulse/", NOW)
        self.assertEqual(self.snapshot_path.read_bytes(), first)

    def test_fetching_previous_snapshot_distinguishes_404_from_service_failure(self):
        url = "https://example.org/pulse/"
        for status in (404, 503):
            with patch("pipeline.site.OPENER.open", side_effect=HTTPError(url, status, "error", {}, None)):
                if status == 404:
                    site.load_previous(self.output, url, NOW)
                else:
                    with self.assertRaises(HTTPError):
                        site.load_previous(self.output, url, NOW)
            self.assertFalse(self.snapshot_path.exists())
