import hashlib
import io
import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from zipfile import ZipFile

from pipeline import ingest, site, transform

FIXTURE = Path(__file__).parent / "fixtures/20260501120000.gkg.tsv"
TIME = datetime(2026, 5, 1, 12, tzinfo=UTC)
NOW = TIME + timedelta(minutes=20)
BATCH_NAME = "20260501120000.gkg.csv.zip"
MANIFEST_URL = ingest.ORIGIN + "lastupdate.txt"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def manifest_for(name, data):
    checksum = hashlib.md5(data, usedforsecurity=False).hexdigest()
    return io.BytesIO(f"{len(data)} {checksum} {ingest.ORIGIN}{name}\n".encode("ascii"))


def request_urls(opener):
    return [request.args[0].full_url for request in opener.call_args_list]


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
            io.BytesIO(b"x" * len(expected)),
            io.BytesIO(expected),
        ]
        batch = ingest.Batch(BATCH_NAME, TIME, len(expected), hashlib.md5(expected).hexdigest())
        rediscover = Mock()
        with tempfile.TemporaryDirectory() as folder:
            downloaded, archive = ingest.download_batch(batch, Path(folder), rediscover=rediscover)
            self.assertEqual(downloaded, batch)
            self.assertEqual(archive.read_bytes(), expected)
        rediscover.assert_not_called()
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

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open")
    def test_archive_404_reloads_metadata_and_retries_same_batch(self, opener, sleep):
        url = ingest.ORIGIN + BATCH_NAME
        expected = b"verified archive"
        opener.side_effect = [
            manifest_for(BATCH_NAME, b"old metadata"),
            HTTPError(url, 404, "Not Found", {}, None),
            manifest_for(BATCH_NAME, expected),
            io.BytesIO(expected),
        ]
        with tempfile.TemporaryDirectory() as folder:
            initial = ingest.discover_batch()
            with self.assertLogs("pipeline.ingest", level="WARNING") as logs:
                batch, archive = ingest.download_batch(initial, Path(folder), rediscover=ingest.discover_batch)
            self.assertEqual(archive.read_bytes(), expected)
            self.assertEqual(list(Path(folder).iterdir()), [archive])
        self.assertEqual(batch.time, initial.time)
        self.assertNotEqual(batch.checksum, initial.checksum)
        self.assertEqual(request_urls(opener), [MANIFEST_URL, url, MANIFEST_URL, url])
        self.assertTrue(all(call.args[0].get_header("Cache-control") == "no-cache" for call in opener.call_args_list))
        sleep.assert_called_once_with(15)
        self.assertIn("stage=archive batch_time_utc=2026-05-01T12:00:00+00:00 attempt=1/3 failed (HTTP 404)", logs.output[0])

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open")
    def test_manifest_404_fails_without_retry(self, opener, sleep):
        opener.side_effect = HTTPError(MANIFEST_URL, 404, "Not Found", {}, None)
        with self.assertRaisesRegex(ingest.IngestError, r"stage=manifest.*attempt=1/3.*HTTP 404"):
            ingest.discover_batch()
        self.assertEqual(request_urls(opener), [MANIFEST_URL])
        sleep.assert_not_called()

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open")
    def test_archive_403_fails_without_retry_or_rediscovery(self, opener, sleep):
        url = ingest.ORIGIN + BATCH_NAME
        opener.side_effect = HTTPError(url, 403, "Forbidden", {}, None)
        rediscover = Mock()
        with tempfile.TemporaryDirectory() as folder:
            batch = ingest.Batch(BATCH_NAME, TIME, 20, "a" * 32)
            with self.assertRaisesRegex(ingest.IngestError, r"stage=archive.*attempt=1/3.*HTTP 403"):
                ingest.download_batch(batch, Path(folder), rediscover=rediscover)
            self.assertEqual(list(Path(folder).iterdir()), [])
        self.assertEqual(request_urls(opener), [url])
        rediscover.assert_not_called()
        sleep.assert_not_called()

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open")
    def test_incomplete_archive_cannot_replace_a_verified_file(self, opener, sleep):
        data = b"short archive"
        opener.side_effect = [io.BytesIO(data) for _ in range(3)]
        batch = ingest.Batch(BATCH_NAME, TIME, len(data) + 1, hashlib.md5(data, usedforsecurity=False).hexdigest())
        rediscover = Mock()
        with tempfile.TemporaryDirectory() as folder:
            destination = Path(folder)
            archive = destination / BATCH_NAME
            archive.write_bytes(b"existing archive")
            with (
                self.assertLogs("pipeline.ingest", level="WARNING"),
                self.assertRaisesRegex(ingest.IngestError, r"attempt=3/3.*size or checksum"),
            ):
                ingest.download_batch(batch, destination, rediscover=rediscover)
            self.assertEqual(archive.read_bytes(), b"existing archive")
            self.assertEqual(list(destination.iterdir()), [archive])
        rediscover.assert_not_called()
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
            patch("pipeline.site.download_batch", return_value=(self.batch, archive)),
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

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open")
    def test_archive_404_recovers_to_a_newer_batch(self, opener, sleep):
        old_name = "20260501114500.gkg.csv.zip"
        old_url = ingest.ORIGIN + old_name
        archive = io.BytesIO()
        with ZipFile(archive, "w") as zipped:
            zipped.write(FIXTURE, BATCH_NAME.removesuffix(".zip"))
        data = archive.getvalue()
        opener.side_effect = [
            manifest_for(old_name, b"missing archive"),
            HTTPError(old_url, 404, "Not Found", {}, None),
            manifest_for(BATCH_NAME, data),
            io.BytesIO(data),
        ]
        with self.assertLogs("pipeline.ingest", level="WARNING"):
            self.assertTrue(site.refresh(self.output, now=NOW))
        snapshot = read_json(self.snapshot_path)
        self.assertEqual(snapshot["source_batch_time_utc"], "2026-05-01T12:00:00Z")
        self.assertEqual(snapshot["countries"]["JP"]["unique_article_count"], 9)
        self.assertEqual(read_json(self.status_path)["status"], "ok")
        self.assertEqual(request_urls(opener), [MANIFEST_URL, old_url, MANIFEST_URL, ingest.ORIGIN + BATCH_NAME])
        sleep.assert_called_once_with(15)

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open")
    def test_persistent_archive_404_preserves_snapshot_even_if_manifest_regresses(self, opener, sleep):
        first = self.publish_live_fixture()
        name = "20260501121500.gkg.csv.zip"
        url = ingest.ORIGIN + name
        newer_name = "20260501123000.gkg.csv.zip"
        newer_url = ingest.ORIGIN + newer_name
        opener.side_effect = [
            manifest_for(name, b"missing archive"),
            HTTPError(url, 404, "Not Found", {}, None),
            manifest_for(newer_name, b"another missing archive"),
            HTTPError(newer_url, 404, "Not Found", {}, None),
            manifest_for(BATCH_NAME, b"already published"),
            HTTPError(newer_url, 404, "Not Found", {}, None),
        ]
        with self.assertLogs("pipeline", level="WARNING") as logs:
            self.assertFalse(site.refresh(self.output, now=NOW))
        self.assertEqual(self.snapshot_path.read_bytes(), first)
        self.assertEqual(read_json(self.status_path)["status"], "error")
        self.assertEqual(request_urls(opener), [MANIFEST_URL, url, MANIFEST_URL, newer_url, MANIFEST_URL, newer_url])
        self.assertEqual([call.args for call in sleep.call_args_list], [(15,), (30,)])
        self.assertIn("ERROR:pipeline.site:Refresh failed:", logs.output[-1])
        self.assertIn("stage=archive batch_time_utc=2026-05-01T12:30:00+00:00 attempt=3/3 failed (HTTP 404)", logs.output[-1])

    @patch("pipeline.ingest.sleep")
    @patch("pipeline.ingest.OPENER.open")
    def test_archive_404_cannot_recover_to_a_future_batch(self, opener, sleep):
        first = self.publish_live_fixture()
        name = "20260501121500.gkg.csv.zip"
        url = ingest.ORIGIN + name
        opener.side_effect = [
            manifest_for(name, b"missing archive"),
            HTTPError(url, 404, "Not Found", {}, None),
            manifest_for("20260501124500.gkg.csv.zip", b"future archive"),
        ]
        with self.assertLogs("pipeline", level="WARNING") as logs:
            self.assertFalse(site.refresh(self.output, now=NOW))
        self.assertEqual(self.snapshot_path.read_bytes(), first)
        self.assertEqual(read_json(self.status_path)["status"], "error")
        self.assertIn("GDELT manifest batch time 2026-05-01T12:45:00Z is in the future", logs.output[-1])
        self.assertEqual(request_urls(opener), [MANIFEST_URL, url, MANIFEST_URL])
        sleep.assert_called_once_with(15)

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
