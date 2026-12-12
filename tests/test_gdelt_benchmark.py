import hashlib
import io
import os
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from zipfile import ZIP_DEFLATED, ZipFile

from experiments import gdelt_benchmark as benchmark, gdelt_source as gdelt, history_poc
from pipeline.ingest import Batch

RECENT = datetime(2026, 5, 1, 12, tzinfo=UTC)
OLD = datetime(2026, 3, 27, 12, tzinfo=UTC)
NOW = datetime(2026, 5, 1, 12, 20, tzinfo=UTC)


class Response(io.BytesIO):
    def __init__(self, body, *, status=200, headers=None):
        super().__init__(body)
        self.status = status
        self.headers = headers if headers is not None else {"Content-Length": str(len(body))}


def make_zip(time, text, *, member=None):
    output = io.BytesIO()
    with ZipFile(output, "w", compression=ZIP_DEFLATED) as archive:
        archive.writestr(member or time.strftime("%Y%m%d%H%M%S") + ".gkg.csv", text)
    return output.getvalue()


def entry(time, data):
    return Batch(time.strftime("%Y%m%d%H%M%S") + ".gkg.csv.zip", time, len(data),
                 hashlib.md5(data, usedforsecurity=False).hexdigest())


def manifest(*entries):
    return "".join(f"{batch.size} {batch.checksum} {gdelt.ORIGIN}{batch.name}\n" for batch in entries).encode("ascii")


def report():
    return {
        "started_utc": "2026-05-01T12:20:00Z", "replay": {"status": "not_attempted"},
        "batches": [{"role": role, "status": "not_attempted"} for role in ("recent", "historical")],
    }


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.source = gdelt.GdeltSource()

    @patch.object(gdelt.OPENER, "open")
    def test_range_validates_content_range_and_drops_partial_first_line(self, opener):
        listed = entry(OLD, b"archive")
        partial = manifest(entry(RECENT, b"new")) + manifest(listed)
        opener.return_value = Response(partial, status=206, headers={"Content-Range": f"bytes 50-{49 + len(partial)}/{50 + len(partial)}"})
        with patch.object(gdelt, "MASTER_BYTES", len(partial)):
            self.assertEqual(self.source.historical(NOW - benchmark.HISTORY_AGE), listed)
        request = opener.call_args.args[0]
        self.assertEqual(request.full_url, gdelt.ORIGIN + "masterfilelist.txt")
        self.assertEqual(request.get_header("Range"), f"bytes=-{len(partial)}")
        self.assertEqual(self.source.master_mode, "suffix_range")

    @patch.object(gdelt.OPENER, "open")
    def test_invalid_range_does_not_read_the_body(self, opener):
        opener.return_value = Response(b"irrelevant", status=206, headers={"Content-Range": "bytes 0-4/123"})
        with self.assertRaisesRegex(gdelt.FetchError, "invalid_content_range"):
            self.source.historical(NOW)
        self.assertEqual(self.source.received_bytes, 0)
        self.assertEqual(self.source.events[0]["http"], 206)

    @patch.object(gdelt.OPENER, "open")
    def test_ignored_range_reads_only_prefix_and_discards_incomplete_line(self, opener):
        listed = entry(OLD, b"archive")
        prefix = manifest(listed)
        tail = manifest(entry(RECENT, b"new"))
        opener.return_value = Response(prefix + tail + b"x" * 100)
        cap = len(prefix) + len(tail) - 1
        with patch.object(gdelt, "MASTER_BYTES", cap):
            self.assertEqual(self.source.historical(RECENT), listed)
        self.assertEqual(self.source.received_bytes, cap)
        self.assertEqual(self.source.master_mode, "bounded_prefix")

    @patch.object(gdelt.OPENER, "open")
    @patch.object(gdelt, "sleep")
    def test_total_budget_includes_truncated_attempts_and_replay(self, sleep, opener):
        data = b"original"
        batch = entry(OLD, data)
        opener.side_effect = [Response(data[:3], headers={"Content-Length": str(len(data))}), Response(data)]
        with tempfile.TemporaryDirectory() as folder, patch.object(gdelt, "TOTAL_BYTES", 3 + len(data)):
            path = Path(folder) / "verified.zip"
            self.assertEqual(self.source.download(batch, path, stage="historical_zip"), hashlib.sha256(data).hexdigest())
            self.assertEqual(path.read_bytes(), data)
            with self.assertRaisesRegex(gdelt.FetchError, "total_transfer_limit"):
                self.source.download(batch, Path(folder) / "replay.zip", stage="historical_replay")
        self.assertEqual([event["bytes"] for event in self.source.events], [3, len(data)])
        self.assertEqual(self.source.received_bytes, 3 + len(data))
        self.assertEqual(opener.call_count, 2)
        sleep.assert_called_once_with(1)

    @patch.object(gdelt.OPENER, "open")
    def test_partially_read_index_cannot_exceed_global_budget(self, opener):
        opener.return_value = Response(b"x" * 1_000)
        with patch.object(gdelt, "TOTAL_BYTES", 19):
            with self.assertRaisesRegex(gdelt.FetchError, "total_transfer_limit"):
                self.source.historical(NOW)
        self.assertEqual(self.source.received_bytes, 19)

    @patch.object(gdelt.OPENER, "open")
    def test_bad_archive_checksums_and_untrusted_names_do_not_leave_files(self, opener):
        batch = entry(OLD, b"original")
        opener.return_value = Response(b"modified")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "invalid.zip"
            with self.assertRaisesRegex(gdelt.FetchError, "archive_md5_mismatch"):
                self.source.download(batch, path, stage="historical_zip")
            self.assertFalse(path.exists())
            with self.assertRaisesRegex(gdelt.FetchError, "invalid_archive_entry"):
                self.source.download(Batch("https://example.org/file", OLD, 8, batch.checksum), path, stage="historical_zip")
        self.assertEqual(opener.call_count, 1)

    @patch.object(gdelt.OPENER, "open")
    @patch.object(gdelt, "sleep")
    def test_rate_limit_with_retry_after_stops_all_requests(self, sleep, opener):
        for status in (429, 503):
            with self.subTest(status=status):
                source = gdelt.GdeltSource()
                opener.reset_mock()
                opener.side_effect = HTTPError(gdelt.ORIGIN, status, "limit", {"Retry-After": "120"}, None)
                with self.assertRaisesRegex(gdelt.FetchError, "upstream_rate_limit"):
                    source.latest()
                with self.assertRaisesRegex(gdelt.FetchError, "stopped_for_upstream_rate_limit"):
                    source.historical(NOW)
                self.assertEqual(source.events[0]["http"], status)
                opener.assert_called_once()
        sleep.assert_not_called()


class BenchmarkTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.fixture = history_poc.FIXTURE.read_bytes()

    @patch.object(gdelt.OPENER, "open")
    def test_full_benchmark_compares_v1_replays_validates_and_writes_only_metrics(self, opener):
        recent = make_zip(RECENT, self.fixture)
        old = make_zip(OLD, self.fixture.replace(b"20260501", b"20260327"))
        listed = manifest(entry(OLD, old), entry(RECENT, recent))
        opener.side_effect = [
            Response(manifest(entry(RECENT, recent))), Response(recent), Response(listed, status=206, headers={
                "Content-Range": f"bytes 0-{len(listed) - 1}/{len(listed)}",
            }), Response(old), Response(old),
        ]
        output = report()
        source = gdelt.GdeltSource()
        benchmark.run_benchmark(source, self.root, now=NOW, report=output)
        self.assertEqual([batch["status"] for batch in output["batches"]], ["ok", "ok"])
        self.assertEqual(output["replay"]["status"], "same_sha256")
        self.assertEqual(source.received_bytes, len(manifest(entry(RECENT, recent))) + len(recent) + len(listed) + 2 * len(old))
        self.assertEqual(output["batches"][0]["quality"]["articles"], 14)
        self.assertEqual(output["batches"][0]["quality"]["accepted_rows"], 15)
        ledger = (self.root / "historical" / "batch.json").read_text()
        self.assertIn('"data_kind":"live"', ledger)
        self.assertNotIn("example.org", ledger)
        summary = benchmark.render_summary(output, source)
        self.assertIn("| Silver Parquet | 2 |", summary)
        self.assertIn("2,880バッチ B/30日", summary)
        self.assertIn("same_sha256", summary)
        self.assertNotIn("example.org", summary)
        self.assertNotIn(str(self.root), summary)
        self.assertFalse((self.root / "replay.zip").exists())

    @patch.object(gdelt.OPENER, "open")
    def test_unusable_batch_never_becomes_a_successful_zero(self, opener):
        raw = make_zip(RECENT, b"invalid\trow\n")
        opener.side_effect = [Response(manifest(entry(RECENT, raw))), Response(raw),
                              HTTPError(gdelt.ORIGIN, 404, "not found", {}, None)]
        output = report()
        source = gdelt.GdeltSource()
        benchmark.run_benchmark(source, self.root, now=NOW, report=output)
        recent, historical = output["batches"]
        self.assertEqual(recent["status"], "quality_rejected")
        self.assertEqual(recent["quality"]["skipped"], {"missing_columns": 1})
        self.assertNotIn("countries", recent)
        self.assertEqual(historical["status"], "http_error")
        summary = benchmark.render_summary(output, source)
        self.assertIn("有効な標本がないため試算なし", summary)
        self.assertIn("| master_probe | 1/2 | 404 |", summary)

    @patch.object(gdelt.OPENER, "open")
    def test_bad_zip_member_stops_before_conversion(self, opener):
        raw = make_zip(RECENT, self.fixture, member="../private.gkg.csv")
        opener.side_effect = [Response(manifest(entry(RECENT, raw))), Response(raw),
                              HTTPError(gdelt.ORIGIN, 404, "not found", {}, None)]
        output = report()
        benchmark.run_benchmark(gdelt.GdeltSource(), self.root, now=NOW, report=output)
        self.assertEqual(output["batches"][0]["status"], "invalid_zip")
        self.assertEqual(list(self.root.rglob("*.parquet")), [])

    @patch.object(gdelt.OPENER, "open")
    def test_expanded_size_limit_prevents_parquet_writes(self, opener):
        raw = make_zip(RECENT, self.fixture)
        opener.side_effect = [Response(manifest(entry(RECENT, raw))), Response(raw),
                              HTTPError(gdelt.ORIGIN, 404, "not found", {}, None)]
        output = report()
        with patch.object(benchmark, "MAX_UNCOMPRESSED_BYTES", 10):
            benchmark.run_benchmark(gdelt.GdeltSource(), self.root, now=NOW, report=output)
        self.assertEqual(output["batches"][0]["status"], "invalid_zip")
        self.assertEqual(list(self.root.rglob("*.parquet")), [])

    @patch.object(gdelt.OPENER, "open")
    def test_failed_replay_and_v1_mismatch_are_reported_as_separate_checks(self, opener):
        old = make_zip(OLD, self.fixture.replace(b"20260501", b"20260327"))
        opener.side_effect = [HTTPError(gdelt.ORIGIN, 404, "missing", {}, None),
                              Response(manifest(entry(OLD, old))), Response(old), Response(b"x" * len(old))]
        output = report()
        source = gdelt.GdeltSource()
        with patch.object(benchmark, "aggregate", return_value={"countries": {}}):
            benchmark.run_benchmark(source, self.root, now=NOW, report=output)
        self.assertEqual(output["batches"][1]["status"], "counts_differ")
        self.assertGreater(output["batches"][1]["different_countries"], 0)
        self.assertEqual(output["replay"]["status"], "archive_md5_mismatch")
        self.assertIn("有効な標本がないため試算なし", benchmark.render_summary(output, source))

    @patch.object(gdelt.OPENER, "open", side_effect=URLError("https://secret.example.org/private?token=value"))
    @patch.object(gdelt, "sleep")
    def test_cli_writes_failed_summary_without_exception_text(self, sleep, opener):
        summary = self.root / "summary.md"
        with patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary)}):
            self.assertEqual(benchmark.main(), 1)
        output = summary.read_text()
        self.assertIn("network_error", output)
        self.assertIn("未計測", output)
        self.assertNotIn("secret.example.org", output)
        self.assertEqual(opener.call_count, 4)
