import hashlib
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from zipfile import ZipFile, ZipInfo

from history import __main__ as cli, storage
from history.ledger import History
from history.storage import HistoryError, Local, S3, Store
from pipeline.ingest import ORIGIN, Batch
from pipeline.transform import WINDOW

START = datetime(2026, 5, 1, 12, tzinfo=UTC)


def archive(time=START, country="JA"):
    stamp = time.strftime("%Y%m%d%H%M%S")
    name = stamp + ".gkg.csv"
    row = f"{stamp}-1\t{stamp}\t1\texample.org\thttps://example.org/shared\t\t\t\t\t\t1#City#{country}\n"
    stream = io.BytesIO()
    with ZipFile(stream, "w") as zipped:
        zipped.writestr(ZipInfo(name), row)
    data = stream.getvalue()
    batch = Batch(name + ".zip", time, len(data), hashlib.md5(data, usedforsecurity=False).hexdigest())
    return batch, data


def listing(batch):
    return f"{batch.size} {batch.checksum} {ORIGIN}{batch.name}\n".encode()


class Response(io.BytesIO):
    status = 200
    headers = {}


class PreconditionFailed(Exception):
    response = {"ResponseMetadata": {"HTTPStatusCode": 412}}


class MockS3:
    """Small pages force inventory to walk multiple continuation tokens."""

    def __init__(self):
        self.objects = {}

    def list_objects_v2(self, *, Bucket, ContinuationToken="0"):
        keys = sorted(self.objects)
        offset = int(ContinuationToken)
        page = keys[offset:offset + 2]
        result = {"Contents": [{"Key": key, "Size": len(self.objects[key])} for key in page],
                  "KeyCount": len(page), "IsTruncated": offset + 2 < len(keys)}
        if result["IsTruncated"]:
            result["NextContinuationToken"] = str(offset + 2)
        return result

    def get_object(self, *, Bucket, Key):
        body = self.objects[Key]
        return {"ContentLength": len(body), "Body": io.BytesIO(body)}

    def put_object(self, *, Bucket, Key, Body, IfNoneMatch):
        if IfNoneMatch != "*":
            raise AssertionError("unsafe write")
        if Key in self.objects:
            raise PreconditionFailed()
        self.objects[Key] = Body


class HistoryContract:
    def ingest(self, time=START, country="JA", *, refetch=False, history=None):
        batch, data = archive(time, country)

        def download(path):
            path.write_bytes(data)
            return hashlib.sha256(data).hexdigest()

        return (history or self.history()).ingest(batch, "masterfilelist.txt", download, refetch=refetch)[0]

    def history(self):
        return History(Store(self.backend))

    def test_incremental_idempotency_replay_and_input_version(self):
        self.assertEqual(self.ingest(), "committed")
        before = Store(self.backend)
        self.assertEqual(len(before.sizes), 5)
        self.assertFalse(any(key.endswith(".zip") for key in before.sizes))
        batch, _ = archive()
        self.assertEqual(History(before).ingest(batch, "lastupdate.txt", self.fail)[0], "reused")
        self.assertEqual(before.operations["put"], 0)
        self.assertEqual(self.ingest(refetch=True), "reproduced")
        with self.assertRaisesRegex(HistoryError, "input_version_conflict"):
            self.ingest(country="US")
        with self.assertRaisesRegex(HistoryError, "input_version_conflict"):
            self.history().ingest(batch, "lastupdate.txt", lambda path: "0" * 64, refetch=True)
        self.assertEqual(Store(self.backend).sizes, before.sizes)

    def test_missing_partial_and_late_arrival_deduplicate_across_windows(self):
        end = START + 2 * WINDOW
        self.assertIsNone(self.history().query(START, end)["unique_articles_by_country"])
        self.ingest(START + WINDOW)
        partial = self.history().query(START, end)
        self.assertEqual(partial["missing_utc"], ["2026-05-01T12:00:00Z"])
        self.assertEqual(partial["unique_articles_by_country"], {"JP": 1})
        self.ingest()
        complete = self.history().query(START, end)
        self.assertEqual(complete["coverage"], "complete")
        self.assertEqual(complete["unique_articles_by_country"]["JP"], 1)
        self.assertEqual(complete["unique_articles_by_country"]["US"], 0)

    def test_unknown_code_and_no_mapped_country_are_not_missing(self):
        self.ingest(country="ZZ")
        result = self.history().query(START, START + WINDOW)
        self.assertEqual(result["available_batches"], 1)
        self.assertEqual(result["unknown_country_codes"], {"ZZ": 1})
        self.assertEqual(result["observations_without_mapped_country"], 1)
        self.assertNotIn("ZZ", result["unique_articles_by_country"])
        self.assertEqual(result["unique_articles_by_country"]["JP"], 0)

    def test_interrupted_before_commit_is_invisible_and_resumable(self):
        create = self.backend.create

        def interrupt(key, body):
            if key.endswith("commit.json"):
                raise OSError("interrupted")
            create(key, body)

        with patch.object(self.backend, "create", side_effect=interrupt), self.assertRaises(OSError):
            self.ingest()
        history = self.history()
        self.assertEqual(len(history.store.sizes), 4)
        self.assertEqual(history.query(START, START + WINDOW)["coverage"], "missing")
        with self.assertRaisesRegex(HistoryError, "input_version_conflict"):
            self.ingest(country="US")
        self.assertEqual(self.ingest(history=history), "committed")
        self.assertEqual(history.store.operations["put"], 1)

    def test_corruption_of_data_or_ledger_fails_closed(self):
        self.ingest()
        for key, size in Store(self.backend).sizes.items():
            original = self.backend.read(key, size)
            self.replace(key, original.replace(b"gdelt", b"xdelt") if key.endswith(".json") else b"x" * size)
            with self.subTest(key=key), self.assertRaisesRegex(HistoryError, "hash_mismatch"):
                self.history().query(START, START + WINDOW)
            with self.assertRaises(HistoryError):
                self.ingest()
            self.replace(key, original)

    def test_racing_writers_with_stale_inventories_cannot_overwrite(self):
        loser = self.history()
        self.ingest()
        with self.assertRaisesRegex(HistoryError, "write_conflict"):
            self.ingest(country="US", history=loser)
        self.assertEqual(self.history().query(START, START + WINDOW)["unique_articles_by_country"]["JP"], 1)

    def test_preflight_counts_entire_root_before_first_write(self):
        for key in ("previous/v0/empty", "orphan/stage", "old/commit.json"):
            self.backend.create(key, b"x" * 100)
        with patch.object(storage, "MAX_BYTES", 301), self.assertRaisesRegex(HistoryError, "capacity_limit"):
            self.ingest()
        with patch.object(storage, "MAX_OBJECTS", 7), self.assertRaisesRegex(HistoryError, "object_limit"):
            self.ingest()
        current = Store(self.backend)
        self.assertEqual(current.metrics()["stored_bytes"], 300)
        self.assertEqual(current.metrics()["objects"], 3)
        with patch.object(self.backend, "list_page", side_effect=OSError), self.assertRaises(OSError):
            self.ingest()
        self.assertEqual(Store(self.backend).sizes, current.sizes)

    def test_insufficient_readback_budget_stops_before_writing(self):
        with patch.object(storage, "MAX_OPERATIONS", 10), self.assertRaisesRegex(HistoryError, "operation_or_transfer"):
            self.ingest()
        self.assertFalse(Store(self.backend).sizes)

    def test_missing_input_cannot_be_replaced_by_another_generation(self):
        self.ingest()
        history = self.history()
        key = next(key for key in history.store.sizes if key.endswith("input.json"))
        del history.store.sizes[key]
        with patch("history.ledger.PROCESSING", "gkg-v2"), self.assertRaisesRegex(HistoryError, "missing_input"):
            self.ingest(history=history, country="US")

    def test_span_and_operation_and_transfer_guards(self):
        self.ingest()
        with self.assertRaisesRegex(HistoryError, "retention_span_limit"):
            self.ingest(START + timedelta(days=7))
        with self.assertRaisesRegex(HistoryError, "invalid_range"):
            self.history().query(START, START + timedelta(days=7) + WINDOW)
        history = self.history()
        for limit in ("MAX_OPERATIONS", "MAX_TRANSFER"):
            with patch.object(storage, limit, 1), self.assertRaisesRegex(HistoryError, "operation_or_transfer"):
                history.query(START, START + WINDOW)

    def test_readback_damage_prevents_commit(self):
        read = self.backend.read

        def damage(key, size):
            return b"x" * size if key.endswith("article.parquet") else read(key, size)

        with patch.object(self.backend, "read", side_effect=damage):
            with self.assertRaisesRegex(HistoryError, "readback_mismatch"):
                self.ingest()
        self.assertEqual(self.history().query(START, START + WINDOW)["coverage"], "missing")
        self.assertEqual(self.ingest(), "committed")

    def test_missing_committed_file_is_not_a_gap(self):
        self.ingest()
        history = self.history()
        key = next(key for key in history.store.sizes if key.endswith("article.parquet"))
        del history.store.sizes[key]
        with self.assertRaisesRegex(HistoryError, "missing_object"):
            history.query(START, START + WINDOW)

    def test_new_processing_generation_keeps_input_and_old_files(self):
        self.ingest()
        with patch("history.ledger.PROCESSING", "gkg-v2"):
            with self.assertRaisesRegex(HistoryError, "input_version_conflict"):
                self.ingest(country="US")
            self.assertEqual(self.ingest(), "committed")
        self.assertEqual(len(Store(self.backend).sizes), 9)
        self.assertEqual(self.ingest(), "reused")

    def test_v1_mismatch_rejected_before_storage(self):
        with patch("history.ledger.aggregate", return_value={"countries": {}}):
            with self.assertRaisesRegex(HistoryError, "v1_counts_differ"):
                self.ingest()
        self.assertEqual(Store(self.backend).sizes, {})


class TestLocal(HistoryContract, unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.backend = Local(Path(temp.name))

    def replace(self, key, data):
        (self.backend.root / key).write_bytes(data)

    def test_competing_local_writer_stops_before_inventory(self):
        with self.backend.writer():
            with self.assertRaisesRegex(HistoryError, "writer_busy"), self.backend.writer():
                self.fail()

    def test_symlink_blocks_inventory(self):
        (self.backend.root / "outside").symlink_to(self.backend.root.parent)
        with self.assertRaisesRegex(HistoryError, "unsafe_object"):
            Store(self.backend)


class TestS3(HistoryContract, unittest.TestCase):
    def setUp(self):
        self.backend = S3(MockS3(), "test")

    def replace(self, key, data):
        self.backend.client.objects[key] = data

    def test_unmeasurable_inventory_aborts(self):
        for page in ({"IsTruncated": True, "KeyCount": 0}, {"IsTruncated": False, "KeyCount": 1}):
            with patch.object(self.backend.client, "list_objects_v2", return_value=page):
                with self.assertRaisesRegex(HistoryError, "incomplete_inventory"):
                    self.ingest()
        self.assertFalse(self.backend.client.objects)

    def test_requires_opt_in_and_complete_explicit_settings(self):
        settings = {"HISTORY_S3_" + k: v for k, v in {
            "ENDPOINT": "https://storage.invalid", "BUCKET": "test", "ACCESS_KEY_ID": "fake",
            "SECRET_ACCESS_KEY": "fake", "ENABLED": "true",
        }.items()}
        for key in settings:
            with self.assertRaisesRegex(HistoryError, "s3_disabled_or_incomplete"):
                S3.from_env({**settings, key: ""})
        with self.assertRaisesRegex(HistoryError, "invalid_endpoint"):
            S3.from_env({**settings, "HISTORY_S3_ENDPOINT": "http://storage.invalid"})


class TestCLI(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = temp.name

    def run_cli(self, *args, error=False, s3=False):
        output = io.StringIO()
        with redirect_stdout(output):
            result = cli.main((["--s3"] if s3 else ["--root", self.root]) + list(args))
        self.assertEqual(result, int(error), output.getvalue())
        return json.loads(output.getvalue())

    @patch("history.source.OPENER.open", side_effect=AssertionError)
    def test_offline_sample_is_separate_and_repeatable(self, opener):
        report = self.run_cli("sample")
        self.assertEqual(report["period"]["unique_articles_by_country"]["JP"], 9)
        self.assertEqual(report["batches"][0]["quality"]["observations"], 15)
        self.assertEqual(self.run_cli("sample")["batches"][0]["result"], "reused")
        self.assertEqual(self.run_cli("query", "20260501120000", "20260501121500")["period"]["coverage"], "missing")
        opener.assert_not_called()

    @patch("history.source.OPENER.open")
    def test_latest_404_and_exact_historical_retry(self, opener):
        batch, data = archive()
        other, _ = archive(START - WINDOW)
        opener.side_effect = [
            Response(listing(batch)), HTTPError("url", 404, "", {}, None),
            Response(listing(other)), Response(listing(batch)), Response(data), Response(listing(batch)),
        ]
        failed = self.run_cli("ingest", "--latest", error=True)
        self.assertEqual(failed["http"], 404)
        self.assertEqual(failed["target_utc"], "2026-05-01T12:00:00Z")
        missing = self.run_cli("ingest", "--batch", "20260501120000", error=True)
        self.assertEqual(missing["error"], "exact_entry_not_in_probe")
        self.assertEqual(missing["usage"]["objects"], 0)
        result = self.run_cli("ingest", "--batch", "20260501120000")
        self.assertEqual(result["period"]["unique_articles_by_country"]["JP"], 1)
        self.assertEqual(self.run_cli("ingest", "--latest")["source_requests"], 1)

    @patch("history.source.OPENER.open")
    def test_multiple_explicit_times_share_one_index_and_replay(self, opener):
        first, one = archive()
        last, two = archive(START + 2 * WINDOW)
        index = listing(last) + listing(first)
        opener.side_effect = [Response(index), Response(one), Response(two), Response(index), Response(one)]
        result = self.run_cli("ingest", "--batch", "20260501123000", "20260501120000")
        self.assertEqual(result["source_requests"], 3)
        self.assertEqual(result["period"]["coverage"], "partial")
        self.assertEqual(result["period"]["unique_articles_by_country"], {"JP": 1})
        again = self.run_cli("ingest", "--batch", "20260501120000", "--refetch")
        self.assertEqual(again["batches"][0]["result"], "reproduced")

    @patch("history.source.OPENER.open")
    def test_limits_and_disabled_external_storage_precede_download(self, opener):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self.run_cli("ingest", "--batch", "20260501120000", "20260501121500", "20260501123000", "20260501124500")
        with patch.dict(os.environ, {}, clear=True):
            result = self.run_cli("ingest", "--latest", s3=True, error=True)
            self.assertEqual(result["error"], "s3_disabled_or_incomplete")
        with patch.object(S3, "from_env", side_effect=OSError("private connection details")):
            self.assertNotIn("private", str(self.run_cli("usage", s3=True, error=True)))
        opener.assert_not_called()
