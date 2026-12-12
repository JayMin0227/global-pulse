import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import duckdb

from experiments import history_poc as history

START = datetime(2026, 5, 1, 12, tzinfo=UTC)
END = START + history.WINDOW


class HistoryPoCTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.fixture = history.FIXTURE.read_bytes()

    def test_replay_keeps_the_original_parquet_and_rejects_changed_input(self):
        commit = history.store_batch(self.root, START, self.fixture)
        before = {file: file.stat().st_mtime_ns for file in self.root.rglob("*.*")}
        with patch.object(history, "_write_parquet", side_effect=AssertionError("unexpected rewrite")):
            self.assertEqual(history.store_batch(self.root, START, self.fixture), commit)
            with self.assertRaisesRegex(ValueError, "Different fixture bytes"):
                history.store_batch(self.root, START, self.fixture + b"\n")
        self.assertEqual({file: file.stat().st_mtime_ns for file in self.root.rglob("*.*")}, before)
        self.assertEqual(commit["quality"]["skipped"]["outside_window"], 1)

    def test_late_batch_fills_the_gap_and_does_not_double_count_a_url(self):
        next_start = END + history.WINDOW
        start_of_next_record = next_start.strftime("%Y%m%d%H%M%S").encode("ascii")
        row = self.fixture.splitlines()[0].split(b"\t")
        row[1] = start_of_next_record  # same URL and record ID in a different batch
        history.store_batch(self.root, next_start, b"\t".join(row) + b"\n")
        history.store_batch(self.root, START, self.fixture)

        next_end = next_start + history.WINDOW
        partial = history.aggregate_range(self.root, START, next_end)
        current = history.aggregate_range(self.root, START, END)
        later = history.aggregate_range(self.root, next_start, next_end)
        self.assertEqual(partial["expected_batches"], 3)
        self.assertEqual(partial["available_batches"], 2)
        self.assertEqual(partial["missing_batch_times_utc"], ["2026-05-01T12:15:00Z"])
        self.assertEqual(current["unique_articles_by_country"]["JP"], 9)
        self.assertEqual(later["unique_articles_by_country"]["JP"], 1)
        self.assertEqual(partial["unique_articles_by_country"], current["unique_articles_by_country"])

        row[1] = b"20260501121500"
        row[4] = b"https://example.org/dispatch/new-url"
        history.store_batch(self.root, END, b"\t".join(row) + b"\n")
        filled = history.aggregate_range(self.root, START, next_end)
        self.assertEqual(filled["available_batches"], 3)
        self.assertEqual(filled["missing_batch_times_utc"], [])
        self.assertEqual(filled["unique_articles_by_country"]["JP"], 10)

    def test_observations_without_mapped_countries_are_preserved(self):
        row = next(line for line in self.fixture.splitlines() if b"/missing-location" in line)
        missing = history.aggregate_range(self.root, START, END)
        self.assertIsNone(missing["unique_articles_by_country"])

        history.store_batch(self.root, START, row + b"\n")
        observed = history.aggregate_range(self.root, START, END)
        self.assertEqual(observed["data_kind"], "sample")
        self.assertEqual(observed["available_batches"], 1)
        self.assertEqual(observed["missing_batch_times_utc"], [])
        self.assertEqual(observed["unique_articles_by_country"], {})
        path = next(self.root.rglob("observation.parquet"))
        with duckdb.connect() as db:
            count = db.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(path)]).fetchone()
        self.assertEqual(count, (1,))

    def test_duplicate_records_are_deduplicated_or_rejected_if_conflicting(self):
        row = self.fixture.splitlines()[0]
        changed = row.replace(b"/dispatch/pacific", b"/dispatch/revision")
        with self.assertRaisesRegex(ValueError, "Conflicting observations"):
            history.store_batch(self.root, START, b"\n".join([row, changed]))
        commit = history.store_batch(self.root, START, b"\n".join([row, row]))
        self.assertEqual(commit["quality"]["skipped"]["duplicate_record"], 1)
        path = next(self.root.rglob("observation.parquet"))
        with duckdb.connect() as db:
            count = db.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(path)]).fetchone()
        self.assertEqual(count, (1,))

    def test_failed_write_remains_missing_and_can_be_replayed(self):
        def fail(directory, *_):
            (directory / "article.parquet").write_bytes(b"partial")
            raise OSError("fixture write interrupted")

        with patch.object(history, "_write_parquet", side_effect=fail):
            with self.assertRaisesRegex(OSError, "interrupted"):
                history.store_batch(self.root, START, self.fixture)
        self.assertEqual(list(self.root.rglob("*.parquet")), [])
        self.assertIsNone(history.aggregate_range(self.root, START, END)["unique_articles_by_country"])
        history.store_batch(self.root, START, self.fixture)
        self.assertEqual(history.aggregate_range(self.root, START, END)["available_batches"], 1)

    def test_corrupt_parquet_is_rejected_before_aggregation_or_replay(self):
        history.store_batch(self.root, START, self.fixture)
        path = next(self.root.rglob("location_mention.parquet"))
        data = path.read_bytes()
        path.write_bytes(bytes([data[0] ^ 1]) + data[1:])
        with self.assertRaisesRegex(ValueError, "recorded digest"):
            history.aggregate_range(self.root, START, END)
        with self.assertRaisesRegex(ValueError, "recorded digest"):
            history.store_batch(self.root, START, self.fixture)

    def test_invalid_range_and_unusable_input_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "15-minute boundary"):
            history.aggregate_range(self.root, END - timedelta(minutes=1), END)
        with self.assertRaisesRegex(ValueError, "No valid observations"):
            history.store_batch(self.root, START, b"invalid\trow\n")
        self.assertEqual(history.aggregate_range(self.root, START, END)["available_batches"], 0)
