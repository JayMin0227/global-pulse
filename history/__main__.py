"""Manual, bounded private history commands. No site generation or deployment."""

import argparse
import hashlib
import io
import json
import logging
import os
import re
import signal
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from zipfile import ZipFile, ZipInfo

from pipeline.ingest import Batch, parse_batch_time
from pipeline.transform import WINDOW, utc_iso

from .data import DataQualityError
from .ledger import MAX_SPAN, ROOT, History
from .source import FetchError, GdeltSource, select_batch
from .storage import HistoryError, Local, S3, Store

MAX_BATCHES = 3
MAX_SECONDS = 420


def _time(value):
    if not re.fullmatch("[0-9]{14}", value):
        raise argparse.ArgumentTypeError("expected UTC YYYYMMDDHHMMSS")
    return parse_batch_time(value)


def _arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    storage = parser.add_mutually_exclusive_group()
    storage.add_argument("--root", type=Path, default=Path(".history"))
    storage.add_argument("--s3", action="store_true")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("usage")
    commands.add_parser("sample")
    ingest = commands.add_parser("ingest")
    selection = ingest.add_mutually_exclusive_group(required=True)
    selection.add_argument("--latest", action="store_true")
    selection.add_argument("--batch", nargs="+", type=_time)
    ingest.add_argument("--refetch", action="store_true")
    query = commands.add_parser("query")
    query.add_argument("start", type=_time)
    query.add_argument("end", type=_time)
    query.add_argument("--sample", action="store_true")
    args = parser.parse_args(argv)
    if args.s3 and (args.command == "sample" or getattr(args, "sample", False)):
        parser.error("sample data requires local storage")
    if args.command == "ingest" and args.batch:
        if len(args.batch) > MAX_BATCHES or len(args.batch) != len(set(args.batch)):
            parser.error("provide 1-3 distinct UTC batches")
        if max(args.batch) - min(args.batch) >= MAX_SPAN:
            parser.error("batch window exceeds seven days")
    return args


def _sample(history):
    stamp = "20260501120000"
    fixture = ROOT / "tests" / "fixtures" / f"{stamp}.gkg.tsv"
    output = io.BytesIO()
    with ZipFile(output, "w") as archive:
        archive.writestr(ZipInfo(f"{stamp}.gkg.csv"), fixture.read_bytes())
    data = output.getvalue()
    batch = Batch(f"{stamp}.gkg.csv.zip", parse_batch_time(stamp), len(data),
                  hashlib.md5(data, usedforsecurity=False).hexdigest())

    def copy(path):
        path.write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    status, quality = history.ingest(batch, fixture.name, copy)
    return batch.time, status, quality


def _live(args, history, source, report):
    now = datetime.now(UTC)
    if args.latest:
        batches = [source.latest()]
        index = "lastupdate.txt"
    else:
        entries = source.master_entries()
        batches = []
        index = "masterfilelist.txt"
        for time in sorted(args.batch):
            report["target_utc"] = utc_iso(time)
            batches.append(select_batch(entries, time, since=time))
    listed_at = source.events[-1]["observed_at_utc"]
    for batch in batches:
        report["target_utc"] = utc_iso(batch.time)
        if batch.time > now + WINDOW:
            raise HistoryError("future_batch")
        status, quality = history.ingest(
            batch, index, lambda path: source.download(batch, path, stage="history_zip"),
            listed_at=listed_at, refetch=args.refetch,
        )
        report["batches"].append({"time_utc": utc_iso(batch.time), "result": status, "quality": quality})
    return batches[0].time, batches[-1].time + WINDOW


def _execute(args, history, source, report):
    if args.command == "query":
        report["period"] = history.query(args.start, args.end)
    elif args.command in {"sample", "ingest"}:
        if args.command == "sample":
            first, status, quality = _sample(history)
            report["batches"].append({"time_utc": utc_iso(first), "result": status, "quality": quality})
            end = first + WINDOW
        else:
            first, end = _live(args, history, source, report)
        report.pop("target_utc", None)
        report["period"] = history.query(first, end)


def _timeout(*_):
    raise HistoryError("run_timeout")


def main(argv=None):
    args = _arguments(argv)
    sample = args.command == "sample" or getattr(args, "sample", False)
    report = {"command": args.command, "storage": "s3" if args.s3 else "local", "batches": []}
    store = None
    source = GdeltSource()
    start = monotonic()
    before = signal.signal(signal.SIGALRM, _timeout)
    signal.alarm(MAX_SECONDS)
    try:
        with ExitStack() as stack:
            backend = S3.from_env(os.environ) if args.s3 else Local(args.root)
            if not args.s3 and args.command in {"ingest", "sample"}:
                stack.enter_context(backend.writer())
            store = Store(backend)
            _execute(args, History(store, sample=sample), source, report)
    except FetchError as error:
        report.update(error=str(error), http=error.http_status)
    except HistoryError as error:
        report.update(error=str(error))
    except DataQualityError as error:
        report.update(error="quality_rejected", quality=error.quality)
    except Exception as error:
        # Provider errors and parser messages can include credentials, keys or input data.
        report.update(error="operation_failed", category=type(error).__name__)
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, before)
    report.update(usage=store.metrics() if store else None, source_requests=len(source.events),
                  source_bytes=source.received_bytes, seconds=round(monotonic() - start, 3))
    print(json.dumps(report, sort_keys=True))
    return int("error" in report)


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    raise SystemExit(main())
