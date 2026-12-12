"""Measure recent and historical GKG batches and report only aggregate metrics."""

import csv
import logging
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import mean
from tempfile import TemporaryDirectory
from time import perf_counter
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile

import duckdb

from pipeline.transform import MAX_UNCOMPRESSED_BYTES, WINDOW, aggregate, utc_iso

from .gdelt_source import ATTEMPTS, CHUNK_BYTES, MAX_REQUESTS, TOTAL_BYTES, FetchError, GdeltSource, select_batch
from .history_data import COUNTRY_MAPPING_SHA256, DataQualityError, country_counts, encode_json, write_parquet

HISTORY_AGE = timedelta(days=30)
FALLBACK_LOOKBACK = timedelta(hours=1)
BATCHES_PER_DAY = 96
FORECAST_DAYS = 30


def _expand_archive(archive, directory, batch):
    text_path = directory / "input.tsv"
    with ZipFile(archive) as zipped:
        members = zipped.infolist()
        if len(members) != 1 or members[0].filename != batch.name.removesuffix(".zip"):
            raise ValueError("Unexpected ZIP member")
        member = members[0]
        if (not 0 < member.file_size <= MAX_UNCOMPRESSED_BYTES
                or member.compress_type not in {ZIP_STORED, ZIP_DEFLATED} or member.flag_bits & 1):
            raise ValueError("ZIP member outside supported limits")
        length = 0
        with zipped.open(member) as source, text_path.open("wb") as output:
            while chunk := source.read(CHUNK_BYTES):
                length += len(chunk)
                if length > MAX_UNCOMPRESSED_BYTES:
                    raise ValueError("ZIP expansion limit exceeded")
                output.write(chunk)
        if length != member.file_size:
            raise ValueError("ZIP member length mismatch")
    return text_path, length


def _measure_archive(archive, directory, batch, result):
    begin = perf_counter()
    try:
        text_path, result["tsv_bytes"] = _expand_archive(archive, directory, batch)
    except (BadZipFile, OSError, ValueError, EOFError):
        result["status"] = "invalid_zip"
        return
    result["expand_seconds"] = perf_counter() - begin

    begin = perf_counter()
    try:
        with text_path.open(encoding="utf-8", errors="replace", newline="") as rows:
            files, result["quality"] = write_parquet(directory, rows, batch.time)
    except DataQualityError as error:
        result.update(status="quality_rejected", quality=error.quality)
        return
    except (csv.Error, OSError, duckdb.Error, ValueError):
        result["status"] = "conversion_failed"
        return
    finally:
        result["convert_seconds"] = perf_counter() - begin
    result["parquet"] = {name: info["bytes"] for name, info in files.items()}
    ledger = encode_json({
        "schema_version": 1, "processing_version": "gdelt-benchmark-1", "data_kind": "live",
        "source": "gdelt-v2-gkg", "source_index": "lastupdate.txt" if result["role"] == "recent" else "masterfilelist.txt",
        "batch_start_utc": utc_iso(batch.time), "window_end_utc": utc_iso(batch.time + WINDOW),
        "retrieved_at_utc": result["retrieved_at_utc"], "raw_bytes": batch.size, "raw_md5": batch.checksum,
        "raw_sha256": result["sha256"], "country_mapping_sha256": COUNTRY_MAPPING_SHA256,
        "quality": result["quality"], "files": files,
    })
    (directory / "batch.json").write_bytes(ledger)
    result["ledger_bytes"] = len(ledger)

    begin = perf_counter()
    try:
        counts = country_counts([directory])
        payload = encode_json({
            "schema_version": 1, "data_kind": "live", "window_start_utc": utc_iso(batch.time),
            "window_end_utc": utc_iso(batch.time + WINDOW), "expected_batches": 1, "available_batches": 1,
            "unique_articles_by_country": counts,
        })
    except duckdb.Error:
        result["status"] = "aggregation_failed"
        return
    finally:
        result["aggregate_seconds"] = perf_counter() - begin
    result["json_bytes"] = len(payload)
    result["countries"] = len(counts)

    begin = perf_counter()
    try:
        snapshot = aggregate(archive, batch.time, datetime.now(UTC))
        baseline = {country: entry["unique_article_count"] for country, entry in snapshot["countries"].items()}
        result["v1_json_bytes"] = len(encode_json(snapshot)) + 1  # pipeline.site appends a newline
        result["different_countries"] = sum(counts.get(code) != baseline.get(code) for code in counts.keys() | baseline.keys())
        result["status"] = "counts_differ" if result["different_countries"] else "ok"
    except (BadZipFile, csv.Error, duckdb.Error, OSError, ValueError):
        result["status"] = "v1_comparison_failed"
    finally:
        result["v1_seconds"] = perf_counter() - begin


def _measure_batch(source, root, batch, result):
    result["time"] = utc_iso(batch.time)
    result["expected_bytes"] = batch.size
    directory = root / result["role"]
    directory.mkdir()
    archive = directory / batch.name
    begin = perf_counter()
    try:
        result["sha256"] = source.download(batch, archive, stage=f"{result['role']}_zip")
    finally:
        result["download_seconds"] = perf_counter() - begin
    result["retrieved_at_utc"] = utc_iso(datetime.now(UTC))
    result["zip_bytes"] = archive.stat().st_size
    _measure_archive(archive, directory, batch, result)


def _replay(source, root, batch, initial):
    if not initial.get("sha256"):
        return {"status": "skipped_without_verified_archive"}
    path = root / "replay.zip"
    begin = perf_counter()
    try:
        sha256 = source.download(batch, path, stage="historical_replay")
        return {
            "status": "same_sha256" if sha256 == initial["sha256"] else "different_sha256",
            "bytes": path.stat().st_size, "seconds": perf_counter() - begin, "sha256": sha256,
        }
    except FetchError as error:
        return {"status": str(error), "seconds": perf_counter() - begin}
    finally:
        path.unlink(missing_ok=True)


def run_benchmark(source, root, *, now, report):
    recent, historical = report["batches"]
    cutoff = now - HISTORY_AGE
    fallback_until = None
    latest = None
    try:
        latest = source.latest()
        recent["time"] = utc_iso(latest.time)
        report["latest_offset_seconds"] = int((latest.time - now).total_seconds())
        if latest.time > now + WINDOW:
            recent["status"] = "future_latest_batch"
            fallback_until = now
        else:
            cutoff = min(now, latest.time) - HISTORY_AGE
            _measure_batch(source, root, latest, recent)
    except FetchError as error:
        recent["status"] = str(error)
        if error.unavailable:
            # Only earlier 15-minute slots. Never retry the same ZIP via the master.
            fallback_until = min(now, latest.time - WINDOW) if latest else now

    report["historical_cutoff_utc"] = utc_iso(cutoff)
    try:
        entries = source.master_entries()
    except FetchError as error:
        historical["status"] = str(error)
        if fallback_until is not None:
            report["batches"].append({"role": "fallback", "status": str(error)})
        return

    if fallback_until is not None:
        fallback = {"role": "fallback", "status": "not_attempted"}
        report["batches"].append(fallback)
        try:
            candidate = select_batch(entries, fallback_until, since=now - FALLBACK_LOOKBACK)
            _measure_batch(source, root, candidate, fallback)
        except FetchError as error:
            fallback["status"] = str(error)

    try:
        old = select_batch(entries, cutoff)
    except FetchError as error:
        historical["status"] = str(error)
        return
    try:
        _measure_batch(source, root, old, historical)
    except FetchError as error:
        historical["status"] = str(error)
    report["replay"] = _replay(source, root, old, historical)


def _forecast(batches):
    samples = [batch for batch in batches if batch["status"] == "ok"]
    if not samples:
        return []
    totals = {
        "元ZIP": [sample["zip_bytes"] for sample in samples],
        "Silver Parquet": [sum(sample["parquet"].values()) for sample in samples],
        "台帳JSON": [sample["ledger_bytes"] for sample in samples],
        "集計JSON": [sample["json_bytes"] for sample in samples],
    }
    totals["Silver + 台帳 + 集計"] = [sum(parts) for parts in zip(
        totals["Silver Parquet"], totals["台帳JSON"], totals["集計JSON"], strict=True,
    )]
    return [(label, len(values), mean(values)) for label, values in totals.items()]


def _number(value, spec=",d"):
    return "未計測" if value is None else format(value, spec)


def render_summary(report, source):
    lines = [
        "# GDELT 履歴基盤の実データ計測", "",
        f"- 計測開始 {report['started_utc']}。GDELT 2.0 GKG 通常版。DuckDB {duckdb.__version__}、Parquet処理1スレッド。",
        f"- HTTP試行 {len(source.events)} / {MAX_REQUESTS} 回、受信ボディ {source.received_bytes:,} / {TOTAL_BYTES:,} B。"
        f"マスター一覧の探索 {source.master_mode or '未確認'}。",
        f"- 過去候補の締め切り {report.get('historical_cutoff_utc', '未判定')}。",
        "- 各バッチの実測は取得・整合性検証・処理の到達段階まで。`ok` は現行v1と国別件数が一致した状態。",
    ]
    if "latest_offset_seconds" in report:
        lines.append(f"- 最新のバッチ時刻と計測開始の差 {report['latest_offset_seconds']:+d} 秒（正なら開始より先）。")
    batches = {batch["role"]: batch for batch in report["batches"]}
    if "fallback" in batches:
        lines.append(
            f"- **最新（recent）の計測失敗** `{batches['recent']['status']}`。"
            f"直近の代替（fallback）の結果は `{batches['fallback']['status']}`。最新分の失敗はジョブ結果に残ります。"
        )
    if report.get("run_error"):
        lines.append(f"- ジョブ異常 {report['run_error']}。")
    lines.extend([
        "", "## バッチごとの実測", "",
        "| バッチ | UTC | 結果 | 予定ZIP B | 検証済みZIP B | 展開 B | 記事/観測/言及 | 国数 / v1差分の国数 |",
        "| --- | --- | --- | ---: | ---: | ---: | --- | --- |",
    ])
    for batch in report["batches"]:
        quality = batch.get("quality", {})
        counts = " / ".join(_number(quality.get(key)) for key in ("articles", "observations", "mentions"))
        lines.append(
            f"| {batch['role']} | {batch.get('time', '未特定')} | {batch['status']} | {_number(batch.get('expected_bytes'))} | "
            f"{_number(batch.get('zip_bytes'))} | {_number(batch.get('tsv_bytes'))} | {counts} | "
            f"{_number(batch.get('countries'))} / {_number(batch.get('different_countries'))} |"
        )
    lines.extend([
        "", "| バッチ | 記事Parquet B | 観測Parquet B | 言及Parquet B | 台帳 B | 集計JSON B | 現行v1 JSON B |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ])
    for batch in report["batches"]:
        fields = [_number(batch.get("parquet", {}).get(f"{name}.parquet")) for name in ("article", "observation", "location_mention")]
        fields.extend(_number(batch.get(metric)) for metric in ("ledger_bytes", "json_bytes", "v1_json_bytes"))
        lines.append(f"| {batch['role']} | " + " | ".join(fields) + " |")
    lines.extend([
        "", "| バッチ | 取得・照合 秒 | 展開 秒 | 変換・Parquet出力 秒 | 再集計・JSON化 秒 | v1比較 秒 |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ])
    for batch in report["batches"]:
        times = [_number(batch.get(f"{key}_seconds"), ".3f") for key in ("download", "expand", "convert", "aggregate", "v1")]
        lines.append(f"| {batch['role']} | " + " | ".join(times) + " |")
    lines.extend(["", "## 品質・再取得", ""])
    for batch in report["batches"]:
        quality = batch.get("quality")
        if quality:
            rejects = ", ".join(f"{key}={count:,}" for key, count in sorted(quality["skipped"].items())) or "なし"
            lines.append(
                f"- {batch['role']} 入力 {quality['input_rows']:,} 行、受理 {quality['accepted_rows']:,} 行、"
                f"未知コード出現 {sum(quality['unknown_country_codes'].values()):,} 件、"
                f"有効な国の言及がない観測 {quality['observations_without_mapped_country']:,} 件。棄却 {rejects}。"
            )
        else:
            lines.append(f"- {batch['role']} の品質は未計測。")
        if batch.get("sha256"):
            lines.append(f"- {batch['role']} ZIP SHA-256 `{batch['sha256']}`。")
    replay = report["replay"]
    lines.append(f"- 過去ZIP再取得 {replay['status']}。検証済みバイト {_number(replay.get('bytes'))}、秒 {_number(replay.get('seconds'), '.3f')}。")
    if replay.get("sha256"):
        lines.append(f"- 再取得 ZIP SHA-256 `{replay['sha256']}`。")

    lines.extend([
        "", "## HTTP試行", "",
        "応答観測はランナーがヘッダーを受け取った時刻です。Last-Modified は配信元が示す更新時刻で、公開開始時刻は未確定です。",
        "", "| 処理 | 試行 | HTTP | 受信 B | 秒 | 結果 | 応答観測 UTC | Last-Modified UTC |",
        "| --- | ---: | ---: | ---: | ---: | --- | --- | --- |",
    ])
    for event in source.events:
        lines.append(
            f"| {event['stage']} | {event['attempt']}/{ATTEMPTS} | {event['http'] or '–'} | {event['bytes']:,} | "
            f"{event['seconds']:.3f} | {event['result']} | {event['observed_at_utc'] or '–'} | {event['last_modified_utc'] or '–'} |"
        )
    if not source.events:
        lines.append("| 未試行 | – | – | – | – | – | – | – |")

    lines.extend(["", "## 保存容量の試算", "", "現行v1と件数が一致した少数標本の平均を単純換算。全バッチのばらつき、世代重複、バックアップは未計測。", ""])
    forecast = _forecast(report["batches"])
    if forecast:
        lines.extend(["| 対象 | 標本数 | 平均 B/バッチ | 96バッチ B/日 | 2,880バッチ B/30日 |", "| --- | ---: | ---: | ---: | ---: |"])
        for label, count, average in forecast:
            day = average * BATCHES_PER_DAY
            lines.append(f"| {label} | {count} | {average:,.1f} | {day:,.0f} | {day * FORECAST_DAYS:,.0f} |")
    else:
        lines.append("有効な標本がないため試算なし。")
    return "\n".join(lines) + "\n"


def main():
    now = datetime.now(UTC).replace(microsecond=0)
    source = GdeltSource()
    report = {
        "started_utc": utc_iso(now),
        "batches": [{"role": role, "status": "not_attempted"} for role in ("recent", "historical")],
        "replay": {"status": "not_attempted"},
    }
    try:
        with TemporaryDirectory(prefix="global-pulse-gdelt-benchmark-") as folder:
            run_benchmark(source, Path(folder), now=now, report=report)
    except Exception:
        # Exception messages from third-party parsers can contain raw row data.
        report["run_error"] = "internal_processing_error"
    summary = render_summary(report, source)
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if target:
        Path(target).write_text(summary, encoding="utf-8")
    # The GitHub Actions jobs API exposes logs but not the step summary.
    print(summary, end="")
    complete = all(batch["status"] == "ok" for batch in report["batches"])
    return 0 if complete and report["replay"]["status"] == "same_sha256" and not report.get("run_error") else 1


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)  # Report only the structured, sanitised benchmark results.
    raise SystemExit(main())
