"""Job Spark của benchmark streaming (spark-submit trong spark-driver): latency theo replay_run_id.

Đọc đầu ra Parquet của job streaming (qua `_spark_metadata`, nên chỉ thấy file đã commit), lấy
`spark_batch_ts` và `produced_ts` của các bản ghi một `replay_run_id`, gán mỗi batch với thời điểm
commit (offset log + commits trong checkpoint, file metrics của listener trên driver), rồi tính
histogram latency theo mili giây và phân vị đúng. Chỉ in MỘT dòng JSON ra stdout.

Không dùng UDF Python (executor không cần thư viện của benchmark); hàm thuần ở `stream_latency.py`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import stream_latency as sl  # noqa: E402


def read_offset_log(spark, checkpoint: str) -> dict[int, int]:
    """{batch_id: batchTimestampMs} từ `<chk>/offsets/<id>` (file ẩn .crc/.tmp bị bỏ qua)."""
    from pyspark.sql import functions as F

    try:
        rows = (
            spark.read.option("wholetext", True)
            .text(checkpoint.rstrip("/") + "/offsets")
            .select(F.input_file_name().alias("f"), "value")
            .collect()
        )
    except Exception as e:  # noqa: BLE001 - checkpoint thiếu thì gán theo thời gian
        print(f"không đọc được offset log: {e}", file=sys.stderr)
        return {}
    out = {}
    for r in rows:
        parsed = sl.parse_offset_log(r["f"], r["value"])
        if parsed:
            out[parsed[0]] = parsed[1]
    return out


def read_commit_mtimes(spark, checkpoint: str) -> dict[int, int]:
    """{batch_id: mtime ms} của `<chk>/commits/<id>` qua Hadoop FileSystem."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(checkpoint.rstrip("/") + "/commits")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return {}
    out = {}
    for st in fs.listStatus(path):
        name = st.getPath().getName()
        if name.isdigit():
            out[int(name)] = int(st.getModificationTime())
    return out


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", required=True, help="Thư mục đầu ra Parquet của job streaming")
    p.add_argument("--checkpoint", required=True, help="Checkpoint của job streaming")
    p.add_argument("--run-id", required=True, help="replay_run_id")
    p.add_argument("--metrics-file", action="append", default=[], help="File metrics (lặp được)")
    p.add_argument("--window-from-ms", type=int, help="Cửa sổ produced_ts riêng (vd lúc job chết)")
    p.add_argument("--window-to-ms", type=int)
    a = p.parse_args()

    from pyspark.sql import functions as F

    from stocklake.common.spark import get_spark
    from stocklake.streaming.sinks.kafka_to_raw import count_replay_in_raw

    metrics = []
    for path in a.metrics_file:
        f = Path(path)
        if f.exists():
            metrics += sl.parse_metrics_lines(f.read_text(encoding="utf-8"))

    spark = get_spark("stocklake-bench-stream-latency")
    try:
        counts = count_replay_in_raw(spark, a.run_id, a.output)
        df = (
            spark.read.parquet(a.output)
            .filter(F.col("replay_run_id") == a.run_id)
            .select(
                F.expr("unix_millis(spark_batch_ts)").alias("bt"),
                F.expr("unix_millis(produced_ts)").alias("pt"),
            )
        )
        per_batch = (
            df.groupBy("bt")
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.min("pt").alias("min_pt"),
                F.max("pt").alias("max_pt"),
            )
            .collect()
        )
        offsets = read_offset_log(spark, a.checkpoint)
        table = sl.batch_commit_table(offsets, metrics, read_commit_mtimes(spark, a.checkpoint))
        assigned = sl.assign_commits([r["bt"] for r in per_batch], table, metrics)

        mapping = spark.createDataFrame(
            [(int(bt), int(v["commit_ms"])) for bt, v in assigned.items()],
            "bt long, commit_ms long",
        )
        has_window = a.window_from_ms is not None and a.window_to_ms is not None
        in_window = (
            F.col("pt").between(a.window_from_ms, a.window_to_ms) if has_window else F.lit(False)
        )
        hist_rows = (
            df.join(F.broadcast(mapping), "bt", "inner")
            .select((F.col("commit_ms") - F.col("pt")).alias("lat"), in_window.alias("w"))
            .groupBy("lat", "w")
            .count()
            .collect()
        )
    finally:
        spark.stop()

    hist_all = [(r["lat"], r["count"]) for r in hist_rows]
    hist_win = [(r["lat"], r["count"]) for r in hist_rows if r["w"]]
    batches = []
    for r in sorted(per_batch, key=lambda r: r["bt"]):
        v = assigned.get(int(r["bt"]), {})
        batches.append({
            "batch_ts_ms": int(r["bt"]),
            "batch_id": v.get("batch_id"),
            "rows": int(r["rows"]),
            "min_produced_ms": int(r["min_pt"]),
            "max_produced_ms": int(r["max_pt"]),
            "commit_ms": v.get("commit_ms"),
            "commit_source": v.get("commit_source"),
        })  # fmt: skip
    matched = sum(b["rows"] for b in batches if b["commit_ms"] is not None)
    sources: dict[str, int] = {}
    for b in batches:
        key = b["commit_source"] or "unmatched"
        sources[key] = sources.get(key, 0) + b["rows"]
    out = {
        "job": "stream_latency",
        "run_id": a.run_id,
        "output": a.output,
        "raw_total": counts["raw_total"],
        "raw_distinct": counts["raw_distinct"],
        "matched_records": matched,
        "unmatched_records": counts["raw_total"] - matched,
        "rows_by_commit_source": sources,
        "offset_log_batches": len(offsets),
        "metrics_lines": len(metrics),
        "latency": sl.latency_summary(hist_all),
        "window": sl.latency_summary(hist_win) if has_window else None,
        "batches": batches,
    }
    print(json.dumps(out, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
