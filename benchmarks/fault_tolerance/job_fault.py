"""Job Spark cho bài đo chịu lỗi (DataNode / Spark worker). Chạy trong spark-driver.

Chạy (do `run.py` gọi, không chạy tay):
    spark-submit /opt/stocklake/benchmarks/fault_tolerance/job_fault.py \
        --scenario datanode --phase baseline --out /bench/fault_tolerance/<run_id>/datanode/baseline

Việc làm: đọc `clean/intraday_1m` (dưới khoá đọc `clean.intraday_1m`), nhân bản `--replicate`
lần bằng union (cột `rep`), tổng hợp theo (rep, symbol, trade_date) — có shuffle — rồi GHI Parquet
ra `--out` (chỉ dưới `/bench/fault_tolerance/`, chế độ errorifexists: không bao giờ ghi đè). Sau đó
đọc lại chính thư mục vừa ghi, tính số dòng + checksum số nguyên (không phụ thuộc thứ tự cộng) để
so với baseline.

Stdout CHỈ có dòng JSON (`{"...`), in ngay (flush) để orchestrator canh giờ dừng container:
- `{"event": "main_started", ...}`: job Spark chính (nhóm `bench_main`) đã chạy.
- `{"event": "main_done", ...}`: ghi xong.
- `{"event": "result", ...}`: kết quả cuối, kèm số task lỗi / executor mất lấy từ REST của driver.
- `{"event": "error", ...}`: job lỗi (thoát mã 1).
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import urllib.request
from typing import Any

OUT_PREFIX = "/bench/fault_tolerance/"
MAIN_GROUP = "bench_main"
VERIFY_GROUP = "bench_verify"
CHECKSUM_MOD = (
    1_000_000_007  # pmod(xxhash64, MOD) rồi cộng: không tràn long, không phụ thuộc thứ tự
)
AGG_COLS = (
    "rep",
    "symbol",
    "trade_date",
    "n_bars",
    "volume_sum",
    "high_max",
    "low_min",
    "open_first",
    "close_last",
)


def emit(doc: dict[str, Any]) -> None:
    """In một dòng JSON ra stdout và flush ngay (orchestrator đọc theo thời gian thực)."""
    print(json.dumps(doc, ensure_ascii=False, default=str), flush=True)


def check_out_path(out: str) -> str:
    """Chỉ cho ghi dưới /bench/fault_tolerance/<...>; tuyệt đối không ghi vào /data."""
    norm = "/" + "/".join(p for p in out.split("/") if p)
    if ".." in norm.split("/") or not norm.startswith(OUT_PREFIX) or norm == OUT_PREFIX.rstrip("/"):
        raise ValueError(f"--out phải nằm dưới {OUT_PREFIX} (nhận {out!r})")
    return norm


# ---------------------------------------------------------------- tóm tắt REST (hàm thuần)


def summarize_stages(stages: list[dict[str, Any]]) -> dict[str, int]:
    """Tóm tắt `/api/v1/applications/<id>/stages` (mỗi phần tử là một lần thử của một stage)."""
    failed = sum(int(s.get("numFailedTasks") or 0) for s in stages)
    killed = sum(int(s.get("numKilledTasks") or 0) for s in stages)
    retried = sum(1 for s in stages if int(s.get("attemptId") or 0) > 0)
    failed_attempts = sum(1 for s in stages if s.get("status") == "FAILED")
    return {
        "failed_tasks": failed,
        "killed_tasks": killed,
        "stage_attempts_retried": retried,
        "stage_attempts_failed": failed_attempts,
        "stage_attempts": len(stages),
    }


def summarize_executors(execs: list[dict[str, Any]]) -> dict[str, Any]:
    """Tóm tắt `/allexecutors`: executor (trừ driver) đã bị gỡ = executor mất."""
    workers = [e for e in execs if str(e.get("id")) != "driver"]
    lost = [e for e in workers if not e.get("isActive", True)]
    return {
        "executors_total": len(workers),
        "executors_lost": len(lost),
        "executors_lost_detail": [
            {
                "id": str(e.get("id")),
                "host": str(e.get("hostPort", "")).split(":")[0],
                "reason": e.get("removeReason"),
            }
            for e in lost
        ],
        "executor_failed_tasks": sum(int(e.get("failedTasks") or 0) for e in workers),
    }


def _get_json(url: str, timeout: float = 10.0) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as r:  # noqa: S310 - URL của chính driver
        return json.loads(r.read().decode("utf-8"))


def rest_metrics(sc: Any) -> dict[str, Any]:
    """Số task lỗi / stage thử lại / executor mất từ REST UI của chính driver (cổng 4040+)."""
    base = sc.uiWebUrl
    if not base:
        return {"rest_error": "spark.ui tắt, không có REST"}
    app = f"{base.rstrip('/')}/api/v1/applications/{sc.applicationId}"
    time.sleep(2.0)  # listener cập nhật status store không đồng bộ
    try:
        out: dict[str, Any] = {}
        out.update(summarize_stages(_get_json(f"{app}/stages")))
        out.update(summarize_executors(_get_json(f"{app}/allexecutors")))
        return out
    except Exception as exc:  # noqa: BLE001 - chỉ là số liệu phụ, không làm hỏng job
        return {"rest_error": f"{type(exc).__name__}: {exc}"}


# ---------------------------------------------------------------- Spark


def build_aggregate(df: Any, replicate: int) -> Any:
    """Nhân bản `replicate` lần (union, cột `rep`) rồi tổng hợp theo (rep, symbol, trade_date).

    Chỉ dùng phép tổng hợp tất định (count, sum long, max/min, min_by/max_by theo khoá chính
    bar_ts) nên kết quả không đổi khi task chạy lại hay chia partition khác.
    """
    from pyspark.sql import functions as F

    base = df.select("symbol", "bar_ts", "trade_date", "open", "high", "low", "close", "volume")
    parts = [base.withColumn("rep", F.lit(i)) for i in range(replicate)]
    data = parts[0]
    for p in parts[1:]:
        data = data.unionByName(p)
    return data.groupBy("rep", "symbol", "trade_date").agg(
        F.count(F.lit(1)).alias("n_bars"),
        F.sum(F.coalesce(F.col("volume"), F.lit(0))).cast("long").alias("volume_sum"),
        F.max("high").alias("high_max"),
        F.min("low").alias("low_min"),
        F.expr("min_by(open, bar_ts)").alias("open_first"),
        F.expr("max_by(close, bar_ts)").alias("close_last"),
    )


def checksum_of(df: Any) -> dict[str, int]:
    """Số dòng, tổng n_bars (= số dòng đầu vào x replicate), tổng volume, checksum số nguyên."""
    from pyspark.sql import functions as F

    h = F.pmod(F.xxhash64(*[F.col(c) for c in AGG_COLS]), F.lit(CHECKSUM_MOD))
    r = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum("n_bars").alias("bars"),
        F.sum("volume_sum").alias("volume"),
        F.sum(h).alias("checksum"),
    ).collect()[0]
    return {
        "out_rows": int(r["rows"] or 0),
        "input_rows_x_replicate": int(r["bars"] or 0),
        "volume_sum": int(r["volume"] or 0),
        "checksum": int(r["checksum"] or 0),
    }


class _MainWatcher(threading.Thread):
    """Luồng nền: khi nhóm job `bench_main` có job đầu tiên thì in sự kiện `main_started`."""

    def __init__(self, sc: Any, t0: float) -> None:
        super().__init__(name="bench-main-watcher", daemon=True)
        self.sc, self.t0 = sc, t0
        self.stop_flag = threading.Event()

    def run(self) -> None:
        tracker = self.sc.statusTracker()
        while not self.stop_flag.is_set():
            try:
                if list(tracker.getJobIdsForGroup(MAIN_GROUP)):
                    emit({"event": "main_started", "t": round(time.monotonic() - self.t0, 3)})
                    return
            except Exception:  # noqa: BLE001 - py4j bận/đóng: thử lại
                pass
            self.stop_flag.wait(0.25)


def content_summary(spark: Any, path: str) -> dict[str, int]:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    cs = p.getFileSystem(spark._jsc.hadoopConfiguration()).getContentSummary(p)
    return {"input_bytes": int(cs.getLength()), "input_files": int(cs.getFileCount())}


def run(args: argparse.Namespace) -> dict[str, Any]:
    from stocklake.common import locks
    from stocklake.common.spark import get_spark
    from stocklake.contracts import get_schema, table_path
    from stocklake.etl.raw_to_clean._common import LOCK_PREFIX, job_owner

    out = check_out_path(args.out)
    table = get_schema("clean", "intraday_1m")
    src = args.input or table_path("clean", table.name)
    t0 = time.monotonic()
    spark = get_spark(f"bench_fault_{args.scenario}_{args.phase}")
    sc = spark.sparkContext
    result: dict[str, Any] = {
        "event": "result",
        "scenario": args.scenario,
        "phase": args.phase,
        "app_id": sc.applicationId,
        "replicate": args.replicate,
        "input_path": src,
        "out_path": out,
        "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
    }
    watcher = _MainWatcher(sc, t0)
    try:
        fs = locks.hadoop_fs(spark)
        with locks.read_lock(fs, LOCK_PREFIX + table.name, owner=job_owner(spark)) as rlock:
            result["lock_waited_s"] = round(float(rlock.waited_s), 3)
            result.update(content_summary(spark, src))
            df = spark.read.option("basePath", src).parquet(src)
            agg = build_aggregate(df, args.replicate)
            watcher.start()
            sc.setJobGroup(MAIN_GROUP, "bench fault: tổng hợp + ghi", interruptOnCancel=False)
            tm = time.monotonic()
            agg.write.mode("errorifexists").parquet(out)
            result["main_seconds"] = round(time.monotonic() - tm, 3)
            emit({"event": "main_done", "t": round(time.monotonic() - t0, 3)})
            result["lock_lost"] = bool(getattr(rlock, "lost", False))
        # Đọc lại output (không cần khoá: thư mục riêng của bài đo).
        sc.setJobGroup(VERIFY_GROUP, "bench fault: đọc lại + checksum", interruptOnCancel=False)
        tv = time.monotonic()
        result.update(checksum_of(spark.read.parquet(out)))
        result["verify_seconds"] = round(time.monotonic() - tv, 3)
        result["total_seconds"] = round(time.monotonic() - t0, 3)
        result.update(rest_metrics(sc))
        return result
    finally:
        watcher.stop_flag.set()
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Job đo chịu lỗi: đọc /data, shuffle, ghi /bench")
    p.add_argument("--scenario", required=True, choices=("datanode", "worker"))
    p.add_argument("--phase", required=True, choices=("baseline", "kill"))
    p.add_argument("--out", required=True, help=f"thư mục đích, phải dưới {OUT_PREFIX}")
    p.add_argument("--replicate", type=int, default=1, help="nhân bản dữ liệu bằng union (>=1)")
    p.add_argument("--input", default=None, help="mặc định /data/clean/intraday_1m")
    args = p.parse_args(argv)
    if args.replicate < 1:
        p.error("--replicate phải >= 1")
    try:
        check_out_path(args.out)
        emit(run(args))
        return 0
    except Exception as exc:  # noqa: BLE001 - báo lỗi dạng JSON cho orchestrator
        emit({"event": "error", "error": f"{type(exc).__name__}: {str(exc)[:2000]}"})
        return 1


if __name__ == "__main__":
    sys.exit(main())
