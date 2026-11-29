"""Job Spark của benchmark scale-out (chạy trong spark-driver, do `benchmarks/scaleout/run.py` gọi).

Phép tính cố định có shuffle thật trên `clean/intraday_1m` (dữ liệu thật, chỉ đọc, giữ khoá đọc
`clean.intraday_1m` suốt job):
1. gom nến phút thành nến ngày theo (symbol, replica, trade_date) — trade_date của bảng clean đã là
   ngày theo giờ VN của bar_ts (shuffle 1);
2. trung bình trượt 20 phiên của giá đóng cửa + lợi suất ngày bằng window theo (symbol, replica)
   sắp theo trade_date (shuffle 2);
3. ghi ra sink `noop` (không ghi đĩa).

`--warmup` lần làm nóng rồi `--runs` lần đo trong CÙNG session; mỗi lần dựng lại DataFrame từ đầu
(không cache). Thời gian đo bằng `perf_counter()` quanh lệnh ghi noop. In từng lần một dòng JSON.

`--replicate N`: union N bản đọc của dữ liệu, mỗi bản có cột `replica` = 0..N-1 nằm trong khoá gom
nhóm và khoá window, nên khối lượng đọc + shuffle tăng đúng N lần.

pyspark/stocklake chỉ import trong hàm để test thuần Python import được module này trên Mac.
"""

from __future__ import annotations

import argparse
import json
import time
import urllib.request
from typing import Any

MA_WINDOW = 20
MASTER_JSON = "http://spark-master:8080/json/"
CONF_KEYS = (
    "spark.executor.memory",
    "spark.executor.cores",
    "spark.driver.memory",
    "spark.cores.max",
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.files.minPartitionNum",
    "spark.sql.files.maxPartitionBytes",
    "spark.default.parallelism",
)


def emit(obj: dict[str, Any]) -> None:
    print(json.dumps(obj, ensure_ascii=False, default=str), flush=True)


def job_conf(shuffle_partitions: int, scan_partitions: int) -> dict[str, str]:
    """Cấu hình cố định để số task KHÔNG đổi theo số worker.

    - shuffle partitions cố định;
    - tắt AQE gộp partition: mặc định AQE gộp theo `defaultParallelism` (= tổng core = 2W) nên
      số task reduce đổi theo W; AQE vẫn bật cho phần còn lại;
    - `spark.sql.files.minPartitionNum` cố định: kích thước split đọc file mặc định chia theo
      `defaultParallelism`, cũng đổi theo W.
    Executor 2 core + 3g lấy từ spark-defaults của image (không đặt lại ở đây).
    """
    return {
        "spark.sql.shuffle.partitions": str(shuffle_partitions),
        "spark.sql.adaptive.coalescePartitions.enabled": "false",
        "spark.sql.files.minPartitionNum": str(scan_partitions),
    }


def master_state(app_id: str | None) -> dict[str, Any]:
    """Worker ALIVE, core của app này và các app khác đang chạy (để phát hiện tranh chấp)."""
    try:
        with urllib.request.urlopen(MASTER_JSON, timeout=5) as r:  # noqa: S310 - URL nội bộ cố định
            d = json.load(r)
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}
    apps = d.get("activeapps", [])
    me = next((x for x in apps if x.get("id") == app_id), {})
    return {
        "alive_workers": sum(1 for w in d.get("workers", []) if w.get("state") == "ALIVE"),
        "total_cores": d.get("cores"),
        "app_cores": me.get("cores"),
        "other_apps": [
            {"id": x.get("id"), "name": x.get("name"), "cores": x.get("cores")}
            for x in apps
            if x.get("id") != app_id
        ],
    }


def executor_count(spark: Any) -> int:
    """Số executor (bỏ driver) đã đăng ký."""
    return int(spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size()) - 1


def wait_executors(spark: Any, expected: int, timeout_s: float) -> tuple[int, float]:
    """Chờ đủ `expected` executor (0 = không chờ). Trả (số executor, giây đã chờ)."""
    t0 = time.monotonic()
    n = executor_count(spark)
    while expected and n < expected and time.monotonic() - t0 < timeout_s:
        time.sleep(1)
        n = executor_count(spark)
    return n, time.monotonic() - t0


def read_bars(spark: Any, replicate: int) -> Any:
    from pyspark.sql import functions as F

    from stocklake.contracts import table_path

    root = table_path("clean", "intraday_1m")
    cols = ["symbol", "bar_ts", "open", "high", "low", "close", "volume", "trade_date"]
    parts = [
        spark.read.option("basePath", root).parquet(root).select(*cols)
        .withColumn("replica", F.lit(i))
        for i in range(replicate)
    ]  # fmt: skip
    df = parts[0]
    for p in parts[1:]:
        df = df.unionByName(p)
    return df


def pipeline(bars: Any) -> Any:
    """Nến phút -> nến ngày -> MA20 + lợi suất ngày theo từng (symbol, replica)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    daily = bars.groupBy("symbol", "replica", "trade_date").agg(
        F.min_by("open", "bar_ts").alias("open"),
        F.max("high").alias("high"),
        F.min("low").alias("low"),
        F.max_by("close", "bar_ts").alias("close"),
        F.sum("volume").alias("volume"),
        F.count(F.lit(1)).alias("n_bars"),
    )
    w = Window.partitionBy("symbol", "replica").orderBy("trade_date")
    return (
        daily.withColumn(f"ma{MA_WINDOW}", F.avg("close").over(w.rowsBetween(-(MA_WINDOW - 1), 0)))
        .withColumn("ret", F.col("close") / F.lag("close").over(w) - 1)
        .withColumn("vol_ma", F.avg("volume").over(w.rowsBetween(-(MA_WINDOW - 1), 0)))
    )


def run(spark: Any, a: argparse.Namespace) -> None:
    from stocklake.common import locks
    from stocklake.etl.raw_to_clean._common import LOCK_PREFIX, job_owner

    sc = spark.sparkContext
    n_exec, waited_exec = wait_executors(spark, a.expect_executors, a.wait_executors)
    fs = locks.hadoop_fs(spark)
    with locks.read_lock(fs, f"{LOCK_PREFIX}intraday_1m", owner=job_owner(spark)) as handle:
        bars0 = read_bars(spark, a.replicate)
        emit({
            "kind": "info",
            "app_id": sc.applicationId,
            "executors": n_exec,
            "executors_waited_s": round(waited_exec, 1),
            "lock_waited_s": round(float(getattr(handle, "waited_s", 0.0) or 0.0), 3),
            "input_partitions": bars0.rdd.getNumPartitions(),
            "replicate": a.replicate,
            "conf": {k: spark.conf.get(k, None) for k in CONF_KEYS},
            "master": master_state(sc.applicationId),
        })  # fmt: skip
        for i in range(a.warmup + a.runs):
            df = pipeline(read_bars(spark, a.replicate))  # dựng lại, không cache
            t0 = time.perf_counter()
            df.write.format("noop").mode("overwrite").save()
            secs = time.perf_counter() - t0
            emit(
                {
                    "kind": "run",
                    "i": i,
                    "warmup": i < a.warmup,
                    "seconds": round(secs, 4),
                    "executors": executor_count(spark),
                }
            )
        # Đếm sau các lần đo (không ảnh hưởng lần làm nóng/đo).
        input_rows = read_bars(spark, a.replicate).count()
        output_rows = pipeline(read_bars(spark, a.replicate)).count()
    emit({
        "kind": "summary",
        "input_rows": input_rows,
        "output_rows": output_rows,
        "executors_end": executor_count(spark),
        "master_end": master_state(sc.applicationId),
    })  # fmt: skip


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Job Spark của benchmark scale-out")
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--replicate", type=int, default=1, help="nhân bản dữ liệu N lần (union)")
    p.add_argument("--shuffle-partitions", type=int, default=24)
    p.add_argument(
        "--scan-partitions",
        type=int,
        default=24,
        help="spark.sql.files.minPartitionNum (số split đọc không đổi theo W)",
    )
    p.add_argument("--expect-executors", type=int, default=0, help="chờ đủ số executor này")
    p.add_argument("--wait-executors", type=float, default=120, help="giây chờ executor tối đa")
    p.add_argument("--app-name", default="bench_scaleout")
    a = p.parse_args(argv)
    if a.replicate < 1 or a.runs < 1 or a.warmup < 0:
        p.error("--replicate, --runs >= 1 và --warmup >= 0")
    return a


def main(argv: list[str] | None = None) -> None:
    a = parse_args(argv)
    from stocklake.common.spark import get_spark

    spark = get_spark(a.app_name, extra_conf=job_conf(a.shuffle_partitions, a.scan_partitions))
    try:
        run(spark, a)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
