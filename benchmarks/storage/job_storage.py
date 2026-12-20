"""Job Spark của benchmark lưu trữ (chạy trong spark-driver, do `benchmarks/storage/run.py` gọi).

Hai lệnh con, mỗi lệnh chỉ in các dòng JSON (`{"kind": ...}`) ra stdout, không ghi file kết quả:

- `build`: đọc `clean/intraday_1m` (giữ khoá đọc `clean.intraday_1m`), dựng các bản sao phân
  vùng `year` và `year/symbol` vào `<out>/by_year`, `<out>/by_year_symbol` (CHỈ dưới `/bench/`,
  không bao giờ ghi vào `/data`), đo thời gian ghi, số file, dung lượng. `--variants` dựng thêm
  bản sao theo định dạng (CSV, Parquet không phân vùng, Parquet `year/month`) và theo codec
  Parquet (snappy, zstd) vào `<out>/<variant>`, cũng chỉ dưới `/bench/`.
- `query`: chạy MỘT truy vấn trên MỘT bộ dữ liệu `1 + repeats` lần trong cùng session; lần đầu
  là "cold" (orchestrator vừa xoá page cache và đây là JVM mới), các lần sau là "warm". Mỗi lần
  tạo lại DataFrame (liệt kê file + suy schema tính vào thời gian), đo bằng `perf_counter()`
  quanh việc tạo DataFrame + `collect()` kết quả tổng hợp; thời gian khởi động JVM không tính.

Chạy: spark-submit /opt/stocklake/benchmarks/storage/job_storage.py build --out /bench/storage/<id>
      spark-submit .../job_storage.py query --dataset copy --path <dir> --query one_symbol_year ...

pyspark/stocklake chỉ import trong hàm để test thuần Python import được module này trên Mac.
"""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import json
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

BENCH_PREFIX = "/bench/"
# Bản sao: tên thư mục -> cột phân vùng. Thứ tự sắp xếp trong file luôn (year, symbol, bar_ts)
# để thứ tự Spark yêu cầu khi ghi phân vùng (các cột phân vùng) là tiền tố, không chèn sort thêm.
LAYOUTS = {"by_year": ("year",), "by_year_symbol": ("year", "symbol")}
SORT_COLS = ("year", "symbol", "bar_ts")
# Bản sao theo định dạng / codec (V1, V2): tên thư mục -> (định dạng, cột phân vùng, codec).
# Mọi bản giữ cả cột year, month (int) như bảng clean; CSV không nén, có dòng tiêu đề.
VARIANTS = {
    "fmt_csv": ("csv", (), None),
    "fmt_parquet": ("parquet", (), "snappy"),
    "fmt_parquet_year_month": ("parquet", ("year", "month"), "snappy"),
    "codec_snappy": ("parquet", ("year", "month"), "snappy"),
    "codec_zstd": ("parquet", ("year", "month"), "zstd"),
}
FORMATS = ("parquet", "csv")
# Bản không phân vùng: số file = ceil(số dòng / ROWS_PER_FILE), ~10 triệu dòng (~128MB Parquet
# snappy với nến phút); cùng số file cho CSV và Parquet để chỉ khác định dạng.
ROWS_PER_FILE = 10_000_000
EXTENSIONS = {"parquet": (".parquet",), "csv": (".csv",)}
QUERIES = ("one_symbol_year", "one_month", "full_scan_by_year", "count_avg_by_year")
# Bộ dữ liệu của truy vấn: copy = bản sao benchmark; còn lại là bảng thật trong /data (chỉ đọc).
DATASETS = (
    "copy",
    "raw_daily_ohlcv",
    "clean_daily_ohlcv",
    "raw_foreign_flow",
    "clean_foreign_flow",
)
# Cột lấy trung bình trong truy vấn count_avg_by_year của từng bảng.
VALUE_COL = {"daily_ohlcv": "close", "foreign_flow": "net_val"}
SPARK_CONF_KEYS = (
    "spark.executor.memory",
    "spark.executor.cores",
    "spark.driver.memory",
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.files.maxPartitionBytes",
    "spark.sql.files.openCostInBytes",
    "spark.sql.parquet.compression.codec",
)


def emit(obj: dict[str, Any]) -> None:
    """In một dòng JSON (orchestrator chỉ đọc các dòng bắt đầu bằng `{"`)."""
    print(json.dumps(obj, ensure_ascii=False, default=str), flush=True)


def check_bench_path(path: str) -> str:
    """Chỉ cho ghi dưới `/bench/` (chặn ghi nhầm vào `/data`)."""
    norm = "/" + "/".join(p for p in path.split("/") if p)
    if not path.startswith("/") or not norm.startswith(BENCH_PREFIX) or ".." in norm.split("/"):
        raise ValueError(f"benchmark chỉ được ghi dưới {BENCH_PREFIX}, nhận {path!r}")
    return norm


def month_bounds(year: int, month: int) -> tuple[dt.date, dt.date]:
    """Ngày đầu và ngày cuối của tháng (theo trade_date, tức ngày giờ VN)."""
    last = calendar.monthrange(year, month)[1]
    return dt.date(year, month, 1), dt.date(year, month, last)


def dataset_table(dataset: str) -> tuple[str, str] | None:
    """`raw_daily_ohlcv` -> ("raw", "daily_ohlcv"); `copy` -> None."""
    if dataset == "copy":
        return None
    layer, _, table = dataset.partition("_")
    return layer, table


# ---------------------------------------------------------------- Spark / HDFS


def spark_info(spark: Any) -> dict[str, Any]:
    sc = spark.sparkContext
    conf = {k: spark.conf.get(k, None) for k in SPARK_CONF_KEYS}
    try:
        executors = int(sc._jsc.sc().getExecutorMemoryStatus().size()) - 1
    except Exception:  # noqa: BLE001
        executors = None
    return {"kind": "spark", "app_id": sc.applicationId, "executors": executors, "conf": conf}


def unpartitioned_files(rows: int, rows_per_file: int = ROWS_PER_FILE) -> int:
    """Số file của bản sao không phân vùng (ít nhất 1)."""
    return max(1, -(-int(rows) // int(rows_per_file)))


def csv_schema() -> Any:
    """Schema đọc bản CSV: cột của contract `clean.intraday_1m` rồi year, month (int).

    Cùng thứ tự với lúc ghi (`variant_columns`), để đọc CSV không phải suy kiểu.
    """
    from pyspark.sql.types import IntegerType, StructField, StructType

    from stocklake.contracts.convert import to_spark
    from stocklake.contracts.schemas import CLEAN_INTRADAY_1M

    base = to_spark(CLEAN_INTRADAY_1M)
    return StructType(
        [*base.fields, StructField("year", IntegerType()), StructField("month", IntegerType())]
    )


def variant_columns() -> list[str]:
    from stocklake.contracts.schemas import CLEAN_INTRADAY_1M

    return [c.name for c in CLEAN_INTRADAY_1M.columns] + ["year", "month"]


def path_stats(spark: Any, path: str, exts: tuple[str, ...] = (".parquet",)) -> dict[str, Any]:
    """Số file dữ liệu (đuôi `exts`) + dung lượng (đệ quy, bỏ file ẩn `_*`/`.*` và file tạm), kèm
    tóm tắt ContentSummary của HDFS (mọi file, dung lượng chiếm thật gồm replication)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    cs = fs.getContentSummary(p)
    files = size = 0
    it = fs.listFiles(p, True)
    while it.hasNext():
        st = it.next()
        name = st.getPath().getName()
        if name.endswith(exts) and not name.startswith(("_", ".")):
            files += 1
            size += int(st.getLen())
    return {
        "path": path,
        "files": files,
        "bytes": size,
        "all_files": int(cs.getFileCount()),
        "all_bytes": int(cs.getLength()),
        "space_consumed_bytes": int(cs.getSpaceConsumed()),
        "dirs": int(cs.getDirectoryCount()),
    }


@contextmanager
def read_lock(spark: Any, table: str | None) -> Iterator[float]:
    """Khoá đọc `clean.<table>` như DQ/analytics (không có bảng -> không khoá). Trả số giây chờ."""
    if table is None:
        yield 0.0
        return
    from stocklake.common import locks
    from stocklake.etl.raw_to_clean._common import LOCK_PREFIX, job_owner

    fs = locks.hadoop_fs(spark)
    with locks.read_lock(fs, f"{LOCK_PREFIX}{table}", owner=job_owner(spark)) as handle:
        yield float(getattr(handle, "waited_s", 0.0) or 0.0)


def load(spark: Any, dataset: str, path: str | None, fmt: str = "parquet") -> Any:
    """DataFrame của bộ dữ liệu. Raw đọc đúng như job etl (basePath, mergeSchema, chỉ *.parquet).

    Bản sao CSV đọc với schema cho sẵn (`csv_schema`) và dòng tiêu đề, không suy kiểu.
    """
    from stocklake.contracts import table_path

    lt = dataset_table(dataset)
    if lt is None:
        if not path:
            raise ValueError("--dataset copy cần --path")
        if fmt == "csv":
            return spark.read.schema(csv_schema()).option("header", "true").csv(path)
        return spark.read.option("basePath", path).parquet(path)
    root = table_path(*lt)
    reader = spark.read.option("basePath", root)
    if lt[0] == "raw":
        reader = reader.option("mergeSchema", "true").option("pathGlobFilter", "*.parquet")
    return reader.parquet(root)


def build_query(df: Any, query: str, a: argparse.Namespace, value_col: str = "close") -> Any:
    """DataFrame kết quả tổng hợp (nhỏ) của truy vấn; cột `n` là số dòng đầu vào khớp."""
    from pyspark.sql import functions as F

    def stats(*extra: Any) -> list[Any]:
        return [F.count(F.lit(1)).alias("n"), *extra]

    if query == "one_symbol_year":
        q = df.filter((F.col("symbol") == a.symbol) & (F.col("year") == a.year))
        return q.agg(
            *stats(F.min("low"), F.max("high"), F.sum("volume"), F.avg("close").alias("avg"))
        )
    if query == "one_month":
        lo, hi = month_bounds(a.year, a.month)
        cond = (F.col("year") == a.year) & F.col("trade_date").between(F.lit(lo), F.lit(hi))
        if "month" in df.columns:  # bảng clean gốc (year/month): tỉa thêm theo tháng
            cond = cond & (F.col("month") == a.month)
        return (
            df.filter(cond)
            .groupBy("symbol")
            .agg(*stats(F.sum("volume"), F.avg("close").alias("avg")))
        )
    if query == "full_scan_by_year":
        return df.groupBy("year").agg(*stats(F.sum("volume"), F.avg("close").alias("avg")))
    if query == "count_avg_by_year":
        return df.groupBy("year").agg(*stats(F.avg(value_col).alias("avg")))
    raise ValueError(f"truy vấn lạ: {query}")


# ---------------------------------------------------------------- lệnh con


def cmd_build(spark: Any, a: argparse.Namespace) -> None:
    from pyspark.sql import functions as F

    from stocklake.contracts import table_path

    out_root = check_bench_path(a.out)
    src = table_path("clean", "intraday_1m")
    with read_lock(spark, "intraday_1m") as waited:
        full = spark.read.option("basePath", src).parquet(src)
        if a.years:
            full = full.filter(F.col("year").isin([int(y) for y in a.years]))
        if a.symbols:
            full = full.filter(F.col("symbol").isin(list(a.symbols)))
        full = full.withColumn("year", F.col("year").cast("int"))
        full = full.withColumn("month", F.col("month").cast("int")).select(*variant_columns())
        df = full.drop("month")
        t0 = time.perf_counter()
        rows = df.count()
        emit({
            "kind": "source",
            "path": src,
            "rows": rows,
            "count_seconds": round(time.perf_counter() - t0, 3),
            "lock_waited_s": round(waited, 3),
            "stats": path_stats(spark, src),
        })  # fmt: skip
        for layout in a.layouts:
            cols = LAYOUTS[layout]
            out = f"{out_root}/{layout}"
            t0 = time.perf_counter()
            (
                df.repartition(*cols)
                .sortWithinPartitions(*SORT_COLS)
                .write.mode("errorifexists")
                .partitionBy(*cols)
                .parquet(out)
            )
            secs = time.perf_counter() - t0
            emit({
                "kind": "build",
                "layout": layout,
                "partition_by": list(cols),
                "rows": rows,
                "write_seconds": round(secs, 3),
                "stats": path_stats(spark, out),
            })  # fmt: skip
        for variant in a.variants:
            emit(write_variant(full, f"{out_root}/{variant}", variant, rows, spark))
    emit(spark_info(spark))  # cuối job: executor đã đăng ký đủ


def write_variant(full: Any, out: str, variant: str, rows: int, spark: Any) -> dict[str, Any]:
    """Ghi một bản sao định dạng/codec, trả dòng JSON `variant` (thời gian ghi, file, dung lượng).

    Không phân vùng: `repartitionByRange` theo (year, symbol, bar_ts) để file có min/max gọn.
    Phân vùng year/month: một file mỗi tháng, sắp theo symbol, bar_ts như bảng clean.
    """
    fmt, cols, codec = VARIANTS[variant]
    out = check_bench_path(out)
    if cols:
        data = full.repartition(*cols).sortWithinPartitions(*cols, "symbol", "bar_ts")
        n_files = None
    else:
        n_files = unpartitioned_files(rows)
        data = full.repartitionByRange(n_files, *SORT_COLS).sortWithinPartitions(*SORT_COLS)
    w = data.write.mode("errorifexists")
    if cols:
        w = w.partitionBy(*cols)
    t0 = time.perf_counter()
    if fmt == "csv":
        w.option("header", "true").csv(out)
    else:
        w.option("compression", codec).parquet(out)
    secs = time.perf_counter() - t0
    return {
        "kind": "variant",
        "variant": variant,
        "format": fmt,
        "codec": codec or "none",
        "partition_by": list(cols),
        "target_files": n_files,
        "rows": rows,
        "write_seconds": round(secs, 3),
        "stats": path_stats(spark, out, EXTENSIONS[fmt]),
    }


def cmd_query(spark: Any, a: argparse.Namespace) -> None:
    lt = dataset_table(a.dataset)
    if a.dataset == "copy":
        check_bench_path(a.path)
    lock_table = lt[1] if lt is not None and lt[0] == "clean" else None
    value_col = VALUE_COL.get(lt[1], "close") if lt is not None else "close"
    with read_lock(spark, lock_table) as waited:
        for i in range(1 + a.repeats):
            t0 = time.perf_counter()
            q = build_query(load(spark, a.dataset, a.path, a.format), a.query, a, value_col)
            t1 = time.perf_counter()
            res = q.collect()
            t2 = time.perf_counter()
            emit({
                "kind": "iter",
                "iter": i,
                "plan_seconds": round(t1 - t0, 4),
                "action_seconds": round(t2 - t1, 4),
                "read_seconds": round(t2 - t0, 4),
                "result_rows": len(res),
                "matched_rows": int(sum(int(r["n"] or 0) for r in res)),
            })  # fmt: skip
        lock_waited = waited
    if a.stats:  # sau các lần đo: liệt kê file không đọc dữ liệu nhưng để chắc không ảnh hưởng
        from stocklake.contracts import table_path

        path = a.path if lt is None else table_path(*lt)
        st = path_stats(spark, path, EXTENSIONS[a.format])
        emit({"kind": "stats", "lock_waited_s": round(lock_waited, 3), **st})
    else:
        emit({"kind": "stats", "lock_waited_s": round(lock_waited, 3)})
    emit(spark_info(spark))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Job Spark của benchmark lưu trữ")
    p.add_argument("--app-name", default="bench_storage")
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build", help="dựng bản sao phân vùng year và year/symbol dưới /bench")
    b.add_argument("--out", required=True, help="thư mục gốc, vd /bench/storage/<run_id>")
    b.add_argument(
        "--layouts",
        nargs="*",
        choices=sorted(LAYOUTS),
        default=list(LAYOUTS),
        help="bản sao year, year/symbol (cờ không kèm giá trị: không dựng bản nào)",
    )
    b.add_argument(
        "--variants",
        nargs="*",
        choices=list(VARIANTS),
        default=[],
        help="bản sao định dạng/codec (mặc định: không)",
    )
    b.add_argument("--symbols", nargs="*", help="chỉ chép các mã này (mặc định: tất cả)")
    b.add_argument("--years", nargs="*", type=int, help="chỉ chép các năm này (mặc định: tất cả)")
    q = sub.add_parser("query", help="chạy một truy vấn 1 + repeats lần trong cùng session")
    q.add_argument("--dataset", choices=DATASETS, required=True)
    q.add_argument("--path", help="thư mục bản sao (với --dataset copy)")
    q.add_argument("--format", choices=FORMATS, default="parquet", help="định dạng bản sao")
    q.add_argument("--query", choices=QUERIES, required=True)
    q.add_argument("--symbol", default="FPT")
    q.add_argument("--year", type=int, default=0)
    q.add_argument("--month", type=int, default=1)
    q.add_argument("--repeats", type=int, default=2, help="số lần warm sau lần cold")
    q.add_argument("--stats", action="store_true", help="in số file/dung lượng của bộ dữ liệu")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    a = parse_args(argv)
    from stocklake.common.spark import get_spark

    spark = get_spark(f"{a.app_name}_{a.cmd}")
    try:
        if a.cmd == "build":
            cmd_build(spark, a)
        else:
            cmd_query(spark, a)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
