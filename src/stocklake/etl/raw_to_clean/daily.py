"""Nến ngày raw -> clean.

Quyết định:
- Giá giữ kiểu double, KHÔNG làm tròn (VCI trả giá điều chỉnh lẻ như 6489.7); nhân 1000 cho
  nguồn `kvnd` có thể sai số dấu phẩy động rất nhỏ, chấp nhận.
- Dòng bị loại (đếm vào `rejected`, chi tiết ở `rejected_by_reason`), theo thứ tự lý do cố định,
  dòng khớp nhiều lý do tính vào lý do đầu tiên nên tổng khớp `rejected`:
  1. `unknown_price_unit`: `price_unit` lạ hoặc null;
  2. `missing_required`: thiếu khoá/giá/khối lượng/available_at;
  3. `non_positive_price`: open/high/low/close <= 0 (sau khi đổi sang đồng);
  4. `high_lt_low`: high < low.
- Loại dòng xảy ra TRƯỚC bước chọn nguồn: dòng vci bị loại thì dòng vndirect hợp lệ cùng
  (symbol, trade_date) vẫn được chọn.
- Dòng còn lại sai quan hệ OHLC được giữ và gắn cờ `dq_flags` (so sánh chính xác, giá nguồn):
  `close_out_of_range`, `open_out_of_range`, `negative_volume` (đã có), rồi `low_gt_open_close`
  (low > min(open, close)) và `high_lt_open_close` (high < max(open, close)). Kết quả có
  `flagged_rows` (số dòng có >= 1 trong hai cờ mới) và `flags` = {cờ: số dòng}.
- Chọn nguồn: vci > vndirect > khác; cùng nguồn lấy `ingest_ts` mới nhất.
- Lệnh ghi giữ khoá ghi `clean.daily_ohlcv` (reader như dq/dashboard giữ khoá đọc). Bảng nhỏ nên
  luôn dựng lại các năm được chọn, không chạy tăng dần.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stocklake.common.logging import get_logger
from stocklake.contracts import get_schema, table_path
from stocklake.contracts.paths import DATA_BASE
from stocklake.etl.raw_to_clean._common import (
    clean_write_lock,
    conform,
    is_empty_input_error,
    path_exists,
    report_lock_lost,
    select_contract,
    write_partitioned,
)

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

log = get_logger(__name__)

RAW = get_schema("raw", "daily_ohlcv")
CLEAN = get_schema("clean", "daily_ohlcv")

# Đơn vị giá chấp nhận -> hệ số nhân sang đồng (khớp PRICE_UNIT_* ở sources/base.py).
UNIT_FACTORS = {"vnd": 1.0, "kvnd": 1000.0}
SOURCE_PRIORITY = ("vci", "vndirect")  # nguồn khác xếp sau cùng
PRICE_COLS = ("open", "high", "low", "close")
_REQUIRED = ("symbol", "trade_date", "source", "available_at", "volume", *PRICE_COLS)
_EPS = 1e-6  # dung sai khi so sánh giá (chỉ cho các cờ range cũ; cờ OHLC mới so sánh chính xác)
# Thứ tự lý do loại cố định (dòng khớp nhiều lý do tính vào lý do đầu tiên).
REJECT_REASONS = ("unknown_price_unit", "missing_required", "non_positive_price", "high_lt_low")
OHLC_FLAGS = ("low_gt_open_close", "high_lt_open_close")


def _normalise(raw_df: DataFrame) -> DataFrame:
    """Ép kiểu theo raw, đổi giá sang đồng, thêm `reject_reason` (null nếu hợp lệ) và `is_valid`."""
    from pyspark.sql import functions as F

    df = conform(raw_df, RAW)
    unit = F.lower(F.trim(F.col("price_unit")))
    factor = F.lit(None).cast("double")
    for name, value in UNIT_FACTORS.items():
        factor = F.when(unit == name, F.lit(value)).otherwise(factor)
    for c in (*PRICE_COLS, "raw_close"):
        df = df.withColumn(c, F.col(c) * factor)
    missing = F.lit(False)
    for c in _REQUIRED:
        missing = missing | F.col(c).isNull()
    o, h, low, c = (F.col(x) for x in PRICE_COLS)
    # CASE WHEN theo đúng thứ tự REJECT_REASONS; các nhánh sau chỉ chạy khi trường đã đủ.
    reason = (
        # đơn vị lạ làm mọi giá thành null sau khi nhân hệ số, nên phải xét trước "thiếu trường"
        F.when(factor.isNull(), F.lit("unknown_price_unit"))
        .when(missing, F.lit("missing_required"))
        .when((o <= 0) | (h <= 0) | (low <= 0) | (c <= 0), F.lit("non_positive_price"))
        .when(h < low, F.lit("high_lt_low"))
    )
    df = df.withColumn("reject_reason", reason)
    return df.withColumn("is_valid", F.col("reject_reason").isNull())


def _flags(df: DataFrame) -> Column:
    from pyspark.sql import functions as F

    o, h, low, c, v = (F.col(x) for x in ("open", "high", "low", "close", "volume"))
    # Dòng tới đây đã qua bước loại (giá > 0, high >= low) nên không còn cờ non_positive_price /
    # high_lt_low. Cờ mới đứng sau các cờ cũ.
    checks = [
        ("close_out_of_range", (c > h + _EPS) | (c < low - _EPS)),
        ("open_out_of_range", (o > h + _EPS) | (o < low - _EPS)),
        ("negative_volume", v < 0),
        ("low_gt_open_close", low > F.least(o, c)),
        ("high_lt_open_close", h < F.greatest(o, c)),
    ]
    arr = F.array(*[F.when(cond, F.lit(name)) for name, cond in checks])
    return F.filter(arr, lambda x: x.isNotNull())


def count_rejected_by_reason(raw_df: DataFrame) -> dict[str, int]:
    """Số dòng raw bị loại theo lý do (một aggregation duy nhất); chỉ gồm lý do có dòng."""
    rows = _normalise(raw_df).filter("NOT is_valid").groupBy("reject_reason").count().collect()
    counts = {r["reject_reason"]: int(r["count"]) for r in rows}
    return {k: counts[k] for k in REJECT_REASONS if k in counts}


def count_rejected(raw_df: DataFrame) -> int:
    """Số dòng raw bị loại (thiếu trường bắt buộc, đơn vị giá lạ, giá <= 0 hoặc high < low)."""
    return sum(count_rejected_by_reason(raw_df).values())


def summarise_clean(clean_df: DataFrame) -> dict[str, Any]:
    """Một aggregation trên clean: `clean_rows`, `flagged_rows` (>= 1 cờ OHLC mới), `flags`."""
    from pyspark.sql import functions as F

    has = {f: F.array_contains(F.col("dq_flags"), f) for f in OHLC_FLAGS}
    any_flag = F.lit(False)
    for cond in has.values():
        any_flag = any_flag | cond
    exprs = [F.count(F.lit(1)).alias("rows"), F.sum(any_flag.cast("int")).alias("flagged")]
    exprs += [F.sum(cond.cast("int")).alias(f) for f, cond in has.items()]
    row = clean_df.agg(*exprs).collect()[0]
    return {
        "clean_rows": int(row["rows"]),
        "flagged_rows": int(row["flagged"] or 0),
        "flags": {f: int(row[f] or 0) for f in OHLC_FLAGS},
    }


def clean_daily_ohlcv(raw_df: DataFrame) -> DataFrame:
    """Raw -> clean: đổi đơn vị sang đồng, loại dòng không hợp lệ, mỗi (symbol, trade_date) một
    dòng, gắn dq_flags.

    Lọc `is_valid` đứng TRƯỚC bước chọn nguồn (row_number).

    Trả đúng các cột contract clean.daily_ohlcv rồi tới `year` (cột phân vùng).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = _normalise(raw_df).filter("is_valid")
    prio = F.lit(len(SOURCE_PRIORITY))
    for i, name in reversed(list(enumerate(SOURCE_PRIORITY))):
        prio = F.when(F.col("source") == name, F.lit(i)).otherwise(prio)
    w = Window.partitionBy("symbol", "trade_date").orderBy(
        prio.asc(), F.col("ingest_ts").desc_nulls_last(), F.col("source").asc()
    )
    best = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
    best = best.withColumn("dq_flags", _flags(best))
    best = best.withColumn("year", F.year("trade_date"))
    return select_contract(best, CLEAN)


def read_raw_daily(
    spark: SparkSession, years: list[int] | None = None, *, base: str = DATA_BASE
) -> DataFrame | None:
    """Đọc raw daily (mọi source); None nếu chưa có dữ liệu."""
    from pyspark.sql import functions as F

    root = table_path("raw", RAW.name, base)
    if not path_exists(spark, root):
        return None
    try:
        df = (
            spark.read.option("basePath", root)
            .option("mergeSchema", "true")
            .option("pathGlobFilter", "*.parquet")  # bỏ qua file tạm `.parquet.tmp-*`
            .parquet(root)
        )
    except Exception as exc:  # noqa: BLE001
        if is_empty_input_error(exc):
            return None
        raise
    if years:
        df = df.filter(F.col("year").cast("int").isin([int(y) for y in years]))
    return df


def run_daily_raw_to_clean(
    spark: SparkSession,
    years: list[int] | None = None,
    lock_fs: Any = None,
    *,
    base: str = DATA_BASE,
) -> dict[str, Any]:
    """Chạy job: đọc raw, ghi clean phân vùng theo year. Trả {raw_rows, clean_rows, rejected, ...}.

    Thống kê tính trước, khoá ghi `clean.daily_ohlcv` chỉ giữ quanh lệnh ghi. `lock_fs`: None ->
    khoá trên HDFS, False -> không khoá (test), hoặc một LockFs. Hết giờ chờ khoá -> TimeoutError.
    Khoá mất trong lúc ghi (heartbeat không gia hạn được) -> `lock_lost: true` + log ERROR.
    """
    raw = read_raw_daily(spark, years, base=base)
    result = {
        "raw_rows": 0,
        "clean_rows": 0,
        "rejected": 0,
        "rejected_by_reason": {},
        "flagged_rows": 0,
        "flags": dict.fromkeys(OHLC_FLAGS, 0),
        "partitions": 0,
        "lock_waited_s": 0.0,
        "lock_lost": False,
    }
    if raw is None:
        log.warning("Chưa có raw daily_ohlcv")
        return result
    raw = raw.cache()
    try:
        result["raw_rows"] = raw.count()
        if result["raw_rows"] == 0:
            return result
        clean = clean_daily_ohlcv(raw).cache()
        try:
            result.update(summarise_clean(clean))
            result["rejected_by_reason"] = count_rejected_by_reason(raw)
            result["rejected"] = sum(result["rejected_by_reason"].values())
            if result["clean_rows"]:
                part = CLEAN.partition_by
                result["partitions"] = clean.select(*part).distinct().count()
                with clean_write_lock(spark, CLEAN.name, lock_fs) as handle:
                    result["lock_waited_s"] = round(float(handle.waited_s), 3)
                    write_partitioned(spark, clean, table_path("clean", CLEAN.name, base), part)
                report_lock_lost(handle, result)
        finally:
            clean.unpersist()
    finally:
        raw.unpersist()
    log.info("daily raw->clean: %s", result)
    return result
