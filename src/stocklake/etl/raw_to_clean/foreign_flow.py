"""Giao dịch khối ngoại raw -> clean.

Quyết định:
- Giữ nguyên giá trị nguồn, không tính lại `net_*`; chỉ đo số dòng `net_vol != buy_vol - sell_vol`
  (`net_mismatch`), không loại. Mã `VNINDEX` (toàn thị trường, `room_left` null) được giữ.
- Dòng bị loại (đếm vào `rejected`): thiếu symbol/trade_date, hoặc buy_vol/sell_vol/buy_val/
  sell_val null hoặc âm.
- Khử trùng theo (symbol, trade_date): `ingest_ts` mới nhất thắng (hoà: source theo thứ tự chữ cái).
- Bảng nhỏ nên luôn dựng lại toàn bộ, ghi đè động theo phân vùng `year`; giữ khoá ghi
  `clean.foreign_flow` chỉ quanh lệnh ghi.
- Cột `source`, `year` của raw nằm ở đường dẫn (`source=<s>/year=<Y>/<SYMBOL>.parquet`), Spark suy
  ra khi đọc với `basePath`; `year` của clean tính lại từ `trade_date`.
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
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

RAW = get_schema("raw", "foreign_flow")
CLEAN = get_schema("clean", "foreign_flow")

_NON_NEGATIVE = ("buy_vol", "sell_vol", "buy_val", "sell_val")


def _normalise(raw_df: DataFrame) -> DataFrame:
    """Ép kiểu theo raw, thêm cột `is_valid`."""
    from pyspark.sql import functions as F

    df = conform(raw_df, RAW)
    valid = F.col("symbol").isNotNull() & F.col("trade_date").isNotNull()
    for c in _NON_NEGATIVE:
        valid = valid & F.coalesce(F.col(c) >= 0, F.lit(False))
    return df.withColumn("is_valid", valid)


def count_rejected(raw_df: DataFrame) -> int:
    """Số dòng raw bị loại (thiếu khoá hoặc khối lượng/giá trị mua bán null/âm)."""
    return _normalise(raw_df).filter("NOT is_valid").count()


def clean_foreign_flow(raw_df: DataFrame) -> DataFrame:
    """Raw -> clean: bỏ dòng sai, mỗi (symbol, trade_date) một dòng (ingest_ts mới nhất).

    Trả đúng các cột contract clean.foreign_flow rồi tới `year` (cột phân vùng).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = _normalise(raw_df).filter("is_valid")
    w = Window.partitionBy("symbol", "trade_date").orderBy(
        F.col("ingest_ts").desc_nulls_last(), F.col("source").asc_nulls_last()
    )
    best = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
    best = best.withColumn("year", F.year("trade_date"))
    return select_contract(best, CLEAN)


def read_raw_foreign_flow(spark: SparkSession, *, base: str = DATA_BASE) -> DataFrame | None:
    """Đọc raw foreign_flow (mọi source/year); None nếu chưa có dữ liệu."""
    root = table_path("raw", RAW.name, base)
    if not path_exists(spark, root):
        return None
    try:
        return (
            spark.read.option("basePath", root)
            .option("mergeSchema", "true")
            .option("pathGlobFilter", "*.parquet")  # bỏ qua file tạm `.parquet.tmp-*`
            .parquet(root)
        )
    except Exception as exc:  # noqa: BLE001
        if is_empty_input_error(exc):
            return None
        raise


def run_foreign_flow_raw_to_clean(
    spark: SparkSession, lock_fs: Any = None, *, base: str = DATA_BASE
) -> dict[str, Any]:
    """Chạy job: đọc raw, ghi clean phân vùng theo year (dựng lại toàn bộ).

    `lock_fs`: None -> khoá trên HDFS, False -> không khoá (test), hoặc một LockFs.
    Thiếu raw -> kết quả 0 dòng kèm `"skipped": "no_raw"`.
    """
    result: dict[str, Any] = {
        "raw_rows": 0,
        "clean_rows": 0,
        "rejected": 0,
        "duplicates_dropped": 0,
        "net_mismatch": 0,
        "symbols": 0,
        "first_trade_date": None,
        "last_trade_date": None,
        "partitions": 0,
        "lock_waited_s": 0.0,
        "lock_lost": False,
    }
    raw = read_raw_foreign_flow(spark, base=base)
    if raw is None:
        log.warning("Chưa có raw foreign_flow")
        result["skipped"] = "no_raw"
        return result
    from pyspark.sql import functions as F

    raw = raw.cache()
    try:
        result["raw_rows"] = raw.count()
        if result["raw_rows"] == 0:
            result["skipped"] = "no_raw"
            return result
        clean = clean_foreign_flow(raw).cache()
        try:
            stats = clean.agg(
                F.count(F.lit(1)).alias("n"),
                F.countDistinct("symbol").alias("symbols"),
                F.min("trade_date").alias("first"),
                F.max("trade_date").alias("last"),
                F.sum(
                    F.when(
                        F.coalesce(
                            F.col("net_vol") != F.col("buy_vol") - F.col("sell_vol"), F.lit(True)
                        ),
                        1,
                    ).otherwise(0)
                ).alias("mismatch"),
            ).collect()[0]
            result["clean_rows"] = int(stats["n"])
            result["rejected"] = count_rejected(raw)
            result["duplicates_dropped"] = (
                result["raw_rows"] - result["rejected"] - result["clean_rows"]
            )
            result["net_mismatch"] = int(stats["mismatch"] or 0)
            result["symbols"] = int(stats["symbols"])
            if stats["first"] is not None:
                result["first_trade_date"] = stats["first"].isoformat()
                result["last_trade_date"] = stats["last"].isoformat()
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
    log.info("foreign_flow raw->clean: %s", result)
    return result
