"""Chuỗi vĩ mô hằng ngày raw -> clean.

Quyết định:
- Yahoo và FRED có `series_id` rời nhau nên chỉ cần gộp; trùng (series_id, obs_date) (hai nguồn
  hoặc ghi hai lần) thì `ingest_ts` mới nhất thắng. Khử trùng TRƯỚC khi bỏ giá trị rỗng, để bản
  mới nhất null không làm sống lại bản cũ.
- Dòng thiếu series_id/obs_date/available_at bị loại (`rejected`). Sau khử trùng, `value` null
  (`null_values_dropped`) hoặc không hữu hạn NaN/Inf (`non_finite_dropped`) bị bỏ khỏi clean.
- `source` của raw nằm ở đường dẫn (`source=<yahoo|fred>/<SERIES>.parquet`), chỉ dùng để phá hoà.
  Bảng clean không phân vùng, ghi lại toàn bộ dưới khoá `clean.macro_daily`.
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
)
from stocklake.etl.raw_to_clean.company_profile import write_unpartitioned

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

RAW = get_schema("raw", "macro_daily")
CLEAN = get_schema("clean", "macro_daily")


def dedupe_macro(raw_df: DataFrame) -> DataFrame:
    """Bỏ dòng thiếu khoá/available_at, mỗi (series_id, obs_date) một dòng (ingest_ts mới nhất).

    Chưa bỏ `value` rỗng. Trả các cột theo contract raw.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = conform(raw_df, RAW).filter(
        "series_id IS NOT NULL AND obs_date IS NOT NULL AND available_at IS NOT NULL"
    )
    w = Window.partitionBy("series_id", "obs_date").orderBy(
        F.col("ingest_ts").desc_nulls_last(), F.col("source").asc_nulls_last()
    )
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _is_finite(c: Any) -> Any:
    from pyspark.sql import functions as F

    return c.isNotNull() & ~F.isnan(c) & (c != float("inf")) & (c != float("-inf"))


def clean_macro_daily(raw_df: DataFrame) -> DataFrame:
    """Raw -> clean: khử trùng rồi bỏ value null/không hữu hạn. Trả đúng cột contract clean."""
    deduped = dedupe_macro(raw_df)
    return select_contract(deduped.filter(_is_finite(deduped["value"])), CLEAN)


def read_raw_macro(spark: SparkSession, *, base: str = DATA_BASE) -> DataFrame | None:
    """Đọc raw macro_daily (mọi source); None nếu chưa có dữ liệu."""
    root = table_path("raw", RAW.name, base)
    if not path_exists(spark, root):
        return None
    try:
        return (
            spark.read.option("basePath", root)
            .option("mergeSchema", "true")
            .option("pathGlobFilter", "*.parquet")
            .parquet(root)
        )
    except Exception as exc:  # noqa: BLE001
        if is_empty_input_error(exc):
            return None
        raise


def run_macro_raw_to_clean(
    spark: SparkSession, lock_fs: Any = None, *, base: str = DATA_BASE
) -> dict[str, Any]:
    """Chạy job: đọc raw, ghi clean không phân vùng (dựng lại toàn bộ).

    `lock_fs`: None -> khoá trên HDFS, False -> không khoá (test), hoặc một LockFs.
    Thiếu raw -> kết quả 0 dòng kèm `"skipped": "no_raw"`.
    """
    result: dict[str, Any] = {
        "raw_rows": 0,
        "clean_rows": 0,
        "rejected": 0,
        "duplicates_dropped": 0,
        "null_values_dropped": 0,
        "non_finite_dropped": 0,
        "series": {},
        "lock_waited_s": 0.0,
        "lock_lost": False,
    }
    raw = read_raw_macro(spark, base=base)
    if raw is None:
        log.warning("Chưa có raw macro_daily")
        result["skipped"] = "no_raw"
        return result
    from pyspark.sql import functions as F

    raw = raw.cache()
    try:
        result["raw_rows"] = raw.count()
        if result["raw_rows"] == 0:
            result["skipped"] = "no_raw"
            return result
        deduped = dedupe_macro(raw).cache()
        try:
            v = F.col("value")
            n_deduped, n_null, n_bad = deduped.agg(
                F.count(F.lit(1)),
                F.sum(F.when(v.isNull(), 1).otherwise(0)),
                F.sum(F.when(v.isNotNull() & ~_is_finite(v), 1).otherwise(0)),
            ).collect()[0]
            n_deduped, n_null, n_bad = int(n_deduped), int(n_null or 0), int(n_bad or 0)
            clean = select_contract(deduped.filter(_is_finite(v)), CLEAN).cache()
            try:
                result["clean_rows"] = clean.count()
                # Dòng thiếu khoá = raw - (sau khi bỏ dòng thiếu khoá) - số trùng; tính qua tổng.
                keyed = conform(raw, RAW).filter(
                    "series_id IS NOT NULL AND obs_date IS NOT NULL AND available_at IS NOT NULL"
                )
                n_keyed = keyed.count()
                result["rejected"] = result["raw_rows"] - n_keyed
                result["duplicates_dropped"] = n_keyed - n_deduped
                result["null_values_dropped"] = n_null
                result["non_finite_dropped"] = n_bad
                per = (
                    clean.groupBy("series_id")
                    .agg(
                        F.count(F.lit(1)).alias("rows"),
                        F.min("obs_date").alias("first"),
                        F.max("obs_date").alias("last"),
                    )
                    .collect()
                )
                result["series"] = {
                    r["series_id"]: {
                        "rows": int(r["rows"]),
                        "first": r["first"].isoformat(),
                        "last": r["last"].isoformat(),
                    }
                    for r in sorted(per, key=lambda r: r["series_id"])
                }
                if result["clean_rows"]:
                    with clean_write_lock(spark, CLEAN.name, lock_fs) as handle:
                        result["lock_waited_s"] = round(float(handle.waited_s), 3)
                        write_unpartitioned(
                            clean, table_path("clean", CLEAN.name, base), ("series_id", "obs_date")
                        )
                    report_lock_lost(handle, result)
            finally:
                clean.unpersist()
        finally:
            deduped.unpersist()
    finally:
        raw.unpersist()
    log.info("macro raw->clean: %s", result)
    return result
