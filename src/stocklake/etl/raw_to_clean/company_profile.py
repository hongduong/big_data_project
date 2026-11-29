"""Hồ sơ doanh nghiệp raw -> clean: mỗi mã giữ dòng của snapshot mới nhất.

Quyết định:
- Cùng `snapshot_date` có nhiều dòng của một mã: `ingest_ts` mới nhất thắng.
- Dòng thiếu symbol/snapshot_date bị loại. Cột `exchange`/`icb_code`/`listed_date` null được giữ,
  chỉ đếm trong kết quả.
- `snapshot_date` của raw nằm ở đường dẫn (`snapshot_date=<YYYY-MM-DD>/vndirect.parquet`), Spark suy
  ra khi đọc với `basePath`. Bảng clean không phân vùng, ghi lại toàn bộ dưới khoá
  `clean.company_profile`.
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

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

RAW = get_schema("raw", "company_profile")
CLEAN = get_schema("clean", "company_profile")


def clean_company_profile(raw_df: DataFrame) -> DataFrame:
    """Raw -> clean: một dòng mỗi symbol, lấy snapshot_date mới nhất (rồi ingest_ts mới nhất)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = conform(raw_df, RAW).filter("symbol IS NOT NULL AND snapshot_date IS NOT NULL")
    w = Window.partitionBy("symbol").orderBy(
        F.col("snapshot_date").desc(), F.col("ingest_ts").desc_nulls_last()
    )
    best = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
    return select_contract(best, CLEAN)


def read_raw_company_profile(spark: SparkSession, *, base: str = DATA_BASE) -> DataFrame | None:
    """Đọc raw company_profile (mọi snapshot); None nếu chưa có dữ liệu."""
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


def write_unpartitioned(df: DataFrame, path: str, sort_cols: tuple[str, ...] = ("symbol",)) -> None:
    """Ghi bảng nhỏ không phân vùng: một file Parquet, sắp theo `sort_cols`, ghi đè cả thư mục."""
    df.coalesce(1).sortWithinPartitions(*sort_cols).write.mode("overwrite").parquet(path)


def run_company_profile_raw_to_clean(
    spark: SparkSession, lock_fs: Any = None, *, base: str = DATA_BASE
) -> dict[str, Any]:
    """Chạy job: đọc mọi snapshot raw, ghi clean (bản mới nhất mỗi mã).

    `lock_fs`: None -> khoá trên HDFS, False -> không khoá (test), hoặc một LockFs.
    Thiếu raw -> kết quả 0 dòng kèm `"skipped": "no_raw"`.
    """
    result: dict[str, Any] = {
        "raw_rows": 0,
        "clean_rows": 0,
        "snapshots": 0,
        "latest_snapshot": None,
        "null_exchange": 0,
        "null_icb_code": 0,
        "null_listed_date": 0,
        "lock_waited_s": 0.0,
        "lock_lost": False,
    }
    raw = read_raw_company_profile(spark, base=base)
    if raw is None:
        log.warning("Chưa có raw company_profile")
        result["skipped"] = "no_raw"
        return result
    from pyspark.sql import functions as F

    raw = raw.cache()
    try:
        result["raw_rows"] = raw.count()
        if result["raw_rows"] == 0:
            result["skipped"] = "no_raw"
            return result
        snap = conform(raw, RAW, ("snapshot_date",))
        s = snap.agg(
            F.countDistinct("snapshot_date").alias("n"), F.max("snapshot_date").alias("last")
        ).collect()[0]
        result["snapshots"] = int(s["n"])
        if s["last"] is not None:
            result["latest_snapshot"] = s["last"].isoformat()
        clean = clean_company_profile(raw).cache()
        try:
            stats = clean.agg(
                F.count(F.lit(1)).alias("n"),
                *[
                    F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
                    for c in ("exchange", "icb_code", "listed_date")
                ],
            ).collect()[0]
            result["clean_rows"] = int(stats["n"])
            for c in ("exchange", "icb_code", "listed_date"):
                result[f"null_{c}"] = int(stats[c] or 0)
            if result["clean_rows"]:
                with clean_write_lock(spark, CLEAN.name, lock_fs) as handle:
                    result["lock_waited_s"] = round(float(handle.waited_s), 3)
                    write_unpartitioned(clean, table_path("clean", CLEAN.name, base))
                report_lock_lost(handle, result)
        finally:
            clean.unpersist()
    finally:
        raw.unpersist()
    log.info("company_profile raw->clean: %s", result)
    return result
