"""Tin tức thị trường raw -> clean.

Quyết định:
- Raw do Structured Streaming ghi (phân vùng `ingest_date`, có `_spark_metadata`): đọc qua gốc bảng
  với `basePath`, KHÔNG đặt `pathGlobFilter`, để Spark chỉ thấy file đã commit trong metadata
  (cùng cách `read_raw_intraday`).
- Dòng hợp lệ: news_id, feed, title, link, published_ts đều khác null; dòng khác bị loại
  (đếm vào `rejected`).
- Khử trùng theo `news_id`: giữ dòng có `produced_ts` SỚM NHẤT (lần đầu hệ thống thấy tin);
  hoà: `kafka_offset` nhỏ nhất.
- `year`, `month` (cột phân vùng) lấy từ `published_ts` theo GIỜ VIỆT NAM (UTC+7), không phụ
  thuộc timezone của session: tin đăng 2026-01-31 17:30 UTC thuộc 2026-02 (VN 00:30 ngày 01/02).
  `published_ts`, `produced_ts` giữ nguyên là timestamp (UTC).
- Bảng nhỏ nên luôn dựng lại toàn bộ, ghi đè động theo phân vùng (year, month); khoá ghi
  `clean.market_news` chỉ giữ quanh lệnh ghi. Không dùng `write_partitioned` vì hàm đó sắp theo
  cột `symbol` mà bảng tin không có; `_write` làm cùng việc nhưng sắp theo published_ts.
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
    vn_date,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

RAW = get_schema("raw", "market_news")
CLEAN = get_schema("clean", "market_news")

_REQUIRED = ("news_id", "feed", "title", "link", "published_ts")


def _normalise(raw_df: DataFrame) -> DataFrame:
    """Ép kiểu theo raw, thêm cột `is_valid`."""
    from pyspark.sql import functions as F

    df = conform(raw_df, RAW)
    valid = F.lit(True)
    for c in _REQUIRED:
        valid = valid & F.col(c).isNotNull()
    return df.withColumn("is_valid", valid)


def count_rejected(raw_df: DataFrame) -> int:
    """Số dòng raw bị loại (thiếu news_id/feed/title/link/published_ts)."""
    return _normalise(raw_df).filter("NOT is_valid").count()


def clean_market_news(raw_df: DataFrame) -> DataFrame:
    """Raw -> clean: bỏ dòng thiếu trường bắt buộc, mỗi news_id một dòng (produced_ts sớm nhất).

    Trả đúng các cột contract clean.market_news rồi tới `year`, `month` (giờ VN của published_ts).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = _normalise(raw_df).filter("is_valid")
    w = Window.partitionBy("news_id").orderBy(
        F.col("produced_ts").asc_nulls_last(), F.col("kafka_offset").asc_nulls_last()
    )
    best = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
    pub_day = vn_date(F.col("published_ts"))
    best = best.withColumn("year", F.year(pub_day)).withColumn("month", F.month(pub_day))
    return select_contract(best, CLEAN)


def read_raw_market_news(spark: SparkSession, *, base: str = DATA_BASE) -> DataFrame | None:
    """Đọc raw market_news qua gốc bảng (tôn trọng `_spark_metadata`); None nếu chưa có."""
    root = table_path("raw", RAW.name, base)
    if not path_exists(spark, root):
        return None
    try:
        return spark.read.option("basePath", root).option("mergeSchema", "true").parquet(root)
    except Exception as exc:  # noqa: BLE001
        if is_empty_input_error(exc):
            return None
        raise


def _write(spark: SparkSession, clean: DataFrame, path: str) -> None:
    """Ghi phân vùng (year, month) ghi đè động; mỗi phân vùng một file, sắp theo published_ts."""
    key = "spark.sql.sources.partitionOverwriteMode"
    old = spark.conf.get(key, None)
    spark.conf.set(key, "dynamic")
    try:
        part = CLEAN.partition_by
        out = clean.repartition(*part).sortWithinPartitions("published_ts", "news_id")
        out.write.mode("overwrite").partitionBy(*part).parquet(path)
    finally:
        if old is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, old)


def run_market_news_raw_to_clean(
    spark: SparkSession, lock_fs: Any = None, *, base: str = DATA_BASE
) -> dict[str, Any]:
    """Chạy job: đọc raw, ghi clean phân vùng (year, month) (dựng lại toàn bộ).

    `lock_fs`: None -> khoá trên HDFS, False -> không khoá (test), hoặc một LockFs.
    Thiếu/rỗng raw -> kết quả 0 dòng kèm `"skipped": "no_raw"`.
    """
    result: dict[str, Any] = {
        "raw_rows": 0,
        "clean_rows": 0,
        "rejected": 0,
        "duplicates_dropped": 0,
        "feeds": {},
        "first_published": None,
        "last_published": None,
        "partitions": 0,
        "lock_waited_s": 0.0,
        "lock_lost": False,
    }
    raw = read_raw_market_news(spark, base=base)
    if raw is None:
        log.warning("Chưa có raw market_news")
        result["skipped"] = "no_raw"
        return result
    from pyspark.sql import functions as F

    raw = raw.cache()
    try:
        result["raw_rows"] = raw.count()
        if result["raw_rows"] == 0:
            result["skipped"] = "no_raw"
            return result
        clean = clean_market_news(raw).cache()
        try:
            stats = clean.agg(
                F.count(F.lit(1)).alias("n"),
                F.min("published_ts").alias("first"),
                F.max("published_ts").alias("last"),
            ).collect()[0]
            result["clean_rows"] = int(stats["n"])
            result["rejected"] = count_rejected(raw)
            result["duplicates_dropped"] = (
                result["raw_rows"] - result["rejected"] - result["clean_rows"]
            )
            result["feeds"] = {
                r["feed"]: int(r["n"])
                for r in clean.groupBy("feed").agg(F.count(F.lit(1)).alias("n")).collect()
            }
            if stats["first"] is not None:
                # Spark trả datetime naive theo giờ local của session: đổi sang UTC ISO qua epoch.
                result["first_published"] = _iso_utc(stats["first"])
                result["last_published"] = _iso_utc(stats["last"])
            if result["clean_rows"]:
                result["partitions"] = clean.select(*CLEAN.partition_by).distinct().count()
                with clean_write_lock(spark, CLEAN.name, lock_fs) as handle:
                    result["lock_waited_s"] = round(float(handle.waited_s), 3)
                    _write(spark, clean, table_path("clean", CLEAN.name, base))
                report_lock_lost(handle, result)
        finally:
            clean.unpersist()
    finally:
        raw.unpersist()
    log.info("market_news raw->clean: %s", result)
    return result


def _iso_utc(value: Any) -> str:
    """ISO 8601 UTC của timestamp do Spark collect (naive local hoặc aware)."""
    from datetime import timezone

    return value.astimezone(timezone.utc).isoformat()
