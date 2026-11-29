"""Lịch giao dịch clean, suy ra từ nến ngày VNINDEX của bảng clean `daily_ohlcv`.

Quyết định:
- Đầu vào là bảng CLEAN `daily_ohlcv` (do job daily dựng), chỉ lấy mã `VNINDEX`.
- Mỗi NGÀY LỊCH từ `trade_date` đầu tiên đến cuối cùng của VNINDEX (gồm hai đầu) có đúng một dòng;
  `is_trading_day` = True khi VNINDEX có nến ngày đó, ngược lại False (cuối tuần, ngày lễ).
- Đọc `clean.daily_ohlcv` dưới khoá đọc (mọi action Spark trên bảng này xong trong khối khoá); ghi
  `clean.trading_calendar` dưới khoá ghi, chỉ quanh lệnh ghi. Bảng nhỏ, không phân vùng, dựng lại
  toàn bộ mỗi lượt.
- Thiếu bảng daily hoặc không có dòng VNINDEX -> `"skipped": "no_vnindex"`, không ghi gì.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from stocklake.common.logging import get_logger
from stocklake.contracts import get_schema, table_path
from stocklake.contracts.paths import DATA_BASE
from stocklake.etl.raw_to_clean._common import (
    LOCK_PREFIX,
    clean_write_lock,
    conform,
    is_empty_input_error,
    job_owner,
    path_exists,
    report_lock_lost,
)
from stocklake.etl.raw_to_clean.company_profile import write_unpartitioned

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

DAILY = get_schema("clean", "daily_ohlcv")
CLEAN = get_schema("clean", "trading_calendar")

INDEX_SYMBOL = "VNINDEX"
RECENT_DAYS = 366  # cửa sổ liệt kê ngày nghỉ (ISO) để soi bằng mắt


def clean_trading_calendar(daily_df: DataFrame) -> DataFrame:
    """Clean daily_ohlcv -> lịch: mỗi ngày lịch từ nến VNINDEX đầu tới cuối một dòng.

    Trả đúng các cột contract clean.trading_calendar. Đầu vào không có VNINDEX -> 0 dòng.
    """
    from pyspark.sql import functions as F

    bars = (
        conform(daily_df, DAILY, ("symbol", "trade_date"))
        .filter((F.col("symbol") == INDEX_SYMBOL) & F.col("trade_date").isNotNull())
        .select("trade_date")
        .distinct()
    )
    bounds = bars.agg(F.min("trade_date").alias("lo"), F.max("trade_date").alias("hi"))
    days = bounds.filter("lo IS NOT NULL").select(
        F.explode(F.sequence("lo", "hi", F.expr("interval 1 day"))).alias("trade_date")
    )
    flagged = bars.withColumn("_bar", F.lit(True))
    cal = days.join(flagged, "trade_date", "left").withColumn(
        "is_trading_day", F.coalesce(F.col("_bar"), F.lit(False))
    )
    return conform(cal, CLEAN)


@contextmanager
def clean_read_lock(spark: SparkSession, table: str, lock_fs: Any = None) -> Iterator[Any]:
    """Giữ khoá đọc `clean.<table>`; `lock_fs` như `clean_write_lock` (False -> không khoá).

    Hết giờ chờ writer -> `LockTimeout` (TimeoutError), job thoát mã khác 0, chưa ghi gì.
    """
    if lock_fs is False:
        yield None
        return
    from stocklake.common import locks

    fs = locks.hadoop_fs(spark) if lock_fs is None else lock_fs
    with locks.read_lock(fs, f"{LOCK_PREFIX}{table}", owner=job_owner(spark)) as handle:
        yield handle


def _read_daily(spark: SparkSession, base: str) -> DataFrame | None:
    root = table_path("clean", DAILY.name, base)
    if not path_exists(spark, root):
        return None
    try:
        return spark.read.option("basePath", root).parquet(root)
    except Exception as exc:  # noqa: BLE001
        if is_empty_input_error(exc):
            return None
        raise


def _summarise(rows: list[Any], result: dict[str, Any]) -> None:
    """Điền thống kê từ các dòng (trade_date, is_trading_day) đã gom về driver."""
    days = sorted((r["trade_date"], bool(r["is_trading_day"])) for r in rows)
    result["first_date"] = days[0][0].isoformat()
    result["last_date"] = days[-1][0].isoformat()
    result["days"] = len(days)
    result["trading_days"] = sum(1 for _, t in days if t)
    holidays = [d for d, t in days if not t and d.weekday() < 5]
    result["non_trading_weekdays"] = len(holidays)
    cutoff = days[-1][0] - timedelta(days=RECENT_DAYS - 1)
    result["recent_non_trading_weekdays"] = [d.isoformat() for d in holidays if d >= cutoff]


def run_trading_calendar_raw_to_clean(
    spark: SparkSession, lock_fs: Any = None, *, base: str = DATA_BASE
) -> dict[str, Any]:
    """Chạy job: dựng lịch từ clean daily_ohlcv (VNINDEX) rồi ghi clean trading_calendar.

    `lock_fs`: None -> khoá trên HDFS, False -> không khoá (test), hoặc một LockFs.
    Thiếu daily hoặc VNINDEX -> `"skipped": "no_vnindex"`.
    `non_trading_weekdays`: số ngày Thứ 2-Thứ 6 không giao dịch (ngày lễ) trong toàn lịch;
    `recent_non_trading_weekdays`: danh sách ISO của chúng trong 366 ngày gần nhất.
    """
    result: dict[str, Any] = {
        "first_date": None,
        "last_date": None,
        "days": 0,
        "trading_days": 0,
        "non_trading_weekdays": 0,
        "recent_non_trading_weekdays": [],
        "lock_waited_s": 0.0,
        "lock_lost": False,
        "read_lock_waited_s": 0.0,
    }
    cal = None
    rows: list[Any] = []
    try:
        with clean_read_lock(spark, DAILY.name, lock_fs) as rlock:
            daily = _read_daily(spark, base)
            if daily is not None:
                # Mọi action trên bảng daily xong trong khối khoá: cache + gom về driver.
                cal = clean_trading_calendar(daily).cache()
                rows = cal.collect()
            if rlock is not None:
                result["read_lock_waited_s"] = round(float(rlock.waited_s), 3)
        if not rows:
            log.warning("Chưa có VNINDEX trong clean daily_ohlcv")
            result["skipped"] = "no_vnindex"
            return result
        _summarise(rows, result)
        assert cal is not None
        with clean_write_lock(spark, CLEAN.name, lock_fs) as handle:
            result["lock_waited_s"] = round(float(handle.waited_s), 3)
            write_unpartitioned(cal, table_path("clean", CLEAN.name, base), ("trade_date",))
        report_lock_lost(handle, result)
    finally:
        if cal is not None:
            cal.unpersist()
    log.info("trading_calendar raw->clean: %s", result)
    return result
