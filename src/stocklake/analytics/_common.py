"""Hàm dùng chung cho lớp analytics (curated + SQL). pyspark chỉ import bên trong hàm.

Luật module: chỉ import `stocklake.contracts`, `stocklake.common`, `stocklake.sources`; các hàm
nhỏ của etl (kiểm đường dẫn, owner khoá...) được chép lại ở đây thay vì import.

Universe (quyết định A): chỉ các mã có trong clean `company_profile` (trừ mã chỉ số), cộng
`VNINDEX` ở chỗ cần giá trị chỉ số; dòng `VN30` luôn bị loại.

Khoá: đọc clean dưới khoá đọc `clean.<bảng>`, xin theo thứ tự cố định `LOCK_ORDER` (giống DQ). Mọi
action đọc clean (persist + count) phải xong TRONG khối khoá; tính toán và ghi curated sau đó chạy
trên bản đã persist (MEMORY_AND_DISK), ngoài khoá.
"""

from __future__ import annotations

import math
import uuid
from collections.abc import Iterator, Sequence
from contextlib import ExitStack, contextmanager
from datetime import date, datetime, time
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from stocklake.common.logging import get_logger
from stocklake.contracts import table_path, to_spark
from stocklake.contracts.available_at import daily_bar

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

log = get_logger(__name__)

INDEX_SYMBOL = "VNINDEX"
INDEX_SYMBOLS = ("VNINDEX", "VN30")  # không bao giờ là cổ phiếu của universe
LOCK_ORDER = ("daily_ohlcv", "company_profile", "foreign_flow", "macro_daily", "trading_calendar")
LOCK_PREFIX = "clean."

# Thời điểm dự đoán của dòng (symbol, t) = t 15:30 giờ VN = t 08:30 UTC (VN không có giờ mùa hè).
PREDICTION_TIME_VN = time(15, 30)
PREDICTION_OFFSET_S = 8 * 3600 + 30 * 60
TOTAL_VALUE_BASIS = "adjusted_close_x_volume"


class MissingCleanTable(RuntimeError):
    """Thiếu bảng clean bắt buộc (daily_ohlcv hoặc company_profile)."""


def prediction_time(trade_date: date) -> datetime:
    """Thời điểm dự đoán của phiên `trade_date` (UTC): t 15:30 giờ VN."""
    return daily_bar(trade_date)


def prediction_ts_col(date_col: str = "trade_date") -> Column:
    """Cột timestamp t 15:30 giờ VN, không phụ thuộc timezone của session Spark."""
    from pyspark.sql import functions as F

    days = F.datediff(F.col(date_col), F.lit("1970-01-01").cast("date")).cast("long")
    return F.timestamp_seconds(days * 86400 + F.lit(PREDICTION_OFFSET_S))


def path_exists(spark: SparkSession, path: str) -> bool:
    """Kiểm tra đường dẫn qua Hadoop FileSystem của Spark (HDFS hoặc file://)."""
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    return bool(p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p))


def read_table(
    spark: SparkSession, layer: str, name: str, base: str, columns: Sequence[str] | None = None
) -> DataFrame | None:
    """Đọc bảng Parquet (có thể phân vùng hive); None nếu chưa có thư mục hoặc chưa có file."""
    root = table_path(layer, name, base)
    if not path_exists(spark, root):
        return None
    try:
        df = spark.read.option("basePath", root).parquet(root)
    except Exception as exc:  # noqa: BLE001 - AnalysisException khi thư mục rỗng
        text = str(exc)
        if "infer schema" in text or "Path does not exist" in text:
            return None
        raise
    return df.select(*columns) if columns else df


def job_owner(spark: Any) -> str:
    """Tên app + applicationId, ghi vào file khoá."""
    try:
        sc = spark.sparkContext
        return f"{sc.appName}:{sc.applicationId}"
    except Exception:  # noqa: BLE001
        return "unknown-spark-app"


def ordered_tables(tables: Sequence[str]) -> tuple[str, ...]:
    """Các bảng clean cần khoá, theo LOCK_ORDER (bảng lạ -> ValueError)."""
    bad = [t for t in tables if t not in LOCK_ORDER]
    if bad:
        raise ValueError(f"Bảng clean không có trong LOCK_ORDER: {bad}")
    return tuple(t for t in LOCK_ORDER if t in set(tables))


@contextmanager
def clean_read_locks(spark: Any, tables: Sequence[str], lock_fs: Any = None) -> Iterator[list[Any]]:
    """Giữ khoá đọc `clean.<bảng>` của `tables` theo LOCK_ORDER; trả danh sách handle.

    `lock_fs`: None -> khoá trên HDFS (`hadoop_fs(spark)`), False -> không khoá (test), còn lại
    là một LockFs. Hết giờ chờ writer -> `LockTimeout` (TimeoutError) bay ra, chưa ghi gì.
    """
    names = ordered_tables(tables)
    if lock_fs is False:
        yield []
        return
    from stocklake.common import locks

    fs = locks.hadoop_fs(spark) if lock_fs is None else lock_fs
    owner = job_owner(spark)
    with ExitStack() as stack:
        handles = [
            stack.enter_context(locks.read_lock(fs, LOCK_PREFIX + t, owner=owner)) for t in names
        ]
        yield handles


def waited_s(handles: Sequence[Any]) -> float:
    return round(sum(float(getattr(h, "waited_s", 0.0)) for h in handles), 3)


def universe_symbols(profile: DataFrame) -> DataFrame:
    """Một cột `symbol`: mã cổ phiếu trong clean company_profile (bỏ mã chỉ số)."""
    from pyspark.sql import functions as F

    return (
        profile.select(F.upper(F.trim(F.col("symbol"))).alias("symbol"))
        .filter(F.col("symbol").isNotNull() & ~F.col("symbol").isin(*INDEX_SYMBOLS))
        .distinct()
    )


def write_overwrite_swap(spark: SparkSession, df: DataFrame, path: str) -> None:
    """Ghi Parquet vào thư mục tạm cạnh `path` rồi đổi chỗ (Hadoop FileSystem rename).

    Ghi lỗi giữa chừng -> xoá thư mục tạm, bảng cũ còn nguyên. Đổi chỗ: đổi tên bảng cũ sang
    `.old-*`, đổi tên thư mục tạm thành `path`, xoá bản cũ; cửa sổ không có bảng chỉ là giữa hai
    lệnh rename (metadata NameNode, mili giây). Chưa có giao thức reader cho curated.
    """
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    tag = uuid.uuid4().hex[:12]
    target = jvm.org.apache.hadoop.fs.Path(path)
    tmp = jvm.org.apache.hadoop.fs.Path(f"{path.rstrip('/')}.tmp-{tag}")
    old = jvm.org.apache.hadoop.fs.Path(f"{path.rstrip('/')}.old-{tag}")
    fs = target.getFileSystem(conf)
    try:
        df.write.mode("overwrite").parquet(tmp.toString())
    except BaseException:
        fs.delete(tmp, True)
        raise
    had_old = bool(fs.exists(target))
    if had_old and not fs.rename(target, old):
        fs.delete(tmp, True)
        raise OSError(f"Không đổi tên được {path} -> {old.toString()}")
    if not fs.rename(tmp, target):
        if had_old:
            fs.rename(old, target)  # trả bảng cũ về chỗ
        fs.delete(tmp, True)
        raise OSError(f"Không đổi tên được {tmp.toString()} -> {path}")
    if had_old:
        fs.delete(old, True)


def contract_select(df: DataFrame, schema: Any) -> DataFrame:
    """Chọn đúng các cột của contract theo thứ tự, ép kiểu."""
    from pyspark.sql import functions as F

    return df.select(
        *[F.col(f.name).cast(f.dataType).alias(f.name) for f in to_spark(schema).fields]
    )


def jsonable(v: Any) -> Any:
    """Đổi Row/date/Decimal/NaN sang kiểu JSON."""
    if hasattr(v, "asDict"):
        v = v.asDict(recursive=True)
    if isinstance(v, dict):
        return {str(k): jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple, set)):
        return [jsonable(x) for x in v]
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    return v
