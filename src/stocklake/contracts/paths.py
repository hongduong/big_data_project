"""Đường dẫn HDFS. Gốc truyền qua tham số, không đọc env."""

from __future__ import annotations

DATA_BASE = "/data"
CHECKPOINT_BASE = "/checkpoints"
DATA_LAYERS = ("raw", "clean", "curated")


def layer_root(layer: str, base: str = DATA_BASE) -> str:
    """Vd layer_root('raw') -> '/data/raw'."""
    if layer not in DATA_LAYERS:
        raise ValueError(f"Layer không hợp lệ: {layer!r}")
    return f"{base.rstrip('/')}/{layer}"


def table_path(layer: str, table: str, base: str = DATA_BASE) -> str:
    """Vd table_path('raw', 'daily_ohlcv') -> '/data/raw/daily_ohlcv'."""
    return f"{layer_root(layer, base)}/{table}"


def checkpoint_path(job_name: str, base: str = CHECKPOINT_BASE) -> str:
    """Vd checkpoint_path('kafka_to_raw') -> '/checkpoints/kafka_to_raw'."""
    return f"{base.rstrip('/')}/{job_name}"


# Thư mục con của bảng streaming chứa đầu ra sink cũ khi khôi phục raw từ bản sao lưu
# (quyết định 21). Tên bắt đầu bằng "_" nên Spark và reader pyarrow bỏ qua khi đọc gốc bảng;
# job ETL và `make counts` đọc gộp gốc bảng với từng thư mục con trong đây.
RESTORED_DIR = "_restored"

# Bảng raw do sink file của Spark Structured Streaming ghi (có `_spark_metadata`).
STREAMING_SINK_TABLES = ("intraday_prices", "market_news")


def restored_path(table_root: str, restore_id: str) -> str:
    """Thư mục chứa đầu ra sink cũ của một lần khôi phục.

    Vd restored_path('/data/raw/intraday_prices', '20261130')
    -> '/data/raw/intraday_prices/_restored/20261130'.
    """
    rid = restore_id.strip("/")
    if not rid or "/" in rid or rid.startswith(("_", ".")):
        raise ValueError(f"restore_id không hợp lệ: {restore_id!r}")
    return f"{table_root.rstrip('/')}/{RESTORED_DIR}/{rid}"
