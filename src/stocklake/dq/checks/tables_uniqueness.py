"""Nhóm UNIQUENESS của DQ các bảng batch (chỉ đo): số nhóm khoá chính bị trùng.

Khoá lấy từ contract (`primary_key`); raw daily_ohlcv dùng (symbol, trade_date, source). Bảng
lớn (daily_ohlcv, foreign_flow, raw daily_ohlcv) đếm bằng Spark (`duplicate_keys`, một groupBy);
bảng nhỏ đã thu về driver đếm bằng Python (`duplicate_keys_in_rows`). pyspark chỉ import trong hàm.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any

from stocklake.dq.checks import CheckGroup, CheckResult
from stocklake.dq.checks._util import json_value
from stocklake.dq.checks.tables_common import Suggested, measure

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

GROUP = CheckGroup.UNIQUENESS
EXAMPLES = 10  # số nhóm trùng ví dụ trong JSON
RAW_DAILY_TABLE = "raw.daily_ohlcv"
RAW_DAILY_KEY = ("symbol", "trade_date", "source")
CLEAN_TABLES = ("daily_ohlcv", "foreign_flow", "macro_daily", "company_profile", "trading_calendar")


def check_name(table: str) -> str:
    """`<bảng>_duplicate_key_groups`; raw.daily_ohlcv -> raw_daily_ohlcv_duplicate_key_groups."""
    return f"{table.replace('.', '_')}_duplicate_key_groups"


CHECK_NAMES: tuple[str, ...] = (
    *(check_name(t) for t in CLEAN_TABLES),
    check_name(RAW_DAILY_TABLE),
)

# Ngưỡng ĐỀ XUẤT (chưa áp dụng): khoá chính phải duy nhất ở mọi bảng (= 0).
SUGGESTED_MAX_DUPLICATE_GROUPS = 0
SUGGESTED: tuple[Suggested, ...] = tuple(
    Suggested(
        check_name(t),
        t,
        "==",
        SUGGESTED_MAX_DUPLICATE_GROUPS,
        "khoá chính của contract phải duy nhất (clean khử trùng; raw ghi đè theo file)",
    )
    for t in (*CLEAN_TABLES, RAW_DAILY_TABLE)
)


def duplicate_keys(df: DataFrame, keys: Sequence[str], examples: int = EXAMPLES) -> dict[str, Any]:
    """{groups, excess_rows, examples}: số nhóm khoá có > 1 dòng, số dòng thừa, vài nhóm ví dụ
    (giá trị khoá + số dòng). Một groupBy; phần ví dụ chỉ lấy từ khung đã lọc (rất nhỏ)."""
    from pyspark.sql import functions as F

    dup = df.groupBy(*keys).agg(F.count(F.lit(1)).alias("n")).filter("n > 1").cache()
    try:
        agg = dup.agg(
            F.count(F.lit(1)).alias("groups"), F.sum(F.col("n") - 1).alias("excess")
        ).collect()[0]
        ex = dup.orderBy(F.col("n").desc(), *keys).limit(examples).collect()
    finally:
        dup.unpersist()
    return {
        "keys": list(keys),
        "groups": int(agg["groups"] or 0),
        "excess_rows": int(agg["excess"] or 0),
        "examples": [{k: json_value(v) for k, v in r.asDict().items()} for r in ex],
    }


def duplicate_keys_in_rows(
    rows: Iterable[Mapping[str, Any]], keys: Sequence[str], examples: int = EXAMPLES
) -> dict[str, Any]:
    """Như `duplicate_keys` cho dữ liệu đã thu về driver."""
    c = Counter(tuple(r.get(k) for k in keys) for r in rows)
    dups = sorted(((k, n) for k, n in c.items() if n > 1), key=lambda x: (-x[1], str(x[0])))
    return {
        "keys": list(keys),
        "groups": len(dups),
        "excess_rows": sum(n - 1 for _, n in dups),
        "examples": [
            {**{k: json_value(v) for k, v in zip(keys, key, strict=True)}, "n": n}
            for key, n in dups[:examples]
        ],
    }


def summarize(
    table: str, info: Mapping[str, Any], run_id: str, run_ts: datetime
) -> list[CheckResult]:
    return [measure(run_id, table, check_name(table), info["groups"], run_ts)]
