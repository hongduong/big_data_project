"""Nhóm VALIDITY của DQ các bảng batch (chỉ đo): số dòng vi phạm ràng buộc giá trị.

- daily_ohlcv: OHLC null/NaN, low > min(open, close), high < max(open, close), high < low,
  giá <= 0, volume < 0 hoặc null, ngày không phải ngày giao dịch của lịch, ngày cuối tuần.
- foreign_flow: volume/giá trị âm, net_vol ≠ buy_vol − sell_vol, net_val ≠ buy_val − sell_val
  (dung sai NET_VAL_*), room_left < 0, giá trị null, ngày ngoài lịch, ngày cuối tuần.
- macro_daily: value null, không hữu hạn, <= 0 (cả 10 chuỗi đều dương), obs_date sau ngày chạy.
- company_profile: listed_date sau ngày chạy, tên công ty rỗng/null.

Cờ của daily/foreign_flow là biểu thức Spark (`daily_flags`, `flow_flags`) được đếm theo mã
trong CÙNG lượt groupBy với phần đầy đủ (`tables_completeness.symbol_day_stats`). pyspark chỉ
import trong hàm.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from stocklake.dq.checks import CheckGroup, CheckResult
from stocklake.dq.checks.tables_common import Suggested, iso, measure

if TYPE_CHECKING:
    from pyspark.sql import Column

GROUP = CheckGroup.VALIDITY

PRICE_EPS = 1e-6  # dung sai so sánh giá (đồng), như dq_flags của job clean
NET_VAL_ABS_TOL = 1.0  # đồng
NET_VAL_REL_TOL = 1e-6  # tương đối theo buy_val + sell_val
TOP_SYMBOLS = 10

DAILY_FLAGS = (
    "null_ohlc",
    "low_gt_min_open_close",
    "high_lt_max_open_close",
    "high_lt_low",
    "non_positive_price",
    "negative_volume",
    "null_volume",
)
FLOW_FLAGS = (
    "negative_volume",
    "negative_value",
    "net_vol_mismatch",
    "net_val_mismatch",
    "room_left_negative",
    "null_values",
)
CALENDAR_COUNTS = ("non_trading_day_rows", "weekend_rows")  # cột của symbol_day_stats
MACRO_NAMES = ("null_values", "non_finite_values", "non_positive_values", "future_dates")
PROFILE_LISTED_FUTURE = "company_profile_listed_date_in_future"
PROFILE_EMPTY_NAMES = "company_profile_empty_names"


def _names(table: str, flags: Sequence[str]) -> tuple[str, ...]:
    return tuple(f"{table}_{f}" for f in (*flags, *CALENDAR_COUNTS))


CHECK_NAMES: tuple[str, ...] = (
    *_names("daily_ohlcv", DAILY_FLAGS),
    *_names("foreign_flow", FLOW_FLAGS),
    *(f"macro_daily_{n}" for n in MACRO_NAMES),
    PROFILE_LISTED_FUTURE,
    PROFILE_EMPTY_NAMES,
)

# Ngưỡng ĐỀ XUẤT (chưa áp dụng): mọi ràng buộc dưới đây là bất biến của dữ liệu đúng -> = 0.
SUGGESTED_MAX_VIOLATIONS = 0
_ZERO_REASON = {
    "daily_ohlcv_low_gt_min_open_close": "bất biến của nến: low <= min(open, close)",
    "daily_ohlcv_high_lt_max_open_close": "bất biến của nến: high >= max(open, close)",
    "daily_ohlcv_high_lt_low": "bất biến của nến: high >= low",
    "daily_ohlcv_non_positive_price": "giá đã điều chỉnh luôn > 0",
    "daily_ohlcv_null_ohlc": "contract clean không cho OHLC null",
    "daily_ohlcv_non_trading_day_rows": "nến chỉ có ở ngày giao dịch (lịch suy ra từ VNINDEX)",
    "daily_ohlcv_weekend_rows": "HOSE không giao dịch cuối tuần",
    "foreign_flow_negative_volume": "khối lượng mua/bán không âm",
    "foreign_flow_net_vol_mismatch": "net_vol định nghĩa là buy_vol − sell_vol",
    "macro_daily_non_positive_values": "cả 10 chuỗi (lợi suất, giá, chỉ số, tỉ giá) đều dương",
    "macro_daily_future_dates": "không có quan sát của ngày tương lai",
    PROFILE_LISTED_FUTURE: "ngày niêm yết không ở tương lai",
}
SUGGESTED: tuple[Suggested, ...] = tuple(
    Suggested(
        name,
        next(
            t
            for t in ("daily_ohlcv", "foreign_flow", "macro_daily", "company_profile")
            if name.startswith(t)
        ),
        "==",
        SUGGESTED_MAX_VIOLATIONS,
        why,
    )
    for name, why in _ZERO_REASON.items()
)


# --------------------------------------------------------------------------- phần Spark


def daily_flags() -> dict[str, Column]:
    """Biểu thức cờ vi phạm của một dòng daily_ohlcv (tên theo DAILY_FLAGS)."""
    from pyspark.sql import functions as F

    o, h, low, c, v = (F.col(x) for x in ("open", "high", "low", "close", "volume"))
    null_ohlc = F.lit(False)
    for x in (o, h, low, c):
        null_ohlc = null_ohlc | x.isNull() | F.isnan(x)
    return {
        "null_ohlc": null_ohlc,
        "low_gt_min_open_close": low > F.least(o, c) + PRICE_EPS,
        "high_lt_max_open_close": h < F.greatest(o, c) - PRICE_EPS,
        "high_lt_low": h < low - PRICE_EPS,
        "non_positive_price": (o <= 0) | (h <= 0) | (low <= 0) | (c <= 0),
        "negative_volume": v < 0,
        "null_volume": v.isNull(),
    }


def flow_flags() -> dict[str, Column]:
    """Biểu thức cờ vi phạm của một dòng foreign_flow (tên theo FLOW_FLAGS)."""
    from pyspark.sql import functions as F

    bv, sv, nv = F.col("buy_vol"), F.col("sell_vol"), F.col("net_vol")
    bval, sval, nval = F.col("buy_val"), F.col("sell_val"), F.col("net_val")
    tol = F.greatest(F.lit(NET_VAL_ABS_TOL), (F.abs(bval) + F.abs(sval)) * NET_VAL_REL_TOL)
    nulls = F.lit(False)
    for x in (bv, sv, nv, bval, sval, nval):
        nulls = nulls | x.isNull()
    return {
        "negative_volume": (bv < 0) | (sv < 0),
        "negative_value": (bval < 0) | (sval < 0),
        "net_vol_mismatch": nv != bv - sv,
        "net_val_mismatch": F.abs(nval - (bval - sval)) > tol,
        "room_left_negative": F.col("room_left") < 0,
        "null_values": nulls,
    }


# --------------------------------------------------------------------- phần Python thuần


def summarize_flags(
    table: str,
    stats: Sequence[Mapping[str, Any]],
    flags: Sequence[str],
    run_id: str,
    run_ts: datetime,
    top_n: int = TOP_SYMBOLS,
) -> tuple[list[CheckResult], dict[str, Any]]:
    """Cộng số dòng vi phạm theo mã (`symbol_day_stats` với `flags`) thành metric của bảng.

    JSON: {<tên>: {rows, top_symbols: [{symbol, rows}]}} cho mỗi vi phạm có ít nhất một dòng.
    """
    cols = [(f, f"flag_{f}") for f in flags] + [(c, c) for c in CALENDAR_COUNTS]
    out, js = [], {}
    for name, col in cols:
        per = [(s["symbol"], int(s.get(col) or 0)) for s in stats]
        total = sum(n for _, n in per)
        out.append(measure(run_id, table, f"{table}_{name}", total, run_ts))
        if total:
            top = sorted((p for p in per if p[1]), key=lambda p: (-p[1], p[0]))[:top_n]
            js[name] = {"rows": total, "top_symbols": [{"symbol": s, "rows": n} for s, n in top]}
    return out, js


def summarize_macro_validity(
    rows: Iterable[tuple[str, date, float | None]], run_date: date, run_id: str, run_ts: datetime
) -> tuple[list[CheckResult], dict[str, Any]]:
    """value null / không hữu hạn / <= 0, obs_date > run_date; JSON đếm theo chuỗi."""
    per: dict[str, dict[str, int]] = {}
    for sid, d, v in rows:
        c = per.setdefault(sid, dict.fromkeys(MACRO_NAMES, 0))
        if v is None:
            c["null_values"] += 1
        elif math.isnan(v) or math.isinf(v):
            c["non_finite_values"] += 1
        elif v <= 0:
            c["non_positive_values"] += 1
        if d is not None and d > run_date:
            c["future_dates"] += 1
    out = [
        measure(run_id, "macro_daily", f"macro_daily_{n}", sum(c[n] for c in per.values()), run_ts)
        for n in MACRO_NAMES
    ]
    js = {
        "run_date": iso(run_date),
        "by_series": {s: c for s, c in sorted(per.items()) if any(c.values())},
    }
    return out, js


def summarize_profile_validity(
    rows: Sequence[Mapping[str, Any]], run_date: date, run_id: str, run_ts: datetime
) -> tuple[list[CheckResult], dict[str, Any]]:
    """listed_date > run_date; company_name null hoặc chỉ khoảng trắng."""
    future = sorted(
        r["symbol"] for r in rows if r.get("listed_date") and r["listed_date"] > run_date
    )
    empty = sorted(
        str(r.get("symbol"))
        for r in rows
        if not isinstance(r.get("company_name"), str) or not r["company_name"].strip()
    )
    out = [
        measure(run_id, "company_profile", PROFILE_LISTED_FUTURE, len(future), run_ts),
        measure(run_id, "company_profile", PROFILE_EMPTY_NAMES, len(empty), run_ts),
    ]
    return out, {"listed_date_in_future": future, "empty_names": empty}
