"""Nhóm COMPLETENESS của DQ các bảng batch (chỉ đo).

- daily_ohlcv / foreign_flow: mỗi mã kỳ vọng có mặt ở MỌI ngày giao dịch của lịch nằm trong
  [phiên đầu, phiên cuối] của chính mã đó (foreign_flow: từ max(FLOW_START, phiên đầu)). Tỉ lệ
  phủ = số (mã, ngày giao dịch) có dòng / số kỳ vọng. Lịch = clean.trading_calendar
  (is_trading_day) hoặc, nếu bảng đó chưa có, các ngày có dòng VNINDEX trong clean daily.
- foreign_flow còn đối chiếu khoá (mã, ngày) với daily_ohlcv trong cửa sổ chung.
- macro_daily: theo chuỗi (số dòng, ngày đầu/cuối, khoảng trống lớn nhất, số ngày thường thiếu,
  độ trễ của quan sát cuối so với ngày mới nhất của mọi chuỗi).
- company_profile: tỉ lệ null từng cột; mã có ở daily mà không có hồ sơ và ngược lại.
- trading_calendar: số ngày, số ngày giao dịch, ngày giao dịch cuối so với ngày VNINDEX cuối.

Phần Spark (`symbol_day_stats`, `key_diff_by_symbol`) chỉ trả vài trăm dòng (một dòng mỗi mã);
mọi phép tính còn lại là Python thuần trên dữ liệu đã thu về. pyspark chỉ import trong hàm.
"""

from __future__ import annotations

import bisect
import math
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from stocklake.dq.checks import CheckGroup, CheckResult
from stocklake.dq.checks.tables_common import INDEX_SYMBOL, Suggested, iso, measure, share

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

GROUP = CheckGroup.COMPLETENESS

FLOW_START = date(2018, 8, 30)  # nguồn khối ngoại bắt đầu từ ngày này
FROM_2015_CUTOFF = date(2015, 1, 31)  # mã "có từ 2015": phiên đầu <= ngày này
LISTED_MIN = date(2015, 1, 1)  # chỉ so ngày niêm yết từ mốc này (dữ liệu bắt đầu 2015)
LISTED_LAG_DAYS = 10  # phiên đầu muộn hơn listed_date quá số ngày lịch này thì đếm
COVERAGE_LEVELS = (0.99, 0.95)  # đếm số mã có tỉ lệ phủ < mỗi mức
WORST_SYMBOLS = 20  # số mã tệ nhất trong JSON
PROFILE_NULLABLE = ("exchange", "company_name", "icb_code", "listed_date")
EXPECTED_MACRO_SERIES = (
    "^TNX",
    "DX-Y.NYB",
    "BZ=F",
    "^GSPC",
    "^VIX",
    "VND=X",
    "DGS10",
    "DCOILBRENTEU",
    "SP500",
    "VIXCLS",
)

# Ngưỡng ĐỀ XUẤT (chưa áp dụng; JSON `suggested_thresholds`).
# Mã ngừng giao dịch vẫn có dòng ở VCI phần lớn thời gian; còn hụt > 1% là đáng xem.
SUGGESTED_DAILY_COVERAGE = 0.99
# Một vài mã bị đình chỉ dài có thể < 95% thật; quá 5 mã thì nghi nguồn thiếu.
SUGGESTED_DAILY_SYMBOLS_LT_95 = 5
SUGGESTED_FLOW_COVERAGE = 0.99
# Lễ dài của Mỹ + cuối tuần tối đa 4 ngày lịch giữa hai quan sát; 5 cho dư một ngày.
SUGGESTED_MACRO_MAX_GAP_DAYS = 5
# FRED (DCOILBRENTEU) trễ khoảng một tuần; quá 10 ngày lịch là chuỗi ngừng cập nhật.
SUGGESTED_MACRO_STALENESS_DAYS = 10
# Hồ sơ: listed_date có cho mọi mã (đã đo), icb_code null 2/412 ≈ 0,5%.
SUGGESTED_PROFILE_NULL_LISTED = 0.0
SUGGESTED_PROFILE_NULL_ICB = 0.01
SUGGESTED_PROFILE_MISSING = 0  # mã có giá mà không có hồ sơ
# Lịch giao dịch phải tới đúng ngày VNINDEX cuối (cùng job clean sinh ra).
SUGGESTED_CALENDAR_LAG_DAYS = 0


def _n(table: str, suffix: str) -> str:
    return f"{table}_{suffix}"


def coverage_check_names(table: str) -> tuple[str, ...]:
    levels = tuple(_n(table, f"symbols_coverage_lt_{round(lv * 100)}pct") for lv in COVERAGE_LEVELS)
    return (
        _n(table, "session_coverage_ratio"),
        _n(table, "sessions_expected"),
        _n(table, "sessions_missing"),
        _n(table, "symbol_coverage_ratio_min"),
        *levels,
        _n(table, "symbols_total"),
    )


DAILY_SYMBOLS_FROM_2015 = "daily_ohlcv_symbols_from_2015"
DAILY_FIRST_AFTER_LISTED = "daily_ohlcv_symbols_first_bar_after_listed_gt_10d"
FLOW_ONLY_DAILY = "foreign_flow_days_in_daily_not_in_flow"
FLOW_ONLY_FLOW = "foreign_flow_days_in_flow_not_in_daily"
MACRO_SERIES = "macro_daily_series_total"
MACRO_SERIES_MISSING = "macro_daily_series_missing_expected"
MACRO_MAX_GAP = "macro_daily_max_gap_days_max"
MACRO_WEEKDAYS_MISSING = "macro_daily_weekdays_missing_total"
MACRO_STALENESS = "macro_daily_staleness_days_max"
PROFILE_ROWS = "company_profile_rows"
PROFILE_IN_DAILY_ONLY = "company_profile_symbols_in_daily_not_in_profile"
PROFILE_IN_PROFILE_ONLY = "company_profile_symbols_in_profile_not_in_daily"
CAL_DAYS = "trading_calendar_days"
CAL_TRADING_DAYS = "trading_calendar_trading_days"
CAL_LAG = "trading_calendar_last_trading_day_lag_days"
CAL_VNINDEX_NOT_TRADING = "trading_calendar_vnindex_days_not_trading"
CAL_TRADING_NO_VNINDEX = "trading_calendar_trading_days_without_vnindex"


def profile_null_name(col: str) -> str:
    return f"company_profile_null_rate_{col}"


CHECK_NAMES: tuple[str, ...] = (
    *coverage_check_names("daily_ohlcv"),
    DAILY_SYMBOLS_FROM_2015,
    DAILY_FIRST_AFTER_LISTED,
    *coverage_check_names("foreign_flow"),
    FLOW_ONLY_DAILY,
    FLOW_ONLY_FLOW,
    MACRO_SERIES,
    MACRO_SERIES_MISSING,
    MACRO_MAX_GAP,
    MACRO_WEEKDAYS_MISSING,
    MACRO_STALENESS,
    PROFILE_ROWS,
    *(profile_null_name(c) for c in PROFILE_NULLABLE),
    PROFILE_IN_DAILY_ONLY,
    PROFILE_IN_PROFILE_ONLY,
    CAL_DAYS,
    CAL_TRADING_DAYS,
    CAL_LAG,
    CAL_VNINDEX_NOT_TRADING,
    CAL_TRADING_NO_VNINDEX,
)

SUGGESTED: tuple[Suggested, ...] = (
    Suggested(
        "daily_ohlcv_session_coverage_ratio",
        "daily_ohlcv",
        ">=",
        SUGGESTED_DAILY_COVERAGE,
        "VCI vẫn trả dòng cho phần lớn phiên ngừng giao dịch; hụt > 1% số (mã, phiên) là nghi "
        "thiếu dữ liệu nguồn",
    ),
    Suggested(
        "daily_ohlcv_symbols_coverage_lt_95pct",
        "daily_ohlcv",
        "<=",
        SUGGESTED_DAILY_SYMBOLS_LT_95,
        "vài mã đình chỉ dài có thể < 95% thật; nhiều hơn 5 mã thì nghi tải thiếu",
    ),
    Suggested(
        "foreign_flow_session_coverage_ratio",
        "foreign_flow",
        ">=",
        SUGGESTED_FLOW_COVERAGE,
        "khối ngoại có dòng cho mọi phiên của mã (kể cả 0); như nến ngày",
    ),
    Suggested(
        MACRO_MAX_GAP,
        "macro_daily",
        "<=",
        SUGGESTED_MACRO_MAX_GAP_DAYS,
        "lễ Mỹ dài nhất + cuối tuần = 4 ngày lịch giữa hai quan sát; thêm 1 ngày dư",
    ),
    Suggested(
        MACRO_STALENESS,
        "macro_daily",
        "<=",
        SUGGESTED_MACRO_STALENESS_DAYS,
        "FRED trễ khoảng 1 tuần; quá 10 ngày lịch là chuỗi ngừng cập nhật",
    ),
    Suggested(
        profile_null_name("listed_date"),
        "company_profile",
        "<=",
        SUGGESTED_PROFILE_NULL_LISTED,
        "đã đo: mọi mã có listed_date",
    ),
    Suggested(
        profile_null_name("icb_code"),
        "company_profile",
        "<=",
        SUGGESTED_PROFILE_NULL_ICB,
        "đã đo 2/412 ≈ 0,5% null; 1% chừa chỗ cho mã mới niêm yết",
    ),
    Suggested(
        PROFILE_IN_DAILY_ONLY,
        "company_profile",
        "<=",
        SUGGESTED_PROFILE_MISSING,
        "mọi mã có giá phải có hồ sơ (VNINDEX không tính)",
    ),
    Suggested(
        CAL_LAG,
        "trading_calendar",
        "==",
        SUGGESTED_CALENDAR_LAG_DAYS,
        "lịch suy ra từ VNINDEX trong cùng lượt clean nên phải tới đúng ngày VNINDEX cuối",
    ),
)


# --------------------------------------------------------------------------- phần Spark


def symbol_day_stats(
    df: DataFrame,
    calendar_df: DataFrame,
    flags: Mapping[str, Column] | None = None,
    start: date | None = None,
) -> list[dict[str, Any]]:
    """Một dòng mỗi mã (thu về driver): symbol, first, last, rows, sessions, first_in_window,
    non_trading_rows, weekend_rows và `flag_<tên>` = số dòng có cờ đó đúng.

    `df` cần symbol, trade_date (+ các cột mà `flags` dùng); `calendar_df` cần trade_date (chỉ
    ngày giao dịch, mỗi ngày một dòng). `sessions` = số ngày giao dịch PHÂN BIỆT có dòng (từ
    `start` nếu có); `first_in_window` = ngày nhỏ nhất >= `start` (bằng `first` khi không có
    `start`). Một lượt groupBy trên `df` (lịch nhỏ được broadcast).
    """
    from pyspark.sql import functions as F

    cal = F.broadcast(calendar_df.select("trade_date").distinct().withColumn("_td", F.lit(True)))
    d = df.withColumn("trade_date", F.col("trade_date").cast("date")).join(
        cal, "trade_date", "left"
    )
    in_win = F.lit(True) if start is None else F.col("trade_date") >= F.lit(start)
    is_td = F.col("_td").isNotNull()
    aggs = [
        F.min("trade_date").alias("first"),
        F.max("trade_date").alias("last"),
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct(F.when(is_td & in_win, F.col("trade_date"))).alias("sessions"),
        F.min(F.when(in_win, F.col("trade_date"))).alias("first_in_window"),
        F.sum(F.when(~is_td, 1).otherwise(0)).alias("non_trading_rows"),
        F.sum(F.when(F.dayofweek("trade_date").isin(1, 7), 1).otherwise(0)).alias("weekend_rows"),
    ]
    for name, cond in (flags or {}).items():
        aggs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(f"flag_{name}"))
    rows = d.groupBy("symbol").agg(*aggs).collect()
    return [r.asDict() for r in rows]


def key_diff_by_symbol(
    a_df: DataFrame,
    b_df: DataFrame,
    start: date,
    end: date,
    exclude_symbols: Sequence[str] = (INDEX_SYMBOL,),
) -> list[dict[str, Any]]:
    """Đối chiếu khoá (symbol, trade_date) của hai bảng trong [start, end]: mỗi mã một dòng
    symbol, only_a, only_b (số ngày chỉ có ở a / chỉ có ở b). Bỏ `exclude_symbols`."""
    from pyspark.sql import functions as F

    def keys(df: DataFrame, flag: str) -> DataFrame:
        k = df.select("symbol", F.col("trade_date").cast("date").alias("trade_date"))
        k = k.filter((F.col("trade_date") >= F.lit(start)) & (F.col("trade_date") <= F.lit(end)))
        if exclude_symbols:
            k = k.filter(~F.col("symbol").isin(list(exclude_symbols)))
        return k.distinct().withColumn(flag, F.lit(1))

    j = keys(a_df, "_a").join(keys(b_df, "_b"), ["symbol", "trade_date"], "full_outer")
    out = j.groupBy("symbol").agg(
        F.sum(F.when(F.col("_b").isNull(), 1).otherwise(0)).alias("only_a"),
        F.sum(F.when(F.col("_a").isNull(), 1).otherwise(0)).alias("only_b"),
    )
    return [r.asDict() for r in out.collect()]


# --------------------------------------------------------------------- phần Python thuần


def expected_sessions(calendar: Sequence[date], first: date, last: date) -> int:
    """Số ngày giao dịch của `calendar` (đã sắp tăng dần) nằm trong [first, last]."""
    if first is None or last is None or last < first:
        return 0
    return bisect.bisect_right(calendar, last) - bisect.bisect_left(calendar, first)


def coverage_by_symbol(
    stats: Iterable[Mapping[str, Any]], calendar: Sequence[date], start: date | None = None
) -> list[dict[str, Any]]:
    """Tỉ lệ phủ từng mã từ `symbol_day_stats`: symbol, first, last, expected, present,
    missing, ratio. Kỳ vọng tính từ max(start, phiên đầu) (`first_in_window`) tới phiên cuối;
    mã không có dòng nào trong cửa sổ (hoặc kỳ vọng 0) bị bỏ. Sắp theo ratio tăng dần, rồi mã."""
    out = []
    for s in stats:
        first = s.get("first_in_window") or (s["first"] if start is None else None)
        if first is None:
            continue
        if start is not None and first < start:
            first = start
        exp = expected_sessions(calendar, first, s["last"])
        if exp <= 0:
            continue
        present = min(int(s["sessions"] or 0), exp)
        out.append(
            {
                "symbol": s["symbol"],
                "first": first,
                "last": s["last"],
                "expected": exp,
                "present": present,
                "missing": exp - present,
                "ratio": present / exp,
            }
        )
    out.sort(key=lambda r: (r["ratio"], r["symbol"]))
    return out


def summarize_coverage(
    table: str,
    stats: Sequence[Mapping[str, Any]],
    calendar: Sequence[date],
    run_id: str,
    run_ts: datetime,
    start: date | None = None,
    worst_n: int = WORST_SYMBOLS,
) -> tuple[list[CheckResult], dict[str, Any]]:
    """Metric phủ phiên của một bảng theo (mã, ngày) và khối JSON (mã tệ nhất...)."""
    cov = coverage_by_symbol(stats, calendar, start)
    expected = sum(r["expected"] for r in cov)
    present = sum(r["present"] for r in cov)
    worst = cov[0] if cov else None

    def res(suffix: str, value: float | int | None) -> CheckResult:
        return measure(run_id, table, _n(table, suffix), value, run_ts)

    out = [
        res("session_coverage_ratio", share(present, expected)),
        res("sessions_expected", expected),
        res("sessions_missing", expected - present),
        res("symbol_coverage_ratio_min", worst["ratio"] if worst else None),
    ]
    below = {}
    for lv in COVERAGE_LEVELS:
        key = f"symbols_coverage_lt_{round(lv * 100)}pct"
        below[key] = sum(1 for r in cov if r["ratio"] < lv)
        out.append(res(key, below[key]))
    out.append(res("symbols_total", len(stats)))
    js = {
        "symbols_total": len(stats),
        "symbols_with_expected_sessions": len(cov),
        "sessions_expected": expected,
        "sessions_present": present,
        "coverage_ratio": share(present, expected),
        "min_symbol": worst["symbol"] if worst else None,
        "min_symbol_ratio": worst["ratio"] if worst else None,
        **below,
        "window_start": iso(start),
        "worst_symbols": [
            {**r, "first": iso(r["first"]), "last": iso(r["last"]), "ratio": round(r["ratio"], 6)}
            for r in cov[:worst_n]
        ],
    }
    return out, js


def listed_date_lags(
    first_by_symbol: Mapping[str, date],
    listed: Mapping[str, date | None],
    listed_min: date = LISTED_MIN,
    lag_days: int = LISTED_LAG_DAYS,
) -> list[dict[str, Any]]:
    """Mã có listed_date >= `listed_min` mà phiên đầu muộn hơn listed_date quá `lag_days` ngày
    lịch: symbol, listed_date, first_bar, lag_days; sắp theo độ trễ giảm dần."""
    out = []
    for sym, first in first_by_symbol.items():
        ld = listed.get(sym)
        if ld is None or first is None or ld < listed_min:
            continue
        lag = (first - ld).days
        if lag > lag_days:
            out.append(
                {"symbol": sym, "listed_date": iso(ld), "first_bar": iso(first), "lag_days": lag}
            )
    out.sort(key=lambda r: (-r["lag_days"], r["symbol"]))
    return out


def summarize_daily_extra(
    stats: Sequence[Mapping[str, Any]],
    listed: Mapping[str, date | None] | None,
    run_id: str,
    run_ts: datetime,
) -> tuple[list[CheckResult], dict[str, Any]]:
    """`daily_ohlcv_symbols_from_2015` và số mã có phiên đầu muộn hơn listed_date > 10 ngày
    (None khi không đọc được company_profile)."""
    first = {s["symbol"]: s["first"] for s in stats}
    from_2015 = sum(1 for d in first.values() if d is not None and d <= FROM_2015_CUTOFF)
    lags = None if listed is None else listed_date_lags(first, listed)
    out = [
        measure(run_id, "daily_ohlcv", DAILY_SYMBOLS_FROM_2015, from_2015, run_ts),
        measure(
            run_id,
            "daily_ohlcv",
            DAILY_FIRST_AFTER_LISTED,
            None if lags is None else len(lags),
            run_ts,
        ),
    ]
    js = {
        "symbols_from_2015": from_2015,
        "from_2015_cutoff": iso(FROM_2015_CUTOFF),
        "first_bar_after_listed": {
            "listed_min": iso(LISTED_MIN),
            "lag_days_gt": LISTED_LAG_DAYS,
            "count": None if lags is None else len(lags),
            "symbols": lags,
        },
    }
    return out, js


def summarize_key_diff(
    rows: Sequence[Mapping[str, Any]],
    start: date,
    end: date,
    run_id: str,
    run_ts: datetime,
    top_n: int = WORST_SYMBOLS,
) -> tuple[list[CheckResult], dict[str, Any]]:
    """(mã, ngày) có ở daily mà không có ở foreign_flow và ngược lại (a = daily, b = flow)."""
    only_daily = sum(int(r["only_a"] or 0) for r in rows)
    only_flow = sum(int(r["only_b"] or 0) for r in rows)

    def top(key: str) -> list[dict[str, Any]]:
        items = sorted((r for r in rows if r[key]), key=lambda r: (-r[key], r["symbol"]))
        return [{"symbol": r["symbol"], "days": int(r[key])} for r in items[:top_n]]

    out = [
        measure(run_id, "foreign_flow", FLOW_ONLY_DAILY, only_daily, run_ts),
        measure(run_id, "foreign_flow", FLOW_ONLY_FLOW, only_flow, run_ts),
    ]
    js = {
        "window": [iso(start), iso(end)],
        "excluded_symbols": [INDEX_SYMBOL],
        "days_in_daily_not_in_flow": only_daily,
        "days_in_flow_not_in_daily": only_flow,
        "top_symbols_in_daily_not_in_flow": top("only_a"),
        "top_symbols_in_flow_not_in_daily": top("only_b"),
    }
    return out, js


def _weekdays_between(first: date, last: date) -> int:
    """Số ngày T2–T6 trong [first, last]."""
    if last < first:
        return 0
    days = (last - first).days + 1
    weeks, rest = divmod(days, 7)
    n = weeks * 5
    wd = first.weekday()
    for i in range(rest):
        if (wd + i) % 7 < 5:
            n += 1
    return n


def macro_series_stats(
    rows: Iterable[tuple[str, date, float | None]],
) -> list[dict[str, Any]]:
    """Mỗi chuỗi: series_id, rows, first, last, max_gap_days (ngày lịch lớn nhất giữa hai quan
    sát liên tiếp), weekdays_missing (ngày T2–T6 trong [first, last] không có quan sát),
    staleness_days (ngày mới nhất của MỌI chuỗi − ngày cuối của chuỗi). Ngày trùng tính một lần."""
    by: dict[str, set[date]] = {}
    counts: dict[str, int] = {}
    for sid, d, _ in rows:
        if d is None:
            continue
        by.setdefault(sid, set()).add(d)
        counts[sid] = counts.get(sid, 0) + 1
    latest = max((max(ds) for ds in by.values()), default=None)
    out = []
    for sid in sorted(by):
        ds = sorted(by[sid])
        gaps = [(b - a).days for a, b in zip(ds, ds[1:], strict=False)]
        weekday_obs = sum(1 for d in ds if d.weekday() < 5)
        out.append(
            {
                "series_id": sid,
                "rows": counts[sid],
                "first": iso(ds[0]),
                "last": iso(ds[-1]),
                "max_gap_days": max(gaps, default=0),
                "weekdays_missing": _weekdays_between(ds[0], ds[-1]) - weekday_obs,
                "staleness_days": (latest - ds[-1]).days,
            }
        )
    return out


def summarize_macro(
    rows: Sequence[tuple[str, date, float | None]],
    run_id: str,
    run_ts: datetime,
    expected_series: Sequence[str] = EXPECTED_MACRO_SERIES,
) -> tuple[list[CheckResult], dict[str, Any]]:
    stats = macro_series_stats(rows)
    present = {s["series_id"] for s in stats}
    missing = [s for s in expected_series if s not in present]

    def res(name: str, value: float | int | None) -> CheckResult:
        return measure(run_id, "macro_daily", name, value, run_ts)

    out = [
        res(MACRO_SERIES, len(stats)),
        res(MACRO_SERIES_MISSING, len(missing)),
        res(MACRO_MAX_GAP, max((s["max_gap_days"] for s in stats), default=None)),
        res(MACRO_WEEKDAYS_MISSING, sum(s["weekdays_missing"] for s in stats)),
        res(MACRO_STALENESS, max((s["staleness_days"] for s in stats), default=None)),
    ]
    js = {
        "series": stats,
        "expected_series": list(expected_series),
        "expected_series_missing": missing,
        "unexpected_series": sorted(present - set(expected_series)),
    }
    return out, js


def _is_null(v: Any) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def summarize_profile(
    rows: Sequence[Mapping[str, Any]],
    daily_symbols: Iterable[str] | None,
    run_id: str,
    run_ts: datetime,
    exclude_symbols: Sequence[str] = (INDEX_SYMBOL,),
) -> tuple[list[CheckResult], dict[str, Any]]:
    """Tỉ lệ null từng cột (JSON: mọi cột; check: các cột nullable) và chênh lệch tập mã với
    daily (None khi không đọc được daily). `exclude_symbols` không tính là thiếu hồ sơ."""
    n = len(rows)
    cols = list(rows[0].keys()) if rows else list(PROFILE_NULLABLE)
    null_rates = {c: share(sum(1 for r in rows if _is_null(r.get(c))), n) for c in cols}
    prof = {r["symbol"] for r in rows if r.get("symbol")}
    in_daily_only = in_prof_only = None
    if daily_symbols is not None:
        ds = set(daily_symbols) - set(exclude_symbols)
        in_daily_only = sorted(ds - prof)
        in_prof_only = sorted(prof - ds)

    def res(name: str, value: float | int | None) -> CheckResult:
        return measure(run_id, "company_profile", name, value, run_ts)

    out = [res(PROFILE_ROWS, n)]
    out += [res(profile_null_name(c), null_rates.get(c)) for c in PROFILE_NULLABLE]
    out += [
        res(PROFILE_IN_DAILY_ONLY, None if in_daily_only is None else len(in_daily_only)),
        res(PROFILE_IN_PROFILE_ONLY, None if in_prof_only is None else len(in_prof_only)),
    ]
    js = {
        "rows": n,
        "null_rates": null_rates,
        "symbols_in_daily_not_in_profile": in_daily_only,
        "symbols_in_profile_not_in_daily": in_prof_only,
    }
    return out, js


def summarize_calendar(
    cal_rows: Sequence[tuple[date, bool]] | None,
    vnindex_days: Sequence[date],
    run_id: str,
    run_ts: datetime,
) -> tuple[list[CheckResult], dict[str, Any]]:
    """Bảng trading_calendar so với các ngày có VNINDEX trong clean daily. `cal_rows` None (bảng
    chưa có): mọi metric None."""

    def res(name: str, value: float | int | None) -> CheckResult:
        return measure(run_id, "trading_calendar", name, value, run_ts)

    vn = set(vnindex_days)
    last_vn = max(vn, default=None)
    if cal_rows is None:
        names = (CAL_DAYS, CAL_TRADING_DAYS, CAL_LAG, CAL_VNINDEX_NOT_TRADING)
        out = [res(n, None) for n in (*names, CAL_TRADING_NO_VNINDEX)]
        return out, {"present": False, "last_vnindex_date": iso(last_vn)}
    days = {d for d, _ in cal_rows if d is not None}
    trading = {d for d, t in cal_rows if d is not None and t}
    last_td = max(trading, default=None)
    lag = (last_vn - last_td).days if last_vn and last_td else None
    first_td = min(trading, default=None)
    # chỉ so trong khoảng chung của hai bên
    lo = max(filter(None, (first_td, min(vn, default=None))), default=None)
    hi = min(filter(None, (last_td, last_vn)), default=None)

    def inside(d: date) -> bool:
        return lo is not None and hi is not None and lo <= d <= hi

    vn_not_trading = sorted(d for d in vn if inside(d) and d not in trading)
    trading_no_vn = sorted(d for d in trading if inside(d) and d not in vn)
    out = [
        res(CAL_DAYS, len(days)),
        res(CAL_TRADING_DAYS, len(trading)),
        res(CAL_LAG, lag),
        res(CAL_VNINDEX_NOT_TRADING, len(vn_not_trading)),
        res(CAL_TRADING_NO_VNINDEX, len(trading_no_vn)),
    ]
    js = {
        "present": True,
        "days": len(days),
        "trading_days": len(trading),
        "first_date": iso(min(days, default=None)),
        "last_date": iso(max(days, default=None)),
        "last_trading_day": iso(last_td),
        "last_vnindex_date": iso(last_vn),
        "last_trading_day_lag_days": lag,
        "vnindex_days_not_trading": [iso(d) for d in vn_not_trading[:50]],
        "trading_days_without_vnindex": [iso(d) for d in trading_no_vn[:50]],
    }
    return out, js


def window_end(*lasts: date | None) -> date | None:
    """Ngày nhỏ nhất trong các ngày cuối khác None (cửa sổ chung)."""
    vals = [d for d in lasts if d is not None]
    return min(vals) if vals else None
