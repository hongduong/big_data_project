"""DQ các bảng batch: 5 nhóm check trên clean daily_ohlcv, foreign_flow, macro_daily,
company_profile, trading_calendar và raw daily_ohlcv (đối chiếu VCI ↔ VNDirect).

10 check có ngưỡng ÁP DỤNG từ 29/11/2026 (`tables_common.APPLIED_THRESHOLDS`, tính vào `passed`
tổng); mọi check còn lại CHỈ ĐO (threshold None, passed True) và ngưỡng đề xuất nằm ở JSON
`suggested_thresholds`, chưa áp dụng. Kết quả nối vào curated/dq_report (trừ khi
`write=False`), cùng cách đặt tên/basis như DQ nến phút (`basis` = all_data).

Khoá: đọc clean dưới khoá đọc `clean.<bảng>` của mọi bảng clean cần đọc, xin theo thứ tự cố định
LOCK_ORDER (daily_ohlcv trước; khớp thứ tự intraday_1m -> daily_ohlcv của DQ nến phút và
daily_ohlcv -> trading_calendar của job lịch). Raw không có khoá. Ghi dq_report nằm ngoài khoá.

Số lượt quét: mỗi bảng đọc từ HDFS MỘT lần. daily_ohlcv, foreign_flow, raw daily_ohlcv được
cache rồi tính nhiều phép gộp trên bản cache; macro_daily, company_profile, trading_calendar
nhỏ nên thu về driver một lần và tính bằng Python.

Lịch giao dịch: clean.trading_calendar (is_trading_day); nếu bảng chưa có hoặc không có ngày
giao dịch nào thì dùng các ngày có dòng VNINDEX trong clean daily (JSON `calendar.source`).
"""

from __future__ import annotations

import math
import uuid
from collections.abc import Callable, Iterable, Sequence
from contextlib import ExitStack
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any, TypeVar

from stocklake.common.logging import get_logger
from stocklake.contracts import table_path
from stocklake.dq.checks import CheckGroup, CheckResult
from stocklake.dq.checks import cross_source as xs
from stocklake.dq.checks import price_jump as pj
from stocklake.dq.checks import tables_completeness as comp
from stocklake.dq.checks import tables_uniqueness as uniq
from stocklake.dq.checks import tables_validity as val
from stocklake.dq.checks._util import json_value
from stocklake.dq.checks.tables_common import (
    APPLIED_THRESHOLDS,
    INDEX_SYMBOL,
    applied_json,
    apply_thresholds,
    iso,
    measure,
    suggested_json,
)
from stocklake.dq.intraday import wait_for_executors
from stocklake.dq.notes import DqNotes, load_dq_notes
from stocklake.dq.verdict import build_verdict

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

T = TypeVar("T")

log = get_logger(__name__)

RAW_DAILY = "raw_daily_ohlcv"  # tên dùng cho --tables (raw/daily_ohlcv)
TABLES = (
    "daily_ohlcv",
    "foreign_flow",
    "macro_daily",
    "company_profile",
    "trading_calendar",
    RAW_DAILY,
)
LOCK_ORDER = ("daily_ohlcv", "company_profile", "foreign_flow", "macro_daily", "trading_calendar")
LOCK_PREFIX = "clean."
# Bảng clean cần đọc khi chọn một bảng (gồm phụ thuộc: lịch, daily cho đối chiếu, hồ sơ cho
# listed_date).
NEEDS: dict[str, tuple[str, ...]] = {
    "daily_ohlcv": ("daily_ohlcv", "trading_calendar", "company_profile"),
    "foreign_flow": ("foreign_flow", "daily_ohlcv", "trading_calendar"),
    "macro_daily": ("macro_daily",),
    "company_profile": ("company_profile", "daily_ohlcv"),
    "trading_calendar": ("trading_calendar", "daily_ohlcv"),
    RAW_DAILY: (),
}
COLS: dict[str, tuple[str, ...]] = {
    "daily_ohlcv": ("symbol", "trade_date", "open", "high", "low", "close", "volume"),
    "foreign_flow": (
        "symbol",
        "trade_date",
        "buy_vol",
        "sell_vol",
        "net_vol",
        "buy_val",
        "sell_val",
        "net_val",
        "room_left",
    ),
    "macro_daily": ("series_id", "obs_date", "value"),
    "company_profile": (
        "symbol",
        "snapshot_date",
        "exchange",
        "company_name",
        "icb_code",
        "listed_date",
        "source",
        "ingest_ts",
        "available_at",
    ),
    "trading_calendar": ("trade_date", "is_trading_day"),
}
RAW_COLS = ("symbol", "trade_date", "source", "close", "volume", "price_unit", "ingest_ts")
CALENDAR_FROM_TABLE = "clean.trading_calendar"
CALENDAR_FROM_VNINDEX = "clean.daily_ohlcv (ngày có VNINDEX)"
VERDICT_RULE = (
    "DQ các bảng batch (basis=all_data): 10 check có ngưỡng áp dụng từ 29/11/2026 (khoá trùng = 0 "
    "ở 6 bảng, daily_ohlcv_non_positive_price = 0, phủ phiên daily/foreign_flow >= 0.99, "
    "cross_source_return_diff_share_le_0_1pp >= 0.99; xem thresholds); metric null của check có "
    "ngưỡng = không đạt. passed tổng = mọi check có ngưỡng đều đạt. Check còn lại chỉ đo "
    "(threshold null, passed true); ngưỡng đề xuất ở suggested_thresholds, chưa áp dụng."
)
ALL_CHECK_NAMES: tuple[str, ...] = (
    *comp.CHECK_NAMES,
    *uniq.CHECK_NAMES,
    *val.CHECK_NAMES,
    *pj.CHECK_NAMES,
    *xs.CHECK_NAMES,
)


def _all_suggested() -> list[Any]:
    return [*comp.SUGGESTED, *uniq.SUGGESTED, *val.SUGGESTED, *pj.SUGGESTED, *xs.SUGGESTED]


def suggested_thresholds() -> dict[str, dict[str, object]]:
    """Ngưỡng ĐỀ XUẤT còn CHƯA áp dụng: {check_name: {table_name, op, value, reason,
    applied=False}} (10 check đã áp dụng nằm ở `applied_thresholds`)."""
    return suggested_json(_all_suggested())


def applied_thresholds() -> dict[str, dict[str, object]]:
    """Ngưỡng ĐÃ áp dụng (APPLIED_THRESHOLDS): {check_name: {table_name, op, value, reason,
    applied=True}}; JSON `thresholds`."""
    return applied_json(_all_suggested())


def parse_tables(arg: str | Sequence[str] | None) -> tuple[str, ...]:
    """'a,b' hoặc danh sách -> tuple theo thứ tự TABLES; None/rỗng = tất cả; tên lạ:
    ValueError."""
    if arg is None:
        return TABLES
    items = arg.split(",") if isinstance(arg, str) else [x for a in arg for x in a.split(",")]
    names = {x.strip() for x in items if x.strip()}
    if not names:
        return TABLES
    bad = sorted(names - set(TABLES))
    if bad:
        raise ValueError(f"Bảng không hỗ trợ: {bad} (chọn trong {list(TABLES)})")
    return tuple(t for t in TABLES if t in names)


def needed_clean_tables(selected: Iterable[str]) -> tuple[str, ...]:
    """Các bảng clean phải đọc (và khoá) cho `selected`, theo LOCK_ORDER."""
    need = {t for s in selected for t in NEEDS[s]}
    return tuple(t for t in LOCK_ORDER if t in need)


def _read_clean(spark: SparkSession, table: str, cols: Sequence[str]) -> DataFrame:
    root = table_path("clean", table)
    try:
        return spark.read.option("basePath", root).parquet(root).select(*cols)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"Không đọc được bảng clean {table} ở {root}: {exc}") from exc


def _read_raw_daily(spark: SparkSession) -> DataFrame:
    """raw/daily_ohlcv/source=<s>/year=<Y>/<MÃ>.parquet; `source`, `year` lấy từ đường dẫn."""
    root = table_path("raw", "daily_ohlcv")
    try:
        df = (
            spark.read.option("basePath", root)
            .option("mergeSchema", "true")
            .option("pathGlobFilter", "*.parquet")  # bỏ qua file tạm `.parquet.tmp-*`
            .parquet(root)
        )
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"Không đọc được raw daily_ohlcv ở {root}: {exc}") from exc
    return df.select(*RAW_COLS)


def run_under_read_locks(
    lock_fs: Any, tables: Sequence[str], fn: Callable[[], T]
) -> tuple[T, float]:
    """Chạy `fn` khi giữ khoá đọc `clean.<bảng>` của `tables` (đã theo LOCK_ORDER); trả (kết
    quả, tổng giây đã chờ). Mọi action Spark trên bảng clean phải xong TRONG `fn`."""
    from stocklake.common import locks

    with ExitStack() as stack:
        handles = [stack.enter_context(locks.read_lock(lock_fs, LOCK_PREFIX + t)) for t in tables]
        out = fn()
    return out, round(sum(float(h.waited_s) for h in handles), 3)


def _jsonable(v: Any) -> Any:
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple, set)):
        return [_jsonable(x) for x in v]
    if isinstance(v, (datetime, date, Decimal)):
        return json_value(v)
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    return v


def run_tables_dq(
    spark: SparkSession,
    tables: Sequence[str] | str | None = None,
    symbols: Sequence[str] | None = None,
    write: bool = True,
    notes: DqNotes | None = None,
    lock_fs: Any = None,
    run_date: date | None = None,
) -> dict[str, Any]:
    """Chạy các nhóm check cho `tables` (mặc định tất cả), ghi dq_report nếu `write`.

    `symbols`: chỉ xét các mã này ở daily/foreign_flow/company_profile/raw (VNINDEX vẫn được
    đọc để làm lịch dự phòng). `notes` None: đọc conf/app/dq_notes.yaml. `run_date` (mặc định
    hôm nay, UTC) dùng cho check "ngày ở tương lai". Bảng được chọn mà không đọc được thì bỏ qua
    check của nó và ghi vào `tables_missing`. `LockTimeout` bay ra cho bên gọi.

    Trả dict JSON-serialisable: run_id, verdict_rule, passed, measure_only (false),
    applied_checks (check có ngưỡng áp dụng trong lượt này), tables, symbols, run_date,
    tables_missing, calendar, thresholds (đã áp dụng), suggested_thresholds (chưa áp dụng),
    results, completeness, uniqueness, validity, price_jump, cross_source,
    known_price_basis_diffs, lock_waited_s, rows_written.
    """
    from stocklake.common import locks
    from stocklake.dq.report import write_report

    selected = parse_tables(tables)
    notes = load_dq_notes() if notes is None else notes
    fs = locks.hadoop_fs(spark) if lock_fs is None else lock_fs
    run_ts = datetime.now(timezone.utc)
    run_id = f"dq-tables-{run_ts:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    run_date = run_date or run_ts.date()
    syms = [s for s in symbols or () if s] or None

    wait_for_executors(spark)
    (report, verdict), waited = run_under_read_locks(
        fs,
        needed_clean_tables(selected),
        lambda: _compute(spark, selected, syms, notes, run_id, run_ts, run_date),
    )
    report["lock_waited_s"] = waited
    report["rows_written"] = write_report(spark, verdict.rows) if write else 0
    log.info(
        "tables dq: run_id=%s checks=%d missing=%s lock_waited_s=%s rows_written=%s",
        run_id,
        len(verdict.rows),
        sorted(report["tables_missing"]),
        waited,
        report["rows_written"],
    )
    return report


def _compute(
    spark: SparkSession,
    selected: Sequence[str],
    symbols: list[str] | None,
    notes: DqNotes,
    run_id: str,
    run_ts: datetime,
    run_date: date,
) -> tuple[dict[str, Any], Any]:
    """Đọc các bảng và tính mọi nhóm; mọi thứ đã thu về Python khi hàm trả."""
    from pyspark.sql import functions as F

    results: list[CheckResult] = []
    groups: dict[str, str] = {}
    sections: dict[str, dict[str, Any]] = {g.value: {} for g in CheckGroup}
    missing: dict[str, str] = {}
    need = set(needed_clean_tables(selected))
    cached: list[DataFrame] = []

    def add(group: CheckGroup, rs: Iterable[CheckResult]) -> None:
        for r in rs:
            if r.check_name in groups:
                raise ValueError(f"Trùng check_name: {r.check_name}")
            groups[r.check_name] = group.value
            results.append(r)

    def load(table: str) -> DataFrame | None:
        if table not in need:
            return None
        try:
            return _read_clean(spark, table, COLS[table])
        except Exception as exc:  # noqa: BLE001
            missing[table] = str(exc)[:500]
            log.warning("tables dq: bỏ qua %s: %s", table, exc)
            return None

    def by_symbols(df: DataFrame, extra: Sequence[str] = ()) -> DataFrame:
        if not symbols:
            return df
        return df.filter(F.col("symbol").isin([*symbols, *extra]))

    try:
        daily = load("daily_ohlcv")
        if daily is not None:
            daily = by_symbols(daily, (INDEX_SYMBOL,)).cache()
            cached.append(daily)
        flow = load("foreign_flow")
        if flow is not None:
            flow = by_symbols(flow).cache()
            cached.append(flow)

        # ---- lịch giao dịch
        cal_rows: list[tuple[date, bool]] | None = None
        cal_df_clean = load("trading_calendar")
        if cal_df_clean is not None:
            try:
                cal_rows = [
                    (r["trade_date"], bool(r["is_trading_day"])) for r in cal_df_clean.collect()
                ]
            except Exception as exc:  # noqa: BLE001
                missing["trading_calendar"] = str(exc)[:500]
        vnindex_days: list[date] = []
        if daily is not None:
            vn = daily.filter(F.col("symbol") == INDEX_SYMBOL).select("trade_date").distinct()
            vnindex_days = sorted(r["trade_date"] for r in vn.collect())
        trading = sorted({d for d, t in cal_rows or () if t and d is not None})
        if trading:
            cal_days, cal_source = trading, CALENDAR_FROM_TABLE
        else:
            cal_days, cal_source = vnindex_days, CALENDAR_FROM_VNINDEX
        cal_df = None
        if daily is not None or flow is not None:
            cal_df = spark.createDataFrame([(d,) for d in cal_days], "trade_date date")

        # ---- hồ sơ (nhỏ, thu về một lần)
        prof_rows: list[dict[str, Any]] | None = None
        prof_df = load("company_profile")
        if prof_df is not None:
            prof_rows = [r.asDict() for r in prof_df.collect()]
            if symbols:
                prof_rows = [r for r in prof_rows if r.get("symbol") in set(symbols)]

        # ---- daily: một groupBy theo mã cho đầy đủ + hợp lệ
        daily_stats = None
        if daily is not None and {"daily_ohlcv", "company_profile", "foreign_flow"} & set(selected):
            daily_stats = comp.symbol_day_stats(daily, cal_df, val.daily_flags())

        if "daily_ohlcv" in selected and daily is not None and daily_stats is not None:
            rs, js = comp.summarize_coverage("daily_ohlcv", daily_stats, cal_days, run_id, run_ts)
            add(CheckGroup.COMPLETENESS, rs)
            listed = (
                None
                if prof_rows is None
                else {r["symbol"]: r.get("listed_date") for r in prof_rows}
            )
            rs, js2 = comp.summarize_daily_extra(daily_stats, listed, run_id, run_ts)
            add(CheckGroup.COMPLETENESS, rs)
            sections["completeness"]["daily_ohlcv"] = {**js, **js2}

            dup = uniq.duplicate_keys(daily, ("symbol", "trade_date"))
            add(CheckGroup.UNIQUENESS, uniq.summarize("daily_ohlcv", dup, run_id, run_ts))
            sections["uniqueness"]["daily_ohlcv"] = dup

            rs, js = val.summarize_flags(
                "daily_ohlcv", daily_stats, val.DAILY_FLAGS, run_id, run_ts
            )
            add(CheckGroup.VALIDITY, rs)
            sections["validity"]["daily_ohlcv"] = js

            diffs = tuple(
                d for d in notes.known_price_basis_diffs if not symbols or d.symbol in set(symbols)
            )
            steps = pj.jump_candidates(daily, diffs)
            returns_compared = sum(
                max(int(s["rows"]) - 1, 0) for s in daily_stats if s["symbol"] != INDEX_SYMBOL
            )
            rs, js = pj.summarize_jumps(steps, diffs, returns_compared, run_id, run_ts)
            add(CheckGroup.PRICE_JUMP, rs)
            sections["price_jump"] = js

        # ---- foreign_flow
        if "foreign_flow" in selected and flow is not None:
            stats = comp.symbol_day_stats(flow, cal_df, val.flow_flags(), start=comp.FLOW_START)
            rs, js = comp.summarize_coverage(
                "foreign_flow", stats, cal_days, run_id, run_ts, start=comp.FLOW_START
            )
            add(CheckGroup.COMPLETENESS, rs)
            last_flow = max((s["last"] for s in stats if s["last"]), default=None)
            last_daily = max((s["last"] for s in daily_stats or () if s["last"]), default=None)
            end = comp.window_end(last_flow, last_daily)
            if daily is not None and end is not None:
                rows = comp.key_diff_by_symbol(daily, flow, comp.FLOW_START, end)
                rs, js2 = comp.summarize_key_diff(rows, comp.FLOW_START, end, run_id, run_ts)
            else:
                rs = [
                    measure(run_id, "foreign_flow", n, None, run_ts)
                    for n in (comp.FLOW_ONLY_DAILY, comp.FLOW_ONLY_FLOW)
                ]
                js2 = {"daily_vs_flow": "không so được (thiếu daily_ohlcv hoặc bảng rỗng)"}
            add(CheckGroup.COMPLETENESS, rs)
            sections["completeness"]["foreign_flow"] = {**js, "daily_vs_flow": js2}

            dup = uniq.duplicate_keys(flow, ("symbol", "trade_date"))
            add(CheckGroup.UNIQUENESS, uniq.summarize("foreign_flow", dup, run_id, run_ts))
            sections["uniqueness"]["foreign_flow"] = dup

            rs, js = val.summarize_flags("foreign_flow", stats, val.FLOW_FLAGS, run_id, run_ts)
            add(CheckGroup.VALIDITY, rs)
            sections["validity"]["foreign_flow"] = js

        # ---- macro_daily (nhỏ, Python)
        if "macro_daily" in selected:
            mdf = load("macro_daily")
            if mdf is not None:
                mrows = [(r["series_id"], r["obs_date"], r["value"]) for r in mdf.collect()]
                rs, js = comp.summarize_macro(mrows, run_id, run_ts)
                add(CheckGroup.COMPLETENESS, rs)
                sections["completeness"]["macro_daily"] = js
                dup = uniq.duplicate_keys_in_rows(
                    ({"series_id": s, "obs_date": d} for s, d, _ in mrows),
                    ("series_id", "obs_date"),
                )
                add(CheckGroup.UNIQUENESS, uniq.summarize("macro_daily", dup, run_id, run_ts))
                sections["uniqueness"]["macro_daily"] = dup
                rs, js = val.summarize_macro_validity(mrows, run_date, run_id, run_ts)
                add(CheckGroup.VALIDITY, rs)
                sections["validity"]["macro_daily"] = js

        # ---- company_profile
        if "company_profile" in selected and prof_rows is not None:
            daily_syms = None if daily_stats is None else [s["symbol"] for s in daily_stats]
            rs, js = comp.summarize_profile(prof_rows, daily_syms, run_id, run_ts)
            add(CheckGroup.COMPLETENESS, rs)
            sections["completeness"]["company_profile"] = js
            dup = uniq.duplicate_keys_in_rows(prof_rows, ("symbol",))
            add(CheckGroup.UNIQUENESS, uniq.summarize("company_profile", dup, run_id, run_ts))
            sections["uniqueness"]["company_profile"] = dup
            rs, js = val.summarize_profile_validity(prof_rows, run_date, run_id, run_ts)
            add(CheckGroup.VALIDITY, rs)
            sections["validity"]["company_profile"] = js

        # ---- trading_calendar
        if "trading_calendar" in selected and cal_rows is not None:
            rs, js = comp.summarize_calendar(cal_rows, vnindex_days, run_id, run_ts)
            add(CheckGroup.COMPLETENESS, rs)
            sections["completeness"]["trading_calendar"] = js
            dup = uniq.duplicate_keys_in_rows(
                ({"trade_date": d} for d, _ in cal_rows), ("trade_date",)
            )
            add(CheckGroup.UNIQUENESS, uniq.summarize("trading_calendar", dup, run_id, run_ts))
            sections["uniqueness"]["trading_calendar"] = dup

        # ---- raw daily_ohlcv: trùng khoá + đối chiếu hai nguồn
        if RAW_DAILY in selected:
            raw = None
            try:
                raw = _read_raw_daily(spark)
            except Exception as exc:  # noqa: BLE001
                missing[RAW_DAILY] = str(exc)[:500]
                log.warning("tables dq: bỏ qua raw daily_ohlcv: %s", exc)
            if raw is not None:
                raw = by_symbols(raw).cache()
                cached.append(raw)
                dup = uniq.duplicate_keys(raw, uniq.RAW_DAILY_KEY)
                add(
                    CheckGroup.UNIQUENESS,
                    uniq.summarize(uniq.RAW_DAILY_TABLE, dup, run_id, run_ts),
                )
                sections["uniqueness"][uniq.RAW_DAILY_TABLE] = dup
                cmp = xs.compare_sources(xs.source_pairs(raw, symbols=symbols))
                rs, js = xs.summarize_cross_source(cmp, run_id, run_ts)
                add(CheckGroup.CROSS_SOURCE, rs)
                sections["cross_source"] = js
    finally:
        for df in cached:
            df.unpersist()

    results = apply_thresholds(results)
    verdict = build_verdict([], [], results, groups.__getitem__)
    checks = [
        {**c, "metric": json_value(c["metric"]), "threshold": json_value(c["threshold"])}
        for c in verdict.checks
    ]
    report = {
        "run_id": run_id,
        "verdict_rule": VERDICT_RULE,
        "passed": verdict.passed,
        "measure_only": False,
        "applied_checks": [r.check_name for r in results if r.check_name in APPLIED_THRESHOLDS],
        "tables": list(selected),
        "symbols": symbols,
        "run_date": iso(run_date),
        "tables_missing": missing,
        "calendar": (
            None
            if cal_df is None
            else {
                "source": cal_source,
                "trading_days": len(cal_days),
                "first": iso(cal_days[0]) if cal_days else None,
                "last": iso(cal_days[-1]) if cal_days else None,
            }
        ),
        "thresholds": applied_thresholds(),
        "suggested_thresholds": suggested_thresholds(),
        "results": checks,
        **{k: _jsonable(v) for k, v in sections.items()},
        "known_price_basis_diffs": notes.to_json()["known_price_basis_diffs"],
    }
    return report, verdict
