"""Phần Python thuần của DQ các bảng batch (không cần Spark)."""

import datetime as dt
import json
import math
import subprocess
import sys

import pytest

from stocklake.dq import tables as dqt
from stocklake.dq.checks import CheckGroup
from stocklake.dq.checks import cross_source as xs
from stocklake.dq.checks import price_jump as pj
from stocklake.dq.checks import tables_completeness as comp
from stocklake.dq.checks import tables_uniqueness as uniq
from stocklake.dq.checks import tables_validity as val
from stocklake.dq.checks.tables_common import (
    APPLIED_THRESHOLDS,
    Suggested,
    apply_thresholds,
    measure,
    quantile,
    suggested_json,
)
from stocklake.dq.notes import KnownPriceBasisDiff
from stocklake.dq.verdict import build_verdict

D = dt.date
TS = dt.datetime(2026, 11, 29, tzinfo=dt.timezone.utc)
END = D(2026, 11, 6)  # thứ Sáu; phiên đầu sau end = thứ Hai 09/11
NOTE = "Nến ngày VCI chưa áp sự kiện không hưởng quyền 09/11/2026."
LABEL = "nen_ngay_chua_ap_dieu_chinh_2026_11_09"


def _diffs():
    return tuple(
        KnownPriceBasisDiff(sym, None, END, ratio, LABEL, NOTE)
        for sym, ratio in (("VBB", 0.9646), ("VFG", 0.9755), ("VNL", 0.963), ("SFI", 0.96))
    )


# ------------------------------------------------------------------------- tiện ích chung


def test_tables_module_imports_without_pyspark():
    code = (
        "import sys\n"
        "import stocklake.dq.tables\n"
        "import stocklake.dq.checks.tables_completeness, stocklake.dq.checks.tables_uniqueness\n"
        "import stocklake.dq.checks.tables_validity, stocklake.dq.checks.price_jump\n"
        "import stocklake.dq.checks.cross_source, stocklake.dq.checks.tables_common\n"
        "bad = [m for m in ('pyspark', 'pyarrow', 'fsspec') if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def test_quantile_linear_and_edge_cases():
    assert quantile([], 0.5) is None
    assert quantile([None, float("nan")], 0.5) is None
    assert quantile([3.0], 0.95) == 3.0
    assert quantile([4, 1, 3, 2], 0.5) == pytest.approx(2.5)
    assert quantile(range(101), 0.95) == pytest.approx(95.0)
    assert quantile([0.0, 10.0], 0.25) == pytest.approx(2.5)
    with pytest.raises(ValueError):
        quantile([1.0], 1.5)


def test_measure_is_measure_only_and_drops_nan():
    r = measure("r", "t", "c", 3, TS)
    assert (r.metric_value, r.threshold, r.passed) == (3.0, None, True)
    assert measure("r", "t", "c", float("nan"), TS).metric_value is None
    assert measure("r", "t", "c", None, TS).metric_value is None


def test_suggested_threshold_table_shape():
    sug = dqt.suggested_thresholds()
    assert sug, "phải có ngưỡng đề xuất"
    names = set(dqt.ALL_CHECK_NAMES)
    assert len(names) == len(dqt.ALL_CHECK_NAMES), "tên check trùng giữa các nhóm"
    for name, s in sug.items():
        assert name in names, name
        assert set(s) == {"table_name", "op", "value", "reason", "applied"}
        assert s["op"] in (">=", "<=", "==")
        assert isinstance(s["value"], (int, float)) and not isinstance(s["value"], bool)
        assert s["applied"] is False and s["reason"].strip()
    assert not set(sug) & set(APPLIED_THRESHOLDS), "ngưỡng đã áp dụng không còn là đề xuất"
    for must in (
        "daily_price_jumps_gt_10pct_unexplained",
        "cross_source_close_rel_diff_p95",
        "daily_ohlcv_symbols_coverage_lt_95pct",
    ):
        assert must in sug
    json.dumps(sug)
    with pytest.raises(ValueError):
        suggested_json([Suggested("a", "t", "<=", 0, "x"), Suggested("a", "t", "<=", 1, "y")])
    with pytest.raises(ValueError):
        Suggested("a", "t", "<", 0, "x")


EXPECTED_APPLIED = {
    "daily_ohlcv_duplicate_key_groups": ("==", 0),
    "foreign_flow_duplicate_key_groups": ("==", 0),
    "macro_daily_duplicate_key_groups": ("==", 0),
    "company_profile_duplicate_key_groups": ("==", 0),
    "trading_calendar_duplicate_key_groups": ("==", 0),
    "raw_daily_ohlcv_duplicate_key_groups": ("==", 0),
    "daily_ohlcv_non_positive_price": ("==", 0),
    "daily_ohlcv_session_coverage_ratio": (">=", 0.99),
    "foreign_flow_session_coverage_ratio": (">=", 0.99),
    "cross_source_return_diff_share_le_0_1pp": (">=", 0.99),
}


def test_applied_threshold_table_is_the_approved_ten():
    assert APPLIED_THRESHOLDS == EXPECTED_APPLIED
    assert set(APPLIED_THRESHOLDS) <= set(dqt.ALL_CHECK_NAMES)
    ap = dqt.applied_thresholds()
    assert set(ap) == set(EXPECTED_APPLIED)
    for name, a in ap.items():
        assert (a["op"], a["value"]) == EXPECTED_APPLIED[name]
        assert a["applied"] is True and a["reason"].strip() and a["table_name"]
    json.dumps(ap)
    # mọi ngưỡng đề xuất + đã áp dụng = bảng đề xuất gốc, không mất mục nào
    assert len(ap) + len(dqt.suggested_thresholds()) == len(dqt._all_suggested())


def _group(name):
    return "uniqueness" if "duplicate" in name else "validity"


@pytest.mark.parametrize("name", sorted(EXPECTED_APPLIED))
def test_apply_thresholds_pass_fail_and_none_per_applied_check(name):
    op, value = EXPECTED_APPLIED[name]
    good = value
    bad = (value + 1) if op == "==" else value - 0.01
    for metric, ok in ((good, True), (bad, False), (None, False)):
        (r,) = apply_thresholds([measure("r", "t", name, metric, TS)])
        assert r.threshold == value and r.passed is ok, (name, metric)
        assert r.metric_value == (None if metric is None else float(metric))
    # biên: >= 0.99 đạt khi đúng 0.99
    if op == ">=":
        (r,) = apply_thresholds([measure("r", "t", name, value, TS)])
        assert r.passed is True


def test_apply_thresholds_leaves_other_checks_measure_only_and_verdict_follows():
    others = [
        measure("r", "t", "daily_price_jumps_gt_10pct_unexplained", 5, TS),
        measure("r", "t", "daily_ohlcv_symbols_coverage_lt_95pct", 9, TS),
        measure("r", "t", "daily_ohlcv_null_ohlc", None, TS),
    ]
    clean = [measure("r", "t", n, v, TS) for n, (_, v) in EXPECTED_APPLIED.items()]
    ok = apply_thresholds([*clean, *others])
    assert [(r.threshold, r.passed) for r in ok[len(clean) :]] == [(None, True)] * 3
    assert all(r.threshold is not None and r.passed for r in ok[: len(clean)])
    assert build_verdict([], [], ok, _group).passed is True
    # từng check có ngưỡng rớt -> kết luận tổng rớt
    for name in EXPECTED_APPLIED:
        op, value = EXPECTED_APPLIED[name]
        bad = (value + 1) if op == "==" else value - 0.5
        res = [
            measure("r", "t", n, bad if n == name else v, TS)
            for n, (_, v) in EXPECTED_APPLIED.items()
        ]
        v = build_verdict([], [], apply_thresholds([*res, *others]), _group)
        assert v.passed is False, name
        assert [c["check_name"] for c in v.checks if not c["passed"]] == [name]


def test_parse_tables_and_needed_locks_order():
    assert dqt.parse_tables(None) == dqt.TABLES
    assert dqt.parse_tables("") == dqt.TABLES
    assert dqt.parse_tables("macro_daily, daily_ohlcv") == ("daily_ohlcv", "macro_daily")
    assert dqt.parse_tables(["raw_daily_ohlcv,foreign_flow"]) == ("foreign_flow", "raw_daily_ohlcv")
    with pytest.raises(ValueError):
        dqt.parse_tables("daily_ohlcv,khong_co")
    assert dqt.needed_clean_tables(["macro_daily"]) == ("macro_daily",)
    assert dqt.needed_clean_tables(["raw_daily_ohlcv"]) == ()
    assert dqt.needed_clean_tables(["foreign_flow"]) == (
        "daily_ohlcv",
        "foreign_flow",
        "trading_calendar",
    )
    allt = dqt.needed_clean_tables(dqt.TABLES)
    assert allt == dqt.LOCK_ORDER and allt[0] == "daily_ohlcv"


# ------------------------------------------------------------------------- completeness

CAL = [D(2026, 1, d) for d in (5, 6, 7, 8, 9, 12, 13)]


def test_expected_sessions_bisect():
    assert comp.expected_sessions(CAL, D(2026, 1, 5), D(2026, 1, 13)) == 7
    assert comp.expected_sessions(CAL, D(2026, 1, 10), D(2026, 1, 12)) == 1  # T7 -> T2
    assert comp.expected_sessions(CAL, D(2026, 1, 9), D(2026, 1, 5)) == 0


def _stat(sym, first, last, sessions, rows=None, first_in_window=None, **flags):
    return {
        "symbol": sym,
        "first": first,
        "last": last,
        "rows": rows if rows is not None else sessions,
        "sessions": sessions,
        "first_in_window": first_in_window or first,
        "non_trading_rows": 0,
        "weekend_rows": 0,
        **flags,
    }


def test_summarize_coverage_missing_session_and_worst_list():
    stats = [
        _stat("A", CAL[0], CAL[-1], 7),
        _stat("B", CAL[0], CAL[-1], 6),  # thiếu 1 phiên
        _stat("C", CAL[2], CAL[4], 3),  # bắt đầu muộn: không bị tính thiếu trước phiên đầu
    ]
    res, js = comp.summarize_coverage("daily_ohlcv", stats, CAL, "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m["daily_ohlcv_session_coverage_ratio"] == pytest.approx(16 / 17)
    assert m["daily_ohlcv_sessions_expected"] == 17
    assert m["daily_ohlcv_sessions_missing"] == 1
    assert m["daily_ohlcv_symbol_coverage_ratio_min"] == pytest.approx(6 / 7)
    assert m["daily_ohlcv_symbols_coverage_lt_99pct"] == 1
    assert m["daily_ohlcv_symbols_coverage_lt_95pct"] == 1
    assert m["daily_ohlcv_symbols_total"] == 3
    assert js["min_symbol"] == "B" and js["worst_symbols"][0]["missing"] == 1
    assert all(r.threshold is None and r.passed for r in res)
    assert {r.check_name for r in res} == set(comp.coverage_check_names("daily_ohlcv"))
    json.dumps(js)


def test_coverage_with_window_start_like_foreign_flow():
    start = CAL[2]
    stats = [_stat("A", CAL[0], CAL[-1], 4, first_in_window=CAL[2])]  # thiếu 1 trong 5
    cov = comp.coverage_by_symbol(stats, CAL, start)
    assert cov[0]["expected"] == 5 and cov[0]["present"] == 4
    # mã chỉ có dòng trước cửa sổ -> bỏ
    assert (
        comp.coverage_by_symbol([_stat("B", CAL[0], CAL[1], 2, first_in_window=None)], CAL, start)
        == []
    )


def test_listed_date_lags_and_daily_extra():
    first = {"A": D(2015, 1, 5), "B": D(2020, 3, 1), "C": D(2020, 3, 5), "D": D(2016, 1, 1)}
    listed = {"A": D(2010, 1, 1), "B": D(2020, 2, 1), "C": D(2020, 3, 1), "D": None}
    lags = comp.listed_date_lags(first, listed)
    assert [x["symbol"] for x in lags] == ["B"] and lags[0]["lag_days"] == 29
    stats = [_stat(s, d, D(2026, 1, 1), 10) for s, d in first.items()]
    res, js = comp.summarize_daily_extra(stats, listed, "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m[comp.DAILY_SYMBOLS_FROM_2015] == 1
    assert m[comp.DAILY_FIRST_AFTER_LISTED] == 1
    res, _ = comp.summarize_daily_extra(stats, None, "r", TS)
    assert {r.check_name: r.metric_value for r in res}[comp.DAILY_FIRST_AFTER_LISTED] is None


def test_key_diff_summary():
    rows = [{"symbol": "A", "only_a": 2, "only_b": 0}, {"symbol": "B", "only_a": 0, "only_b": 3}]
    res, js = comp.summarize_key_diff(rows, comp.FLOW_START, D(2026, 1, 1), "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m[comp.FLOW_ONLY_DAILY] == 2 and m[comp.FLOW_ONLY_FLOW] == 3
    assert js["top_symbols_in_flow_not_in_daily"] == [{"symbol": "B", "days": 3}]


def test_macro_series_stats_gap_weekdays_staleness():
    # X: T2 05/01 .. T6 16/01 thiếu T4 07/01 và cả tuần sau trừ T6 16/01; Y kết thúc sớm
    x_days = [D(2026, 1, 5), D(2026, 1, 6), D(2026, 1, 8), D(2026, 1, 9), D(2026, 1, 16)]
    rows = [("X", d, 1.0) for d in x_days] + [("Y", D(2026, 1, 5), 2.0), ("Y", D(2026, 1, 9), 2.0)]
    rows.append(("X", D(2026, 1, 16), 1.0))  # trùng ngày: tính một lần cho khoảng trống
    st = {s["series_id"]: s for s in comp.macro_series_stats(rows)}
    assert st["X"]["max_gap_days"] == 7  # 09 -> 16
    assert st["X"]["weekdays_missing"] == 10 - 5  # 10 ngày thường trong [05, 16]
    assert st["X"]["staleness_days"] == 0 and st["Y"]["staleness_days"] == 7
    assert st["X"]["rows"] == 6
    res, js = comp.summarize_macro(rows, "r", TS, expected_series=("X", "Z"))
    m = {r.check_name: r.metric_value for r in res}
    assert m[comp.MACRO_SERIES] == 2 and m[comp.MACRO_SERIES_MISSING] == 1
    assert m[comp.MACRO_MAX_GAP] == 7 and m[comp.MACRO_STALENESS] == 7
    assert js["expected_series_missing"] == ["Z"] and js["unexpected_series"] == ["Y"]


def test_profile_null_rates_and_symbol_sets():
    rows = [
        {"symbol": "A", "exchange": "HOSE", "company_name": "Công ty A", "icb_code": "1"},
        {"symbol": "B", "exchange": "HOSE", "company_name": "  ", "icb_code": None},
    ]
    for r in rows:
        r["listed_date"] = D(2020, 1, 1)
    rows[1]["listed_date"] = D(2027, 1, 1)
    res, js = comp.summarize_profile(rows, ["A", "C", "VNINDEX"], "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m["company_profile_null_rate_icb_code"] == 0.5
    assert m["company_profile_null_rate_listed_date"] == 0.0
    assert m[comp.PROFILE_IN_DAILY_ONLY] == 1 and m[comp.PROFILE_IN_PROFILE_ONLY] == 1
    assert js["symbols_in_daily_not_in_profile"] == ["C"]
    res, js = val.summarize_profile_validity(rows, D(2026, 11, 29), "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m[val.PROFILE_LISTED_FUTURE] == 1 and m[val.PROFILE_EMPTY_NAMES] == 1
    res, _ = comp.summarize_profile(rows, None, "r", TS)
    assert {r.check_name: r.metric_value for r in res}[comp.PROFILE_IN_DAILY_ONLY] is None


def test_calendar_stats_lag_and_mismatches():
    cal = [(D(2026, 1, d), d not in (10, 11)) for d in range(5, 14)]  # T7, CN không giao dịch
    vn = [D(2026, 1, d) for d in (5, 6, 7, 8, 9, 12, 13, 14)]  # VNINDEX có thêm 14/01
    res, js = comp.summarize_calendar(cal, vn, "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m[comp.CAL_DAYS] == 9 and m[comp.CAL_TRADING_DAYS] == 7
    assert m[comp.CAL_LAG] == 1 and js["last_vnindex_date"] == "2026-01-14"
    assert m[comp.CAL_VNINDEX_NOT_TRADING] == 0 and m[comp.CAL_TRADING_NO_VNINDEX] == 0
    res, js = comp.summarize_calendar(None, vn, "r", TS)
    assert all(r.metric_value is None for r in res) and js["present"] is False


# ------------------------------------------------------------------ uniqueness / validity


def test_duplicate_keys_in_rows():
    rows = [{"k": 1}, {"k": 1}, {"k": 1}, {"k": 2}, {"k": 3}, {"k": 3}]
    info = uniq.duplicate_keys_in_rows(rows, ("k",))
    assert info["groups"] == 2 and info["excess_rows"] == 3
    assert info["examples"][0] == {"k": 1, "n": 3}
    (r,) = uniq.summarize("macro_daily", info, "r", TS)
    assert r.check_name == "macro_daily_duplicate_key_groups" and r.metric_value == 2
    assert uniq.check_name("raw.daily_ohlcv") == "raw_daily_ohlcv_duplicate_key_groups"


def test_summarize_flags_sums_per_symbol():
    stats = [
        _stat("A", CAL[0], CAL[-1], 7, flag_high_lt_low=2, flag_null_ohlc=0),
        _stat("B", CAL[0], CAL[-1], 7, flag_high_lt_low=1),
    ]
    stats[1]["weekend_rows"] = 4
    res, js = val.summarize_flags("daily_ohlcv", stats, ("high_lt_low", "null_ohlc"), "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m["daily_ohlcv_high_lt_low"] == 3 and m["daily_ohlcv_null_ohlc"] == 0
    assert m["daily_ohlcv_weekend_rows"] == 4 and m["daily_ohlcv_non_trading_day_rows"] == 0
    assert js["high_lt_low"]["top_symbols"][0] == {"symbol": "A", "rows": 2}
    assert "null_ohlc" not in js


def test_macro_validity():
    rows = [
        ("A", D(2026, 1, 1), 1.0),
        ("A", D(2026, 1, 2), None),
        ("A", D(2026, 1, 3), float("nan")),
        ("B", D(2026, 1, 1), -0.5),
        ("B", D(2026, 12, 1), 0.0),
    ]
    res, js = val.summarize_macro_validity(rows, D(2026, 11, 29), "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m["macro_daily_null_values"] == 1 and m["macro_daily_non_finite_values"] == 1
    assert m["macro_daily_non_positive_values"] == 2 and m["macro_daily_future_dates"] == 1
    assert js["by_series"]["B"]["future_dates"] == 1


# ------------------------------------------------------------------------- price jump


def _step(sym, day, prev_close, close, prev_day=None, volume=1000):
    return pj.Step(sym, day, prev_day or day - dt.timedelta(days=1), prev_close, close, volume)


def test_jump_names():
    assert pj.jump_name(0.075) == "daily_price_jumps_gt_7_5pct"
    assert pj.jump_name(0.10) == "daily_price_jumps_gt_10pct"
    assert pj.jump_name(0.20) == "daily_price_jumps_gt_20pct"


def test_known_steps_label_first_session_after_end_regardless_of_size():
    mon, tue = D(2026, 11, 9), D(2026, 11, 10)
    steps = [
        _step("VBB", mon, 12700.0, 12250.0, prev_day=END),  # ≈ -3,5%: dưới mọi mức nhưng đã biết
        _step("VBB", tue, 12250.0, 12300.0),  # phiên sau: không gắn
        _step("VFG", tue, 50000.0, 48800.0),  # phiên đầu sau end của VFG là 10/11 (09/11 nghỉ)
        _step("VNL", D(2026, 11, 5), 20000.0, 19000.0),  # trước end: không gắn
        _step("XYZ", mon, 10000.0, 12000.0),  # +20% không có ghi chú
    ]
    known = pj.known_steps(steps, _diffs())
    assert set(known) == {("VBB", mon), ("VFG", tue)}
    assert known[("VBB", mon)].label == LABEL
    rows = {r["symbol"]: r for r in pj.known_steps_json(steps, _diffs())}
    assert rows["VBB"]["trade_date"] == "2026-11-09"
    assert rows["VBB"]["observed_return"] == pytest.approx(12250 / 12700 - 1, abs=1e-6)
    assert rows["VBB"]["expected_step"] == pytest.approx(0.9646 - 1)
    assert rows["VBB"]["within_tolerance"] is True  # -3,54% vs -3,54%
    assert rows["VBB"]["note"] == NOTE
    assert rows["VFG"]["within_tolerance"] is True  # -2,4% vs -2,45%
    # VNL, SFI chưa có phiên sau end trong dữ liệu
    assert rows["VNL"]["trade_date"] is None and rows["SFI"]["observed_return"] is None


def test_summarize_jumps_counts_and_unexplained():
    mon = D(2026, 11, 9)
    steps = [
        _step("VBB", mon, 10000.0, 8800.0, prev_day=END),  # -12%, đã biết -> không unexplained
        _step("AAA", D(2025, 1, 2), 10000.0, 10800.0),  # +8%
        _step("BBB", D(2025, 1, 2), 10000.0, 11500.0),  # +15%
        _step("BBB", D(2025, 3, 2), 10000.0, 7500.0),  # -25%
        _step("VNINDEX", D(2020, 3, 9), 1000.0, 940.0),  # -6%
        _step("VNINDEX", D(2020, 3, 10), 940.0, 960.0),  # +2,1%: dưới 5%
    ]
    res, js = pj.summarize_jumps(steps, _diffs(), 1000, "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert {r.check_name for r in res} == set(pj.CHECK_NAMES)
    assert m["daily_price_returns_compared"] == 1000
    assert m["daily_price_jumps_gt_7_5pct"] == 4
    assert m["daily_price_jumps_gt_10pct"] == 3
    assert m["daily_price_jumps_gt_20pct"] == 1
    assert m["daily_price_symbols_jump_gt_10pct"] == 2
    assert m["daily_price_vnindex_jumps_gt_5pct"] == 1
    assert m["daily_price_jumps_gt_10pct_unexplained"] == 2
    assert m["daily_price_known_steps_found"] == 1
    assert all(r.threshold is None and r.passed for r in res)
    top = js["top_jumps"]
    assert top[0]["symbol"] == "BBB" and top[0]["r"] == pytest.approx(-0.25)
    assert all(t["symbol"] != "VNINDEX" for t in top)
    vbb = next(t for t in top if t["symbol"] == "VBB")
    assert vbb["label"] == LABEL and vbb["gap_days"] == 3
    assert [s["symbol"] for s in js["unexplained_gt_10pct_list"]] == ["BBB", "BBB"]
    assert len(js["vnindex_jumps"]) == 1 and len(js["known_price_steps"]) == 4
    json.dumps(js)


# ------------------------------------------------------------------------- cross source


def _pair(sym, day, a, b, av=100, bv=100):
    return {
        "symbol": sym,
        "trade_date": day,
        "a_close": a,
        "b_close": b,
        "a_volume": None if a is None else av,
        "b_volume": None if b is None else bv,
    }


def test_compare_sources_levels_returns_volume_and_one_side_days():
    days = [D(2026, 1, d) for d in (2, 5, 6, 7, 8, 9)]
    rows = [
        _pair("AAA", days[0], 1000.0, None),  # trước cửa sổ chung: không tính là thiếu
        _pair("AAA", days[1], 1000.0, 1000.0),
        _pair("AAA", days[2], 1010.0, 1010.0, av=100, bv=101),  # volume lệch 0,99%
        _pair("AAA", days[3], None, 1020.0),  # chỉ VNDirect, trong cửa sổ
        _pair("AAA", days[4], 1100.0, 1030.0, av=100, bv=150),  # ngày áp lệch: r lệch nhiều
        _pair("AAA", days[5], 1100.0, 1030.0),
    ]
    cmp = xs.compare_sources(rows, run_min_sessions=2)
    t = cmp["totals"]
    assert t[xs.SYMBOLS] == 1 and t[xs.PAIRS] == 4
    assert t[xs.ONLY_A] == 0 and t[xs.ONLY_B] == 1
    assert cmp["days_one_source_outside_common_window"] == 1
    assert t[xs.CLOSE_LE_0_1] == pytest.approx(0.5)
    assert t[xs.CLOSE_MAX] == pytest.approx(1100 / 1030 - 1)
    # lợi suất giữa các cặp liên tiếp: 05->06 (khớp), 06->08 (lệch), 08->09 (khớp)
    assert cmp["returns_compared"] == 3
    assert t[xs.RET_GT_1] == 1
    assert t[xs.RET_LE_0_1] == pytest.approx(2 / 3)
    (top,) = cmp["top_return_diffs"]
    assert top["trade_date"] == "2026-01-08" and top["prev_date"] == "2026-01-06"
    assert top["r_vci"] == pytest.approx(1100 / 1010 - 1, abs=1e-6)
    assert t[xs.VOL_EXACT] == pytest.approx(2 / 4)
    assert t[xs.VOL_WITHIN_1] == pytest.approx(3 / 4)
    # tỉ lệ đứng yên 1100/1030 hai phiên cuối -> một run (min 2 phiên trong test)
    assert t[xs.SYMBOLS_RUN] == 1
    (ps,) = cmp["per_symbol"]
    assert ps["longest_run"]["sessions"] == 2 and ps["return_diff_gt_1pp_days"] == 1
    res, js = xs.summarize_cross_source(cmp, "r", TS)
    assert [r.check_name for r in res] == list(xs.CHECK_NAMES)
    assert all(r.threshold is None and r.passed and r.table_name == "raw.daily_ohlcv" for r in res)
    json.dumps(js)


def test_compare_sources_empty_and_invalid_close():
    cmp = xs.compare_sources([])
    assert cmp["totals"][xs.PAIRS] == 0 and cmp["totals"][xs.CLOSE_P95] is None
    rows = [_pair("A", D(2026, 1, 5), 0.0, 1000.0), _pair("A", D(2026, 1, 6), math.nan, 1000.0)]
    assert xs.compare_sources(rows)["totals"][xs.PAIRS] == 0


def test_groups_cover_all_five():
    mods = (comp, uniq, val, pj, xs)
    assert {m.GROUP for m in mods} == set(CheckGroup)
