"""Phần Spark và runner của DQ các bảng batch (khung nhỏ, đọc bảng được monkeypatch)."""

import datetime as dt
import json

import pytest

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")

from stocklake.dq.checks.tables_common import APPLIED_THRESHOLDS  # noqa: E402

D = dt.date
UTC = dt.timezone.utc
# T2 02/11/2026 .. T6 13/11/2026 (10 phiên); END = T6 06/11, phiên đầu sau END = T2 09/11
DAYS = [D(2026, 11, d) for d in (2, 3, 4, 5, 6, 9, 10, 11, 12, 13)]
SAT = D(2026, 11, 7)
END = D(2026, 11, 6)
LABEL = "nen_ngay_chua_ap_dieu_chinh_2026_11_09"
NOTE = "Nến ngày VCI chưa áp sự kiện không hưởng quyền 09/11/2026."
TS = dt.datetime(2026, 11, 29, tzinfo=UTC)

DAILY_SCHEMA = (
    "symbol string, trade_date date, open double, high double, low double, close double, "
    "volume long"
)
FLOW_SCHEMA = (
    "symbol string, trade_date date, buy_vol long, sell_vol long, net_vol long, buy_val double, "
    "sell_val double, net_val double, room_left double"
)
RAW_SCHEMA = (
    "symbol string, trade_date date, source string, close double, volume long, "
    "price_unit string, ingest_ts timestamp"
)
PROFILE_SCHEMA = (
    "symbol string, snapshot_date date, exchange string, company_name string, icb_code string, "
    "listed_date date, source string, ingest_ts timestamp, available_at timestamp"
)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .appName("test_dq_tables")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


def bar(sym, day, close, volume=1000, o=None, h=None, low=None):
    o = close if o is None else o
    h = max(o, close) if h is None else h
    low = min(o, close) if low is None else low
    return (sym, day, float(o), float(h), float(low), float(close), volume)


def daily_df(spark, rows):
    return spark.createDataFrame(rows, DAILY_SCHEMA)


def cal_df(spark, days=DAYS):
    return spark.createDataFrame([(d,) for d in days], "trade_date date")


def flow_row(
    sym, day, buy=100, sell=40, net=None, buy_val=1e6, sell_val=4e5, net_val=None, room=1e6
):
    net = buy - sell if net is None else net
    net_val = buy_val - sell_val if net_val is None else net_val
    return (sym, day, buy, sell, net, float(buy_val), float(sell_val), float(net_val), room)


def _diffs(symbols=("VBB",)):
    from stocklake.dq.notes import KnownPriceBasisDiff

    return tuple(KnownPriceBasisDiff(s, None, END, 0.9646, LABEL, NOTE) for s in symbols)


# --------------------------------------------------------------------- completeness + validity


def test_symbol_day_stats_sessions_calendar_and_daily_flags(spark):
    from stocklake.dq.checks import tables_completeness as comp
    from stocklake.dq.checks import tables_validity as val

    rows = [bar("A", d, 100.0) for d in DAYS]
    rows += [bar("B", d, 50.0) for d in DAYS if d != DAYS[3]]  # B thiếu 05/11
    rows += [
        bar("B", SAT, 50.0, o=52.0, h=51.0, low=49.0),  # cuối tuần + high < max(open, close)
        bar("C", DAYS[0], 10.0, low=11.0),  # low > min(open, close) và high < low
        bar("C", DAYS[1], -1.0, volume=-5),  # giá <= 0, volume âm
        ("C", DAYS[2], None, 10.0, 9.0, 9.5, None),  # open null, volume null
    ]
    found = comp.symbol_day_stats(daily_df(spark, rows), cal_df(spark), val.daily_flags())
    stats = {s["symbol"]: s for s in found}
    a, b, c = stats["A"], stats["B"], stats["C"]
    assert (a["first"], a["last"], a["rows"], a["sessions"]) == (DAYS[0], DAYS[-1], 10, 10)
    assert (b["rows"], b["sessions"], b["non_trading_rows"], b["weekend_rows"]) == (10, 9, 1, 1)
    assert b["flag_high_lt_max_open_close"] == 1
    assert c["flag_low_gt_min_open_close"] == 1 and c["flag_high_lt_low"] == 1
    assert c["flag_non_positive_price"] == 1 and c["flag_negative_volume"] == 1
    assert c["flag_null_ohlc"] == 1 and c["flag_null_volume"] == 1
    assert a["flag_null_ohlc"] == 0 and a["non_trading_rows"] == 0

    res, _ = comp.summarize_coverage("daily_ohlcv", list(stats.values()), DAYS, "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    # A 10/10, B 9/10 (05/11 thiếu), C 3/3
    assert m["daily_ohlcv_sessions_missing"] == 1
    assert m["daily_ohlcv_session_coverage_ratio"] == pytest.approx(22 / 23)
    assert m["daily_ohlcv_symbol_coverage_ratio_min"] == pytest.approx(0.9)


def test_symbol_day_stats_window_start_counts_only_sessions_from_start(spark):
    from stocklake.dq.checks import tables_completeness as comp

    df = spark.createDataFrame([flow_row("A", d) for d in DAYS], FLOW_SCHEMA)
    (s,) = comp.symbol_day_stats(df, cal_df(spark), start=DAYS[5])
    assert s["first"] == DAYS[0] and s["first_in_window"] == DAYS[5] and s["sessions"] == 5


def test_flow_flags(spark):
    from stocklake.dq.checks import tables_completeness as comp
    from stocklake.dq.checks import tables_validity as val

    rows = [
        flow_row("A", DAYS[0]),  # sạch
        flow_row("A", DAYS[1], net=1),  # net_vol sai
        flow_row("A", DAYS[2], buy=-1, net=-41),  # volume âm
        flow_row("A", DAYS[3], net_val=5.0),  # net_val sai
        flow_row("A", DAYS[4], room=-1.0, sell_val=-1.0, net_val=1e6 + 1.0),  # room âm, val âm
    ]
    df = spark.createDataFrame(rows, FLOW_SCHEMA)
    stats = comp.symbol_day_stats(df, cal_df(spark), val.flow_flags())
    res, _ = val.summarize_flags("foreign_flow", stats, val.FLOW_FLAGS, "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m["foreign_flow_net_vol_mismatch"] == 1
    assert m["foreign_flow_negative_volume"] == 1
    assert m["foreign_flow_net_val_mismatch"] == 1
    assert m["foreign_flow_room_left_negative"] == 1
    assert m["foreign_flow_negative_value"] == 1
    assert m["foreign_flow_null_values"] == 0


def test_key_diff_by_symbol(spark):
    from stocklake.dq.checks import tables_completeness as comp

    daily = daily_df(spark, [bar(s, d, 10.0) for s in ("A", "VNINDEX") for d in DAYS])
    flow = spark.createDataFrame(
        [flow_row("A", d) for d in DAYS if d != DAYS[2]] + [flow_row("Z", DAYS[0])], FLOW_SCHEMA
    )
    rows = {r["symbol"]: r for r in comp.key_diff_by_symbol(daily, flow, DAYS[0], DAYS[-1])}
    assert "VNINDEX" not in rows
    assert (rows["A"]["only_a"], rows["A"]["only_b"]) == (1, 0)
    assert (rows["Z"]["only_a"], rows["Z"]["only_b"]) == (0, 1)


# ------------------------------------------------------------------------------ uniqueness


def test_duplicate_keys_spark(spark):
    from stocklake.dq.checks import tables_uniqueness as uniq

    rows = [bar("A", DAYS[0], 1.0)] * 3 + [bar("A", DAYS[1], 1.0), bar("B", DAYS[0], 2.0)] * 2
    rows.append(bar("C", DAYS[0], 3.0))
    info = uniq.duplicate_keys(daily_df(spark, rows), ("symbol", "trade_date"))
    assert info["groups"] == 3 and info["excess_rows"] == 2 + 1 + 1
    assert info["examples"][0] == {"symbol": "A", "trade_date": "2026-11-02", "n": 3}
    empty = uniq.duplicate_keys(daily_df(spark, [bar("A", DAYS[0], 1.0)]), ("symbol",))
    assert empty == {"keys": ["symbol"], "groups": 0, "excess_rows": 0, "examples": []}


# ------------------------------------------------------------------------------ price jump


def test_jump_candidates_first_session_and_known_window(spark):
    from stocklake.dq.checks import price_jump as pj

    # AAA đứng trước NEW khi sắp theo mã: nếu cửa sổ không tách theo mã thì phiên đầu của NEW
    # sẽ có r = 10000 / 1000 - 1 = +900%
    rows = [bar("AAA", d, 1000.0) for d in DAYS]
    rows += [bar("NEW", d, 10000.0) for d in DAYS[:4]]
    rows += [bar("NEW", DAYS[4], 11200.0)]  # +12%
    rows += [bar("VBB", d, 12700.0) for d in DAYS[:5]]
    rows += [bar("VBB", d, 12250.0) for d in DAYS[5:]]  # -3,5% ở 09/11, sau đó đứng yên
    rows += [bar("VBB", D(2027, 3, 1), 20000.0)]  # > KNOWN_WINDOW_DAYS sau END, +63%
    steps = pj.jump_candidates(daily_df(spark, rows), _diffs())
    keys = {(s.symbol, s.trade_date) for s in steps}
    assert ("NEW", DAYS[0]) not in keys and not any(s == "AAA" for s, _ in keys)
    assert ("NEW", DAYS[4]) in keys
    # mọi phiên VBB trong (END, END + 92 ngày] được thu (kể cả r = 0), phiên 2027 vì |r| > 5%
    assert {d for s, d in keys if s == "VBB"} == {*DAYS[5:], D(2027, 3, 1)}
    known = pj.known_steps(steps, _diffs())
    assert set(known) == {("VBB", DAYS[5])}
    res, js = pj.summarize_jumps(steps, _diffs(), 100, "r", TS)
    m = {r.check_name: r.metric_value for r in res}
    assert m["daily_price_jumps_gt_10pct"] == 2  # NEW +12%, VBB 2027
    assert m["daily_price_jumps_gt_10pct_unexplained"] == 2
    (ks,) = js["known_price_steps"]
    assert ks["trade_date"] == "2026-11-09" and ks["label"] == LABEL
    assert ks["observed_return"] == pytest.approx(12250 / 12700 - 1, abs=1e-6)


# ---------------------------------------------------------------------------- cross source


def _raw_rows():
    t_old = dt.datetime(2026, 11, 1, tzinfo=UTC)
    t_new = dt.datetime(2026, 11, 20, tzinfo=UTC)
    rows = []
    for i, d in enumerate(DAYS[:6]):
        c = 10000.0 + 100 * i
        if d == DAYS[4]:
            c_vci, c_vnd = c * 1.15, c * 1.10  # ngày hai nguồn áp lệch: r khác 5 điểm %
        else:
            c_vci = c_vnd = c
        rows.append(("AAA", d, "vci", c_vci, 1000, "vnd", t_new))
        if d != DAYS[2]:  # 04/11 chỉ có ở VCI
            rows.append(("AAA", d, "vndirect", c_vnd / 1000.0, 1000, "kvnd", t_new))
    rows.append(("AAA", DAYS[0], "vci", 1.0, 1, "vnd", t_old))  # dòng cũ hơn: bị bỏ
    rows.append(("ONLY", DAYS[0], "vci", 5000.0, 10, "vnd", t_new))  # chỉ một nguồn: không so
    rows.append(("AAA", D(2014, 12, 31), "vci", 1.0, 1, "vnd", t_new))  # trước START
    return rows


def test_source_pairs_kvnd_conversion_dedup_and_outer_join(spark):
    from stocklake.dq.checks import cross_source as xs

    raw = spark.createDataFrame(_raw_rows(), RAW_SCHEMA)
    pairs = xs.source_pairs(raw)
    assert {p["symbol"] for p in pairs} == {"AAA"}
    assert [p["trade_date"] for p in pairs] == DAYS[:6]
    first = pairs[0]
    assert first["a_close"] == 10000.0 and first["b_close"] == pytest.approx(10000.0)
    assert first["a_volume"] == 1000
    only_vci = pairs[2]
    assert only_vci["b_close"] is None and only_vci["a_close"] == 10200.0
    cmp = xs.compare_sources(pairs)
    t = cmp["totals"]
    assert t[xs.PAIRS] == 5 and t[xs.ONLY_A] == 1 and t[xs.ONLY_B] == 0
    assert t[xs.RET_GT_1] == 2  # vào và ra khỏi ngày lệch
    assert t[xs.VOL_EXACT] == 1.0
    assert cmp["top_return_diffs"][0]["trade_date"] == "2026-11-06"


# ---------------------------------------------------------------------------------- runner


def _clean_raw_rows(skew=False):
    """Raw sạch: AAA đủ 10 phiên ở hai nguồn, không trùng khoá, lợi suất hai nguồn trùng nhau.
    `skew`: vndirect lệch +5% ở các phiên chẵn nên lợi suất hai nguồn lệch nhau gần hết."""
    t = dt.datetime(2026, 11, 20, tzinfo=UTC)
    rows = []
    for i, d in enumerate(DAYS):
        c = 10000.0 + 100 * i
        c_vnd = c * 1.05 if skew and i % 2 == 0 else c
        rows.append(("AAA", d, "vci", c, 1000, "vnd", t))
        rows.append(("AAA", d, "vndirect", c_vnd / 1000.0, 1000, "kvnd", t))
    return rows


def _tables(spark, with_calendar=True, variant="dirty"):
    """`variant`: dirty = khung có chủ ý bẩn (thiếu phiên, raw trùng khoá, hai nguồn lệch);
    clean = mọi check có ngưỡng đạt; dup / nonpos / lowcov / xs = clean cộng đúng một lỗi
    (khoá daily trùng; giá <= 0; thiếu 2 phiên ở daily và foreign_flow; lợi suất hai nguồn lệch)."""
    dirty = variant == "dirty"
    rows = []
    for d in DAYS:
        rows.append(bar("VNINDEX", d, 1000.0, volume=0))
        rows.append(bar("AAA", d, 11500.0 if d >= DAYS[7] else 10000.0))  # +15% ở 11/11
        rows.append(bar("VBB", d, 12700.0 if d <= END else 12250.0))
        gap = d == DAYS[2] if dirty else (variant == "lowcov" and d in DAYS[2:4])
        if not gap:
            rows.append(bar("BBB", d, -1.0 if variant == "nonpos" and d == DAYS[1] else 20000.0))
    if variant == "dup":
        rows.append(bar("AAA", DAYS[0], 10000.0))  # trùng khoá (AAA, 02/11)
    flow = [flow_row(s, d) for s in ("AAA", "VBB") for d in DAYS]
    flow_gaps = (DAYS[3],) if dirty else (DAYS[2:4] if variant == "lowcov" else ())
    flow += [flow_row("BBB", d) for d in DAYS if d not in flow_gaps]
    macro = [
        (sid, d, 4.1)
        for sid in ("DGS10", "^TNX")
        for d in (D(2026, 11, 2) + dt.timedelta(days=i) for i in range(12))
        if d.weekday() < 5
    ]
    prof = [
        (s, D(2026, 11, 20), "HOSE", f"Công ty {s}", "8355", D(2010, 1, 1), "vci", None, None)
        for s in ("AAA", "VBB", "BBB")
    ]
    tables = {
        "daily_ohlcv": daily_df(spark, rows),
        "foreign_flow": spark.createDataFrame(flow, FLOW_SCHEMA),
        "macro_daily": spark.createDataFrame(
            macro, "series_id string, obs_date date, value double"
        ),
        "company_profile": spark.createDataFrame(prof, PROFILE_SCHEMA),
    }
    if with_calendar:
        cal = [(D(2026, 11, 1) + dt.timedelta(days=i),) for i in range(14)]
        cal = [(d, d in DAYS) for (d,) in cal]
        tables["trading_calendar"] = spark.createDataFrame(
            cal, "trade_date date, is_trading_day boolean"
        )
    raw_rows = _raw_rows() if dirty else _clean_raw_rows(skew=variant == "xs")
    raw = spark.createDataFrame(raw_rows, RAW_SCHEMA)
    return tables, raw


def _run(spark, monkeypatch, with_calendar=True, variant="dirty", **kw):
    pytest.importorskip("stocklake.common.locks", reason="module khoá chưa có")
    from stocklake.common.locks import MemoryLockFs
    from stocklake.dq import tables as dqt
    from stocklake.dq.notes import DqNotes

    tables, raw = _tables(spark, with_calendar, variant)
    monkeypatch.setattr(dqt, "_read_clean", lambda _s, table, cols: tables[table].select(*cols))
    monkeypatch.setattr(dqt, "_read_raw_daily", lambda _s: raw.select(*dqt.RAW_COLS))
    report = dqt.run_tables_dq(
        spark,
        write=False,
        notes=DqNotes(known_price_basis_diffs=_diffs()),
        lock_fs=MemoryLockFs(),
        run_date=D(2026, 11, 29),
        **kw,
    )
    json.dumps(report)  # phải serialise được
    return report


EXPECTED = (
    # completeness
    "daily_ohlcv_session_coverage_ratio",
    "daily_ohlcv_symbol_coverage_ratio_min",
    "daily_ohlcv_symbols_coverage_lt_99pct",
    "daily_ohlcv_symbols_first_bar_after_listed_gt_10d",
    "foreign_flow_session_coverage_ratio",
    "foreign_flow_days_in_daily_not_in_flow",
    "macro_daily_max_gap_days_max",
    "company_profile_null_rate_icb_code",
    "trading_calendar_last_trading_day_lag_days",
    # uniqueness
    "daily_ohlcv_duplicate_key_groups",
    "foreign_flow_duplicate_key_groups",
    "macro_daily_duplicate_key_groups",
    "company_profile_duplicate_key_groups",
    "trading_calendar_duplicate_key_groups",
    "raw_daily_ohlcv_duplicate_key_groups",
    # validity
    "daily_ohlcv_high_lt_low",
    "daily_ohlcv_non_trading_day_rows",
    "foreign_flow_net_vol_mismatch",
    "macro_daily_non_positive_values",
    "company_profile_listed_date_in_future",
    # price jump
    "daily_price_jumps_gt_7_5pct",
    "daily_price_jumps_gt_10pct_unexplained",
    "daily_price_vnindex_jumps_gt_5pct",
    # cross source
    "cross_source_pairs_compared",
    "cross_source_return_diff_gt_1pp_days",
    "cross_source_symbols_constant_ratio_run",
)


def test_runner_applied_thresholds_and_expected_checks(spark, monkeypatch):
    from stocklake.dq import tables as dqt

    rep = _run(spark, monkeypatch)
    checks = {c["check_name"]: c for c in rep["results"]}
    assert set(EXPECTED) <= set(checks)
    assert set(checks) <= set(dqt.ALL_CHECK_NAMES)
    for c in rep["results"]:
        if c["check_name"] in APPLIED_THRESHOLDS:
            op, value = APPLIED_THRESHOLDS[c["check_name"]]
            assert c["threshold"] == value
            ok = c["metric"] is not None and (
                c["metric"] >= value if op == ">=" else c["metric"] == value
            )
            assert c["passed"] is ok, c
        else:
            assert c["threshold"] is None and c["passed"] is True, c
    assert all(c["basis"] == "all_data" for c in rep["results"])
    assert rep["measure_only"] is False and rep["rows_written"] == 0
    assert set(rep["applied_checks"]) == set(APPLIED_THRESHOLDS) == set(rep["thresholds"])
    # khung bẩn: thiếu phiên daily/flow, raw trùng khoá, lợi suất hai nguồn lệch -> rớt
    failed = {c["check_name"] for c in rep["results"] if not c["passed"]}
    assert {
        "daily_ohlcv_session_coverage_ratio",
        "foreign_flow_session_coverage_ratio",
        "raw_daily_ohlcv_duplicate_key_groups",
        "cross_source_return_diff_share_le_0_1pp",
    } <= failed
    assert rep["passed"] is False
    assert rep["tables_missing"] == {} and rep["calendar"]["source"] == dqt.CALENDAR_FROM_TABLE
    groups = {c["group"] for c in rep["results"]}
    assert groups == {"completeness", "uniqueness", "validity", "price_jump", "cross_source"}
    m = {k: c["metric"] for k, c in checks.items()}
    assert m["daily_ohlcv_sessions_missing"] == 1  # BBB 04/11
    assert m["foreign_flow_sessions_missing"] == 1  # BBB 05/11
    assert m["foreign_flow_days_in_daily_not_in_flow"] == 1  # BBB 05/11
    assert m["foreign_flow_days_in_flow_not_in_daily"] == 1  # BBB 04/11
    assert m["daily_price_jumps_gt_10pct_unexplained"] == 1  # AAA +15%
    assert m["daily_price_known_steps_found"] == 1
    assert m["trading_calendar_last_trading_day_lag_days"] == 0
    assert m["cross_source_days_only_vci"] == 1
    (ks,) = rep["price_jump"]["known_price_steps"]
    assert (ks["symbol"], ks["trade_date"], ks["label"]) == ("VBB", "2026-11-09", LABEL)
    assert ks["within_tolerance"] is True
    assert set(rep["suggested_thresholds"]) <= set(dqt.ALL_CHECK_NAMES)
    assert not set(rep["suggested_thresholds"]) & set(rep["thresholds"])
    for key in ("completeness", "uniqueness", "validity", "price_jump", "cross_source"):
        assert rep[key], key


def _failed(rep):
    return {c["check_name"] for c in rep["results"] if not c["passed"]}


def test_runner_clean_fixture_passes_every_applied_check(spark, monkeypatch):
    rep = _run(spark, monkeypatch, variant="clean")
    assert _failed(rep) == set()
    assert rep["passed"] is True and rep["measure_only"] is False
    by = {c["check_name"]: c for c in rep["results"]}
    assert set(rep["applied_checks"]) == set(APPLIED_THRESHOLDS)
    for name, (_, value) in APPLIED_THRESHOLDS.items():
        assert by[name]["threshold"] == value and by[name]["passed"] is True
    # check chưa áp dụng vẫn chỉ đo dù số đo "xấu" (AAA +15% ở 11/11)
    jump = by["daily_price_jumps_gt_10pct_unexplained"]
    assert jump["metric"] == 1 and jump["threshold"] is None and jump["passed"] is True


@pytest.mark.parametrize(
    ("variant", "failing"),
    [
        ("dup", "daily_ohlcv_duplicate_key_groups"),
        ("nonpos", "daily_ohlcv_non_positive_price"),
        ("lowcov", "daily_ohlcv_session_coverage_ratio"),
        ("lowcov", "foreign_flow_session_coverage_ratio"),
        ("xs", "cross_source_return_diff_share_le_0_1pp"),
    ],
)
def test_runner_single_defect_fails_that_check_and_overall(spark, monkeypatch, variant, failing):
    rep = _run(spark, monkeypatch, variant=variant)
    by = {c["check_name"]: c for c in rep["results"]}
    assert by[failing]["passed"] is False and by[failing]["threshold"] is not None
    assert failing in _failed(rep)
    assert rep["passed"] is False
    assert failing in rep["applied_checks"]


def test_runner_calendar_fallback_to_vnindex(spark, monkeypatch):
    from stocklake.dq import tables as dqt

    rep = _run(spark, monkeypatch, with_calendar=False)
    assert rep["calendar"]["source"] == dqt.CALENDAR_FROM_VNINDEX
    assert rep["calendar"]["trading_days"] == len(DAYS)
    assert "trading_calendar" in rep["tables_missing"]
    names = {c["check_name"] for c in rep["results"]}
    assert "daily_ohlcv_session_coverage_ratio" in names
    assert not any(n.startswith("trading_calendar_") for n in names)
    assert "trading_calendar_duplicate_key_groups" not in rep["applied_checks"]
    assert rep["passed"] is False  # khung bẩn: các check có ngưỡng vẫn rớt


def test_runner_tables_and_symbols_filter_take_only_needed_locks(spark, monkeypatch):
    pytest.importorskip("stocklake.common.locks", reason="module khoá chưa có")
    from stocklake.common import locks
    from stocklake.dq import tables as dqt

    events = []
    real = locks.read_lock

    def read_lock(fs, name, **kw):
        events.append(name)
        return real(fs, name, **kw)

    monkeypatch.setattr(locks, "read_lock", read_lock)
    rep = _run(spark, monkeypatch, tables="macro_daily,raw_daily_ohlcv", symbols=["AAA"])
    assert events == ["clean.macro_daily"]
    names = {c["check_name"] for c in rep["results"]}
    assert names and all(n.startswith(("macro_daily_", "cross_source_", "raw_")) for n in names)
    assert rep["calendar"] is None and rep["tables"] == ["macro_daily", "raw_daily_ohlcv"]
    assert rep["cross_source"]["cross_source_symbols_compared"] == 1
    assert {p["symbol"] for p in rep["cross_source"]["per_symbol"]} == {"AAA"}
    assert dqt.needed_clean_tables(rep["tables"]) == ("macro_daily",)
