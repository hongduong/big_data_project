"""Curated market_daily, symbol_daily_features và Spark SQL (Spark local, tmp_path)."""

import datetime as dt
import math
import statistics

import pytest

from stocklake.analytics.price_steps import KnownPriceStep
from stocklake.contracts import available_at, get_schema, to_spark

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")

UTC = dt.timezone.utc
D1 = dt.date(2026, 1, 5)  # thứ Hai
D2 = dt.date(2026, 1, 6)
D3 = dt.date(2026, 1, 7)
D4 = dt.date(2026, 1, 8)
TS0 = dt.datetime(2026, 1, 1, tzinfo=UTC)
FEATURE_SERIES = ("^TNX", "DX-Y.NYB", "BZ=F", "^GSPC", "^VIX", "VND=X")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .appName("test_analytics_curated")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


_DEFAULTS = {
    "string": "x",
    "int": 0,
    "long": 0,
    "double": 0.0,
    "boolean": True,
    "date": D1,
    "timestamp": TS0,
    "array<string>": [],
}


def write_clean(spark, name, rows, base):
    """Ghi các dict `rows` vào <base>/clean/<name> (cột thiếu lấy mặc định theo kiểu)."""
    from pyspark.sql import types as T

    schema = get_schema("clean", name)
    st = T.StructType([T.StructField(f.name, f.dataType, True) for f in to_spark(schema).fields])

    def val(r, c):
        v = r.get(c.name, _DEFAULTS[c.type])
        # Spark không nhận int cho cột double
        return float(v) if c.type == "double" and isinstance(v, int) and v is not True else v

    data = [tuple(val(r, c) for c in schema.columns) for r in rows]
    spark.createDataFrame(data, st).write.mode("overwrite").parquet(f"{base}/clean/{name}")


def bar(symbol, d, close, volume=100, avail=None):
    return {
        "symbol": symbol,
        "trade_date": d,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "raw_close": None,
        "volume": volume,
        "source": "vci",
        "available_at": avail or available_at.daily_bar(d),
    }


def flow(symbol, d, net_val):
    return {
        "symbol": symbol,
        "trade_date": d,
        "net_val": float(net_val),
        "room_left": None,
        "available_at": available_at.foreign_flow(d),
    }


def profile(symbol, icb="8300", listed=D1):
    """Hồ sơ HOSE; `listed` mặc định D1 = phiên đầu của mọi fixture (không cắt dòng nào).
    `listed=None` -> listed_date null."""
    return {"symbol": symbol, "exchange": "HOSE", "icb_code": icb, "listed_date": listed}


def vn(d, hour, minute):
    """Thời điểm d hour:minute giờ VN, đổi sang UTC."""
    return dt.datetime.combine(d, dt.time(hour, minute), tzinfo=available_at.VN_TZ).astimezone(UTC)


def days(n, start=D1, weekdays_only=True):
    out, d = [], start
    while len(out) < n:
        if not weekdays_only or d.weekday() < 5:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


def read_curated(spark, name, base):
    return spark.read.parquet(f"{base}/curated/{name}")


# ---------------------------------------------------------------- market_daily


def market_fixture(spark, base):
    rows = []
    for d, c in zip((D1, D2, D3, D4), (10, 11, 11, 10), strict=True):
        rows.append(bar("AAA", d, c, 100))
    for d, c in zip((D1, D2, D3, D4), (20, 19, 21, 22), strict=True):
        rows.append(bar("BBB", d, c, 200))
    rows += [bar("CCC", D3, 5, 50), bar("CCC", D4, 6, 50)]  # phiên đầu D3: không tính
    for i, d in enumerate((D1, D2, D3, D4)):
        rows.append(bar("ZZZ", d, 1 + i, 999))  # ngoài company_profile
        rows.append(bar("VN30", d, 1000 + i, 1))  # chỉ số, luôn loại
    for d, c in zip((D1, D2, D3, D4), (1000.0, 1010.0, 1005.0, 1020.0), strict=True):
        rows.append(bar("VNINDEX", d, c, 0))
    write_clean(spark, "daily_ohlcv", rows, base)
    write_clean(
        spark,
        "company_profile",
        [profile("AAA"), profile("BBB"), profile("CCC", "2357")],
        base,
    )
    write_clean(
        spark,
        "foreign_flow",
        [
            flow("VNINDEX", D2, 123),
            flow("VNINDEX", D3, -50),
            flow("AAA", D2, 10),
            flow("AAA", D3, 5),
            flow("BBB", D3, -7),
            flow("CCC", D4, 1),
            flow("ZZZ", D4, 1000),
        ],
        base,
    )
    cal = [{"trade_date": d, "is_trading_day": True} for d in (D1, D2, D3, D4)]
    cal.append({"trade_date": dt.date(2026, 1, 10), "is_trading_day": False})
    write_clean(spark, "trading_calendar", cal, base)


def test_market_daily_breadth_universe_and_totals(spark, tmp_path):
    from stocklake.analytics.curated import run_market_daily
    from stocklake.common.locks import MemoryLockFs

    base = f"file://{tmp_path}"
    market_fixture(spark, base)
    fs = MemoryLockFs()
    res = run_market_daily(spark, base=base, lock_fs=fs, price_steps=())
    assert fs.files == {}  # mọi khoá đọc đã nhả
    assert res["written"] and res["rows"] == 4
    assert res["calendar_source"] == "trading_calendar"
    assert res["total_value_basis"] == "adjusted_close_x_volume"
    assert res["universe_symbols"] == 3
    assert res["daily_rows_in"] == 22
    assert res["daily_rows_dropped_universe"] == 12  # ZZZ, VN30, VNINDEX
    assert res["sessions_without_stock_bars"] == 1  # D1: chưa mã nào có phiên trước
    assert res["null_foreign_net_val"] == 2
    assert res["known_price_steps"]["adjusted_rows"] == 0
    assert res["hose_listing_filter"] == {
        "rows_before_listing_dropped": 0,
        "symbols_with_rows_dropped": 0,
        "symbols_fully_dropped": [],
        "listed_date_null_symbols": 0,
    }

    df = read_curated(spark, "market_daily", base)
    assert df.columns == list(get_schema("curated", "market_daily").column_names)
    got = {r["trade_date"]: r.asDict() for r in df.collect()}
    assert sorted(got) == [D1, D2, D3, D4]
    exp = {
        D1: (0, 0, 0, 0, 0.0, None, 1000.0),
        D2: (1, 1, 0, 300, 11 * 100 + 19 * 200.0, 123.0, 1010.0),
        D3: (1, 0, 1, 300, 11 * 100 + 21 * 200.0, -50.0, 1005.0),
        D4: (2, 1, 0, 350, 10 * 100 + 22 * 200 + 6 * 50.0, None, 1020.0),
    }
    cols = (
        "advancers",
        "decliners",
        "unchanged",
        "total_volume",
        "total_value",
        "foreign_net_val",
        "vnindex_close",
    )
    for d, values in exp.items():
        assert tuple(got[d][c] for c in cols) == values, d


def test_market_sql_four_topics(spark, tmp_path):
    from stocklake.analytics.curated import run_market_daily
    from stocklake.analytics.sql import run_market_sql

    base = f"file://{tmp_path}"
    missing = run_market_sql(spark, base=base, lock_fs=False, price_steps=())
    assert missing["ok"] is False and "build_curated" in missing["error"]

    market_fixture(spark, base)
    run_market_daily(spark, base=base, lock_fs=False, price_steps=())
    res = run_market_sql(spark, base=base, lock_fs=False, price_steps=())
    assert res["ok"] is True, res["error"]
    assert set(res["topics"]) == {"toan_san", "do_rong", "thanh_khoan", "khoi_ngoai"}
    assert res["window"] == {"start_date": "2026-01-06", "end_date": "2026-01-08", "n_sessions": 3}

    (y,) = res["topics"]["toan_san"]["yearly"]
    assert y["year"] == 2026 and y["sessions"] == 4
    assert y["vnindex_first"] == 1000.0 and y["vnindex_last"] == 1020.0
    assert y["vnindex_return_pct"] == 2.0
    assert y["avg_total_volume"] == pytest.approx(950 / 4)

    br = res["topics"]["do_rong"]
    (b,) = br["yearly"]
    assert b["sessions"] == 3
    assert b["avg_advancers_share"] == pytest.approx(round((0.5 + 0.5 + 2 / 3) / 3, 4))
    assert b["sessions_adv_gt_2x_dec"] == 1  # D3: 1 tăng, 0 giảm
    assert b["sessions_dec_gt_2x_adv"] == 0
    assert [r["trade_date"] for r in br["top_one_sided"]] == [
        "2026-01-07",
        "2026-01-08",
        "2026-01-06",
    ]
    assert br["top_one_sided"][0]["side"] == "tang"

    tk = res["topics"]["thanh_khoan"]
    assert [r["symbol"] for r in tk["top_symbols"]] == ["BBB", "AAA", "CCC"]
    assert tk["top_symbols"][0]["avg_daily_value"] == pytest.approx(12400 / 3)
    assert tk["top_symbols"][0]["icb_code"] == "8300"
    assert tk["top_symbols"][0]["industry_name"] == "Ngân hàng"
    assert {r["symbol"]: r["industry_name"] for r in tk["top_symbols"]}["CCC"] == "Không rõ"
    ind = {r["icb_code"]: r for r in tk["by_industry"]}
    assert ind["8300"]["symbols"] == 2
    assert ind["8300"]["industry_name"] == "Ngân hàng"
    assert ind["8300"]["avg_daily_value"] == pytest.approx((3200 + 12400) / 3)
    assert ind["2357"]["industry_name"] == "Không rõ"  # mã không có trong bảng tên
    assert ind["2357"]["avg_daily_value"] == pytest.approx(550 / 3)

    kn = res["topics"]["khoi_ngoai"]
    (m,) = kn["market_yearly"]
    assert m["net_value"] == 73.0 and m["net_buy_sessions"] == 1 and m["net_sell_sessions"] == 1
    assert [(r["symbol"], r["net_value"]) for r in kn["top_net_buy"]] == [
        ("AAA", 15.0),
        ("CCC", 1.0),
    ]
    assert [(r["symbol"], r["net_value"]) for r in kn["top_net_sell"]] == [("BBB", -7.0)]
    assert "ZZZ" not in {r["symbol"] for r in kn["top_net_buy"]}


# ---------------------------------------------------------------- bước giá giả (B)


def test_known_step_removes_fake_drop(spark, tmp_path):
    from stocklake.analytics.curated import run_market_daily, run_symbol_daily_features

    base = f"file://{tmp_path}"
    ratio = 0.9646
    # Tới hết D2 nến ngày cao hơn 1/ratio; phiên D3 thật sự tăng 1%.
    true_d3 = 100 * ratio * 1.01
    write_clean(
        spark,
        "daily_ohlcv",
        [bar("VBB", D1, 100.0), bar("VBB", D2, 100.0), bar("VBB", D3, true_d3)]
        + [bar("VNINDEX", d, 1000.0) for d in (D1, D2, D3)],
        base,
    )
    write_clean(spark, "company_profile", [profile("VBB")], base)
    write_clean(
        spark,
        "trading_calendar",
        [{"trade_date": d, "is_trading_day": True} for d in (D1, D2, D3)],
        base,
    )
    steps = (KnownPriceStep("VBB", None, D2, ratio, "test"),)
    res = run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=steps)
    assert res["known_price_steps"]["adjusted_rows"] == 2
    assert res["known_price_steps"]["adjusted_symbols"] == ["VBB"]
    assert res["known_price_steps"]["entries"][0]["ratio"] == ratio
    got = {r["trade_date"]: r for r in read_curated(spark, "symbol_daily_features", base).collect()}
    assert got[D2]["ret_1d"] == pytest.approx(0.0, abs=1e-12)
    assert got[D3]["ret_1d"] == pytest.approx(0.01, abs=1e-12)  # không còn bước giảm giả

    md = run_market_daily(spark, base=base, lock_fs=False, price_steps=steps)
    assert md["known_price_steps"]["adjusted_rows"] == 2
    rows = {r["trade_date"]: r for r in read_curated(spark, "market_daily", base).collect()}
    assert (rows[D3]["advancers"], rows[D3]["decliners"]) == (1, 0)
    assert rows[D2]["unchanged"] == 1


# ---------------------------------------------------------------- symbol_daily_features


def test_bar_features_values_label_and_guard(spark, tmp_path):
    from stocklake.analytics.curated import run_symbol_daily_features

    base = f"file://{tmp_path}"
    ds = days(27)
    closes = [100 + 10 * math.sin(i) for i in range(len(ds))]
    vols = [1000 + 10 * i for i in range(len(ds))]
    write_clean(
        spark,
        "daily_ohlcv",
        [bar("AAA", d, c, v) for d, c, v in zip(ds, closes, vols, strict=True)]
        + [bar("VN30", d, 1.0) for d in ds],
        base,
    )
    write_clean(spark, "company_profile", [profile("AAA")], base)
    res = run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=())
    assert res["written"] and res["rows"] == 27 and res["symbols"] == 1
    assert res["universe"]["daily_rows_dropped"] == 27
    assert res["universe"]["dropped_symbols"] == ["VN30"]
    assert res["leakage_guard"]["rows_checked"] == 27
    assert res["leakage_guard"]["violations"] == 0
    assert res["null_counts"]["foreign_net_5d"] == 27  # không có foreign_flow
    assert res["null_counts"]["macro_vol_20d"] == 27  # không có macro_daily
    assert res["null_counts"]["sp500_ret_1d"] == 27
    assert res["null_counts"]["ret_1d"] == 1
    assert res["null_counts"]["ret_20d"] == 20
    assert res["null_counts"]["vol_20d"] == 20
    assert res["null_counts"]["volume_ratio_20d"] == 20
    labels = [1 if closes[i + 5] > closes[i] else 0 for i in range(len(ds) - 5)]
    assert res["label"]["non_null"] == len(labels)
    assert res["label"]["share_up"] == pytest.approx(round(sum(labels) / len(labels), 6))

    df = read_curated(spark, "symbol_daily_features", base)
    assert df.columns == list(get_schema("curated", "symbol_daily_features").column_names)
    r = {x["trade_date"]: x for x in df.collect()}
    rets = [None] + [closes[i] / closes[i - 1] - 1 for i in range(1, len(ds))]
    i = 20
    assert r[ds[i]]["ret_1d"] == pytest.approx(rets[i])
    assert r[ds[i]]["ret_5d"] == pytest.approx(closes[i] / closes[i - 5] - 1)
    assert r[ds[i]]["ret_20d"] == pytest.approx(closes[i] / closes[0] - 1)
    assert r[ds[i]]["vol_20d"] == pytest.approx(statistics.stdev(rets[1:21]))
    assert r[ds[i]]["volume_ratio_20d"] == pytest.approx(vols[i] / statistics.mean(vols[0:20]))
    assert r[ds[19]]["vol_20d"] is None and r[ds[19]]["volume_ratio_20d"] is None
    assert r[ds[4]]["ret_5d"] is None and r[ds[5]]["ret_5d"] is not None
    assert r[ds[0]]["label_up_t5"] == labels[0]
    assert r[ds[-6]]["label_up_t5"] is not None and r[ds[-5]]["label_up_t5"] is None
    for d in ds:  # feature_available_at = nến t lúc 15:30 VN (lớn nhất)
        # pyspark trả datetime naive theo giờ máy; astimezone() hiểu nó là giờ máy
        assert r[d]["feature_available_at"].astimezone(UTC) == available_at.daily_bar(d), d


def test_foreign_net_5d_uses_only_sessions_before_t(spark, tmp_path):
    from stocklake.analytics.curated import run_symbol_daily_features

    base = f"file://{tmp_path}"
    ds = days(8)
    write_clean(spark, "daily_ohlcv", [bar("AAA", d, 10.0) for d in ds], base)
    write_clean(spark, "company_profile", [profile("AAA")], base)
    write_clean(
        spark,
        "foreign_flow",
        [flow("AAA", d, 2**i) for i, d in enumerate(ds)] + [flow("VNINDEX", d, 1e9) for d in ds],
        base,
    )
    res = run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=())
    assert res["leakage_guard"]["violations"] == 0
    assert res["foreign_flow"]["rows_used"] == 8  # VNINDEX không thuộc universe
    assert res["foreign_flow"]["stale_rows"] == 0
    r = {x["trade_date"]: x for x in read_curated(spark, "symbol_daily_features", base).collect()}
    assert r[ds[4]]["foreign_net_5d"] is None  # mới có 4 dòng trước t
    assert r[ds[5]]["foreign_net_5d"] == 1 + 2 + 4 + 8 + 16  # dòng 0..4, KHÔNG gồm ngày t
    assert r[ds[7]]["foreign_net_5d"] == sum(2**i for i in range(2, 7))


def test_macro_asof_uses_available_at(spark, tmp_path):
    from stocklake.analytics.curated import run_symbol_daily_features

    base = f"file://{tmp_path}"
    ds = days(24, weekdays_only=False)  # ngày lịch liên tiếp, nến và phiên Mỹ cùng ngày
    write_clean(spark, "daily_ohlcv", [bar("AAA", d, 10.0) for d in ds], base)
    write_clean(spark, "company_profile", [profile("AAA")], base)

    def value(s, j):
        v = 100 + s + ((j * (s + 3)) % 7) + 0.5 * j
        return v * 10 if j == 22 else v  # quan sát 22 cực lớn: dùng nhầm là thấy ngay

    macro = []
    for s, sid in enumerate(FEATURE_SERIES):
        for j, d in enumerate(ds):
            macro.append(
                {
                    "series_id": sid,
                    "obs_date": d,
                    "value": value(s, j),
                    "available_at": available_at.macro_yfinance(d),  # D+1 08:00 VN
                }
            )
    # Chuỗi FRED không dùng làm feature
    macro += [
        {"series_id": "DGS10", "obs_date": d, "value": 1e6 * (j + 1), "available_at": TS0}
        for j, d in enumerate(ds)
    ]
    write_clean(spark, "macro_daily", macro, base)
    res = run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=())
    assert res["leakage_guard"]["violations"] == 0
    assert res["macro"]["series_found"] == sorted(FEATURE_SERIES)
    r = {x["trade_date"]: x for x in read_curated(spark, "symbol_daily_features", base).collect()}

    def expected(last_obs):
        stds = []
        for s in range(len(FEATURE_SERIES)):
            lch = [
                math.log(value(s, j) / value(s, j - 1)) for j in range(last_obs - 19, last_obs + 1)
            ]
            stds.append(statistics.stdev(lch))
        return statistics.mean(stds)

    # t = ds[20]: quan sát mới nhất dùng được là ds[19] (chỉ 19 log-change) -> null
    assert r[ds[20]]["macro_vol_20d"] is None
    # t = ds[21]: dùng quan sát ds[20] (phiên ds[21] chỉ có lúc ds[22] 08:00)
    assert r[ds[21]]["macro_vol_20d"] == pytest.approx(expected(20))
    # t = ds[22]: quan sát 22 (available ds[23] 08:00 > ds[22] 15:30) KHÔNG được dùng
    assert r[ds[22]]["macro_vol_20d"] == pytest.approx(expected(21))
    assert r[ds[23]]["macro_vol_20d"] == pytest.approx(expected(22))


def test_sp500_ret_asof_uses_available_at_of_both_obs(spark, tmp_path):
    from stocklake.analytics.curated import run_symbol_daily_features

    base = f"file://{tmp_path}"
    ds = days(8, weekdays_only=False)  # ngày lịch liên tiếp, nến và phiên Mỹ cùng ngày
    # nến có lúc t 15:00 VN để thấy available_at của S&P (<= 15:30) đẩy feature_available_at
    write_clean(spark, "daily_ohlcv", [bar("AAA", d, 10.0, avail=vn(d, 15, 0)) for d in ds], base)
    write_clean(spark, "company_profile", [profile("AAA")], base)
    v = [100.0, 102.0, 99.0, 105.0, 104.0, 110.0, 107.0, 1000.0]
    avail = [available_at.macro_yfinance(d) for d in ds]  # D+1 08:00 VN
    avail[2] = vn(ds[3], 15, 20)  # muộn nhưng vẫn <= ds[3] 15:30
    avail[4] = vn(ds[6], 15, 10)  # công bố lại muộn: > ds[5] 15:30
    macro = [
        {"series_id": "^GSPC", "obs_date": d, "value": v[j], "available_at": avail[j]}
        for j, d in enumerate(ds)
    ]
    # chuỗi khác không dùng cho sp500_ret_1d
    macro += [
        {"series_id": "^VIX", "obs_date": d, "value": 1e6 * (j + 1), "available_at": TS0}
        for j, d in enumerate(ds)
    ]
    write_clean(spark, "macro_daily", macro, base)
    res = run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=())
    assert res["leakage_guard"]["violations"] == 0
    assert res["macro"]["sp500_series"] == "^GSPC"
    assert res["null_counts"]["macro_vol_20d"] == 8  # thiếu 5 chuỗi
    r = {x["trade_date"]: x for x in read_curated(spark, "symbol_daily_features", base).collect()}

    def fa(i):
        return r[ds[i]]["feature_available_at"].astimezone(UTC)

    # ds[0]: chưa có quan sát nào; ds[1]: chỉ có quan sát ds[0] (không có quan sát trước)
    assert r[ds[0]]["sp500_ret_1d"] is None and r[ds[1]]["sp500_ret_1d"] is None
    assert fa(1) == vn(ds[1], 15, 0)
    # ds[2]: phiên Mỹ ds[1] (có lúc ds[2] 08:00), KHÔNG phải phiên cùng ngày ds[2]
    assert r[ds[2]]["sp500_ret_1d"] == pytest.approx(v[1] / v[0] - 1)
    # ds[3]: quan sát ds[2] có lúc ds[3] 15:20 -> dùng được, feature_available_at = 15:20
    assert r[ds[3]]["sp500_ret_1d"] == pytest.approx(v[2] / v[1] - 1)
    assert fa(3) == vn(ds[3], 15, 20)
    # ds[5]: quan sát ds[4] chỉ có lúc ds[6] 15:10 -> lùi về quan sát ds[3]
    assert r[ds[5]]["sp500_ret_1d"] == pytest.approx(v[3] / v[2] - 1)
    assert fa(5) == vn(ds[5], 15, 0)
    # ds[6]: quan sát ds[5] (lúc ds[6] 08:00) dùng ds[4] (lúc ds[6] 15:10) -> max của 2 quan sát
    assert r[ds[6]]["sp500_ret_1d"] == pytest.approx(v[5] / v[4] - 1)
    assert fa(6) == vn(ds[6], 15, 10)
    # ds[7]: phiên Mỹ ds[7] (giá trị cực lớn) chưa có lúc ds[7] 15:30
    assert r[ds[7]]["sp500_ret_1d"] == pytest.approx(v[6] / v[5] - 1)


def test_leakage_guard_fails_and_writes_nothing(spark, tmp_path):
    from stocklake.analytics.curated import LeakageGuardError, run_curated
    from stocklake.analytics.curated.symbol_features import run_symbol_daily_features

    base = f"file://{tmp_path}"
    late = dt.datetime.combine(D2, dt.time(16, 0), tzinfo=available_at.VN_TZ)  # sau 15:30
    write_clean(
        spark,
        "daily_ohlcv",
        [bar("AAA", D1, 10.0), bar("AAA", D2, 11.0, avail=late), bar("AAA", D3, 12.0)],
        base,
    )
    write_clean(spark, "company_profile", [profile("AAA")], base)
    with pytest.raises(LeakageGuardError) as ei:
        run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=())
    guard = ei.value.result["leakage_guard"]
    assert guard["rows_checked"] == 3 and guard["violations"] == 1
    assert guard["sample"][0]["trade_date"] == "2026-01-06"
    assert not (tmp_path / "curated" / "symbol_daily_features").exists()
    assert not list(tmp_path.glob("curated/symbol_daily_features*"))  # kể cả thư mục tạm

    out = run_curated(spark, ("symbol_daily_features",), base=base, lock_fs=False)
    assert out["ok"] is False and "rò rỉ" in out["error"]
    assert out["tables"]["symbol_daily_features"]["leakage_guard"]["violations"] == 1
    assert not (tmp_path / "curated" / "symbol_daily_features").exists()


# ---------------------------------------------------------------- cắt theo niêm yết HOSE


def hose_fixture(spark, base):
    """HHH: niêm yết D3, có nến D1..D4 với bước nhảy giả giữa D2 (10) và D3 (20); NNN: listed_date
    null, nến D1..D3; AAA: niêm yết D1 (không bị cắt). Khối ngoại HHH có dòng D1, D2 (trước niêm
    yết) và D3, D4."""
    rows = [
        bar("HHH", d, c) for d, c in zip((D1, D2, D3, D4), (10.0, 10.0, 20.0, 21.8), strict=True)
    ]
    rows += [bar("NNN", d, c) for d, c in zip((D1, D2, D3), (5.0, 6.0, 5.0), strict=True)]
    rows += [bar("AAA", d, c) for d, c in zip((D1, D2, D3, D4), (1.0, 2.0, 2.0, 1.0), strict=True)]
    rows += [bar("VNINDEX", d, 1000.0, 0) for d in (D1, D2, D3, D4)]
    write_clean(spark, "daily_ohlcv", rows, base)
    write_clean(
        spark,
        "company_profile",
        [profile("HHH", listed=D3), profile("NNN", listed=None), profile("AAA")],
        base,
    )
    write_clean(
        spark,
        "foreign_flow",
        [flow("HHH", D1, 1000), flow("HHH", D2, 2000), flow("HHH", D3, 3), flow("HHH", D4, 4)],
        base,
    )
    write_clean(
        spark,
        "trading_calendar",
        [{"trade_date": d, "is_trading_day": True} for d in (D1, D2, D3, D4)],
        base,
    )


def test_hose_listing_filter_market_daily(spark, tmp_path):
    from stocklake.analytics.curated import run_market_daily

    base = f"file://{tmp_path}"
    hose_fixture(spark, base)
    res = run_market_daily(spark, base=base, lock_fs=False, price_steps=())
    assert res["hose_listing_filter"] == {
        "rows_before_listing_dropped": 2,  # HHH D1, D2
        "symbols_with_rows_dropped": 1,
        "symbols_fully_dropped": [],
        "listed_date_null_symbols": 1,
    }
    assert res["daily_rows_in"] == 15
    assert res["daily_rows_dropped_universe"] == 4  # VNINDEX
    assert res["daily_rows_used"] == 15 - 4 - 2
    got = {r["trade_date"]: r for r in read_curated(spark, "market_daily", base).collect()}
    # D1: chưa mã nào có phiên trước. D2: NNN tăng, AAA tăng (HHH chưa niêm yết).
    assert (got[D1]["advancers"], got[D1]["decliners"], got[D1]["unchanged"]) == (0, 0, 0)
    assert (got[D2]["advancers"], got[D2]["decliners"], got[D2]["unchanged"]) == (2, 0, 0)
    # D3: HHH là phiên HOSE đầu (không có close trước) -> không thuộc nhóm nào, không tính "tăng
    # từ 10 lên 20"; chỉ NNN giảm và AAA đứng giá.
    assert (got[D3]["advancers"], got[D3]["decliners"], got[D3]["unchanged"]) == (0, 1, 1)
    assert got[D3]["total_volume"] == 200 and got[D3]["total_value"] == 5 * 100 + 2 * 100.0
    # D4: HHH 20 -> 21,8 tăng, AAA giảm; NNN không có nến D4.
    assert (got[D4]["advancers"], got[D4]["decliners"], got[D4]["unchanged"]) == (1, 1, 0)
    assert got[D4]["total_volume"] == 200
    assert got[D1]["vnindex_close"] == 1000.0  # chỉ số không bị cắt


def test_hose_listing_filter_symbol_features(spark, tmp_path):
    from stocklake.analytics.curated import run_symbol_daily_features

    base = f"file://{tmp_path}"
    hose_fixture(spark, base)
    res = run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=())
    assert res["hose_listing_filter"] == {
        "rows_before_listing_dropped": 2,
        "symbols_with_rows_dropped": 1,
        "symbols_fully_dropped": [],
        "listed_date_null_symbols": 1,
    }
    assert res["universe"]["daily_rows_in"] == 15
    assert res["universe"]["daily_rows_dropped"] == 4
    assert res["universe"]["daily_rows_used"] == 9
    assert res["rows"] == 9  # 2 dòng HHH trước niêm yết biến mất
    assert res["leakage_guard"]["violations"] == 0
    assert res["leakage_guard"]["rows_checked"] == 9
    assert res["foreign_flow"]["rows_used"] == 2  # chỉ dòng khối ngoại D3, D4
    # |ret_1d| > 10%: NNN D2 (+20%), D3 (-16,7%), AAA D2 (+100%), D4 (-50%); > 7,5%: thêm HHH D4
    # (+9%). Nhảy giả 10 -> 20 của HHH đã bị cắt nên không được đếm.
    assert res["ret_1d_abs_gt_10pct"] == 4
    assert res["ret_1d_abs_gt_7_5pct"] == 5

    r = {
        (x["symbol"], x["trade_date"]): x
        for x in read_curated(spark, "symbol_daily_features", base).collect()
    }
    assert ("HHH", D1) not in r and ("HHH", D2) not in r
    assert r[("HHH", D3)]["ret_1d"] is None  # phiên HOSE đầu: không có close trước
    assert r[("HHH", D3)]["foreign_net_5d"] is None
    assert r[("HHH", D4)]["ret_1d"] == pytest.approx(0.09)
    assert r[("NNN", D1)]["ret_1d"] is None and r[("NNN", D2)]["ret_1d"] == pytest.approx(0.2)
    assert res["null_counts"]["ret_1d"] == 3  # đầu chuỗi của HHH, NNN, AAA


def test_hose_flow_before_listing_not_used_in_foreign_net_5d(spark, tmp_path):
    from stocklake.analytics.curated import run_symbol_daily_features

    base = f"file://{tmp_path}"
    ds = days(9)
    listed = ds[3]
    write_clean(spark, "daily_ohlcv", [bar("HHH", d, 10.0) for d in ds], base)
    write_clean(spark, "company_profile", [profile("HHH", listed=listed)], base)
    # dòng trước niêm yết có giá trị rất lớn: dùng nhầm là thấy ngay
    write_clean(
        spark,
        "foreign_flow",
        [flow("HHH", d, 10**6 if i < 3 else 2 ** (i - 3)) for i, d in enumerate(ds)],
        base,
    )
    res = run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=())
    assert res["foreign_flow"]["rows_used"] == 6
    assert res["hose_listing_filter"]["rows_before_listing_dropped"] == 3
    r = {x["trade_date"]: x for x in read_curated(spark, "symbol_daily_features", base).collect()}
    assert sorted(r) == ds[3:]
    assert r[ds[7]]["foreign_net_5d"] is None  # mới có 4 dòng HOSE trước t
    assert r[ds[8]]["foreign_net_5d"] == 1 + 2 + 4 + 8 + 16  # dòng HOSE ds[3..7]


def test_hose_listing_fully_dropped_symbol(spark, tmp_path):
    from stocklake.analytics.curated import run_market_daily, run_symbol_daily_features

    base = f"file://{tmp_path}"
    write_clean(
        spark,
        "daily_ohlcv",
        [bar("LATE", D1, 10.0), bar("LATE", D2, 11.0), bar("AAA", D1, 5.0), bar("AAA", D2, 6.0)],
        base,
    )
    write_clean(
        spark,
        "company_profile",
        [profile("LATE", listed=dt.date(2030, 1, 1)), profile("AAA")],
        base,
    )
    feats = run_symbol_daily_features(spark, base=base, lock_fs=False, price_steps=())
    assert feats["hose_listing_filter"]["symbols_fully_dropped"] == ["LATE"]
    assert feats["symbols"] == 1 and feats["rows"] == 2
    md = run_market_daily(spark, base=base, lock_fs=False, price_steps=())
    assert md["hose_listing_filter"]["symbols_fully_dropped"] == ["LATE"]
    assert md["hose_listing_filter"]["rows_before_listing_dropped"] == 2


def test_market_sql_uses_hose_cut(spark, tmp_path):
    from stocklake.analytics.curated import run_market_daily
    from stocklake.analytics.sql import run_market_sql

    base = f"file://{tmp_path}"
    hose_fixture(spark, base)
    run_market_daily(spark, base=base, lock_fs=False, price_steps=())
    res = run_market_sql(spark, base=base, lock_fs=False, price_steps=())
    assert res["ok"] is True, res["error"]
    top = {r["symbol"]: r for r in res["topics"]["thanh_khoan"]["top_symbols"]}
    assert top["HHH"]["sessions_traded"] == 2  # D3, D4; D1, D2 trước niêm yết bị cắt
    assert top["NNN"]["sessions_traded"] == 2  # cửa sổ D2..D4
    kn = res["topics"]["khoi_ngoai"]
    assert [(r["symbol"], r["net_value"]) for r in kn["top_net_buy"]] == [("HHH", 7.0)]
