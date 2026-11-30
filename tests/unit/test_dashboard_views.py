"""Hàm thuần của dashboard/views.py (thị trường, DQ, ML) và loader thuần mới của data.py."""

import importlib.util
from datetime import date, datetime
from pathlib import Path

import pytest

DASH = Path(__file__).resolve().parents[2] / "dashboard"


def _load(name):
    spec = importlib.util.spec_from_file_location(f"dashboard_{name}", DASH / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def v():
    return _load("views")


@pytest.fixture(scope="module")
def d():
    return _load("data")


# ---------------------------------------------------------------- chuỗi số


def test_cumulative_sum_skips_missing(v):
    assert v.cumulative_sum([None, 1, None, 2.5, float("nan"), -1]) == [
        None,
        1.0,
        1.0,
        3.5,
        3.5,
        2.5,
    ]
    assert v.cumulative_sum([]) == []


def test_ad_line_and_ratio(v):
    adv, dec = [10, 5, 7, None], [4, 9, 0, 3]
    assert v.ad_line(adv, dec) == [6.0, 2.0, 9.0, 9.0]
    assert v.ad_ratio(adv, dec) == [2.5, 5 / 9, None, None]
    with pytest.raises(ValueError):
        v.ad_line([1], [1, 2])


def test_non_null_range(v):
    ds = [date(2018, 8, 29), date(2018, 8, 30), date(2018, 8, 31), date(2018, 9, 4)]
    assert v.non_null_range(ds, [None, 1.0, float("nan"), -2.0]) == (ds[1], ds[3])
    assert v.non_null_range(ds, [None] * 4) is None


def test_clamp_range(v):
    lo, hi = date(2020, 1, 1), date(2020, 12, 31)
    assert v.clamp_range((date(2019, 5, 1), date(2020, 3, 1)), lo, hi) == (lo, date(2020, 3, 1))
    assert v.clamp_range((date(2020, 2, 1),), lo, hi) is None  # mới chọn một ngày
    assert v.clamp_range(date(2020, 2, 1), lo, hi) is None
    assert v.clamp_range((date(2021, 1, 1), date(2021, 2, 1)), lo, hi) is None


def test_top_bottom(v):
    rows = [
        {"s": "A", "x": 5.0},
        {"s": "B", "x": -3.0},
        {"s": "C", "x": None},
        {"s": "D", "x": 9.0},
        {"s": "E", "x": -7.0},
        {"s": "F", "x": float("nan")},
        {"s": "G", "x": 0.0},
    ]
    top, bottom = v.top_bottom(rows, "x", 5)
    assert [r["s"] for r in top] == ["D", "A"]  # chỉ > 0
    assert [r["s"] for r in bottom] == ["E", "B"]  # chỉ < 0
    top1, _ = v.top_bottom(rows, "x", 1)
    assert [r["s"] for r in top1] == ["D"]


# ---------------------------------------------------------------- run_id


def test_latest_run_by_run_ts(v):
    rows = [
        {"run_id": "dq-tables-20261129T010000-aaaaaa", "run_ts": datetime(2026, 11, 29, 1)},
        {"run_id": "dq-tables-20261129T010000-aaaaaa", "run_ts": datetime(2026, 11, 29, 1)},
        {"run_id": "dq-intraday-20261128T230000-bbbbbb", "run_ts": datetime(2026, 11, 28, 23)},
        {"run_id": "dq-intraday-20261129T050000-cccccc", "run_ts": datetime(2026, 11, 29, 5)},
    ]
    runs = v.runs_overview(rows)
    assert [r["run_id"] for r in runs] == [
        "dq-intraday-20261129T050000-cccccc",
        "dq-tables-20261129T010000-aaaaaa",
        "dq-intraday-20261128T230000-bbbbbb",
    ]
    assert runs[1]["rows"] == 2
    assert v.latest_run_id(rows) == "dq-intraday-20261129T050000-cccccc"
    assert v.latest_run_id([]) is None
    assert len(v.rows_of_run(rows, "dq-tables-20261129T010000-aaaaaa")) == 2


def test_latest_run_without_run_ts_uses_run_id(v):
    rows = [{"run_id": "ml-20261120T000000-aaaaaa"}, {"run_id": "ml-20261128T000000-bbbbbb"}]
    assert v.latest_run_id(rows) == "ml-20261128T000000-bbbbbb"


# ---------------------------------------------------------------- DQ


def test_dq_run_kind(v):
    assert v.dq_run_kind("dq-intraday-20261129T000000-abcdef") == "nến phút"
    assert v.dq_run_kind("dq-tables-20261129T000000-abcdef") == "bảng batch"
    assert v.dq_run_kind("thu-cong") == "khác"


def test_dq_roles_and_summary(v):
    rows = [
        {"check_name": "intraday_thin_day_share", "threshold": 0.01, "passed": True},
        {"check_name": "intraday_thin_day_share__all_data", "threshold": 0.01, "passed": False},
        {"check_name": "intraday_days_missing", "threshold": None, "passed": True},
        {"check_name": "daily_ohlcv_non_positive_price", "threshold": 0.0, "passed": False},
        {"check_name": "x__excl_known_periods", "threshold": 0.5, "passed": True},
        {"check_name": "nan_threshold", "threshold": float("nan"), "passed": True},
    ]
    assert v.dq_check_role("a__all_data", 0.01) == "tham khảo"
    assert v.dq_check_role("a", None) == "chỉ đo"
    assert v.dq_check_role("a", 0.0) == "có ngưỡng"  # ngưỡng 0 vẫn là có ngưỡng
    assert v.dq_summary(rows) == {
        "có ngưỡng đạt": 1,
        "có ngưỡng không đạt": 1,
        "chỉ đo": 2,
        "tham khảo": 2,
        "tổng": 6,
    }


def test_check_history_sorted(v):
    rows = [
        {"run_id": "b", "table_name": "t", "check_name": "c", "run_ts": datetime(2026, 11, 29)},
        {"run_id": "a", "table_name": "t", "check_name": "c", "run_ts": datetime(2026, 11, 20)},
        {"run_id": "a", "table_name": "t", "check_name": "other", "run_ts": datetime(2026, 11, 20)},
        {"run_id": "a", "table_name": "u", "check_name": "c", "run_ts": datetime(2026, 11, 20)},
    ]
    assert [r["run_id"] for r in v.check_history(rows, "t", "c")] == ["a", "b"]


# ---------------------------------------------------------------- ML


def test_split_model(v):
    assert v.split_model("logreg@validation") == ("logreg", "validation")
    assert v.split_model("logreg@test") == ("logreg", "test")
    assert v.split_model("persistence") == ("persistence", "")
    assert v.split_model("a@b@test") == ("a@b", "test")  # tách ở '@' cuối


def _ml_rows():
    def r(sc, model, acc, f1, auc):
        return {
            "run_id": "ml-1",
            "scenario": sc,
            "model": model,
            "accuracy": acc,
            "f1_macro": f1,
            "auc": auc,
        }

    return [
        r("leak_same_day_macro", "logreg@test", 0.51, 0.50, 0.52),
        r("clean", "logreg@validation", 0.52, 0.50, 0.53),
        r("clean", "logreg@test", 0.53, 0.51, 0.54),
        r("leak_same_day_macro", "logreg@validation", 0.54, 0.52, None),
        r("clean", "majority@test", 0.50, 0.33, 0.50),
        r("leak_random_split", "majority@test", 0.49, 0.33, 0.50),
        r("leak_global_scaling", "logreg@test", 0.53, 0.51, 0.54),
        r("leak_random_split", "persistence@test", 0.5, 0.5, 0.5),  # không có bản sạch tương ứng
    ]


def test_ml_long_adds_split_and_orders(v):
    out = v.ml_long(_ml_rows())
    assert [(r["scenario"], r["model_name"], r["split"]) for r in out[:3]] == [
        ("clean", "logreg", "validation"),
        ("clean", "logreg", "test"),
        ("clean", "majority", "test"),
    ]
    assert out[-1]["scenario"] == "leak_global_scaling"
    assert all("model" in r for r in out)  # giữ cột gốc


def test_ml_deltas(v):
    deltas = v.ml_deltas(v.ml_long(_ml_rows()))
    by = {(x["scenario"], x["model_name"], x["split"]): x for x in deltas}
    assert ("clean", "logreg", "test") not in by
    sd_val = by[("leak_same_day_macro", "logreg", "validation")]
    assert sd_val["delta_accuracy"] == pytest.approx(0.02)
    assert sd_val["delta_auc"] is None  # metric rò rỉ None
    sd_test = by[("leak_same_day_macro", "logreg", "test")]
    assert sd_test["delta_accuracy"] == pytest.approx(-0.02)
    assert by[("leak_global_scaling", "logreg", "test")]["delta_f1_macro"] == pytest.approx(0)
    pers = by[("leak_random_split", "persistence", "test")]
    assert pers["delta_accuracy"] is None and pers["delta_auc"] is None


def test_fmt_num(v):
    assert v.fmt_num(1234567.891, 2) == "1.234.567,89"
    assert v.fmt_num(-942361) == "-942.361"
    assert v.fmt_num(None) == "—"
    assert v.fmt_num(float("nan")) == "—"


def test_display_cell_and_rows(v):
    assert v.display_cell(None) == ""
    assert v.display_cell(float("nan")) == ""
    assert v.display_cell(942361.0) == "942.361"
    assert v.display_cell(942361) == "942.361"
    assert v.display_cell(23.256) == "23,26"
    assert v.display_cell("có") == "có"
    assert v.display_cell(True) is True
    rows = v.display_rows([{"a": 1.5, "b": None}, {"a": 2}], ["a", "b"])
    assert rows == [{"a": "1,50", "b": ""}, {"a": "2", "b": ""}]


# ---------------------------------------------------------------- data.py (curated)


def test_features_filters_no_partition_columns(d):
    day = date(2026, 11, 27)
    assert d.features_filters(day, day) == [
        ("trade_date", ">=", day),
        ("trade_date", "<=", day),
    ]
    assert d.features_filters() is None
    assert d.features_filters(symbols=["VNM"]) == [("symbol", "in", ["VNM"])]


def test_is_data_file(d):
    assert d.is_data_file("/part-00000-abc.snappy.parquet")
    assert not d.is_data_file("/_SUCCESS")
    assert not d.is_data_file("/_spark_metadata/0")
    assert not d.is_data_file("/.part-0.parquet.crc")
    assert not d.is_data_file("/_tmp/part-0.parquet")
    assert not d.is_data_file("")


def test_curated_tables_match_contract(d):
    contracts = pytest.importorskip("stocklake.contracts")
    for name, (date_col, has_run) in d.CURATED_TABLES.items():
        cols = [c.name for c in contracts.get_schema("curated", name).columns]
        assert date_col in cols
        assert ("run_id" in cols) == has_run
    assert d.MARKET_COLUMNS == [
        c.name for c in contracts.get_schema("curated", "market_daily").columns
    ]
    assert d.ML_COLUMNS == [c.name for c in contracts.get_schema("curated", "ml_results").columns]
    assert d.DQ_COLUMNS == [c.name for c in contracts.get_schema("curated", "dq_report").columns]
    guard = contracts.get_schema("curated", "ml_leakage_guard")
    assert d.ML_GUARD_COLUMNS == [c.name for c in guard.columns]
