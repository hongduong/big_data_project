"""Phần thuần của bước MODEL (stocklake.analytics.ml.spec): không cần Spark."""

import datetime as dt
import subprocess
import sys

import pytest

from stocklake.analytics.ml import spec
from stocklake.contracts import get_schema


def test_time_split_boundaries():
    assert spec.time_split(dt.date(2015, 1, 5)) == "train"
    assert spec.time_split(dt.date(2023, 12, 31)) == "train"
    assert spec.time_split(dt.date(2024, 1, 1)) == "validation"
    assert spec.time_split(dt.date(2024, 12, 31)) == "validation"
    assert spec.time_split(dt.date(2025, 1, 1)) == "test"
    assert spec.time_split(dt.date(2026, 11, 27)) == "test"
    assert spec.TRAIN_END < spec.VALIDATION_START <= spec.VALIDATION_END < spec.TEST_START


def test_random_split_keeps_time_split_proportions():
    b = spec.random_split_bounds(70, 20, 10)
    assert b == pytest.approx((0.7, 0.9))
    assert spec.random_split(0.0, b) == "train"
    assert spec.random_split(0.6999, b) == "train"
    assert spec.random_split(0.7, b) == "validation"
    assert spec.random_split(0.9, b) == "test"
    with pytest.raises(ValueError):
        spec.random_split_bounds(0, 0, 0)


def test_parse_scenarios():
    assert spec.parse_scenarios(None) == spec.SCENARIOS
    assert spec.parse_scenarios(" ") == spec.SCENARIOS
    assert len(spec.SCENARIOS) == 4 and spec.SCENARIOS[0] == "clean"
    # thứ tự theo SCENARIOS, bỏ trùng và khoảng trắng
    assert spec.parse_scenarios("leak_global_scaling, clean,clean") == (
        "clean",
        "leak_global_scaling",
    )
    with pytest.raises(ValueError, match="leak_x"):
        spec.parse_scenarios("clean,leak_x")


def test_scenario_features_and_split_column():
    assert spec.scenario_features("clean") == spec.FEATURES
    sd = spec.scenario_features("leak_same_day_macro")
    assert "macro_vol_20d" not in sd and spec.MACRO_SAME_DAY in sd
    assert "sp500_ret_1d" not in sd and spec.SP500_SAME_DAY in sd
    assert len(sd) == len(spec.FEATURES) == 8
    # biến thể đứng đúng vị trí của feature gốc, các feature khác giữ nguyên
    for c, v in zip(spec.FEATURES, sd, strict=True):
        assert v == spec.SAME_DAY_VARIANTS.get(c, c)
    for sc in ("clean", "leak_random_split", "leak_global_scaling"):
        assert "sp500_ret_1d" in spec.scenario_features(sc)
    assert spec.split_column("leak_random_split") == "rsplit"
    assert {spec.split_column(s) for s in spec.SCENARIOS if s != "leak_random_split"} == {"split"}


def test_confusion_metrics_basic():
    m = spec.confusion_metrics(tp=3, fp=1, fn=2, tn=4)
    assert m["rows"] == 10 and m["positives"] == 5
    assert m["accuracy"] == pytest.approx(0.7)
    f1_pos = 2 * 3 / (2 * 3 + 1 + 2)
    f1_neg = 2 * 4 / (2 * 4 + 2 + 1)
    assert m["f1_macro"] == pytest.approx((f1_pos + f1_neg) / 2)
    assert m["positive_share"] == pytest.approx(0.5)


def test_confusion_metrics_never_predicted_class_has_f1_zero():
    # luôn dự đoán 1 (lớp 0 không bao giờ được dự đoán)
    m = spec.confusion_metrics(tp=6, fp=4, fn=0, tn=0)
    assert m["f1_neg"] == 0.0
    assert m["f1_pos"] == pytest.approx(12 / 16)
    assert m["f1_macro"] == pytest.approx(12 / 16 / 2)
    assert m["accuracy"] == pytest.approx(0.6)
    empty = spec.confusion_metrics(0, 0, 0, 0)
    assert empty["accuracy"] is None and empty["f1_macro"] is None


def test_majority_and_persistence_rules():
    assert spec.majority_class(46, 100) == 0
    assert spec.majority_class(51, 100) == 1
    assert spec.majority_class(50, 100) == 0  # hoà -> 0
    assert spec.persistence_prediction(0.02, 0) == 1
    assert spec.persistence_prediction(0.0, 1) == 0
    assert spec.persistence_prediction(-0.01, 1) == 0
    assert spec.persistence_prediction(None, 1) == 1
    assert spec.persistence_prediction(None, 0) == 0
    assert spec.persistence_score(None) == 0.0
    assert spec.persistence_score(-0.3) == -0.3


def test_label_and_null_rules_are_documented():
    assert "label_up_t5 null" in spec.LABEL_RULE and "bị loại" in spec.LABEL_RULE
    assert "15:30" in spec.LABEL_RULE
    for word in ("trung vị", "train", "foreign_net_5d_missing", "StandardScaler"):
        assert word in spec.NULL_RULE
    assert spec.HYPER_PARAMS["threshold"] == 0.5
    assert spec.HYPER_PARAMS["standardization"] is False


def test_ml_result_rows_match_contract():
    schema = get_schema("curated", "ml_results")
    d = dt.date
    split = {
        "rows": 10,
        "accuracy": 0.6,
        "f1_macro": 0.5,
        "auc": 0.55,
        "start": d(2024, 1, 2),
        "end": d(2024, 12, 31),
    }
    empty = {**split, "rows": 0}
    res = {
        "train": {"start": d(2015, 1, 5), "end": d(2023, 12, 29)},
        "metrics": {m: {"validation": split, "test": empty} for m in spec.MODELS},
    }
    rows = spec.ml_result_rows("run-1", {"clean": res, "leak_random_split": res})
    assert len(rows) == 2 * len(spec.MODELS)  # test rỗng -> bỏ
    assert all(len(r) == len(schema.column_names) for r in rows)
    assert rows[0] == (
        "run-1",
        "clean",
        "logreg@validation",
        0.6,
        0.5,
        0.55,
        d(2015, 1, 5),
        d(2023, 12, 29),
        d(2024, 1, 2),
        d(2024, 12, 31),
    )
    keys = {(r[0], r[1], r[2]) for r in rows}
    assert len(keys) == len(rows)  # khoá chính (run_id, scenario, model) không trùng
    assert tuple(schema.primary_key) == ("run_id", "scenario", "model")


def test_ml_package_imports_without_heavy_deps():
    code = (
        "import sys\n"
        "from stocklake.analytics.ml import run_train_model, parse_scenarios, SCENARIOS\n"
        "import stocklake.analytics.ml.train\n"
        "assert callable(run_train_model)\n"
        "bad = [m for m in ('pyspark', 'numpy', 'pandas', 'pyarrow') if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def test_guard_rows_match_contract():
    schema = get_schema("curated", "ml_leakage_guard")
    ts = dt.datetime(2026, 11, 30, tzinfo=dt.timezone.utc)
    cur = {"rule": "r1", "rows_checked": 100, "violations": 0, "expected_violations": False}
    sd = {
        "rule": "r2",
        "rows_checked": 100,
        "violations": 90,
        "rows_using_unavailable_macro": 90,
        "rows_using_unavailable_macro_vol": 80,
        "rows_using_unavailable_sp500": 70,
        "expected_violations": True,
    }
    res = {"clean": {"guard": cur}, "leak_same_day_macro": {"guard": sd}, "leak_random_split": {}}
    rows = spec.guard_rows("run-1", res, ts)
    assert [r[1] for r in rows] == ["clean", "leak_same_day_macro"]
    assert all(len(r) == len(schema.column_names) for r in rows)
    assert rows[0] == ("run-1", "clean", "r1", 100, 0, None, None, None, False, ts)
    assert rows[1] == ("run-1", "leak_same_day_macro", "r2", 100, 90, 90, 80, 70, True, ts)
    assert tuple(schema.primary_key) == ("run_id", "scenario")
