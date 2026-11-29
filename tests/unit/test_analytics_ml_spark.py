"""Bước MODEL (Spark local, tmp_path): 4 kịch bản, ml_results, chặn rò rỉ, lặp lại y hệt."""

import datetime as dt
import math
import random

import pytest

from stocklake.contracts import available_at, get_schema, to_spark

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")

SYMBOLS = ("AAA", "BBB", "CCC")
SESSIONS = 420
START = dt.date(2023, 1, 1)
MACRO_SERIES = ("^TNX", "DX-Y.NYB", "BZ=F", "^GSPC", "^VIX", "VND=X")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[2]")
        .appName("test_analytics_ml")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


def _write(spark, layer, name, rows, base):
    from pyspark.sql import types as T

    schema = get_schema(layer, name)
    st = T.StructType([T.StructField(f.name, f.dataType, True) for f in to_spark(schema).fields])
    data = [tuple(r.get(c) for c in schema.column_names) for r in rows]
    spark.createDataFrame(data, st).write.mode("overwrite").parquet(f"{base}/{layer}/{name}")


def trade_dates():
    # Cách 2 ngày lịch: ~183 phiên 2023 (train), ~183 phiên 2024 (validation), ~54 phiên 2025.
    return [START + dt.timedelta(days=2 * i) for i in range(SESSIONS)]


def feature_rows(late_row=False):
    rng = random.Random(7)
    rng_sp = random.Random(13)  # rng riêng: không đổi chuỗi ngẫu nhiên của các feature cũ
    rows = []
    ds = trade_dates()
    for s in SYMBOLS:
        for i, d in enumerate(ds):
            x = rng.gauss(0.0, 0.03)
            label = 1 if x + rng.gauss(0.0, 0.02) > 0 else 0  # nhãn dự đoán được một phần từ ret_5d
            rows.append(
                {
                    "symbol": s,
                    "trade_date": d,
                    "ret_1d": rng.gauss(0.0, 0.01) if i >= 1 else None,
                    "ret_5d": x if i >= 5 else None,
                    "ret_20d": rng.gauss(0.0, 0.05) if i >= 20 else None,
                    "vol_20d": abs(rng.gauss(0.02, 0.005)) if i >= 20 else None,
                    "volume_ratio_20d": abs(rng.gauss(1.0, 0.3)) if i >= 20 else None,
                    # thiếu có cấu trúc ở đầu lịch sử (~30% dòng)
                    "foreign_net_5d": rng.gauss(0.0, 1e9) if i >= 126 else None,
                    "macro_vol_20d": abs(rng.gauss(0.01, 0.003)) if i >= 10 else None,
                    "sp500_ret_1d": rng_sp.gauss(0.0, 0.01) if i >= 1 else None,
                    "feature_available_at": available_at.daily_bar(d),  # == t 15:30: hợp lệ
                    "label_up_t5": label if i < len(ds) - 5 else None,
                }
            )
    if late_row:
        rows[300]["feature_available_at"] = available_at.daily_bar(rows[300]["trade_date"]) + (
            dt.timedelta(minutes=30)
        )
    return rows


def macro_rows(series=MACRO_SERIES):
    """Chuỗi yahoo, quan sát MỖI ngày lịch (cả ngày giao dịch): phiên D có lúc D+1 08:00 VN,
    nên as-of theo obs_date <= t dùng quan sát chưa có lúc t 15:30."""
    rng = random.Random(11)
    first, last = START - dt.timedelta(days=60), trade_dates()[-1]
    rows = []
    for sid in series:
        v, d = 100.0, first
        while d <= last:
            v *= math.exp(rng.gauss(0.0, 0.01))
            rows.append(
                {
                    "series_id": sid,
                    "obs_date": d,
                    "value": v,
                    "available_at": available_at.macro_yfinance(d),
                }
            )
            d += dt.timedelta(days=1)
    return rows


def build_fixture(spark, base, late_row=False, series=MACRO_SERIES):
    _write(spark, "curated", "symbol_daily_features", feature_rows(late_row), base)
    _write(spark, "clean", "macro_daily", macro_rows(series), base)


def _metrics(res):
    out = {}
    for sc, r in res["results"].items():
        for m, by_split in r["metrics"].items():
            for split, v in by_split.items():
                out[(sc, m, split)] = (v["rows"], v["accuracy"], v["f1_macro"], v["auc"])
    return out


@pytest.fixture(scope="module")
def first_run(spark, tmp_path_factory):
    from stocklake.analytics.ml import run_train_model

    base = f"file://{tmp_path_factory.mktemp('ml')}"
    build_fixture(spark, base)
    res = run_train_model(spark, base=base, lock_fs=False, write=True, seed=42)
    return base, res


def test_all_scenarios_write_contract_schema(spark, first_run):
    from stocklake.analytics.ml import MODELS, SCENARIOS

    base, res = first_run
    assert res["ok"], res["error"]
    assert res["scenarios"] == list(SCENARIOS)
    assert res["dataset"]["rows_label_null_dropped"] == 5 * len(SYMBOLS)
    df = spark.read.parquet(f"{base}/curated/ml_results")
    contract = to_spark(get_schema("curated", "ml_results"))
    assert [(f.name, f.dataType) for f in df.schema.fields] == [
        (f.name, f.dataType) for f in contract.fields
    ]
    rows = df.collect()
    assert len(rows) == len(SCENARIOS) * len(MODELS) * 2 == res["ml_results"]["rows"]
    assert {r["run_id"] for r in rows} == {res["run_id"]}
    assert {r["scenario"] for r in rows} == set(SCENARIOS)
    assert {r["model"] for r in rows} == {
        f"{m}@{s}" for m in MODELS for s in ("validation", "test")
    }
    for r in rows:
        for c in ("accuracy", "f1_macro", "auc"):
            assert r[c] is not None and 0.0 <= r[c] <= 1.0, (r, c)
        if r["model"].startswith("majority@"):
            assert r["auc"] == 0.5
    clean = {r["model"]: r for r in rows if r["scenario"] == "clean"}
    assert clean["logreg@validation"]["train_end"] <= dt.date(2023, 12, 31)
    assert clean["logreg@validation"]["test_start"] >= dt.date(2024, 1, 1)
    assert clean["logreg@validation"]["test_end"] <= dt.date(2024, 12, 31)
    assert clean["logreg@test"]["test_start"] >= dt.date(2025, 1, 1)


def test_metrics_guards_and_model_details(first_run):
    _, res = first_run
    r = res["results"]
    assert r["clean"]["guard"]["violations"] == 0
    assert r["leak_random_split"]["guard"]["violations"] == 0
    assert r["leak_global_scaling"]["guard"]["violations"] == 0
    sd = r["leak_same_day_macro"]["guard"]
    assert sd["rows_using_unavailable_macro"] > 0 and sd["violations"] > 0
    # cả 2 biến thể đều dùng phiên Mỹ ngày t (chỉ có lúc t+1 08:00 VN)
    assert sd["rows_using_unavailable_macro_vol"] > 0
    assert sd["rows_using_unavailable_sp500"] > 0
    assert sd["rows_with_same_day_sp500"] > 0
    assert sd["expected_violations"] is True
    # nhãn phụ thuộc ret_5d: LR sạch tốt hơn đoán mò trên validation
    assert r["clean"]["metrics"]["logreg"]["validation"]["auc"] > 0.6
    assert set(r["clean"]["coefficients"]) == {
        "ret_1d",
        "ret_5d",
        "ret_20d",
        "vol_20d",
        "volume_ratio_20d",
        "foreign_net_5d",
        "macro_vol_20d",
        "sp500_ret_1d",
        "foreign_net_5d_missing",
    }
    assert r["clean"]["coefficients"]["ret_5d"] > 0
    sd_coef = r["leak_same_day_macro"]["coefficients"]
    assert "macro_vol_20d_same_day" in sd_coef and "sp500_ret_1d_same_day" in sd_coef
    assert "macro_vol_20d" not in sd_coef and "sp500_ret_1d" not in sd_coef
    assert r["leak_global_scaling"]["stats_fitted_on"] == "train+validation+test"
    # chia ngẫu nhiên: train trải qua cả 2024-2025
    assert r["leak_random_split"]["train"]["end"] > "2024-12-31"
    assert r["clean"]["train"]["end"] <= "2023-12-31"
    for sc in r.values():
        for by_split in sc["metrics"].values():
            for v in by_split.values():
                assert 0.0 <= v["positive_share"] <= 1.0
                assert 0.0 <= v["accuracy"] <= 1.0 and 0.0 <= v["f1_macro"] <= 1.0


def test_same_seed_same_results_and_no_write(spark, first_run):
    from stocklake.analytics.ml import run_train_model

    base, res = first_run
    again = run_train_model(spark, base=base, lock_fs=False, write=False, seed=42)
    assert again["ok"] and again["run_id"] != res["run_id"]
    assert again["ml_results"]["written"] is False
    a, b = _metrics(res), _metrics(again)
    assert a.keys() == b.keys()
    for k in a:
        assert a[k][0] == b[k][0], k
        assert a[k][1:] == pytest.approx(b[k][1:], rel=1e-9, abs=1e-12), k
    assert (
        again["results"]["clean"]["imputation_medians"]
        == res["results"]["clean"]["imputation_medians"]
    )
    # --no-write: bảng không có thêm dòng nào
    assert spark.read.parquet(f"{base}/curated/ml_results").count() == res["ml_results"]["rows"]


def test_clean_guard_failure_writes_nothing(spark, tmp_path):
    from stocklake.analytics.ml import run_train_model

    base = f"file://{tmp_path}"
    build_fixture(spark, base, late_row=True)
    res = run_train_model(spark, ["clean"], base=base, lock_fs=False, write=True)
    assert res["ok"] is False and "Chặn rò rỉ" in res["error"]
    assert res["guard"]["curated"]["violations"] == 1
    assert res["results"] == {}
    assert not (tmp_path / "curated" / "ml_results").exists()


def test_sp500_same_day_variant_values(spark):
    from stocklake.analytics.curated.symbol_features import sp500_ret_state
    from stocklake.analytics.ml.train import sp500_asof_obs_date

    ds = [dt.date(2026, 1, 5) + dt.timedelta(days=i) for i in range(4)]
    v = [100.0, 102.0, 99.0, 105.0]
    macro = spark.createDataFrame(
        [("^GSPC", d, v[j], available_at.macro_yfinance(d)) for j, d in enumerate(ds)]
        + [("^VIX", d, 1e6, available_at.macro_yfinance(d)) for d in ds],
        "series_id string, obs_date date, value double, available_at timestamp",
    )
    dates = spark.createDataFrame([(d,) for d in ds], "trade_date date")
    out = {r["trade_date"]: r for r in sp500_asof_obs_date(sp500_ret_state(macro), dates).collect()}
    assert out[ds[0]]["sp500_ret_1d_same_day"] is None  # chưa có quan sát trước
    assert out[ds[0]]["sp500_avail_same_day"] is None
    for i in (1, 2, 3):
        # phiên Mỹ CÙNG ngày lịch t, có lúc t+1 08:00 VN > t 15:30 (rò rỉ)
        assert out[ds[i]]["sp500_ret_1d_same_day"] == pytest.approx(v[i] / v[i - 1] - 1)
        avail = out[ds[i]]["sp500_avail_same_day"].astimezone(dt.timezone.utc)
        assert avail == available_at.macro_yfinance(ds[i]) > available_at.daily_bar(ds[i])


def test_same_day_guard_catches_sp500_alone(spark, tmp_path):
    """Chỉ có ^GSPC: biến thể độ biến động null (thiếu 5 chuỗi), bộ kiểm vẫn bắt được S&P."""
    from stocklake.analytics.ml import run_train_model

    base = f"file://{tmp_path}"
    build_fixture(spark, base, series=("^GSPC",))
    res = run_train_model(
        spark, ["clean", "leak_same_day_macro"], base=base, lock_fs=False, write=False
    )
    assert res["ok"], res["error"]
    assert res["guard"]["curated"]["violations"] == 0
    g = res["guard"]["same_day"]
    assert g["rows_with_same_day_macro"] == 0
    assert g["rows_using_unavailable_macro_vol"] == 0
    assert g["rows_using_unavailable_sp500"] > 0
    assert g["rows_using_unavailable_macro"] == g["rows_using_unavailable_sp500"]
    assert g["violations"] > 0
    assert res["results"]["clean"]["guard"]["violations"] == 0
    assert res["results"]["leak_same_day_macro"]["guard"]["rows_using_unavailable_sp500"] > 0
