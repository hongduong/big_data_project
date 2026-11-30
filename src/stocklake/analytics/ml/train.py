"""curated/symbol_daily_features -> curated/ml_results: Logistic Regression T+5, baseline ngây thơ
và leakage test (Planning mục 5(d)). pyspark / pyspark.ml chỉ import bên trong hàm.

Luồng một lần chạy (một `run_id`):
1. Đọc curated symbol_daily_features, bỏ dòng label null, NaN -> null, gắn `split` theo thời gian
   (train <= 2023-12-31, validation = 2024, test >= 2025-01-01). Nếu có kịch bản
   `leak_same_day_macro`: đọc clean macro_daily dưới khoá đọc `clean.macro_daily` (persist + đếm
   trong khoá), tính biến thể macro_vol_20d và sp500_ret_1d as-of theo obs_date <= t và nối theo
   trade_date.
   Bảng đã ghép được persist MỘT lần (MEMORY_AND_DISK); mọi kịch bản đọc từ bản này.
2. Chặn rò rỉ: một phép gộp đếm dòng có feature_available_at null hoặc > t 15:30 giờ VN; với
   kịch bản same-day thêm số dòng dùng quan sát vĩ mô (độ biến động hoặc S&P 500) chưa có
   (available_at > t 15:30). Kịch bản
   `clean` được chọn mà có vi phạm -> `ok` false, không train, không ghi.
3. Mỗi kịch bản chạy riêng: điền trung vị + cờ thiếu foreign_net_5d, StandardScaler, LR với siêu
   tham số cố định (`spec.HYPER_PARAMS`), baseline majority và persistence; chỉ số trên validation
   và test bằng phép gộp Spark (bảng nhầm lẫn) và BinaryClassificationEvaluator (AUC).
4. Nối (append) các dòng vào curated/ml_results (khoá chính có run_id, giống dq_report), một file
   mỗi lần chạy; trả dict JSON-serialisable.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from stocklake.analytics._common import (
    PREDICTION_TIME_VN,
    MissingCleanTable,
    clean_read_locks,
    jsonable,
    prediction_ts_col,
    read_table,
    waited_s,
)
from stocklake.analytics.curated.symbol_features import (
    MACRO_SERIES,
    SP500_SERIES,
    macro_series_state,
    sp500_ret_state,
)
from stocklake.analytics.ml.spec import (
    DEFAULT_SEED,
    EVAL_SPLITS,
    FEATURES,
    HYPER_PARAMS,
    LABEL,
    LABEL_RULE,
    MACRO_SAME_DAY,
    MEDIAN_ACCURACY,
    MISSING_FLAG,
    MISSING_FLAG_SOURCE,
    MODELS,
    NULL_RULE,
    SCENARIO_DOC,
    SCENARIOS,
    SP500_SAME_DAY,
    SPLITS,
    TEST_START,
    TRAIN_END,
    VALIDATION_END,
    VALIDATION_START,
    confusion_metrics,
    guard_rows,
    majority_class,
    ml_result_rows,
    parse_scenarios,
    random_split_bounds,
    scenario_features,
    split_column,
)
from stocklake.common.logging import get_logger
from stocklake.contracts import get_schema, table_path, to_spark
from stocklake.contracts.paths import DATA_BASE

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

log = get_logger(__name__)

ML_RESULTS = get_schema("curated", "ml_results")
ML_GUARD = get_schema("curated", "ml_leakage_guard")
MACRO_AVAIL_SAME_DAY = "macro_avail_same_day"
SP500_AVAIL_SAME_DAY = "sp500_avail_same_day"
RANDOM_BUCKETS = 1_000_000


class MissingCuratedTable(RuntimeError):
    """Chưa có curated/symbol_daily_features (chạy build_curated trước)."""


# ---------------------------------------------------------------- dựng dữ liệu


def macro_asof_obs_date(state: DataFrame, dates: DataFrame) -> DataFrame:
    """Biến thể RÒ RỈ của macro_vol_20d: as-of theo obs_date <= t (không theo available_at).

    `state`: kết quả `macro_series_state` của builder (series_id, obs_date, std20, avail20).
    Mỗi trade_date của `dates` lấy, theo từng chuỗi, trạng thái tại quan sát có obs_date lớn
    nhất <= t (phiên Mỹ cùng ngày lịch D được dùng dù chỉ có lúc D+1 08:00 VN). Trả trade_date,
    macro_vol_20d_same_day (trung bình std20 của 6 chuỗi, null nếu thiếu chuỗi nào) và
    macro_avail_same_day (max available_at THẬT của các quan sát đã dùng).

    Viết lại bước as-of ở đây vì `macro_by_date` của builder cố định so trên avail20 và không trả
    available_at thật của quan sát đã chọn; phần tính std20 dùng lại `macro_series_state`.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    series = state.sparkSession.createDataFrame([(s,) for s in MACRO_SERIES], "series_id string")
    d = (
        dates.select("trade_date")
        .distinct()
        .crossJoin(series)
        .select("series_id", "trade_date", F.col("trade_date").alias("_d"), F.lit(1).alias("_k"))
    )
    s = state.select(
        "series_id",
        F.col("obs_date").alias("_d"),
        F.lit(0).alias("_k"),
        F.struct("obs_date", "std20", "avail20").alias("_m"),
    )
    # Cùng ngày: quan sát (_k = 0) đứng trước ngày giao dịch -> obs_date == t được dùng (<=).
    w = (
        Window.partitionBy("series_id")
        .orderBy("_d", "_k")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    u = d.unionByName(s, allowMissingColumns=True)
    u = u.withColumn("_asof", F.last("_m", ignorenulls=True).over(w)).filter(F.col("_k") == 1)
    n_ok = F.count(F.col("_asof.std20"))
    full = n_ok == len(MACRO_SERIES)
    return u.groupBy("trade_date").agg(
        F.when(full, F.avg(F.col("_asof.std20"))).alias(MACRO_SAME_DAY),
        F.when(full, F.max(F.col("_asof.avail20"))).alias(MACRO_AVAIL_SAME_DAY),
    )


def sp500_asof_obs_date(state: DataFrame, dates: DataFrame) -> DataFrame:
    """Biến thể RÒ RỈ của sp500_ret_1d: as-of theo obs_date <= t (không theo available_at).

    `state`: kết quả `sp500_ret_state` của builder (series_id, obs_date, ret1, avail2). Mỗi
    trade_date của `dates` lấy dòng có obs_date lớn nhất <= t, tức phiên Mỹ cùng ngày lịch D
    (đóng cửa sau phiên VN ngày D, chỉ có lúc D+1 08:00 VN). Trả trade_date,
    sp500_ret_1d_same_day và sp500_avail_same_day (max available_at THẬT của 2 quan sát đã dùng;
    null khi lợi suất null).

    Viết lại bước as-of vì `sp500_by_date` của builder cố định so trên avail2.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    d = (
        dates.select("trade_date")
        .distinct()
        .select(
            F.lit(SP500_SERIES).alias("series_id"),
            "trade_date",
            F.col("trade_date").alias("_d"),
            F.lit(1).alias("_k"),
        )
    )
    s = state.select(
        "series_id",
        F.col("obs_date").alias("_d"),
        F.lit(0).alias("_k"),
        F.struct("obs_date", "ret1", "avail2").alias("_m"),
    )
    # Cùng ngày: quan sát (_k = 0) đứng trước ngày giao dịch -> obs_date == t được dùng (<=).
    w = (
        Window.partitionBy("series_id")
        .orderBy("_d", "_k")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    u = d.unionByName(s, allowMissingColumns=True)
    u = u.withColumn("_asof", F.last("_m", ignorenulls=True).over(w)).filter(F.col("_k") == 1)
    ret = F.col("_asof.ret1")
    return u.select(
        "trade_date",
        ret.alias(SP500_SAME_DAY),
        F.when(ret.isNotNull(), F.col("_asof.avail2")).alias(SP500_AVAIL_SAME_DAY),
    )


def labeled_features(raw: DataFrame) -> DataFrame:
    """Dòng có nhãn, feature NaN -> null, label double, cột `split` theo thời gian."""
    from pyspark.sql import functions as F

    feats = [
        F.when(F.isnan(c), F.lit(None)).otherwise(F.col(c)).cast("double").alias(c)
        for c in FEATURES
    ]
    td = F.col("trade_date")
    split = (
        F.when(td <= F.lit(TRAIN_END), "train")
        .when(td <= F.lit(VALIDATION_END), "validation")
        .otherwise("test")
    )
    return raw.filter(F.col(LABEL).isNotNull()).select(
        "symbol",
        "trade_date",
        *feats,
        "feature_available_at",
        F.col(LABEL).cast("double").alias("label"),
        split.alias("split"),
    )


def random_split_col(seed: int, bounds: tuple[float, float]) -> Column:
    """Chia ngẫu nhiên cố định: u = pmod(xxhash64(symbol, trade_date, seed), 1e6) / 1e6.

    Không phụ thuộc phân vùng hay thứ tự dòng (khác `rand(seed)`), nên lặp lại y hệt.
    """
    from pyspark.sql import functions as F

    h = F.xxhash64(F.col("symbol"), F.col("trade_date"), F.lit(int(seed)))
    u = F.pmod(h, F.lit(RANDOM_BUCKETS)).cast("double") / F.lit(float(RANDOM_BUCKETS))
    return (
        F.when(u < F.lit(bounds[0]), "train")
        .when(u < F.lit(bounds[1]), "validation")
        .otherwise("test")
    )


def split_summary(ds: DataFrame, col: str) -> dict[str, dict[str, Any]]:
    """Một phép gộp: số dòng, số dòng 1, ngày đầu/cuối theo từng tập của cột `col`."""
    from pyspark.sql import functions as F

    rows = (
        ds.groupBy(F.col(col).alias("_s"))
        .agg(
            F.count(F.lit(1)).alias("n"),
            F.sum("label").alias("pos"),
            F.min("trade_date").alias("start"),
            F.max("trade_date").alias("end"),
        )
        .collect()
    )
    out = {s: {"rows": 0, "positives": 0, "start": None, "end": None} for s in SPLITS}
    for r in rows:
        out[r["_s"]] = {
            "rows": int(r["n"]),
            "positives": int(r["pos"] or 0),
            "start": r["start"],
            "end": r["end"],
        }
    return out


def guard_counts(ds: DataFrame, same_day: bool) -> dict[str, Any]:
    """Một phép gộp trên mọi dòng có nhãn.

    - `curated`: dòng có feature_available_at null hoặc > t 15:30 VN (luật của clean,
      leak_random_split, leak_global_scaling).
    - `same_day` (khi có biến thể): availability hiệu dụng = greatest(feature_available_at,
      macro_avail_same_day, sp500_avail_same_day); kèm số dòng dùng quan sát vĩ mô chưa có lúc
      dự đoán (tổng và riêng từng biến thể).
    """
    from pyspark.sql import functions as F

    pred = prediction_ts_col("trade_date")
    fa = F.col("feature_available_at")
    bad = fa.isNull() | (fa > pred)
    aggs = [F.count(F.lit(1)).alias("n"), F.sum(F.when(bad, 1).otherwise(0)).alias("bad")]
    if same_day:
        ma = F.col(MACRO_AVAIL_SAME_DAY)
        sa = F.col(SP500_AVAIL_SAME_DAY)
        eff = F.greatest(fa, ma, sa)
        ma_late = F.coalesce(ma > pred, F.lit(False))
        sa_late = F.coalesce(sa > pred, F.lit(False))
        aggs += [
            F.sum(F.when(eff.isNull() | (eff > pred), 1).otherwise(0)).alias("bad_sd"),
            F.sum(F.when(ma_late | sa_late, 1).otherwise(0)).alias("unavail"),
            F.sum(F.when(ma_late, 1).otherwise(0)).alias("unavail_macro_vol"),
            F.sum(F.when(sa_late, 1).otherwise(0)).alias("unavail_sp500"),
            F.count(F.col(MACRO_SAME_DAY)).alias("sd_non_null"),
            F.count(F.col(SP500_SAME_DAY)).alias("sd_sp500_non_null"),
        ]
    r = ds.agg(*aggs).collect()[0]
    rule = f"feature_available_at <= trade_date {PREDICTION_TIME_VN:%H:%M} Asia/Ho_Chi_Minh"
    out: dict[str, Any] = {
        "curated": {"rule": rule, "rows_checked": int(r["n"]), "violations": int(r["bad"] or 0)}
    }
    if same_day:
        out["same_day"] = {
            "rule": (
                "greatest(feature_available_at, macro_avail_same_day, sp500_avail_same_day) "
                "<= t 15:30 VN"
            ),
            "rows_checked": int(r["n"]),
            "violations": int(r["bad_sd"] or 0),
            "rows_using_unavailable_macro": int(r["unavail"] or 0),
            "rows_using_unavailable_macro_vol": int(r["unavail_macro_vol"] or 0),
            "rows_using_unavailable_sp500": int(r["unavail_sp500"] or 0),
            "rows_with_same_day_macro": int(r["sd_non_null"] or 0),
            "rows_with_same_day_sp500": int(r["sd_sp500_non_null"] or 0),
        }
    return out


def scenario_guard(guards: dict[str, Any], scenario: str) -> dict[str, Any]:
    if scenario == "leak_same_day_macro":
        return {**guards["same_day"], "expected_violations": True}
    return {**guards["curated"], "expected_violations": False}


# ---------------------------------------------------------------- một kịch bản


def compute_medians(df: DataFrame, cols: Sequence[str]) -> dict[str, float | None]:
    """Trung vị xấp xỉ (bỏ null) của từng cột, một phép gộp."""
    from pyspark.sql import functions as F

    r = df.agg(
        *[F.percentile_approx(c, F.lit(0.5), F.lit(MEDIAN_ACCURACY)).alias(c) for c in cols]
    ).collect()[0]
    return {c: (None if r[c] is None else float(r[c])) for c in cols}


def _nan_none(v: float | None) -> float | None:
    if v is None or v != v:
        return None
    return float(v)


def run_scenario(
    ds: DataFrame,
    scenario: str,
    split_info: dict[str, dict[str, Any]],
    guard: dict[str, Any],
) -> dict[str, Any]:
    """Fit và đánh giá một kịch bản trên bảng đã ghép `ds` (đã có cột `split` và `rsplit`)."""
    from pyspark import StorageLevel
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.feature import StandardScaler, VectorAssembler
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    feats = scenario_features(scenario)
    scol = split_column(scenario)
    train = split_info["train"]
    if not train["rows"]:
        raise ValueError(f"Kịch bản {scenario}: tập train rỗng")
    majority = majority_class(train["positives"], train["rows"])

    base = ds.select(
        F.col(scol).alias("_split"),
        "label",
        F.col("ret_5d").alias("_ret5_raw"),
        *feats,
        F.when(F.col(MISSING_FLAG_SOURCE).isNull(), 1.0).otherwise(0.0).alias(MISSING_FLAG),
    )
    is_train = F.col("_split") == "train"
    fit_rows = base if scenario == "leak_global_scaling" else base.filter(is_train)
    medians = compute_medians(fit_rows, feats)
    fill = {c: (0.0 if m is None else m) for c, m in medians.items()}
    filled = base.select(
        "_split",
        "label",
        "_ret5_raw",
        *[F.coalesce(F.col(c), F.lit(fill[c])).alias(c) for c in feats],
        MISSING_FLAG,
    )
    vec_cols = [*feats, MISSING_FLAG]
    assembled = VectorAssembler(
        inputCols=vec_cols, outputCol="_raw", handleInvalid="error"
    ).transform(filled)
    fit_assembled = assembled if scenario == "leak_global_scaling" else assembled.filter(is_train)
    scaler = StandardScaler(inputCol="_raw", outputCol="features", withMean=True, withStd=True).fit(
        fit_assembled
    )
    scaled = scaler.transform(assembled)
    t_prep = time.monotonic()

    lr = LogisticRegression(featuresCol="features", labelCol="label", **HYPER_PARAMS)
    model = lr.fit(scaled.filter(is_train).select("label", "features"))
    t_fit = time.monotonic()

    persist_pred = (
        F.when(F.col("_ret5_raw").isNull(), F.lit(float(majority)))
        .when(F.col("_ret5_raw") > 0, 1.0)
        .otherwise(0.0)
    )
    scored = (
        model.transform(scaled.filter(F.col("_split").isin(*EVAL_SPLITS)))
        .select(
            "_split",
            "label",
            "probability",
            F.col("prediction").alias("_p_logreg"),
            persist_pred.alias("_p_persistence"),
            F.coalesce(F.col("_ret5_raw"), F.lit(0.0)).alias("_score_persistence"),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    try:
        y = F.col("label") == 1.0
        aggs = [F.count(F.lit(1)).alias("n"), F.sum("label").alias("pos")]
        for m in ("logreg", "persistence"):
            p = F.col(f"_p_{m}") == 1.0
            for name, cond in (("tp", y & p), ("fp", ~y & p), ("fn", y & ~p), ("tn", ~y & ~p)):
                aggs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(f"{m}_{name}"))
        conf = {r["_split"]: r for r in scored.groupBy("_split").agg(*aggs).collect()}

        def evaluator(score_col: str) -> Any:
            return BinaryClassificationEvaluator(
                labelCol="label", rawPredictionCol=score_col, metricName="areaUnderROC"
            )

        metrics: dict[str, dict[str, Any]] = {m: {} for m in MODELS}
        for split in EVAL_SPLITS:
            info = split_info[split]
            r = conf.get(split)
            n = int(r["n"]) if r else 0
            pos = int(r["pos"] or 0) if r else 0
            two_classes = 0 < pos < n
            sub = scored.filter(F.col("_split") == split)
            for m in MODELS:
                if not n:
                    cm = confusion_metrics(0, 0, 0, 0)
                elif m == "majority":
                    cm = (
                        confusion_metrics(pos, n - pos, 0, 0)
                        if majority == 1
                        else confusion_metrics(0, 0, pos, n - pos)
                    )
                else:
                    cm = confusion_metrics(
                        int(r[f"{m}_tp"]), int(r[f"{m}_fp"]), int(r[f"{m}_fn"]), int(r[f"{m}_tn"])
                    )
                if not n:
                    auc = None
                elif m == "majority":
                    auc = 0.5  # điểm hằng -> ROC là đường chéo, AUC = 0.5 theo định nghĩa
                elif not two_classes:
                    auc = None  # chỉ một lớp: AUC không xác định
                else:
                    col = "probability" if m == "logreg" else "_score_persistence"
                    auc = _nan_none(evaluator(col).evaluate(sub))
                metrics[m][split] = {
                    **cm,
                    "auc": auc,
                    "start": info["start"],
                    "end": info["end"],
                }
    finally:
        scored.unpersist()
    t_eval = time.monotonic()

    summary = model.summary
    return {
        "description": SCENARIO_DOC[scenario],
        "split_column": "random_hash" if scol == "rsplit" else "time",
        "feature_columns": [*feats, MISSING_FLAG],
        "stats_fitted_on": "train+validation+test"
        if scenario == "leak_global_scaling"
        else "train",
        "guard": guard,
        "train": {
            "rows": train["rows"],
            "positives": train["positives"],
            "positive_share": train["positives"] / train["rows"],
            "start": train["start"],
            "end": train["end"],
        },
        "splits": split_info,
        "majority_class": majority,
        "imputation_medians": medians,
        "scaler": {
            "mean": dict(zip(vec_cols, scaler.mean.toArray().tolist(), strict=True)),
            "std": dict(zip(vec_cols, scaler.std.toArray().tolist(), strict=True)),
        },
        "coefficients": dict(zip(vec_cols, model.coefficients.toArray().tolist(), strict=True)),
        "intercept": float(model.intercept),
        "total_iterations": int(summary.totalIterations),
        "metrics": metrics,
        "timings_s": {
            "prep": round(t_prep - t0, 3),
            "fit": round(t_fit - t_prep, 3),
            "eval": round(t_eval - t_fit, 3),
            "total": round(t_eval - t0, 3),
        },
    }


# ---------------------------------------------------------------- job


def _same_day_macro(
    spark: SparkSession, base: str, lock_fs: Any, dates: DataFrame, keep: Any
) -> tuple[DataFrame, dict[str, Any]]:
    """Đọc clean macro_daily dưới khoá đọc, trả bảng biến thể theo ngày (đã persist) + thông tin."""
    from pyspark.sql import functions as F

    info: dict[str, Any] = {
        "source": "clean.macro_daily",
        "asof_rule": "obs_date <= trade_date (thay vì available_at <= t 15:30 VN)",
        "variants": {"macro_vol_20d": MACRO_SAME_DAY, "sp500_ret_1d": SP500_SAME_DAY},
        "std20_helper": "stocklake.analytics.curated.symbol_features.macro_series_state",
        "sp500_helper": "stocklake.analytics.curated.symbol_features.sp500_ret_state",
        "asof_helper": (
            "stocklake.analytics.ml.train.macro_asof_obs_date, sp500_asof_obs_date (viết lại)"
        ),
        "series_expected": list(MACRO_SERIES),
        "series_found": [],
        "lock_waited_s": 0.0,
    }
    with clean_read_locks(spark, ("macro_daily",), lock_fs) as handles:
        cols = ("series_id", "obs_date", "value", "available_at")
        raw = read_table(spark, "clean", "macro_daily", base, cols)
        if raw is None:
            raise MissingCleanTable("Thiếu bảng clean macro_daily (cần cho leak_same_day_macro)")
        macro = keep(
            raw.filter(F.col("series_id").isin(*MACRO_SERIES) & F.col("value").isNotNull())
        )
        found = macro.select("series_id").distinct().collect()
        info["series_found"] = sorted(r["series_id"] for r in found)
        info["lock_waited_s"] = waited_s(handles)
    vol = macro_asof_obs_date(macro_series_state(macro), dates)
    sp500 = sp500_asof_obs_date(sp500_ret_state(macro), dates)
    per_date = keep(vol.join(sp500, "trade_date", "left"))
    info["dates"] = per_date.count()
    return per_date, info


def _base_result(scenarios: Sequence[str], run_id: str, run_ts: datetime, seed: int) -> dict:
    return {
        "ok": True,
        "error": None,
        "run_id": run_id,
        "run_ts": run_ts,
        "scenarios": list(scenarios),
        "task": f"phân loại nhị phân {LABEL}; thời điểm dự đoán t 15:30 giờ VN",
        "label_rule": LABEL_RULE,
        "null_rule": NULL_RULE,
        "features": list(FEATURES),
        "missing_flag": MISSING_FLAG,
        "time_split": {
            "train_end": TRAIN_END,
            "validation": [VALIDATION_START, VALIDATION_END],
            "test_start": TEST_START,
        },
        "hyper_params": dict(HYPER_PARAMS),
        "median_accuracy": MEDIAN_ACCURACY,
        "seed": int(seed),
        "dataset": {},
        "guard": {},
        "macro_same_day": None,
        "results": {},
        "ml_results": {
            "table": "curated.ml_results",
            "mode": "append",
            "model_encoding": "<model>@<split>",
            "rows": 0,
            "written": False,
            "path": None,
        },
        "ml_leakage_guard": {
            "table": "curated.ml_leakage_guard",
            "mode": "append",
            "rows": 0,
            "written": False,
            "path": None,
        },
        "timings_s": {},
    }


def run_train_model(
    spark: SparkSession,
    scenarios: Sequence[str] = SCENARIOS,
    *,
    base: str = DATA_BASE,
    lock_fs: Any = None,
    write: bool = True,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    """Chạy các kịch bản, ghi (append) curated/ml_results nếu `write`; trả dict JSON-serialisable.

    `ok` false (không train, không ghi) khi `clean` được chọn mà chặn rò rỉ có vi phạm. Thiếu
    curated symbol_daily_features -> `MissingCuratedTable`; thiếu clean macro_daily khi chọn
    leak_same_day_macro -> `MissingCleanTable`. `lock_fs` như builder (None HDFS, False không khoá).
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    scenarios = parse_scenarios(",".join(scenarios))
    run_ts = datetime.now(timezone.utc)
    run_id = f"ml-{run_ts:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    result = _base_result(scenarios, run_id, run_ts, seed)
    persisted: list[DataFrame] = []

    def keep(df: DataFrame) -> DataFrame:
        df = df.persist(StorageLevel.MEMORY_AND_DISK)
        persisted.append(df)
        return df

    try:
        raw = read_table(spark, "curated", "symbol_daily_features", base)
        if raw is None:
            raise MissingCuratedTable(
                "Chưa có curated/symbol_daily_features; chạy jobs/analytics/build_curated.py"
            )
        same_day = "leak_same_day_macro" in scenarios
        ds = labeled_features(raw)
        if same_day:
            per_date, info = _same_day_macro(spark, base, lock_fs, raw.select("trade_date"), keep)
            result["macro_same_day"] = info
            ds = ds.join(F.broadcast(per_date), "trade_date", "left")
        ds = keep(ds)
        t_load = time.monotonic()

        counts = raw.agg(F.count(F.lit(1)).alias("n"), F.count(LABEL).alias("labeled")).collect()[0]
        time_info = split_summary(ds, "split")
        n_split = [time_info[s]["rows"] for s in SPLITS]
        result["dataset"] = {
            "rows_in": int(counts["n"]),
            "rows_labeled": int(counts["labeled"]),
            "rows_label_null_dropped": int(counts["n"]) - int(counts["labeled"]),
            "time_split": time_info,
        }
        if not sum(n_split):
            raise ValueError("curated/symbol_daily_features không có dòng nào có nhãn")
        bounds = random_split_bounds(*n_split)
        ds = ds.withColumn("rsplit", random_split_col(seed, bounds))
        result["dataset"]["random_split_bounds"] = list(bounds)

        guards = guard_counts(ds, same_day)
        result["guard"] = guards
        t_guard = time.monotonic()
        if "clean" in scenarios and guards["curated"]["violations"]:
            g = guards["curated"]
            result["ok"] = False
            result["error"] = (
                f"Chặn rò rỉ (kịch bản clean): {g['violations']}/{g['rows_checked']} dòng có "
                "feature_available_at null hoặc > t 15:30 giờ VN; không train, không ghi ml_results"
            )
            log.error(result["error"])
            return jsonable(result)

        random_info = split_summary(ds, "rsplit") if "leak_random_split" in scenarios else None
        if random_info is not None:
            result["dataset"]["random_split"] = random_info
        for sc in scenarios:
            info = random_info if sc == "leak_random_split" else time_info
            result["results"][sc] = run_scenario(ds, sc, info, scenario_guard(guards, sc))
        t_fit = time.monotonic()

        rows = ml_result_rows(run_id, result["results"])
        result["ml_results"]["rows"] = len(rows)
        if write and rows:
            path = table_path("curated", ML_RESULTS.name, base)
            out = spark.createDataFrame(rows, to_spark(ML_RESULTS))
            out.coalesce(1).write.mode("append").parquet(path)
            result["ml_results"]["written"] = True
            result["ml_results"]["path"] = path
        grows = guard_rows(run_id, result["results"], run_ts)
        result["ml_leakage_guard"]["rows"] = len(grows)
        if write and grows:
            gpath = table_path("curated", ML_GUARD.name, base)
            gout = spark.createDataFrame(grows, to_spark(ML_GUARD))
            gout.coalesce(1).write.mode("append").parquet(gpath)
            result["ml_leakage_guard"]["written"] = True
            result["ml_leakage_guard"]["path"] = gpath
        t_end = time.monotonic()
        result["timings_s"] = {
            "load_and_persist": round(t_load - t0, 3),
            "guard": round(t_guard - t_load, 3),
            "scenarios": round(t_fit - t_guard, 3),
            "write": round(t_end - t_fit, 3),
            "total": round(t_end - t0, 3),
        }
    finally:
        for df in persisted:
            df.unpersist()
    log.info("ml: run_id=%s ok=%s rows=%s", run_id, result["ok"], result["ml_results"]["rows"])
    return jsonable(result)
