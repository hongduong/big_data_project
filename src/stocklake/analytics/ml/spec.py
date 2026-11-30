"""Quy ước thuần (không Spark) của bước MODEL: kịch bản, chia tập, luật null, chỉ số.

Mọi hằng số và luật ở đây được job Spark (`train.py`) áp y hệt; test thuần kiểm trực tiếp.
"""

from __future__ import annotations

from datetime import date
from typing import Any

# ---------------------------------------------------------------- bài toán

LABEL = "label_up_t5"
FEATURES = (
    "ret_1d",
    "ret_5d",
    "ret_20d",
    "vol_20d",
    "volume_ratio_20d",
    "foreign_net_5d",
    "macro_vol_20d",
    "sp500_ret_1d",
)
MISSING_FLAG_SOURCE = "foreign_net_5d"  # ~25% thiếu có cấu trúc (trước lịch sử khối ngoại)
MISSING_FLAG = "foreign_net_5d_missing"
MACRO_SAME_DAY = "macro_vol_20d_same_day"  # biến thể rò rỉ của macro_vol_20d
SP500_SAME_DAY = "sp500_ret_1d_same_day"  # biến thể rò rỉ của sp500_ret_1d
# Feature curated -> biến thể as-of theo obs_date <= t mà leak_same_day_macro dùng thay thế.
SAME_DAY_VARIANTS = {"macro_vol_20d": MACRO_SAME_DAY, "sp500_ret_1d": SP500_SAME_DAY}

LABEL_RULE = (
    "Dòng có label_up_t5 null (chưa có nến t+5) bị loại trước mọi bước: không dùng để train, "
    "không tính thống kê điền/chuẩn hoá, không đánh giá. Thời điểm dự đoán của (symbol, t) là "
    "t 15:30 giờ VN."
)
NULL_RULE = (
    "Điền trung vị (percentile_approx, accuracy 10000) cho từng feature null/NaN, trung vị tính "
    "trên các dòng train của kịch bản; thêm cột 0/1 foreign_net_5d_missing (1 nếu foreign_net_5d "
    "null TRƯỚC khi điền); feature cả cột null trên tập tính thống kê -> điền 0.0. Sau đó "
    "StandardScaler (withMean, withStd) fit trên cùng tập dòng đó. Áp y hệt cho train, "
    "validation, test. Riêng leak_global_scaling: trung vị và scaler fit trên train+validation+"
    "test."
)

# ---------------------------------------------------------------- chia tập theo thời gian

TRAIN_END = date(2023, 12, 31)
VALIDATION_START = date(2024, 1, 1)
VALIDATION_END = date(2024, 12, 31)
TEST_START = date(2025, 1, 1)
SPLITS = ("train", "validation", "test")
EVAL_SPLITS = ("validation", "test")


def time_split(trade_date: date) -> str:
    """train <= 2023-12-31 < validation <= 2024-12-31 < test."""
    if trade_date <= TRAIN_END:
        return "train"
    if trade_date <= VALIDATION_END:
        return "validation"
    return "test"


def random_split_bounds(n_train: int, n_validation: int, n_test: int) -> tuple[float, float]:
    """Ngưỡng (p_train, p_train + p_validation) để chia ngẫu nhiên đúng tỉ lệ của chia thời gian."""
    n = n_train + n_validation + n_test
    if n <= 0:
        raise ValueError("Không có dòng nào để chia")
    return n_train / n, (n_train + n_validation) / n


def random_split(u: float, bounds: tuple[float, float]) -> str:
    """`u` trong [0, 1) (băm cố định của symbol, trade_date, seed) -> tên tập."""
    if u < bounds[0]:
        return "train"
    if u < bounds[1]:
        return "validation"
    return "test"


# ---------------------------------------------------------------- kịch bản

SCENARIOS = ("clean", "leak_random_split", "leak_same_day_macro", "leak_global_scaling")
SCENARIO_DOC = {
    "clean": "chia theo thời gian; thống kê điền/chuẩn hoá trên train; feature curated",
    "leak_random_split": "chia ngẫu nhiên theo băm (symbol, trade_date, seed), cùng tỉ lệ",
    "leak_same_day_macro": (
        "macro_vol_20d và sp500_ret_1d as-of theo obs_date <= t (phiên Mỹ cùng ngày D)"
    ),
    "leak_global_scaling": "trung vị và scaler fit trên train+validation+test",
}


def parse_scenarios(arg: str | None) -> tuple[str, ...]:
    """'a,b' -> các kịch bản hợp lệ theo thứ tự SCENARIOS; None/'' -> tất cả; lạ -> ValueError."""
    if not arg or not arg.strip():
        return SCENARIOS
    names = [s.strip() for s in arg.split(",") if s.strip()]
    bad = [n for n in names if n not in SCENARIOS]
    if bad:
        raise ValueError(f"Kịch bản không hợp lệ: {bad} (chọn trong {', '.join(SCENARIOS)})")
    return tuple(s for s in SCENARIOS if s in names)


def split_column(scenario: str) -> str:
    return "rsplit" if scenario == "leak_random_split" else "split"


def scenario_features(scenario: str) -> tuple[str, ...]:
    """Cột feature (trước cột cờ thiếu) của kịch bản."""
    if scenario == "leak_same_day_macro":
        return tuple(SAME_DAY_VARIANTS.get(c, c) for c in FEATURES)
    return FEATURES


# ---------------------------------------------------------------- mô hình

MODELS = ("logreg", "majority", "persistence")
HYPER_PARAMS: dict[str, Any] = {
    "family": "binomial",
    "regParam": 0.01,
    "elasticNetParam": 0.0,
    "maxIter": 100,
    "tol": 1e-6,
    "standardization": False,  # đã chuẩn hoá bằng StandardScaler theo luật của kịch bản
    "threshold": 0.5,
    "fitIntercept": True,
}
MEDIAN_ACCURACY = 10000  # percentile_approx: sai số tương đối ~1e-4
DEFAULT_SEED = 42


def majority_class(positives: int, total: int) -> int:
    """Lớp đa số của train: 1 nếu số dòng 1 > số dòng 0, ngược lại 0 (hoà -> 0)."""
    return 1 if positives * 2 > total else 0


def persistence_prediction(ret_5d: float | None, majority: int) -> int:
    """1 nếu ret_5d > 0, 0 nếu <= 0; null -> lớp đa số của train."""
    if ret_5d is None:
        return majority
    return 1 if ret_5d > 0 else 0


def persistence_score(ret_5d: float | None) -> float:
    """Điểm cho AUC của persistence: ret_5d, null -> 0.0."""
    return 0.0 if ret_5d is None else float(ret_5d)


def result_model_name(model: str, split: str) -> str:
    """Giá trị cột `model` của ml_results: '<model>@<split>' (contract không có cột split)."""
    return f"{model}@{split}"


# ---------------------------------------------------------------- chỉ số từ bảng nhầm lẫn


def _f1(tp: int, fp: int, fn: int) -> float:
    den = 2 * tp + fp + fn
    return 2 * tp / den if den else 0.0


def confusion_metrics(tp: int, fp: int, fn: int, tn: int) -> dict[str, Any]:
    """Accuracy, F1 từng lớp, F1-macro (trung bình 2 lớp), số dòng, tỉ lệ dương.

    Lớp 1 là dương. F1 của một lớp = 2·TP / (2·TP + FP + FN) theo lớp đó; mẫu số 0 (lớp vắng cả
    ở nhãn lẫn dự đoán) -> 0. Lớp không bao giờ được dự đoán có TP = FP = 0 nên F1 = 0.
    """
    n = tp + fp + fn + tn
    f1_pos = _f1(tp, fp, fn)
    f1_neg = _f1(tn, fn, fp)
    return {
        "rows": n,
        "positives": tp + fn,
        "positive_share": (tp + fn) / n if n else None,
        "predicted_positive_share": (tp + fp) / n if n else None,
        "accuracy": (tp + tn) / n if n else None,
        "f1_pos": f1_pos,
        "f1_neg": f1_neg,
        "f1_macro": (f1_pos + f1_neg) / 2 if n else None,
        "confusion": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
    }


def ml_result_rows(run_id: str, scenario_results: dict[str, dict[str, Any]]) -> list[tuple]:
    """Dòng curated/ml_results (đúng thứ tự cột contract) từ kết quả từng kịch bản.

    Một dòng mỗi (scenario, model, split đánh giá): model = '<model>@<split>'; train_start/
    train_end = ngày nhỏ/lớn nhất của các dòng train; test_start/test_end = ngày nhỏ/lớn nhất của
    tập được đánh giá (validation hoặc test). Tập đánh giá rỗng -> bỏ dòng (cột ngày không null).
    """
    rows: list[tuple] = []
    for scenario in SCENARIOS:
        res = scenario_results.get(scenario)
        if not res:
            continue
        train = res["train"]
        for model in MODELS:
            for split in EVAL_SPLITS:
                m = res["metrics"][model][split]
                if not m["rows"]:
                    continue
                rows.append(
                    (
                        run_id,
                        scenario,
                        result_model_name(model, split),
                        m["accuracy"],
                        m["f1_macro"],
                        m["auc"],
                        train["start"],
                        train["end"],
                        m["start"],
                        m["end"],
                    )
                )
    return rows


def guard_rows(
    run_id: str, scenario_results: dict[str, dict[str, Any]], run_ts: Any
) -> list[tuple]:
    """Dòng curated/ml_leakage_guard (đúng thứ tự cột contract): một dòng mỗi kịch bản đã chạy,
    lấy từ `guard` của kết quả kịch bản. Ba cột rows_using_unavailable* chỉ có ở kịch bản dùng
    luật cùng ngày (leak_same_day_macro), các kịch bản khác để null."""
    rows: list[tuple] = []
    for scenario in SCENARIOS:
        res = scenario_results.get(scenario)
        if not res or not res.get("guard"):
            continue
        g = res["guard"]
        rows.append(
            (
                run_id,
                scenario,
                g["rule"],
                int(g["rows_checked"]),
                int(g["violations"]),
                g.get("rows_using_unavailable_macro"),
                g.get("rows_using_unavailable_macro_vol"),
                g.get("rows_using_unavailable_sp500"),
                bool(g.get("expected_violations", False)),
                run_ts,
            )
        )
    return rows
