"""Hàm thuần cho các trang thị trường / DQ / ML (chỉ thư viện chuẩn, test không cần pandas).

Đầu vào là danh sách số hoặc danh sách dict (một dict mỗi dòng bảng); trang tự đổi sang
DataFrame để vẽ. Không import streamlit, pandas, pyarrow, Spark.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import date, datetime
from typing import Any

BILLION = 1e9  # đồng -> tỷ đồng

# ---------------------------------------------------------------- chuỗi số


def cumulative_sum(values: Sequence[float | int | None]) -> list[float | None]:
    """Tổng luỹ kế, bỏ qua None (giá trị thiếu không cộng); trước giá trị đầu tiên là None."""
    out: list[float | None] = []
    acc: float | None = None
    for v in values:
        if v is not None and v == v:  # bỏ NaN
            acc = (acc or 0.0) + float(v)
        out.append(acc)
    return out


def ad_line(advancers: Sequence[int | None], decliners: Sequence[int | None]) -> list[float | None]:
    """Đường A/D tích luỹ: tổng luỹ kế của (số mã tăng − số mã giảm), bắt đầu từ phiên đầu."""
    if len(advancers) != len(decliners):
        raise ValueError("advancers và decliners phải cùng độ dài")
    diffs = [
        None if a is None or d is None else int(a) - int(d)
        for a, d in zip(advancers, decliners, strict=True)
    ]
    return cumulative_sum(diffs)


def ad_ratio(
    advancers: Sequence[int | None], decliners: Sequence[int | None]
) -> list[float | None]:
    """Tỷ lệ tăng/giảm = số mã tăng / số mã giảm; số mã giảm 0 hoặc thiếu -> None."""
    return [
        None if a is None or not d else int(a) / int(d)
        for a, d in zip(advancers, decliners, strict=True)
    ]


def non_null_range(dates: Sequence[Any], values: Sequence[Any]) -> tuple[Any, Any] | None:
    """(ngày nhỏ nhất, ngày lớn nhất) trong các dòng có giá trị khác None/NaN; không có -> None."""
    ds = [d for d, v in zip(dates, values, strict=True) if v is not None and v == v]
    return (min(ds), max(ds)) if ds else None


def clamp_range(
    picked: Sequence[date] | date | None, lo: date, hi: date
) -> tuple[date, date] | None:
    """Khoảng ngày người dùng chọn (tuple 2 phần tử) cắt vào [lo, hi]; chưa đủ 2 ngày -> None."""
    if not isinstance(picked, (tuple, list)) or len(picked) != 2:
        return None
    a, b = max(picked[0], lo), min(picked[1], hi)
    return (a, b) if a <= b else None


def top_bottom(
    rows: Iterable[dict[str, Any]], key: str, n: int = 10
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(n dòng `key` lớn nhất giảm dần, n dòng nhỏ nhất tăng dần); bỏ dòng `key` None/NaN.

    Nhóm "mua ròng" chỉ lấy giá trị > 0, nhóm "bán ròng" chỉ lấy giá trị < 0.
    """
    valid = [r for r in rows if r.get(key) is not None and r[key] == r[key]]
    top = sorted((r for r in valid if r[key] > 0), key=lambda r: r[key], reverse=True)[:n]
    bottom = sorted((r for r in valid if r[key] < 0), key=lambda r: r[key])[:n]
    return top, bottom


# ---------------------------------------------------------------- lần chạy (run_id)


def _ts_key(v: Any) -> Any:
    """Khoá sắp xếp an toàn cho run_ts (datetime / chuỗi ISO / None)."""
    if v is None:
        return ""
    if isinstance(v, datetime):
        return v.isoformat()
    return str(v)


def runs_overview(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Một dict mỗi run_id: run_id, run_ts (lớn nhất của run), rows; mới nhất trước.

    Hai run cùng run_ts thì xếp theo run_id giảm dần (run_id có dấu thời gian nên ổn định).
    """
    agg: dict[str, dict[str, Any]] = {}
    for r in rows:
        rid = r.get("run_id")
        if rid is None:
            continue
        a = agg.setdefault(rid, {"run_id": rid, "run_ts": None, "rows": 0})
        a["rows"] += 1
        ts = r.get("run_ts")
        if ts is not None and (a["run_ts"] is None or _ts_key(ts) > _ts_key(a["run_ts"])):
            a["run_ts"] = ts
    return sorted(agg.values(), key=lambda a: (_ts_key(a["run_ts"]), a["run_id"]), reverse=True)


def latest_run_id(rows: Iterable[dict[str, Any]]) -> str | None:
    """run_id mới nhất theo run_ts (không có run_ts thì theo run_id); không có dòng -> None."""
    runs = runs_overview(rows)
    return runs[0]["run_id"] if runs else None


def rows_of_run(rows: Iterable[dict[str, Any]], run_id: str) -> list[dict[str, Any]]:
    return [r for r in rows if r.get("run_id") == run_id]


# ---------------------------------------------------------------- DQ

DQ_KINDS = {"dq-intraday-": "nến phút", "dq-tables-": "bảng batch"}
REFERENCE_SUFFIXES = ("__all_data", "__excl_known_periods")


def dq_run_kind(run_id: str) -> str:
    """Loại lượt DQ theo tiền tố run_id: 'nến phút', 'bảng batch' hoặc 'khác'."""
    for prefix, kind in DQ_KINDS.items():
        if run_id.startswith(prefix):
            return kind
    return "khác"


def dq_check_role(check_name: str, threshold: float | None) -> str:
    """Vai trò một dòng dq_report.

    - 'tham khảo': `<check>__all_data` (bộ số toàn bộ dữ liệu, không quyết định kết luận) hoặc
      `<check>__excl_known_periods` (tên kiểu cũ trước 24/11/2026);
    - 'chỉ đo': threshold null (luôn đạt);
    - 'có ngưỡng': còn lại, tính vào kết luận.
    """
    if check_name.endswith(REFERENCE_SUFFIXES):
        return "tham khảo"
    if threshold is None or threshold != threshold:
        return "chỉ đo"
    return "có ngưỡng"


def dq_summary(rows: Iterable[dict[str, Any]]) -> dict[str, int]:
    """Đếm dòng của MỘT run theo vai trò: có ngưỡng đạt / không đạt, chỉ đo, tham khảo."""
    out = {"có ngưỡng đạt": 0, "có ngưỡng không đạt": 0, "chỉ đo": 0, "tham khảo": 0, "tổng": 0}
    for r in rows:
        role = dq_check_role(r["check_name"], r.get("threshold"))
        out["tổng"] += 1
        if role == "có ngưỡng":
            out["có ngưỡng đạt" if r.get("passed") else "có ngưỡng không đạt"] += 1
        else:
            out[role] += 1
    return out


def check_history(
    rows: Iterable[dict[str, Any]], table_name: str, check_name: str
) -> list[dict[str, Any]]:
    """Các dòng của một (table_name, check_name) qua mọi run, xếp theo run_ts tăng dần."""
    hist = [
        r for r in rows if r.get("table_name") == table_name and r.get("check_name") == check_name
    ]
    return sorted(hist, key=lambda r: (_ts_key(r.get("run_ts")), r.get("run_id") or ""))


# ---------------------------------------------------------------- ML

ML_METRICS = ("accuracy", "f1_macro", "auc")
ML_METRIC_LABELS = {"accuracy": "Accuracy", "f1_macro": "F1-macro", "auc": "AUC"}
CLEAN_SCENARIO = "clean"
SCENARIO_ORDER = ("clean", "leak_random_split", "leak_same_day_macro", "leak_global_scaling")
SPLIT_ORDER = ("validation", "test")


def split_model(value: str) -> tuple[str, str]:
    """'logreg@test' -> ('logreg', 'test'); không có '@' -> (value, '') (tập không rõ)."""
    model, sep, split = value.rpartition("@")
    if not sep:
        return value, ""
    return model, split


def ml_long(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Thêm cột `model_name` và `split` (tách từ `model`), xếp theo kịch bản, mô hình, tập."""

    def order(seq: Sequence[str], v: str) -> tuple[int, str]:
        return (seq.index(v), "") if v in seq else (len(seq), v)

    out = []
    for r in rows:
        name, split = split_model(str(r["model"]))
        out.append({**r, "model_name": name, "split": split})
    return sorted(
        out,
        key=lambda r: (
            order(SCENARIO_ORDER, r["scenario"]),
            r["model_name"],
            order(SPLIT_ORDER, r["split"]),
        ),
    )


def ml_deltas(
    rows: Iterable[dict[str, Any]], metrics: Sequence[str] = ML_METRICS
) -> list[dict[str, Any]]:
    """Chênh lệch (kịch bản rò rỉ − sạch) theo (mô hình, tập), mỗi metric một cột `delta_<m>`.

    `rows` đã qua `ml_long` (có model_name, split). Thiếu dòng sạch tương ứng hoặc metric None ->
    delta None. Kết quả giữ thứ tự kịch bản của `ml_long`.
    """
    rows = list(rows)
    clean = {(r["model_name"], r["split"]): r for r in rows if r["scenario"] == CLEAN_SCENARIO}
    out = []
    for r in rows:
        if r["scenario"] == CLEAN_SCENARIO:
            continue
        base = clean.get((r["model_name"], r["split"]))
        d: dict[str, Any] = {
            "scenario": r["scenario"],
            "model_name": r["model_name"],
            "split": r["split"],
        }
        for m in metrics:
            a, b = r.get(m), base.get(m) if base else None
            d[f"delta_{m}"] = None if a is None or b is None or a != a or b != b else a - b
        out.append(d)
    return out


# ---------------------------------------------------------------- định dạng


def fmt_num(v: Any, digits: int = 0) -> str:
    """Số kiểu Việt Nam: nghìn cách bằng dấu chấm, thập phân bằng dấu phẩy; None -> '—'."""
    if v is None or (isinstance(v, float) and v != v):
        return "—"
    s = f"{float(v):,.{digits}f}"
    return s.replace(",", "_").replace(".", ",").replace("_", ".")


def display_cell(v: Any, digits: int = 2) -> Any:
    """Ô bảng hiển thị: None/NaN/pd.NA -> '' (ô trống, thay cho chữ 'None' của st.dataframe);
    số nguyên (kể cả float nguyên do cột lẫn null) -> nghìn cách dấu chấm; số thực -> `digits`
    chữ số thập phân kiểu Việt Nam; giá trị khác (chuỗi, bool) giữ nguyên."""
    if v is None or (isinstance(v, float) and v != v) or type(v).__name__ == "NAType":
        return ""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return v
    if isinstance(v, int) or float(v).is_integer():
        return fmt_num(v, 0)
    return fmt_num(v, digits)


def display_rows(
    rows: Iterable[dict[str, Any]], columns: Sequence[str], digits: int = 2
) -> list[dict[str, Any]]:
    """Các dòng chỉ gồm `columns` (thiếu -> ô trống), mọi ô qua `display_cell`."""
    return [{c: display_cell(r.get(c), digits) for c in columns} for r in rows]
