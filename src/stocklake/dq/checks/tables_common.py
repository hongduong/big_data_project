"""Tiện ích chung cho DQ các bảng batch (Python thuần, không import pyspark).

Check của DQ các bảng batch mặc định CHỈ ĐO: `threshold` None, `passed` True. Từ 29/11/2026
10 check có ngưỡng ÁP DỤNG (`APPLIED_THRESHOLDS`, một bảng duy nhất, hằng số như mọi ngưỡng DQ
khác), áp bằng `apply_thresholds` khi dựng kết quả. Ngưỡng đề xuất còn lại (`Suggested`) chỉ ghi
vào JSON (`suggested_thresholds`) để duyệt, chưa áp dụng.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime

from stocklake.dq.checks import CheckResult

INDEX_SYMBOL = "VNINDEX"  # chỉ số: lịch giao dịch dự phòng, tách khỏi số đếm cổ phiếu
SUGGESTED_OPS = (">=", "<=", "==")

# Ngưỡng ÁP DỤNG (duyệt 29/11/2026): check_name -> (toán tử, giá trị); đạt khi `metric <op> value`.
# Check nằm ngoài bảng này vẫn chỉ đo. Metric None của check có ngưỡng = KHÔNG đạt.
APPLIED_THRESHOLDS: dict[str, tuple[str, float]] = {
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


def measure(
    run_id: str, table: str, name: str, value: float | int | None, run_ts: datetime
) -> CheckResult:
    """Kết quả CHỈ ĐO: threshold None, passed True; NaN/inf thành None."""
    v = None if value is None else float(value)
    if v is not None and (math.isnan(v) or math.isinf(v)):
        v = None
    return CheckResult(run_id, table, name, v, None, True, run_ts)


def _compare(metric: float, op: str, value: float) -> bool:
    if op == ">=":
        return metric >= value
    if op == "<=":
        return metric <= value
    return metric == value


def apply_thresholds(
    results: Iterable[CheckResult],
    applied: dict[str, tuple[str, float]] | None = None,
) -> list[CheckResult]:
    """Gắn ngưỡng ÁP DỤNG: check có tên trong `applied` (mặc định APPLIED_THRESHOLDS) được
    `threshold` = giá trị, `passed` = kết quả so sánh (metric None -> không đạt); check khác giữ
    nguyên (chỉ đo)."""
    table = APPLIED_THRESHOLDS if applied is None else applied
    out: list[CheckResult] = []
    for r in results:
        rule = table.get(r.check_name)
        if rule is None:
            out.append(r)
            continue
        op, value = rule
        ok = r.metric_value is not None and _compare(r.metric_value, op, value)
        out.append(replace(r, threshold=float(value), passed=ok))
    return out


def quantile(values: Iterable[float], p: float) -> float | None:
    """Phân vị p (0..1) nội suy tuyến tính giữa hai hạng gần nhất (như numpy mặc định).

    Bỏ None/NaN; danh sách rỗng -> None.
    """
    xs = sorted(v for v in values if v is not None and not math.isnan(v))
    if not xs:
        return None
    if not 0.0 <= p <= 1.0:
        raise ValueError(f"p phải trong [0, 1] ({p!r})")
    pos = p * (len(xs) - 1)
    lo = math.floor(pos)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (pos - lo)


def share(part: int, total: int) -> float | None:
    """part / total; None khi total = 0."""
    return part / total if total else None


def iso(d: date | datetime | None) -> str | None:
    return None if d is None else d.isoformat()


@dataclass(frozen=True)
class Suggested:
    """Ngưỡng ĐỀ XUẤT (chưa áp dụng) cho một metric: đạt khi `metric <op> value`."""

    check_name: str
    table_name: str
    op: str
    value: float
    reason: str

    def __post_init__(self) -> None:
        if self.op not in SUGGESTED_OPS:
            raise ValueError(f"{self.check_name}: op {self.op!r} không hợp lệ")

    def to_json(self) -> dict[str, object]:
        return {
            "table_name": self.table_name,
            "op": self.op,
            "value": self.value,
            "reason": self.reason,
            "applied": False,
        }


def suggested_json(items: Sequence[Suggested]) -> dict[str, dict[str, object]]:
    """{check_name: {table_name, op, value, reason, applied=False}} cho các ngưỡng CHƯA áp dụng
    (tên có trong APPLIED_THRESHOLDS bị bỏ); tên trùng -> ValueError."""
    out: dict[str, dict[str, object]] = {}
    for s in items:
        if s.check_name in out:
            raise ValueError(f"Ngưỡng đề xuất trùng tên: {s.check_name}")
        out[s.check_name] = s.to_json()
    return {k: v for k, v in out.items() if k not in APPLIED_THRESHOLDS}


def applied_json(items: Sequence[Suggested]) -> dict[str, dict[str, object]]:
    """{check_name: {table_name, op, value, reason, applied=True}} cho ngưỡng ĐÃ áp dụng; `items`
    cấp table_name và lý do, op/value lấy từ APPLIED_THRESHOLDS (nguồn duy nhất)."""
    by_name = {s.check_name: s for s in items}
    out: dict[str, dict[str, object]] = {}
    for name, (op, value) in APPLIED_THRESHOLDS.items():
        s = by_name[name]
        out[name] = {
            "table_name": s.table_name,
            "op": op,
            "value": value,
            "reason": s.reason,
            "applied": True,
        }
    return out
