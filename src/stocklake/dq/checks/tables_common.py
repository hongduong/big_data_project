"""Tiện ích chung cho DQ các bảng batch (Python thuần, không import pyspark).

Mọi check của DQ các bảng batch hiện CHỈ ĐO: `threshold` None, `passed` True. Ngưỡng đề xuất
(`Suggested`) chỉ được ghi vào JSON (`suggested_thresholds`) để duyệt, chưa áp dụng.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime

from stocklake.dq.checks import CheckResult

INDEX_SYMBOL = "VNINDEX"  # chỉ số: lịch giao dịch dự phòng, tách khỏi số đếm cổ phiếu
SUGGESTED_OPS = (">=", "<=", "==")


def measure(
    run_id: str, table: str, name: str, value: float | int | None, run_ts: datetime
) -> CheckResult:
    """Kết quả CHỈ ĐO: threshold None, passed True; NaN/inf thành None."""
    v = None if value is None else float(value)
    if v is not None and (math.isnan(v) or math.isinf(v)):
        v = None
    return CheckResult(run_id, table, name, v, None, True, run_ts)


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
    """{check_name: {table_name, op, value, reason, applied=False}}; tên trùng -> ValueError."""
    out: dict[str, dict[str, object]] = {}
    for s in items:
        if s.check_name in out:
            raise ValueError(f"Ngưỡng đề xuất trùng tên: {s.check_name}")
        out[s.check_name] = s.to_json()
    return out
