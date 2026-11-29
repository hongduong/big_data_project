"""Bước giá giả đã biết của nến ngày (quyết định B) — điều chỉnh TRONG BỘ NHỚ trước khi tính.

Nguồn: mục `known_price_basis_diffs` của `conf/app/dq_notes.yaml` (symbol, start (null = từ đầu
dữ liệu), end, ratio, label, note). Mỗi mục nói: nến ngày của `symbol` trong [start, end] cao hơn
đúng 1/ratio vì nguồn chưa áp một sự kiện quyền có hiệu lực từ phiên sau `end`. Cách xử lý ở lớp
analytics: nhân open/high/low/close của các nến đó với `ratio` (clean giữ nguyên). Thiếu file
hoặc thiếu mục -> không điều chỉnh gì.

Phần thuần (parse, hệ số cho (mã, ngày)) không cần Spark; `apply_price_steps` import pyspark trong
hàm. Không import `stocklake.dq.notes` (luật module): đọc yaml qua `load_app_conf`.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from stocklake.common.logging import get_logger

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

log = get_logger(__name__)

CONF_NAME = "dq_notes"
SECTION = "known_price_basis_diffs"
PRICE_COLS = ("open", "high", "low", "close")
FACTOR_COL = "_price_factor"


@dataclass(frozen=True)
class KnownPriceStep:
    """Một đoạn nến ngày cần nhân `ratio` (start None = từ đầu dữ liệu, hai đầu tính cả)."""

    symbol: str
    start: date | None
    end: date
    ratio: float
    label: str = ""
    note: str = ""

    def contains(self, symbol: str, day: date) -> bool:
        if symbol != self.symbol or day > self.end:
            return False
        return self.start is None or day >= self.start

    def to_json(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "start": self.start.isoformat() if self.start else None,
            "end": self.end.isoformat(),
            "ratio": self.ratio,
            "label": self.label,
        }


def _date(v: Any, where: str, allow_none: bool = False) -> date | None:
    if v is None:
        if allow_none:
            return None
        raise ValueError(f"{where}: thiếu ngày")
    if isinstance(v, datetime):
        raise ValueError(f"{where}: cần ngày YYYY-MM-DD, không phải thời điểm ({v!r})")
    if isinstance(v, date):
        return v
    if isinstance(v, str):
        try:
            return date.fromisoformat(v.strip())
        except ValueError:
            pass
    raise ValueError(f"{where}: ngày không hợp lệ {v!r} (cần YYYY-MM-DD)")


def parse_price_steps(conf: Mapping[str, Any] | None) -> tuple[KnownPriceStep, ...]:
    """Đọc mục `known_price_basis_diffs` của một dict cấu hình; thiếu mục -> ().

    Mục sai định dạng (thiếu symbol/end, ratio không phải số > 0 khác 1, start > end, hai đoạn
    của cùng mã chồng nhau) -> ValueError: cấu hình sai phải làm job lỗi, không lặng lẽ bỏ qua.
    """
    if not conf:
        return ()
    entries = conf.get(SECTION)
    if entries is None:
        return ()
    if not isinstance(entries, list):
        raise ValueError(f"{SECTION}: phải là danh sách")
    steps: list[KnownPriceStep] = []
    for i, e in enumerate(entries):
        w = f"{SECTION}[{i}]"
        if not isinstance(e, Mapping):
            raise ValueError(f"{w}: phải là mapping")
        sym = e.get("symbol")
        if not isinstance(sym, str) or not sym.strip() or sym != sym.strip().upper():
            raise ValueError(f"{w}.symbol: cần mã viết hoa ({sym!r})")
        ratio = e.get("ratio")
        if isinstance(ratio, bool) or not isinstance(ratio, (int, float)):
            raise ValueError(f"{w}.ratio: cần số ({ratio!r})")
        if ratio != ratio or not ratio > 0 or ratio == 1:
            raise ValueError(f"{w}.ratio: cần số > 0 và khác 1 ({ratio!r})")
        start = _date(e.get("start"), f"{w}.start", allow_none=True)
        end = _date(e.get("end"), f"{w}.end")
        assert end is not None
        if start is not None and start > end:
            raise ValueError(f"{w}: start {start} sau end {end}")
        steps.append(
            KnownPriceStep(
                symbol=sym,
                start=start,
                end=end,
                ratio=float(ratio),
                label=str(e.get("label") or ""),
                note=str(e.get("note") or "").strip(),
            )
        )
    _check_no_overlap(steps)
    return tuple(steps)


def _check_no_overlap(steps: Sequence[KnownPriceStep]) -> None:
    by_sym: dict[str, list[KnownPriceStep]] = {}
    for s in steps:
        by_sym.setdefault(s.symbol, []).append(s)
    for sym, items in by_sym.items():
        items = sorted(items, key=lambda s: (s.start or date.min, s.end))
        for a, b in zip(items, items[1:], strict=False):
            if (b.start or date.min) <= a.end:
                raise ValueError(f"{SECTION}: hai đoạn của {sym} chồng nhau ({a.end} / {b.start})")


def price_factor(steps: Iterable[KnownPriceStep], symbol: str, day: date) -> float:
    """Hệ số nhân giá của nến (symbol, day): `ratio` của đoạn chứa nó, ngược lại 1.0."""
    for s in steps:
        if s.contains(symbol, day):
            return s.ratio
    return 1.0


def load_price_steps(settings: Any = None) -> tuple[KnownPriceStep, ...]:
    """Đọc `<APP_CONF_DIR>/dq_notes.yaml`; thiếu file -> () (không điều chỉnh)."""
    from stocklake.common.config import get_settings, load_app_conf

    s = settings or get_settings()
    try:
        conf = load_app_conf(CONF_NAME, s)
    except FileNotFoundError:
        log.warning("Không có %s/%s.yaml: không điều chỉnh bước giá", s.app_conf_dir, CONF_NAME)
        return ()
    return parse_price_steps(conf)


def apply_price_steps(df: DataFrame, steps: Sequence[KnownPriceStep]) -> DataFrame:
    """Nhân các cột giá có trong `df` (trong open/high/low/close) với hệ số của (symbol,
    trade_date); thêm cột `_price_factor` (1.0 nếu không điều chỉnh). Không đụng dữ liệu clean."""
    from pyspark.sql import functions as F

    expr = None
    for s in steps:
        cond = (F.col("symbol") == F.lit(s.symbol)) & (F.col("trade_date") <= F.lit(s.end))
        if s.start is not None:
            cond = cond & (F.col("trade_date") >= F.lit(s.start))
        expr = F.when(cond, F.lit(s.ratio)) if expr is None else expr.when(cond, F.lit(s.ratio))
    factor = F.lit(1.0) if expr is None else expr.otherwise(F.lit(1.0))
    out = df.withColumn(FACTOR_COL, factor.cast("double"))
    for c in PRICE_COLS:
        if c in df.columns:
            out = out.withColumn(c, F.col(c) * F.col(FACTOR_COL))
    return out
