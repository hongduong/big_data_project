"""Dựng các bảng curated (market_daily, symbol_daily_features). pyspark chỉ import trong hàm."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from stocklake.analytics.curated.market_daily import run_market_daily
from stocklake.analytics.curated.symbol_features import (
    LeakageGuardError,
    run_symbol_daily_features,
)
from stocklake.analytics.price_steps import load_price_steps
from stocklake.contracts.paths import DATA_BASE

TABLES = ("market_daily", "symbol_daily_features")  # thứ tự chạy


def parse_tables(arg: str | None) -> tuple[str, ...]:
    """'a,b' -> các bảng hợp lệ theo thứ tự TABLES (market_daily trước); None/'' -> tất cả."""
    if not arg or not arg.strip():
        return TABLES
    names = [s.strip() for s in arg.split(",") if s.strip()]
    bad = [n for n in names if n not in TABLES]
    if bad:
        raise ValueError(f"Bảng không hợp lệ: {bad} (chọn trong {', '.join(TABLES)})")
    return tuple(t for t in TABLES if t in names)


def run_curated(
    spark: Any,
    tables: Sequence[str] = TABLES,
    *,
    base: str = DATA_BASE,
    lock_fs: Any = None,
) -> dict[str, Any]:
    """Dựng lần lượt các bảng `tables` (market_daily trước). Trả {"ok", "error", "tables"}.

    Chặn rò rỉ thất bại -> `ok` false, `error` là thông điệp, `tables.symbol_daily_features` là
    kết quả dở dang (số vi phạm, mẫu); bảng đó không được ghi. Lỗi khác (khoá, thiếu bảng
    clean...) bay ra cho bên gọi.
    """
    steps = load_price_steps()
    runners = {"market_daily": run_market_daily, "symbol_daily_features": run_symbol_daily_features}
    out: dict[str, Any] = {"ok": True, "error": None, "tables": {}}
    for t in parse_tables(",".join(tables)):
        try:
            out["tables"][t] = runners[t](spark, base=base, lock_fs=lock_fs, price_steps=steps)
        except LeakageGuardError as exc:
            out["ok"] = False
            out["error"] = str(exc)
            out["tables"][t] = exc.result
            break
    return out


__all__ = [
    "TABLES",
    "LeakageGuardError",
    "parse_tables",
    "run_curated",
    "run_market_daily",
    "run_symbol_daily_features",
]
