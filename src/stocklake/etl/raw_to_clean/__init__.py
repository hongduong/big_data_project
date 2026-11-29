"""Biến đổi raw -> clean: hàm nhận và trả DataFrame để test bằng Spark local.

Import lười (pyspark chỉ nạp khi gọi), nên `import stocklake.etl.raw_to_clean` không cần pyspark.
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

_EXPORTS = {
    "clean_daily_ohlcv": "daily",
    "run_daily_raw_to_clean": "daily",
    "clean_intraday": "intraday",
    "run_intraday_raw_to_clean": "intraday",
    "clean_foreign_flow": "foreign_flow",
    "run_foreign_flow_raw_to_clean": "foreign_flow",
    "clean_company_profile": "company_profile",
    "run_company_profile_raw_to_clean": "company_profile",
    "clean_macro_daily": "macro",
    "run_macro_raw_to_clean": "macro",
    "clean_trading_calendar": "trading_calendar",
    "run_trading_calendar_raw_to_clean": "trading_calendar",
    "clean_market_news": "market_news",
    "run_market_news_raw_to_clean": "market_news",
}

__all__ = sorted(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name in _EXPORTS:
        return getattr(import_module(f"{__name__}.{_EXPORTS[name]}"), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
