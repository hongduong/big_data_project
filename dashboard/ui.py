"""Tiện ích Streamlit dùng chung cho các trang (đọc an toàn, chọn khoảng ngày, dòng tóm tắt)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, timedelta
from typing import Any

import streamlit as st
from views import clamp_range


def safe_load(fn: Callable[..., Any], *args: Any, what: str = "dữ liệu", **kwargs: Any) -> Any:
    """Gọi loader; lỗi (HDFS không với tới, file dở dang sau lần thử lại...) -> st.error, None."""
    try:
        return fn(*args, **kwargs)
    except Exception as exc:  # NameNode không kết nối được, thiếu fsspec, ...
        st.error(f"Không đọc được {what}: {exc}")
        return None


def to_date(v: Any) -> date:
    """pandas Timestamp / datetime / date -> date."""
    if hasattr(v, "date") and callable(v.date):
        return v.date()
    return v


def pick_range(
    lo: date, hi: date, *, default_days: int = 365, key: str, label: str = "Khoảng ngày"
) -> tuple[date, date] | None:
    """Ô chọn khoảng ngày trong [lo, hi], mặc định `default_days` ngày cuối; chưa đủ -> None."""
    start = max(lo, hi - timedelta(days=default_days))
    picked = st.date_input(label, value=(start, hi), min_value=lo, max_value=hi, key=key)
    rng = clamp_range(picked, lo, hi)
    if rng is None:
        st.info("Chọn đủ ngày bắt đầu và ngày kết thúc.")
    return rng


def source_line(
    table: str, rows: int, first: Any = None, last: Any = None, extra: str = ""
) -> None:
    """Dòng tóm tắt nguồn: bảng, số dòng, khoảng ngày (+ ghi chú)."""
    parts = [f"Nguồn: `{table}`", f"{rows:,} dòng"]
    if first is not None and last is not None:
        parts.append(f"từ {to_date(first)} đến {to_date(last)}")
    if extra:
        parts.append(extra)
    st.caption(" · ".join(parts))
