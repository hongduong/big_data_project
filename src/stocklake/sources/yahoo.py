"""Yahoo Finance qua yfinance: vĩ mô thế giới `^TNX`, `DX-Y.NYB`, `BZ=F`, `^GSPC`, `^VIX`,
`VND=X`, có từ 01/2015 (~2.990 dòng/chuỗi). Import yfinance nằm trong hàm. Planning mục 0.2.

Mỗi lần gọi một mã: `yf.download(ticker, start, end+1, auto_adjust=False, progress=False,
threads=False)`. yfinance 1.8 trả DataFrame có index ngày (tên `Date`) và cột MultiIndex dạng
`('Close', '^TNX')`; bản cũ/khác trả cột phẳng `Close`. Giá trị = cột Close; Close NaN bị bỏ.
yfinance tự gọi HTTP nên không dùng `HttpClient`; giãn cách bằng đồng hồ monotonic (<= 1 gọi/giây).
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta
from typing import Any

from stocklake.common.http import SourceBlockedError
from stocklake.common.logging import get_logger
from stocklake.sources.base import MacroObs, SourceClient, SourceParseError

log = get_logger(__name__)

SOURCE_NAME = "yahoo"
MIN_INTERVAL = 1.0  # giây giữa hai lần gọi


def _num(x: Any) -> float | None:
    if x is None or isinstance(x, bool):
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None  # NaN, inf -> None


def _to_date(ts: Any) -> date:
    if isinstance(ts, datetime):
        return ts.date()
    if isinstance(ts, date):
        return ts
    if hasattr(ts, "date") and callable(ts.date):  # pandas.Timestamp
        return ts.date()
    return date.fromisoformat(str(ts)[:10])


def pairs_to_obs(
    series_id: str, pairs: Iterable[tuple[Any, Any]], start: date, end: date
) -> list[MacroObs]:
    """(ngày, close) -> MacroObs: bỏ close NaN/None, lọc [start, end], bỏ trùng ngày (giữ dòng
    cuối), tăng dần theo ngày."""
    by_day: dict[date, MacroObs] = {}
    for ts, raw in pairs:
        v = _num(raw)
        if v is None:
            continue
        d = _to_date(ts)
        if start <= d <= end:
            by_day[d] = MacroObs(series_id, d, v, SOURCE_NAME)
    return [by_day[d] for d in sorted(by_day)]


def close_pairs(frame: Any, ticker: str) -> list[tuple[Any, Any]]:
    """Lấy các cặp (index, Close) từ DataFrame của yfinance (duck-typed, không import pandas).

    Chấp nhận cột phẳng `Close` và cột MultiIndex `('Close', ticker)`; `frame["Close"]` của
    MultiIndex là DataFrame con có cột là mã -> lấy cột `ticker`, hoặc cột duy nhất.
    """
    if frame is None or len(frame) == 0:
        return []
    try:
        close = frame["Close"]
    except KeyError as exc:
        raise SourceParseError("Yahoo: frame không có cột Close") from exc
    if hasattr(close, "columns"):  # DataFrame con (MultiIndex một mã)
        cols = list(close.columns)
        if ticker in cols:
            close = close[ticker]
        elif len(cols) == 1:
            close = close[cols[0]]
        else:
            raise SourceParseError(f"Yahoo: nhiều cột Close {cols}, không thấy {ticker}")
    return list(close.items())


def _is_rate_limit(exc: Exception) -> bool:
    text = f"{type(exc).__name__} {exc}"
    return "RateLimit" in text or "429" in text or "Too Many Requests" in text


class YahooClient(SourceClient):
    name = SOURCE_NAME

    def __init__(
        self,
        max_per_second: float = 1.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        download: Callable[..., Any] | None = None,
    ):
        if max_per_second <= 0:
            raise ValueError("max_per_second phải > 0")
        self._interval = 1.0 / max_per_second
        self._clock = clock
        self._sleep = sleep
        self._download = download  # chỉ để test; mặc định yfinance.download (import muộn)
        self._last: float | None = None

    def _throttle(self) -> None:
        now = self._clock()
        if self._last is not None:
            wait = self._last + self._interval - now
            if wait > 0:
                self._sleep(wait)
                now = self._clock()
        self._last = now

    def macro_series(self, series_id: str, start: date, end: date) -> list[MacroObs]:
        """Giá đóng cửa hằng ngày của `series_id` (mã Yahoo) trong [start, end] (gồm hai đầu)."""
        if end < start:
            raise ValueError("end < start")
        download = self._download
        if download is None:
            import yfinance as yf

            download = yf.download
        self._throttle()
        try:
            frame = download(
                series_id,
                start=start.isoformat(),
                end=(end + timedelta(days=1)).isoformat(),  # yfinance: end không gồm
                auto_adjust=False,
                progress=False,
                threads=False,
            )
        except Exception as exc:  # noqa: BLE001 - dịch lỗi giới hạn tốc độ của yfinance
            if _is_rate_limit(exc):
                raise SourceBlockedError(
                    f"Nguồn yahoo chặn: {type(exc).__name__}: {exc}", 429, series_id
                ) from exc
            raise
        return pairs_to_obs(series_id, close_pairs(frame, series_id), start, end)
