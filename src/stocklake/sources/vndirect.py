"""VNDirect finfo (api-finfo.vndirect.com.vn): nến ngày từ 02/01/2013, có cả giá gốc
(`close`) và giá điều chỉnh (`adClose`), đơn vị nghìn đồng; khối ngoại `foreigns` từ 30/08/2018
(gồm VNINDEX); `stocks` (danh sách mã); `events` (sự kiện, có `disclosureDate`).
Nến phút dchart: FPT từ 11/2021, thưa hơn VCI. Planning mục 0.2.

Hiện cài `daily_bars` (endpoint `/v4/stock_prices`), `foreign_flow` (`/v4/foreigns`),
`list_symbols` (`/v4/stocks`) và `industry_map` (`/v4/industry_classification`). Đã kiểm 24/11/2026:
- Response: {"data": [...], "currentPage", "size", "totalElements", "totalPages"}; trang 2 trở đi
  chỉ có `currentPage` và `size` (không có tổng), nên tổng lấy từ trang 1.
- Không hỗ trợ chỉ số: `code:VNINDEX` trả 200 với data rỗng.
- `/v4/foreigns` (q=code:X~tradingDate:gte:..~tradingDate:lte:..; size 1000 được chấp nhận):
  giá trị đồng, khối lượng cổ phiếu (số thực), `currentRoom` = room còn lại; dòng chỉ số
  (`type: INDEX`, vd VNINDEX) không có `totalRoom`/`currentRoom`. Dữ liệu từ 30/08/2018.
- `/v4/stocks` (q=type:STOCK~status:LISTED~floor:HOSE): 412 dòng, `listedDate` YYYY-MM-DD.
- `/v4/industry_classification` (q=industryLevel:2): `codeList` = các mã cách nhau dấu phẩy.
"""

from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any

from stocklake.common.http import HttpClient
from stocklake.common.logging import get_logger
from stocklake.sources.base import (
    PRICE_UNIT_KVND,
    DailyBar,
    ForeignFlow,
    SourceClient,
    SourceParseError,
    SymbolInfo,
)

log = get_logger(__name__)

SOURCE_NAME = "vndirect"
BASE_URL = "https://api-finfo.vndirect.com.vn"
PRICES_URL = f"{BASE_URL}/v4/stock_prices"
FOREIGNS_URL = f"{BASE_URL}/v4/foreigns"
STOCKS_URL = f"{BASE_URL}/v4/stocks"
INDUSTRY_URL = f"{BASE_URL}/v4/industry_classification"
DSTOCK_URL = "https://dstock.vndirect.com.vn"

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)
HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "application/json, text/plain, */*",
    "Referer": f"{DSTOCK_URL}/",
    "Origin": DSTOCK_URL,
}

PAGE_SIZE = 500  # một năm ~250 phiên nên thường chỉ 1 trang
FLOW_PAGE_SIZE = 1000  # khối ngoại: ~2000 dòng/mã từ 2018 nên ~3 trang
LIST_PAGE_SIZE = 1000
MAX_PAGES = 200  # chặn vòng lặp vô hạn nếu API trả trang lạ


# ----------------------------------------------------------------- parse thuần


def _num(x: Any) -> float | None:
    if x is None or isinstance(x, bool):
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def parse_stock_prices_page(payload: Any, symbol: str | None = None) -> list[DailyBar]:
    """Phân tích `data` của một trang stock_prices thành DailyBar (chưa lọc/sắp xếp).

    Ánh xạ: adOpen/adHigh/adLow/adClose -> open/high/low/close (giá điều chỉnh),
    close -> raw_close (giá gốc). Khối lượng lấy `nmVolume` (khớp lệnh); thoả thuận
    (`ptVolume`) KHÔNG cộng vào. Đã đối chiếu 10 phiên FPT 11/2026: VCI volume == nmVolume.
    Dòng thiếu giá/ngày bị bỏ, có log.
    """
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise SourceParseError("VNDirect: payload phải là object có `data` là list")
    out: list[DailyBar] = []
    skipped = 0
    for row in payload["data"]:
        if not isinstance(row, dict):
            raise SourceParseError(f"VNDirect: dòng phải là object, nhận {type(row).__name__}")
        try:
            d = datetime.strptime(str(row.get("date")), "%Y-%m-%d").date()
        except ValueError:
            skipped += 1
            continue
        code = row.get("code")
        if not isinstance(code, str) or not code:
            skipped += 1
            continue
        if symbol is not None and code != symbol:
            skipped += 1
            continue
        o, h, lo, c = (_num(row.get(k)) for k in ("adOpen", "adHigh", "adLow", "adClose"))
        vol = _num(row.get("nmVolume"))
        if None in (o, h, lo, c, vol):
            skipped += 1
            continue
        out.append(
            DailyBar(
                code, d, o, h, lo, c, int(round(vol)),  # type: ignore[arg-type]
                _num(row.get("close")), PRICE_UNIT_KVND, SOURCE_NAME,
            )
        )  # fmt: skip
    if skipped:
        log.warning("VNDirect: bỏ %d/%d dòng không hợp lệ", skipped, len(payload["data"]))
    return out


def page_info(payload: dict) -> tuple[int | None, int | None]:
    """(totalPages, size) nếu có; trang sau trang 1 không có totalPages."""
    tp, size = payload.get("totalPages"), payload.get("size")
    return (
        tp if isinstance(tp, int) and not isinstance(tp, bool) else None,
        size if isinstance(size, int) and not isinstance(size, bool) else None,
    )


def _data_list(payload: Any) -> list:
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise SourceParseError("VNDirect: payload phải là object có `data` là list")
    for row in payload["data"]:
        if not isinstance(row, dict):
            raise SourceParseError(f"VNDirect: dòng phải là object, nhận {type(row).__name__}")
    return payload["data"]


def _date(v: Any) -> date | None:
    try:
        return datetime.strptime(str(v), "%Y-%m-%d").date()
    except ValueError:
        return None


def parse_foreigns_page(payload: Any, symbol: str | None = None) -> list[ForeignFlow]:
    """Phân tích một trang `/v4/foreigns` thành ForeignFlow (chưa lọc/sắp xếp).

    `room_left` = `currentRoom`, None khi khoá vắng (dòng chỉ số). Khối lượng làm tròn thành
    số nguyên; giá trị giữ đồng. Dòng thiếu ngày/mã/số liệu bị bỏ, có log.
    """
    data = _data_list(payload)
    out: list[ForeignFlow] = []
    skipped = 0
    for row in data:
        d = _date(row.get("tradingDate"))
        code = row.get("code")
        if d is None or not isinstance(code, str) or not code:
            skipped += 1
            continue
        if symbol is not None and code != symbol:
            skipped += 1
            continue
        bv, sv, nv = (_num(row.get(k)) for k in ("buyVol", "sellVol", "netVol"))
        bval, sval, nval = (_num(row.get(k)) for k in ("buyVal", "sellVal", "netVal"))
        if None in (bv, sv, nv, bval, sval, nval):
            skipped += 1
            continue
        out.append(
            ForeignFlow(
                code, d, int(round(bv)), int(round(sv)), int(round(nv)),  # type: ignore[arg-type]
                bval, sval, nval, _num(row.get("currentRoom")), SOURCE_NAME,  # type: ignore[arg-type]
            )
        )  # fmt: skip
    if skipped:
        log.warning("VNDirect foreigns: bỏ %d/%d dòng không hợp lệ", skipped, len(data))
    return out


def parse_stocks_page(payload: Any) -> list[SymbolInfo]:
    """Phân tích một trang `/v4/stocks` thành SymbolInfo (icb_code=None, điền ở bước sau)."""
    data = _data_list(payload)
    out: list[SymbolInfo] = []
    skipped = 0
    for row in data:
        code = row.get("code")
        if not isinstance(code, str) or not code:
            skipped += 1
            continue
        name = row.get("companyName")
        out.append(
            SymbolInfo(
                code, row.get("floor") or None, name if isinstance(name, str) and name else None,
                None, _date(row.get("listedDate")), row.get("type") or None, SOURCE_NAME,
            )
        )  # fmt: skip
    if skipped:
        log.warning("VNDirect stocks: bỏ %d/%d dòng không có mã", skipped, len(data))
    return out


def parse_industry_page(payload: Any) -> list[tuple[str, list[str]]]:
    """Phân tích một trang `/v4/industry_classification` thành [(industryCode, [mã, ...])]."""
    data = _data_list(payload)
    out: list[tuple[str, list[str]]] = []
    for row in data:
        code = row.get("industryCode")
        if not isinstance(code, str) or not code:
            log.warning("VNDirect industry: bỏ dòng không có industryCode")
            continue
        raw = row.get("codeList")
        syms = (
            [s.strip().upper() for s in raw.split(",") if s.strip()] if isinstance(raw, str) else []
        )
        out.append((code, syms))
    return out


# ----------------------------------------------------------------- client


class VndirectClient(SourceClient):
    name = SOURCE_NAME

    def __init__(self, http: HttpClient | None = None, max_per_second: float = 2.0):
        self.http = http or HttpClient(SOURCE_NAME, max_per_second=max_per_second)
        # Số lệnh GET logic đã gửi (mỗi trang một lần; retry bên trong HttpClient không đếm thêm).
        self.requests = 0

    def _get(self, url: str, params: dict) -> Any:
        self.requests += 1
        return self.http.get_json(url, params=params, headers=dict(HEADERS))

    def _paged(self, url: str, params: dict, parse: Any, page_size: int) -> list:
        """Duyệt trang 1..; dừng như `daily_bars` (totalPages ở trang 1, hoặc trang ngắn/rỗng)."""
        out: list = []
        total_pages: int | None = None
        for page in range(1, MAX_PAGES + 1):
            payload = self._get(url, {**params, "size": page_size, "page": page})
            out.extend(parse(payload))  # parse kiểm cấu trúc trước khi đếm dòng
            n_raw = len(payload["data"])
            tp, size = page_info(payload)
            if page == 1:
                total_pages = tp
            if n_raw == 0:
                break
            if total_pages is not None:
                if page >= total_pages:
                    break
            elif n_raw < (size or page_size):
                break
        else:
            log.warning("VNDirect %s: chạm MAX_PAGES=%d", url, MAX_PAGES)
        return out

    @staticmethod
    def build_query(symbol: str, start: date, end: date) -> str:
        return f"code:{symbol}~date:gte:{start.isoformat()}~date:lte:{end.isoformat()}"

    def daily_bars(self, symbol: str, start: date, end: date) -> list[DailyBar]:
        """Nến ngày điều chỉnh trong [start, end] (gồm hai đầu), tăng dần.

        Chỉ số (VNINDEX, ...) không có ở endpoint này: trả list rỗng.
        """
        if end < start:
            raise ValueError("end < start")
        q = self.build_query(symbol, start, end)
        bars: list[DailyBar] = []
        total_pages: int | None = None
        for page in range(1, MAX_PAGES + 1):
            params = {"q": q, "sort": "date:asc", "size": PAGE_SIZE, "page": page}
            payload = self.http.get_json(PRICES_URL, params=params, headers=dict(HEADERS))
            rows = parse_stock_prices_page(payload, symbol)
            n_raw = len(payload["data"])
            tp, size = page_info(payload)
            if page == 1:
                total_pages = tp
            bars.extend(rows)
            if n_raw == 0:
                break
            if total_pages is not None:
                if page >= total_pages:
                    break
            elif n_raw < (size or PAGE_SIZE):
                break
        else:
            log.warning("VNDirect %s: chạm MAX_PAGES=%d", symbol, MAX_PAGES)
        bars = [b for b in bars if start <= b.trade_date <= end]
        bars.sort(key=lambda b: b.trade_date)
        return bars

    def foreign_flow(self, symbol: str, start: date, end: date) -> list[ForeignFlow]:
        """Khối ngoại theo ngày trong [start, end] (gồm hai đầu), tăng dần; có cả chỉ số."""
        if end < start:
            raise ValueError("end < start")
        q = f"code:{symbol}~tradingDate:gte:{start.isoformat()}~tradingDate:lte:{end.isoformat()}"
        rows = self._paged(
            FOREIGNS_URL, {"q": q, "sort": "tradingDate:asc"},
            lambda p: parse_foreigns_page(p, symbol), FLOW_PAGE_SIZE,
        )  # fmt: skip
        rows = [r for r in rows if start <= r.trade_date <= end]
        rows.sort(key=lambda r: r.trade_date)
        return rows

    def list_symbols(
        self, board: str | None = "HOSE", symbol_type: str = "STOCK"
    ) -> list[SymbolInfo]:
        """Mã đang niêm yết (status LISTED) của sàn `board` (None = mọi sàn); icb_code=None."""
        q = f"type:{symbol_type}~status:LISTED" + (f"~floor:{board}" if board else "")
        return self._paged(STOCKS_URL, {"q": q}, parse_stocks_page, LIST_PAGE_SIZE)

    def industry_map(self, level: int = 2) -> dict[str, str]:
        """symbol -> industryCode ICB cấp `level`; mã nằm ở hai ngành thì giữ ngành đầu."""
        items = self._paged(
            INDUSTRY_URL, {"q": f"industryLevel:{level}"}, parse_industry_page, 100
        )  # fmt: skip
        out: dict[str, str] = {}
        for code, syms in items:
            for s in syms:
                if s in out and out[s] != code:
                    log.warning(
                        "VNDirect industry: %s thuộc %s và %s, giữ %s", s, out[s], code, out[s]
                    )
                    continue
                out[s] = code
        return out
