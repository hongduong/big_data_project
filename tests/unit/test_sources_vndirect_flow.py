from datetime import date

import pytest

from stocklake.common.http import HttpClient, RetryPolicy, SourceBlockedError
from stocklake.sources.base import SourceParseError
from stocklake.sources.vndirect import (
    FOREIGNS_URL,
    INDUSTRY_URL,
    STOCKS_URL,
    VndirectClient,
    parse_foreigns_page,
    parse_industry_page,
    parse_stocks_page,
)


class FakeResponse:
    def __init__(self, payload, status=200):
        self.status_code = status
        self._p = payload

    def json(self):
        return self._p


class FakeSession:
    def __init__(self, *payloads):
        self.payloads = list(payloads)
        self.calls = []

    def request(self, method, url, **kw):
        self.calls.append((method, url, kw))
        p = self.payloads.pop(0)
        return p if isinstance(p, FakeResponse) else FakeResponse(p)


def client(*payloads):
    s = FakeSession(*payloads)
    http = HttpClient(
        "vndirect", max_per_second=1000, retry=RetryPolicy(jitter=0.0), session=s,
        sleep=lambda _: None,
    )  # fmt: skip
    return VndirectClient(http), s


def frow(d, code="FPT", **kw):
    row = {
        "code": code, "type": "STOCK", "tradingDate": d, "floor": "HOSE",
        "buyVal": 100.0, "sellVal": 13686500.0, "netVal": -13686400.0,
        "buyVol": 1.0, "sellVol": 309.6, "netVol": -308.6,
        "totalRoom": 300682018.0, "currentRoom": 5.0,
    }  # fmt: skip
    row.update(kw)
    return row


# ------------------------------------------------------------- parse


def test_parse_foreigns_stock_and_index():
    idx = frow("2026-11-02", "VNINDEX", type="INDEX")
    del idx["totalRoom"], idx["currentRoom"]
    out = parse_foreigns_page({"data": [frow("2026-11-02"), idx]})
    a, b = out
    assert a.symbol == "FPT" and a.trade_date == date(2026, 11, 2) and a.source == "vndirect"
    assert (a.buy_vol, a.sell_vol, a.net_vol) == (1, 310, -309)
    assert all(isinstance(v, int) for v in (a.buy_vol, a.sell_vol, a.net_vol))
    assert a.sell_val == 13686500.0 and a.room_left == 5.0
    assert b.symbol == "VNINDEX" and b.room_left is None


def test_parse_foreigns_skips_bad_rows_and_filters_symbol():
    rows = [
        frow("xx"), frow("2026-11-02", None), frow("2026-11-02", buyVal=None),
        frow("2026-11-02", "VNM"), frow("2026-11-03"),
    ]  # fmt: skip
    out = parse_foreigns_page({"data": rows}, "FPT")
    assert [f.trade_date for f in out] == [date(2026, 11, 3)]


def test_parse_stocks():
    rows = [
        {"code": "FPT", "type": "STOCK", "floor": "HOSE", "companyName": "Công ty Cổ phần FPT",
         "listedDate": "2006-12-13", "delistedDate": "2025-11-28"},
        {"code": "XXX", "type": "STOCK", "floor": "HOSE", "listedDate": "bad"},
        {"type": "STOCK"},
    ]  # fmt: skip
    a, b = parse_stocks_page({"data": rows})
    assert (a.symbol, a.exchange, a.company_name, a.symbol_type) == (
        "FPT", "HOSE", "Công ty Cổ phần FPT", "STOCK",
    )  # fmt: skip
    assert a.listed_date == date(2006, 12, 13) and a.icb_code is None and a.source == "vndirect"
    assert b.listed_date is None and b.company_name is None


def test_parse_industry():
    page = {"data": [
        {"industryCode": "0500", "codeList": "BSR, MTS,pvd"},
        {"industryCode": "9999"},
        {"codeList": "A"},
    ]}  # fmt: skip
    assert parse_industry_page(page) == [("0500", ["BSR", "MTS", "PVD"]), ("9999", [])]


@pytest.mark.parametrize("fn", [parse_foreigns_page, parse_stocks_page, parse_industry_page])
def test_bad_structure(fn):
    for bad in (None, [], {"data": None}, {"x": 1}, {"data": [1]}):
        with pytest.raises(SourceParseError):
            fn(bad)


# ------------------------------------------------------------- client


def test_foreign_flow_paging_and_request_counter():
    p1 = {"data": [frow("2026-11-03"), frow("2026-11-02")], "currentPage": 1, "size": 2,
          "totalElements": 3, "totalPages": 2}  # fmt: skip
    p2 = {"data": [frow("2026-11-04")], "currentPage": 2, "size": 2}
    c, s = client(p1, p2)
    out = c.foreign_flow("FPT", date(2026, 11, 1), date(2026, 11, 30))
    assert [f.trade_date.day for f in out] == [2, 3, 4]  # sắp tăng dần
    assert len(s.calls) == 2 and c.requests == 2
    assert s.calls[0][1] == FOREIGNS_URL
    params = s.calls[0][2]["params"]
    assert params["q"] == "code:FPT~tradingDate:gte:2026-11-01~tradingDate:lte:2026-11-30"
    assert params["sort"] == "tradingDate:asc" and params["size"] == 1000
    assert [call[2]["params"]["page"] for call in s.calls] == [1, 2]


def test_foreign_flow_range_filter_short_page_and_errors():
    c, s = client(
        {"data": [frow("2026-10-01"), frow("2026-11-02")], "currentPage": 1, "size": 1000}
    )
    out = c.foreign_flow("FPT", date(2026, 11, 1), date(2026, 11, 30))
    assert len(out) == 1 and len(s.calls) == 1
    with pytest.raises(ValueError):
        c.foreign_flow("FPT", date(2026, 11, 2), date(2026, 11, 1))
    c, _ = client(FakeResponse({}, 429))
    with pytest.raises(SourceBlockedError):
        c.foreign_flow("FPT", date(2026, 11, 1), date(2026, 11, 2))
    assert c.requests == 1


def test_list_symbols_query():
    c, s = client({"data": [{"code": "FPT", "floor": "HOSE"}], "totalPages": 1, "size": 1000})
    assert [i.symbol for i in c.list_symbols("HOSE")] == ["FPT"]
    assert s.calls[0][1] == STOCKS_URL
    assert s.calls[0][2]["params"]["q"] == "type:STOCK~status:LISTED~floor:HOSE"
    c, s = client({"data": [], "totalPages": 1, "size": 1000})
    c.list_symbols(None)
    assert s.calls[0][2]["params"]["q"] == "type:STOCK~status:LISTED"


def test_industry_map_keeps_first_on_duplicate():
    page = {"data": [
        {"industryCode": "0500", "codeList": "BSR,PVD"},
        {"industryCode": "1700", "codeList": "PVD,HPG"},
    ], "totalPages": 1, "size": 100}  # fmt: skip
    c, s = client(page)
    assert c.industry_map(2) == {"BSR": "0500", "PVD": "0500", "HPG": "1700"}
    assert s.calls[0][1] == INDUSTRY_URL
    assert s.calls[0][2]["params"]["q"] == "industryLevel:2"
