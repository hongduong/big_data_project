from datetime import date, datetime

import pytest

from stocklake.common.http import SourceBlockedError
from stocklake.sources.base import MacroObs, SourceParseError
from stocklake.sources.fred import GRAPH_URL, FredClient, parse_fredgraph_csv
from stocklake.sources.yahoo import YahooClient, close_pairs, pairs_to_obs

NAN = float("nan")


# ------------------------------------------------------------- Yahoo


class FakeSeries:
    def __init__(self, pairs):
        self.pairs = pairs

    def items(self):
        return iter(self.pairs)


class FlatFrame:
    """Giống DataFrame cột phẳng: frame['Close'] -> Series."""

    def __init__(self, pairs):
        self.pairs = pairs

    def __len__(self):
        return len(self.pairs)

    def __getitem__(self, key):
        if key != "Close":
            raise KeyError(key)
        return FakeSeries(self.pairs)


class SubFrame:
    """frame['Close'] của cột MultiIndex: DataFrame con có cột là mã."""

    def __init__(self, cols):
        self.cols = cols
        self.columns = list(cols)

    def __getitem__(self, key):
        return FakeSeries(self.cols[key])


class MultiFrame(FlatFrame):
    def __init__(self, cols):
        self.cols = cols

    def __len__(self):
        return 1

    def __getitem__(self, key):
        if key != "Close":
            raise KeyError(key)
        return SubFrame(self.cols)


class Ts:  # giống pandas.Timestamp
    def __init__(self, d):
        self.d = d

    def date(self):
        return self.d


def test_pairs_to_obs_skips_nan_sorts_and_filters():
    pairs = [
        (Ts(date(2026, 11, 11)), 4.5),
        (Ts(date(2026, 11, 10)), 4.4),
        (Ts(date(2026, 11, 12)), NAN),
        (Ts(date(2026, 11, 13)), None),
        (date(2026, 12, 1), 9.0),  # ngoài khoảng
    ]
    out = pairs_to_obs("^TNX", pairs, date(2026, 11, 1), date(2026, 11, 30))
    assert out == [
        MacroObs("^TNX", date(2026, 11, 10), 4.4, "yahoo"),
        MacroObs("^TNX", date(2026, 11, 11), 4.5, "yahoo"),
    ]


def test_close_pairs_flat_multi_and_empty():
    p = [(Ts(date(2026, 1, 2)), 1.0)]
    assert close_pairs(FlatFrame(p), "^TNX") == p
    assert close_pairs(MultiFrame({"^TNX": p}), "^TNX") == p
    assert close_pairs(MultiFrame({"OTHER": p}), "^TNX") == p  # cột duy nhất
    assert close_pairs(FlatFrame([]), "^TNX") == []
    assert close_pairs(None, "^TNX") == []
    with pytest.raises(SourceParseError):
        close_pairs(MultiFrame({"A": p, "B": p}), "^TNX")


def make_yahoo(download, ticks=None):
    ticks = ticks if ticks is not None else iter(range(0, 1000, 10))
    sleeps = []
    c = YahooClient(download=download, clock=lambda: 0.0, sleep=sleeps.append)
    return c, sleeps


def test_yahoo_macro_series_params_and_end_exclusive():
    seen = {}

    def dl(ticker, **kw):
        seen.update(ticker=ticker, **kw)
        return MultiFrame({"^TNX": [(Ts(date(2026, 11, 10)), 4.4), (Ts(date(2026, 11, 11)), NAN)]})

    c, _ = make_yahoo(dl)
    out = c.macro_series("^TNX", date(2026, 11, 1), date(2026, 11, 30))
    assert [o.obs_date for o in out] == [date(2026, 11, 10)]
    assert seen == {
        "ticker": "^TNX", "start": "2026-11-01", "end": "2026-12-01",
        "auto_adjust": False, "progress": False, "threads": False,
    }  # fmt: skip
    assert c.capabilities == frozenset()  # macro_series không nằm trong danh sách cũ


def test_yahoo_empty_frame_is_empty_list():
    c, _ = make_yahoo(lambda t, **kw: FlatFrame([]))
    assert c.macro_series("^VIX", date(2026, 1, 1), date(2026, 1, 31)) == []


def test_yahoo_throttle_sleeps_between_calls():
    c, sleeps = make_yahoo(lambda t, **kw: FlatFrame([]))
    c.macro_series("A", date(2026, 1, 1), date(2026, 1, 2))
    assert sleeps == []
    c.macro_series("B", date(2026, 1, 1), date(2026, 1, 2))
    assert sleeps == [1.0]  # đồng hồ giả đứng yên


class YFRateLimitError(Exception):
    pass


@pytest.mark.parametrize(
    "exc", [YFRateLimitError("x"), RuntimeError("HTTP 429"), RuntimeError("Too Many Requests.")]
)
def test_yahoo_rate_limit_becomes_blocked(exc):
    def dl(t, **kw):
        raise exc

    c, _ = make_yahoo(dl)
    with pytest.raises(SourceBlockedError):
        c.macro_series("^TNX", date(2026, 1, 1), date(2026, 1, 2))


def test_yahoo_other_errors_propagate():
    def dl(t, **kw):
        raise ValueError("boom")

    c, _ = make_yahoo(dl)
    with pytest.raises(ValueError):
        c.macro_series("^TNX", date(2026, 1, 1), date(2026, 1, 2))


# ------------------------------------------------------------- FRED

CSV_NEW = "observation_date,DGS10\n2026-11-10,4.98\n2026-11-11,\n2026-11-12,5.01\n"
CSV_OLD = "DATE,DGS10\n2026-11-10,4.98\n2026-11-11,.\n"


def test_parse_fred_new_and_old_header():
    out = parse_fredgraph_csv(CSV_NEW, "DGS10")
    assert [(o.obs_date, o.value) for o in out] == [
        (date(2026, 11, 10), 4.98),
        (date(2026, 11, 11), None),
        (date(2026, 11, 12), 5.01),
    ]
    assert all(o.series_id == "DGS10" and o.source == "fred" for o in out)
    old = parse_fredgraph_csv(CSV_OLD, "DGS10")
    assert [o.value for o in old] == [4.98, None]


@pytest.mark.parametrize(
    "text",
    [
        "",
        "<html>Not found</html>",
        "foo,DGS10\n2026-11-10,1\n",
        "observation_date,DGS10\nnot-a-date,1\n",
        "observation_date,DGS10\n2026-11-10,abc\n",
        "observation_date,DGS10\n2026-11-10\n",
    ],
)
def test_parse_fred_bad_input(text):
    with pytest.raises(SourceParseError):
        parse_fredgraph_csv(text, "DGS10")


class FakeHttp:
    def __init__(self, text):
        self.text = text
        self.calls = []

    def get_text(self, url, params=None, headers=None):
        self.calls.append((url, params))
        return self.text


def test_fred_client_params_and_range_filter():
    http = FakeHttp(CSV_NEW)
    out = FredClient(http=http).macro_series("DGS10", date(2026, 11, 11), date(2026, 11, 12))
    assert http.calls == [(GRAPH_URL, {"id": "DGS10", "cosd": "2026-11-11", "coed": "2026-11-12"})]
    assert [o.obs_date for o in out] == [date(2026, 11, 11), date(2026, 11, 12)]
    assert isinstance(out[0].obs_date, date) and not isinstance(out[0].obs_date, datetime)


def test_fred_default_http_timeout_60():
    assert FredClient().http.timeout == 60.0
