from datetime import date, datetime, timezone

from stocklake.common.http import SourceBlockedError
from stocklake.contracts import available_at
from stocklake.ingestion.collectors.company_profile import (
    CompanyProfileCollector,
)
from stocklake.ingestion.collectors.company_profile import (
    file_columns as profile_columns,
)
from stocklake.ingestion.collectors.company_profile import (
    file_path as profile_path,
)
from stocklake.ingestion.collectors.foreign_flow import (
    ForeignFlowCollector,
    file_columns,
    file_path,
    summarize,
)
from stocklake.ingestion.framework import JsonFileStateStore
from stocklake.sources.base import ForeignFlow, SourceClient, SymbolInfo

UTC = timezone.utc
NOW = datetime(2026, 11, 24, 3, 0, tzinfo=UTC)
IDENT = lambda rows: rows  # noqa: E731


def flow(sym, d, room=None):
    return ForeignFlow(sym, d, 1, 2, -1, 10.0, 20.0, -10.0, room, "vndirect")


class FakeSource(SourceClient):
    name = "vndirect"

    def __init__(self, data=None, error=None, per_call=3):
        self.data = data or {}
        self.error = error
        self.calls = []
        self.requests = 0
        self.per_call = per_call

    def foreign_flow(self, symbol, start, end):
        self.calls.append((symbol, start, end))
        self.requests += self.per_call
        if self.error and symbol in self.error:
            raise self.error[symbol]
        return self.data.get(symbol, [])


class FakeWriter:
    def __init__(self):
        self.writes = []

    def write(self, table, path):
        self.writes.append((path, table))

    @property
    def by_path(self):
        return dict(self.writes)


def data():
    return {
        "FPT": [flow("FPT", date(2025, 12, 30), 1.0), flow("FPT", date(2026, 1, 5), 2.0),
                flow("FPT", date(2026, 1, 6), 3.0)],
        "VNINDEX": [flow("VNINDEX", date(2026, 1, 5))],
    }  # fmt: skip


def make(
    tmp_path, source, symbols=("FPT", "VNINDEX"), start=date(2018, 8, 30), end=date(2026, 11, 24)
):
    w = FakeWriter()
    state = JsonFileStateStore(tmp_path / "s.json")
    col = ForeignFlowCollector([source], state, w, symbols, start, end, now=NOW, to_table=IDENT)
    return col, w


def test_year_split_paths_and_metadata(tmp_path):
    src = FakeSource(data())
    col, w = make(tmp_path, src)
    res = col.run()
    assert len(res.done) == 2 and not res.failed
    paths = set(w.by_path)
    root = "/data/raw/foreign_flow/source=vndirect"
    assert paths == {
        f"{root}/year=2025/FPT.parquet", f"{root}/year=2026/FPT.parquet",
        f"{root}/year=2026/VNINDEX.parquet",
    }  # fmt: skip
    assert file_path("FPT", 2026) == f"{root}/year=2026/FPT.parquet"
    rows = w.by_path[f"{root}/year=2026/FPT.parquet"]
    assert len(rows) == 2
    r = rows[0]
    assert tuple(r) == file_columns() and "source" not in r and "year" not in r
    assert r["available_at"] == available_at.foreign_flow(date(2026, 1, 5))
    assert r["room_left"] == 2.0 and r["ingest_ts"].tzinfo is not None
    assert w.by_path[f"{root}/year=2026/VNINDEX.parquet"][0]["room_left"] is None
    assert col.rows_written == 4 and col.files_written == 3
    assert (col.first_date, col.last_date) == (date(2025, 12, 30), date(2026, 1, 6))


def test_resume_skips_done_and_refetches_next_day(tmp_path):
    src = FakeSource(data())
    col, _ = make(tmp_path, src, symbols=("FPT",))
    col.run()
    col2, w2 = make(tmp_path, src, symbols=("FPT", "VNINDEX"))
    res = col2.run()
    assert len(res.skipped) == 1 and len(res.done) == 1
    assert [c[0] for c in src.calls] == ["FPT", "VNINDEX"]
    col3, w3 = make(tmp_path, src, symbols=("FPT",), end=date(2026, 11, 25))
    assert len(col3.run().done) == 1 and w3.writes  # đổi end -> lấy lại


def test_empty_symbol_no_file_but_done(tmp_path):
    col, w = make(tmp_path, FakeSource({}), symbols=("ZZZ",))
    res = col.run()
    assert res.done and not w.writes


def test_blocked_stops_and_resumes(tmp_path):
    err = SourceBlockedError("x", 429, "u", "120", 120.0)
    src = FakeSource(data(), error={"VNINDEX": err})
    col, w = make(tmp_path, src, symbols=("FPT", "VNINDEX", "VNM"))
    res = col.run()
    assert res.stopped_blocked and len(res.done) == 1 and len(res.failed) == 1
    assert [c[0] for c in src.calls] == ["FPT", "VNINDEX"]  # VNM không bị gọi
    out = summarize(res, col, ["FPT", "VNINDEX", "VNM"])
    assert out["stopped_blocked"] is True
    assert out["blocked"]["retry_after_seconds"] == 120.0 and out["blocked"]["status"] == 429
    # lượt sau: FPT được bỏ qua
    src2 = FakeSource(data())
    col2, _ = make(tmp_path, src2, symbols=("FPT", "VNINDEX", "VNM"))
    r2 = col2.run()
    assert len(r2.skipped) == 1 and [c[0] for c in src2.calls] == ["VNINDEX", "VNM"]


def test_request_counting(tmp_path):
    src = FakeSource(data())
    col, _ = make(tmp_path, src)
    res = col.run()
    out = summarize(res, col, ["FPT", "VNINDEX"])
    assert out["requests"] == 6
    assert out["requests_per_symbol"] == {"min": 3, "median": 3, "max": 3}
    assert out["requests_by_symbol"] == {"FPT": 3, "VNINDEX": 3}
    assert out["rows_written"] == 4 and out["files_written"] == 3
    assert out["first_trade_date"] == "2025-12-30" and out["last_trade_date"] == "2026-01-06"
    many = summarize(res, col, [f"S{i}" for i in range(11)])
    assert "requests_by_symbol" not in many


# ------------------------------------------------------------- company_profile


def info(sym, listed=date(2006, 12, 13)):
    return SymbolInfo(sym, "HOSE", f"Cty {sym}", None, listed, "STOCK", "vndirect")


class ProfileSource(SourceClient):
    name = "vndirect"

    def __init__(self, infos, icb, error=None):
        self.infos, self.icb, self.error = infos, icb, error
        self.requests = 0
        self.boards = []

    def list_symbols(self, board=None):
        self.requests += 1
        self.boards.append(board)
        return self.infos

    def industry_map(self, level=2):
        self.requests += 1
        if self.error:
            raise self.error
        return self.icb


def test_profile_join_and_file():
    src = ProfileSource(
        [info("FPT"), info("AAA", None), info("BBB")], {"FPT": "1000", "BBB": "0500"}
    )
    w = FakeWriter()
    out = CompanyProfileCollector(src, w, "HOSE", NOW, to_table=IDENT).run()
    assert src.boards == ["HOSE"]
    assert out["rows"] == 3 and out["with_icb"] == 2 and out["without_icb"] == ["AAA"]
    assert out["with_listed_date"] == 2 and out["requests"] == 2 and out["failed"] == 0
    path = "/data/raw/company_profile/snapshot_date=2026-11-24/vndirect.parquet"
    assert profile_path(date(2026, 11, 24)) == path and list(w.by_path) == [path]
    rows = w.by_path[path]
    assert tuple(rows[0]) == profile_columns() and "snapshot_date" not in rows[0]
    assert rows[0]["icb_code"] == "1000" and rows[1]["icb_code"] is None
    assert rows[0]["available_at"] == rows[0]["ingest_ts"]


def test_profile_blocked_and_empty_write_nothing():
    err = SourceBlockedError("x", 429, "u", "60", 60.0)
    w = FakeWriter()
    out = CompanyProfileCollector(ProfileSource([info("FPT")], {}, err), w, "HOSE", NOW).run()
    assert out["stopped_blocked"] and out["failed"] == 1 and not w.writes
    assert out["retry_after_seconds"] == 60.0 and out["requests"] == 2
    out = CompanyProfileCollector(ProfileSource([], {}), w, "HOSE", NOW).run()
    assert out["failed"] == 1 and not w.writes
