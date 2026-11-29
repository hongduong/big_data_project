import importlib.util
from datetime import date, datetime, timezone
from pathlib import Path

from stocklake.common.http import SourceBlockedError
from stocklake.contracts import get_schema
from stocklake.ingestion.collectors.macro_daily import (
    MacroDailyCollector,
    build_rows,
    file_columns,
    file_path,
    run_macro_daily_summary,
    safe_series_name,
    select_series,
)
from stocklake.ingestion.framework import JsonFileStateStore
from stocklake.sources.base import MacroObs, SourceClient

UTC = timezone.utc
NOW = datetime(2026, 11, 29, 3, 0, tzinfo=UTC)
IDENT = lambda rows: rows  # noqa: E731


class FakeSource(SourceClient):
    def __init__(self, name, data=None, errors=None):
        self.name = name
        self.data = data or {}
        self.errors = errors or {}  # series_id -> Exception
        self.calls = []

    def macro_series(self, series_id, start, end):
        self.calls.append((series_id, start, end))
        if series_id in self.errors:
            raise self.errors[series_id]
        return [MacroObs(series_id, d, v, self.name) for d, v in self.data.get(series_id, [])]


class FakeWriter:
    def __init__(self):
        self.writes = []

    def write(self, table, path):
        self.writes.append((path, table))

    @property
    def by_path(self):
        return {p: r for p, r in self.writes}


def make(tmp_path, sources, series):
    state = JsonFileStateStore(tmp_path / "s.json")
    w = FakeWriter()
    col = MacroDailyCollector(
        sources, state, w, series, date(2015, 1, 1), date(2026, 11, 29), now=NOW, to_table=IDENT
    )
    return col, w, state


def test_safe_name_and_path():
    assert safe_series_name("^TNX") == "s_TNX"
    assert safe_series_name("BZ=F") == "BZ_F"
    assert safe_series_name(".X") == "s.X"  # file ẩn với Spark/Hadoop
    assert safe_series_name("DX-Y.NYB") == "DX-Y.NYB"
    assert safe_series_name("VND=X") == "VND_X"
    assert file_path("yahoo", "^TNX", "/x/") == "/x/raw/macro_daily/source=yahoo/s_TNX.parquet"
    assert file_path("fred", "DGS10") == "/data/raw/macro_daily/source=fred/DGS10.parquet"


def test_columns_and_available_at_per_source():
    schema = get_schema("raw", "macro_daily")
    assert file_columns() == tuple(c for c in schema.column_names if c != "source")
    d = date(2026, 11, 20)  # thứ Sáu
    rows = build_rows([MacroObs("^TNX", d, 4.5, "yahoo"), MacroObs("DGS10", d, None, "fred")], NOW)
    assert list(rows[0]) == list(file_columns())
    assert rows[0]["available_at"] == datetime(2026, 11, 21, 1, 0, tzinfo=UTC)  # D+1 08:00 VN
    assert rows[1]["available_at"] == datetime(2026, 11, 22, 1, 0, tzinfo=UTC)  # D+2 08:00 VN
    assert rows[1]["value"] is None and rows[0]["ingest_ts"] == NOW
    assert rows[0]["series_id"] == "^TNX"


def data():
    return [(date(2026, 11, 10), 4.4), (date(2026, 11, 11), None), (date(2026, 11, 12), 4.6)]


def test_collector_writes_files_and_counts(tmp_path):
    y = FakeSource("yahoo", {"^TNX": data(), "BZ=F": data()})
    f = FakeSource("fred", {"DGS10": data()})
    col, w, state = make(tmp_path, [y, f], {"yahoo": ["^TNX", "BZ=F"], "fred": ["DGS10"]})
    res = col.run()
    assert not res.failed and not res.stopped_blocked and len(res.done) == 3
    assert sorted(w.by_path) == [
        "/data/raw/macro_daily/source=fred/DGS10.parquet",
        "/data/raw/macro_daily/source=yahoo/BZ_F.parquet",
        "/data/raw/macro_daily/source=yahoo/s_TNX.parquet",
    ]
    assert len(w.by_path["/data/raw/macro_daily/source=yahoo/s_TNX.parquet"]) == 3
    assert dict(col.requests) == {"yahoo": 2, "fred": 1}
    u = col.units["macro_daily/yahoo/s_TNX"]
    assert (u["rows"], u["nulls"], u["first_obs_date"], u["last_obs_date"]) == (
        3, 1, "2026-11-10", "2026-11-12",
    )  # fmt: skip
    assert y.calls[0] == ("^TNX", date(2015, 1, 1), date(2026, 11, 29))
    assert state.is_done("macro_daily", "macro_daily/fred/DGS10")


def test_rerun_always_refetches_and_overwrites_same_path(tmp_path):
    y = FakeSource("yahoo", {"^TNX": data()})
    col, w, _ = make(tmp_path, [y], {"yahoo": ["^TNX"]})
    col.run()
    col.run()
    assert len(y.calls) == 2
    assert [p for p, _ in w.writes] == ["/data/raw/macro_daily/source=yahoo/s_TNX.parquet"] * 2


def test_blocked_stops_that_source_only(tmp_path):
    err = SourceBlockedError("x", 429, "u", "120", 120.0)
    y = FakeSource("yahoo", {"BZ=F": data()}, errors={"^TNX": err})
    f = FakeSource("fred", {"DGS10": data()})
    col, w, _ = make(tmp_path, [y, f], {"yahoo": ["^TNX", "BZ=F"], "fred": ["DGS10"]})
    res = col.run()
    assert res.stopped_blocked
    assert res.failed == ["macro_daily/yahoo/s_TNX"]
    assert dict(col.requests) == {"yahoo": 1, "fred": 1}  # BZ=F không còn được gọi
    assert col.blocked["yahoo"]["retry_after_seconds"] == 120.0
    assert col.blocked["yahoo"]["retry_after_raw"] == "120"
    assert list(w.by_path) == ["/data/raw/macro_daily/source=fred/DGS10.parquet"]


def test_error_and_empty_do_not_stop_or_overwrite(tmp_path):
    y = FakeSource("yahoo", {"BZ=F": data()}, errors={"^TNX": ValueError("boom")})
    col, w, state = make(tmp_path, [y], {"yahoo": ["^TNX", "^VIX", "BZ=F"]})
    res = col.run()
    assert res.failed == ["macro_daily/yahoo/s_TNX", "macro_daily/yahoo/s_VIX"]  # ^VIX rỗng
    assert not res.stopped_blocked and res.done == ["macro_daily/yahoo/BZ_F"]
    assert list(w.by_path) == ["/data/raw/macro_daily/source=yahoo/BZ_F.parquet"]
    assert not state.is_done("macro_daily", "macro_daily/yahoo/s_TNX")


def test_select_series_filters():
    assert set(select_series()) == {"yahoo", "fred"}
    assert select_series(["fred"]) == {"fred": ("DGS10", "DCOILBRENTEU", "SP500", "VIXCLS")}
    assert select_series(None, ["^tnx", "dgs10"]) == {"yahoo": ("^TNX",), "fred": ("DGS10",)}
    assert "DTWEXBGS" not in sum(select_series().values(), ())


def test_run_summary_with_fakes(tmp_path):
    y = FakeSource("yahoo", {"^TNX": data()})
    w = FakeWriter()
    state = JsonFileStateStore(tmp_path / "s.json")
    out = run_macro_daily_summary(
        ["yahoo"], ["^TNX"], date(2026, 11, 1), date(2026, 11, 29),
        writer=w, clients=[y], state=state, to_table=IDENT,
    )  # fmt: skip
    assert out["done"] == 1 and out["failed"] == 0 and out["requests"] == {"yahoo": 1}
    assert out["units"]["macro_daily/yahoo/s_TNX"]["rows"] == 3
    assert out["stopped_blocked"] is False


def test_job_entry_is_importable():
    path = Path(__file__).resolve().parents[2] / "jobs" / "ingest" / "macro_daily.py"
    spec = importlib.util.spec_from_file_location("job_macro_daily", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod._split("a, b,") == ["a", "b"] and mod._split(None) is None
