"""Collector khối ngoại -> raw.foreign_flow (VNDirect `/v4/foreigns`).

Bố cục file (CỐ ĐỊNH, job khác dựa vào):
    <table_path('raw','foreign_flow')>/source=vndirect/year=<YYYY>/<SYMBOL>.parquet
Mỗi (mã, năm) một file, ghi đè nguyên tử khi chạy lại; năm không có dòng thì không ghi file.
File KHÔNG chứa cột phân vùng (`source`, `year`).

Đơn vị việc = MỘT MÃ: lấy cả lịch sử từ `start` (mặc định 30/08/2018, ngày sớm nhất của nguồn)
đến `end` (mặc định hôm nay VN) trong một lượt duyệt trang (~3 request/mã), rồi tách theo năm.

State: khoá `foreign_flow/<SYMBOL>/<start>_<end>`. Lượt chạy bị ngắt thì chạy lại sẽ bỏ qua mã
đã xong và làm tiếp mã kế. Ngày hôm sau `end` đổi nên khoá mới -> lấy lại cả lịch sử của mã
(khối ngoại có dòng mới mỗi phiên, và nguồn có thể sửa số cũ); đổi `start` cũng lấy lại.
Hệ quả: chạy hai lần trong CÙNG một ngày thì lần sau bỏ qua mã đã xong (kể cả khi lần đầu chạy
trước 18:00 chưa có số hôm nay; hôm sau sẽ tự bù).
"""

from __future__ import annotations

import os
import statistics
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict
from datetime import date, datetime, timezone
from typing import Any

from stocklake.common.http import SourceBlockedError
from stocklake.common.logging import get_logger
from stocklake.contracts import available_at, get_schema, table_path, to_arrow
from stocklake.contracts.available_at import VN_TZ
from stocklake.ingestion.collectors.daily_ohlcv import (
    DEFAULT_STATE_DIR,
    STATE_FILE,
    HdfsParquetWriter,
    ParquetWriter,
    load_symbols,
)
from stocklake.ingestion.framework import BaseCollector, RunResult, StateStore, WorkUnit
from stocklake.sources.base import ForeignFlow, SourceClient

log = get_logger(__name__)

NAME = "foreign_flow"
SOURCE = "vndirect"
EARLIEST = date(2018, 8, 30)  # ngày sớm nhất VNDirect có khối ngoại
BULK_MAX_PER_SECOND = 1.0
REQUESTS_BY_SYMBOL_MAX = 10  # số mã tối đa để in `requests_by_symbol`


def file_columns() -> tuple[str, ...]:
    schema = get_schema("raw", NAME)
    return tuple(c for c in schema.column_names if c not in schema.partition_by)


def build_rows(flows: Iterable[ForeignFlow], ingest_ts: datetime) -> list[dict[str, Any]]:
    """ForeignFlow -> dict theo thứ tự cột của schema, bỏ cột phân vùng."""
    cols = file_columns()
    rows = []
    for f in flows:
        vals = asdict(f)
        vals["ingest_ts"] = ingest_ts
        vals["available_at"] = available_at.foreign_flow(f.trade_date)
        rows.append({c: vals[c] for c in cols})
    return rows


def rows_to_table(rows: list[dict[str, Any]]):
    """dict -> pyarrow.Table đúng kiểu schema (pyarrow import trong hàm)."""
    import pyarrow as pa

    full = to_arrow(get_schema("raw", NAME))
    schema = pa.schema([f for f in full if f.name in file_columns()])
    return pa.Table.from_pylist(rows, schema=schema)


def file_path(symbol: str, year: int, base: str | None = None, source: str = SOURCE) -> str:
    root = table_path("raw", NAME) if base is None else table_path("raw", NAME, base)
    return f"{root}/source={source}/year={year}/{symbol}.parquet"


def unit_key(symbol: str, start: date, end: date) -> str:
    return f"{NAME}/{symbol}/{start.isoformat()}_{end.isoformat()}"


class ForeignFlowCollector(BaseCollector):
    name = NAME

    def __init__(
        self,
        sources: Sequence[SourceClient],
        state: StateStore,
        writer: ParquetWriter,
        symbols: Sequence[str],
        start: date,
        end: date,
        now: datetime | None = None,
        to_table: Callable[[list[dict[str, Any]]], Any] | None = None,
        base: str | None = None,
    ):
        super().__init__(sources, state)
        self.writer = writer
        self.symbols = list(symbols)
        self.start, self.end = start, end
        self.now = now or datetime.now(timezone.utc)
        self.to_table = to_table or rows_to_table
        self.base = base
        self.rows_written = 0
        self.files_written = 0
        self.first_date: date | None = None
        self.last_date: date | None = None
        self.requests_by_symbol: dict[str, int] = {}
        self.blocked: dict[str, Any] | None = None  # thông tin lỗi chặn + Retry-After

    def plan(self) -> Iterable[WorkUnit]:
        for sym in self.symbols:
            yield WorkUnit(
                unit_key(sym, self.start, self.end),
                {"symbol": sym, "start": self.start, "end": self.end},
            )

    def fetch(self, unit: WorkUnit, source: SourceClient) -> list[ForeignFlow]:
        p = unit.params
        before = getattr(source, "requests", 0)
        try:
            return source.foreign_flow(p["symbol"], p["start"], p["end"])  # type: ignore[attr-defined]
        except SourceBlockedError as exc:
            self.blocked = {
                "symbol": p["symbol"],
                "status": exc.status,
                "retry_after_raw": exc.retry_after_raw,
                "retry_after_seconds": exc.retry_after_seconds,
            }
            raise
        finally:
            self.requests_by_symbol[p["symbol"]] = getattr(source, "requests", 0) - before

    def write(self, unit: WorkUnit, records: list[ForeignFlow], source_name: str) -> None:
        sym = unit.params["symbol"]
        if not records:
            log.warning("%s: %s không có dòng nào (nguồn %s)", NAME, sym, source_name)
            return
        by_year: dict[int, list[ForeignFlow]] = {}
        for r in records:
            by_year.setdefault(r.trade_date.year, []).append(r)
        ts = datetime.now(timezone.utc)
        for year, flows in sorted(by_year.items()):
            rows = build_rows(flows, ts)
            self.writer.write(self.to_table(rows), file_path(sym, year, self.base, source_name))
            self.rows_written += len(rows)
            self.files_written += 1
        lo, hi = records[0].trade_date, records[-1].trade_date
        self.first_date = lo if self.first_date is None else min(self.first_date, lo)
        self.last_date = hi if self.last_date is None else max(self.last_date, hi)


# ----------------------------------------------------------------- điểm vào tiện dụng


def _state_path() -> str:
    return os.path.join(os.environ.get("COLLECTOR_STATE_DIR", DEFAULT_STATE_DIR), STATE_FILE)


def _run(
    symbols=None, start=None, end=None, settings=None,
    *, writer=None, sources=None, state=None, now=None,
):  # fmt: skip
    from stocklake.ingestion.framework import JsonFileStateStore

    if symbols is None:
        from stocklake.common.config import load_app_conf

        symbols = load_symbols(load_app_conf("symbols", settings))
    now = now or datetime.now(timezone.utc)
    end = end or now.astimezone(VN_TZ).date()
    start = start or EARLIEST
    if sources is None:
        from stocklake.sources.vndirect import VndirectClient

        sources = [VndirectClient(max_per_second=BULK_MAX_PER_SECOND)]
    col = ForeignFlowCollector(
        sources,
        state or JsonFileStateStore(_state_path()),
        writer or HdfsParquetWriter(),
        symbols,
        start,
        end,
        now=now,
    )
    res = col.run()
    log.info(
        "%s: done=%d skipped=%d failed=%d rows=%d files=%d blocked=%s",
        NAME, len(res.done), len(res.skipped), len(res.failed), col.rows_written,
        col.files_written, res.stopped_blocked,
    )  # fmt: skip
    return res, col, list(symbols)


def summarize(res: RunResult, col: ForeignFlowCollector, symbols: Sequence[str]) -> dict[str, Any]:
    counts = list(col.requests_by_symbol.values())
    out: dict[str, Any] = {
        "symbols_requested": len(symbols),
        "done": len(res.done),
        "skipped": len(res.skipped),
        "failed": len(res.failed),
        "failed_keys": res.failed,
        "rows_written": col.rows_written,
        "files_written": col.files_written,
        "requests": sum(counts),
        "requests_per_symbol": (
            {"min": min(counts), "median": statistics.median(counts), "max": max(counts)}
            if counts
            else None
        ),
        "first_trade_date": col.first_date.isoformat() if col.first_date else None,
        "last_trade_date": col.last_date.isoformat() if col.last_date else None,
        "start": col.start.isoformat(),
        "end": col.end.isoformat(),
        "stopped_blocked": res.stopped_blocked,
        "blocked": col.blocked,
    }
    if len(symbols) <= REQUESTS_BY_SYMBOL_MAX:
        out["requests_by_symbol"] = dict(col.requests_by_symbol)
    return out


def run_foreign_flow_summary(
    symbols: Sequence[str] | None = None,
    start: date | None = None,
    end: date | None = None,
    settings=None,
    *,
    writer: ParquetWriter | None = None,
    sources: Sequence[SourceClient] | None = None,
    state: StateStore | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Chạy collector với cấu hình mặc định; trả tóm tắt dạng dict (cho job in JSON)."""
    res, col, syms = _run(
        symbols, start, end, settings, writer=writer, sources=sources, state=state, now=now
    )
    return summarize(res, col, syms)
