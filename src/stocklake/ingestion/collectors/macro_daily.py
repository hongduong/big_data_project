"""Collector vĩ mô hằng ngày -> raw.macro_daily (Yahoo và FRED, KHÔNG dự phòng lẫn nhau).

Bố cục file (CỐ ĐỊNH, job khác dựa vào):
    <table_path('raw','macro_daily')>/source=<source>/<SERIES_SAFE>.parquet
SERIES_SAFE = series_id với ký tự ngoài [A-Za-z0-9._-] đổi thành `_` (`^TNX` -> `s_TNX`:
tên bắt đầu bằng `_`/`.` được thêm `s` vì Spark bỏ qua file ẩn,
`BZ=F` -> `BZ_F`); cột `series_id` trong file vẫn là mã gốc. File KHÔNG chứa cột phân vùng
`source`. Cột: series_id, obs_date, value (nullable), ingest_ts, available_at.

Đơn vị việc = (nguồn, chuỗi); mỗi lượt lấy lại TOÀN BỘ chuỗi từ `start` (mặc định 01/01/2015)
đến `end` (mặc định hôm nay VN) rồi ghi đè file (~3.000 dòng, idempotent). Yahoo và FRED là hai
tập chuỗi khác nhau nên mỗi đơn vị gắn cứng với một nguồn. Vẫn ghi done/failed vào state để
theo dõi, nhưng không bao giờ bỏ qua theo state.
Bị chặn (SourceBlockedError): dừng gọi nguồn đó trong lượt, các đơn vị còn lại của nguồn đó
không chạy; `stopped_blocked` = True.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import date, datetime, timezone
from typing import Any

from stocklake.common.http import SourceBlockedError
from stocklake.common.logging import get_logger
from stocklake.contracts import available_at, get_schema, table_path, to_arrow
from stocklake.contracts.available_at import VN_TZ
from stocklake.ingestion.collectors.daily_ohlcv import (
    HdfsParquetWriter,
    ParquetWriter,
    _state_path,
)
from stocklake.ingestion.framework import BaseCollector, RunResult, StateStore, WorkUnit
from stocklake.sources.base import MacroObs, SourceClient

log = get_logger(__name__)

NAME = "macro_daily"
DEFAULT_START = date(2015, 1, 1)
MACRO_MAX_PER_SECOND = 1.0

# Chuỗi mặc định theo nguồn (Planning mục 0.2). DGS10 ~ ^TNX; DTWEXBGS KHÔNG phải DXY nên bỏ.
DEFAULT_SERIES: dict[str, tuple[str, ...]] = {
    "yahoo": ("^TNX", "DX-Y.NYB", "BZ=F", "^GSPC", "^VIX", "VND=X"),
    "fred": ("DGS10", "DCOILBRENTEU", "SP500", "VIXCLS"),
}
_AVAILABLE_AT: dict[str, Callable[[date], datetime]] = {
    "yahoo": available_at.macro_yfinance,
    "fred": available_at.macro_fred,
}
_UNSAFE_RE = re.compile(r"[^A-Za-z0-9._-]")


# ----------------------------------------------------------------- hàm thuần


def safe_series_name(series_id: str) -> str:
    """Tên file an toàn. Tên bắt đầu bằng `_` hoặc `.` được thêm `s` phía trước: Spark và Hadoop
    coi file như vậy là file ẩn và KHÔNG đọc (đã gặp 29/11/2026 với `^TNX`, `^GSPC`, `^VIX`)."""
    name = _UNSAFE_RE.sub("_", series_id)
    return f"s{name}" if name[:1] in ("_", ".") else name


def file_columns() -> tuple[str, ...]:
    """Cột trong file = schema raw.macro_daily trừ cột phân vùng `source`."""
    schema = get_schema("raw", NAME)
    return tuple(c for c in schema.column_names if c not in schema.partition_by)


def file_path(source: str, series_id: str, base: str | None = None) -> str:
    root = table_path("raw", NAME) if base is None else table_path("raw", NAME, base)
    return f"{root}/source={source}/{safe_series_name(series_id)}.parquet"


def build_rows(obs: Iterable[MacroObs], ingest_ts: datetime) -> list[dict[str, Any]]:
    """MacroObs -> dict theo thứ tự cột của schema (available_at theo nguồn của từng dòng)."""
    cols = file_columns()
    rows = []
    for o in obs:
        vals = {
            "series_id": o.series_id,
            "obs_date": o.obs_date,
            "value": o.value,
            "ingest_ts": ingest_ts,
            "available_at": _AVAILABLE_AT[o.source](o.obs_date),
        }
        rows.append({c: vals[c] for c in cols})
    return rows


def rows_to_table(rows: list[dict[str, Any]]):
    """dict -> pyarrow.Table đúng kiểu schema (pyarrow import trong hàm)."""
    import pyarrow as pa

    full = to_arrow(get_schema("raw", NAME))
    schema = pa.schema([f for f in full if f.name in file_columns()])
    return pa.Table.from_pylist(rows, schema=schema)


# ----------------------------------------------------------------- collector


class MacroDailyCollector(BaseCollector):
    name = NAME

    def __init__(
        self,
        sources: Sequence[SourceClient],
        state: StateStore,
        writer: ParquetWriter,
        series: Mapping[str, Sequence[str]],
        start: date,
        end: date,
        *,
        now: datetime | None = None,
        to_table: Callable[[list[dict[str, Any]]], Any] = rows_to_table,
        base: str | None = None,
    ):
        super().__init__(sources, state)
        self.writer = writer
        self.series = {k: tuple(v) for k, v in series.items()}
        self.start, self.end = start, end
        self.now = now or datetime.now(timezone.utc)
        self.to_table = to_table
        self.base = base
        self.requests: dict[str, int] = defaultdict(int)  # số lần gọi macro_series theo nguồn
        self.units: dict[str, dict[str, Any]] = {}  # khoá đơn vị -> thống kê
        self.blocked: dict[str, dict[str, Any]] = {}  # nguồn -> thông tin chặn

    def plan(self) -> Iterable[WorkUnit]:
        names = {s.name for s in self.sources}
        for source, ids in self.series.items():
            if source not in names:
                continue
            for sid in ids:
                yield WorkUnit(
                    f"{NAME}/{source}/{safe_series_name(sid)}", {"source": source, "series_id": sid}
                )

    def fetch(self, unit: WorkUnit, source: SourceClient) -> list[MacroObs]:
        self.requests[source.name] += 1
        return source.macro_series(unit.params["series_id"], self.start, self.end)  # type: ignore[attr-defined]

    def write(self, unit: WorkUnit, records: list[MacroObs], source_name: str) -> None:
        rows = build_rows(records, self.now)
        self.writer.write(
            self.to_table(rows), file_path(source_name, unit.params["series_id"], self.base)
        )
        dates = [o.obs_date for o in records]
        self.units[unit.key] = {
            "source": source_name,
            "series_id": unit.params["series_id"],
            "rows": len(rows),
            "first_obs_date": min(dates).isoformat(),
            "last_obs_date": max(dates).isoformat(),
            "nulls": sum(1 for o in records if o.value is None),
        }

    def run(self) -> RunResult:
        """Mỗi đơn vị gọi đúng nguồn của nó; luôn lấy lại (không bỏ qua theo state)."""
        res = RunResult()
        by_name = {s.name: s for s in self.sources}
        for unit in self.plan():
            source = by_name[unit.params["source"]]
            if source.name in self.blocked:
                continue  # nguồn đã bị chặn trong lượt này
            try:
                records = self.fetch(unit, source)
                if not records:
                    raise ValueError("nguồn trả về chuỗi rỗng, không ghi đè file")
                self.write(unit, records, source.name)
            except SourceBlockedError as exc:
                log.error("[%s] %s bị chặn: %s", NAME, source.name, exc)
                self.blocked[source.name] = {
                    "status": exc.status,
                    "retry_after_raw": exc.retry_after_raw,
                    "retry_after_seconds": exc.retry_after_seconds,
                    "unit": unit.key,
                }
                self.state.mark_failed(NAME, unit.key, f"blocked: {exc}")
                res.failed.append(unit.key)
                res.stopped_blocked = True
                continue
            except Exception as exc:  # noqa: BLE001 - lỗi một chuỗi không chặn chuỗi khác
                log.error("[%s] %s lỗi: %s: %s", NAME, unit.key, type(exc).__name__, exc)
                self.state.mark_failed(NAME, unit.key, f"{type(exc).__name__}: {exc}")
                res.failed.append(unit.key)
                continue
            self.state.mark_done(NAME, unit.key, {"source": source.name, "records": len(records)})
            res.done.append(unit.key)
        return res


# ----------------------------------------------------------------- điểm vào


def select_series(
    sources: Sequence[str] | None = None, only: Sequence[str] | None = None
) -> dict[str, tuple[str, ...]]:
    """Chuỗi mặc định lọc theo nguồn và (tuỳ chọn) theo mã chuỗi (không phân biệt hoa thường)."""
    want = {s.lower() for s in sources} if sources else set(DEFAULT_SERIES)
    keep = {s.upper() for s in only} if only else None
    out: dict[str, tuple[str, ...]] = {}
    for src, ids in DEFAULT_SERIES.items():
        if src in want:
            sel = tuple(i for i in ids if keep is None or i.upper() in keep)
            if sel:
                out[src] = sel
    return out


def run_macro_daily_summary(
    sources: Sequence[str] | None = None,
    series: Sequence[str] | None = None,
    start: date | None = None,
    end: date | None = None,
    *,
    writer: ParquetWriter | None = None,
    clients: Sequence[SourceClient] | None = None,
    state: StateStore | None = None,
    to_table: Callable[[list[dict[str, Any]]], Any] = rows_to_table,
) -> dict[str, Any]:
    """Chạy collector và trả tóm tắt dạng dict (cho job in JSON)."""
    from stocklake.ingestion.framework import JsonFileStateStore

    now = datetime.now(timezone.utc)
    end = end or now.astimezone(VN_TZ).date()
    start = start or DEFAULT_START
    plan = select_series(sources, series)
    if clients is None:
        clients = []
        if "yahoo" in plan:
            from stocklake.sources.yahoo import YahooClient

            clients.append(YahooClient(max_per_second=MACRO_MAX_PER_SECOND))
        if "fred" in plan:
            from stocklake.sources.fred import FredClient

            clients.append(FredClient(max_per_second=MACRO_MAX_PER_SECOND))
    col = MacroDailyCollector(
        clients,
        state or JsonFileStateStore(_state_path()),
        writer or HdfsParquetWriter(),
        plan,
        start,
        end,
        now=now,
        to_table=to_table,
    )
    res = col.run()
    log.info(
        "%s: done=%d failed=%d requests=%s blocked=%s",
        NAME, len(res.done), len(res.failed), dict(col.requests), res.stopped_blocked,
    )  # fmt: skip
    return {
        "done": len(res.done),
        "failed": len(res.failed),
        "failed_keys": res.failed,
        "units": col.units,
        "requests": dict(col.requests),
        "stopped_blocked": res.stopped_blocked,
        "blocked": col.blocked,
        "start": start.isoformat(),
        "end": end.isoformat(),
    }
