"""Collector hồ sơ doanh nghiệp -> raw.company_profile (VNDirect stocks + industry).

Bố cục file (CỐ ĐỊNH):
    <table_path('raw','company_profile')>/snapshot_date=<YYYY-MM-DD>/vndirect.parquet
Một file duy nhất cho mỗi ngày chụp (ngày VN của lượt chạy), chứa mọi mã; chạy lại trong ngày
thì ghi đè. File KHÔNG chứa cột phân vùng `snapshot_date`. Một lượt = 2 request: danh sách mã
của sàn (`list_symbols`) và bản đồ ngành ICB cấp 2 (`industry_map`) để điền `icb_code`.

Không dùng state để bỏ qua: ảnh chụp rẻ (2 request) và chạy lại phải ghi đè được. Mã không
nằm trong bản đồ ngành có `icb_code` rỗng (null).
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import asdict, replace
from datetime import date, datetime, timezone
from typing import Any

from stocklake.common.http import SourceBlockedError
from stocklake.common.logging import get_logger
from stocklake.contracts import available_at, get_schema, table_path, to_arrow
from stocklake.contracts.available_at import VN_TZ
from stocklake.ingestion.collectors.daily_ohlcv import HdfsParquetWriter, ParquetWriter
from stocklake.sources.base import SourceClient, SymbolInfo

log = get_logger(__name__)

NAME = "company_profile"
SOURCE = "vndirect"
MAX_WITHOUT_ICB_LISTED = 20


def file_columns() -> tuple[str, ...]:
    schema = get_schema("raw", NAME)
    return tuple(c for c in schema.column_names if c not in schema.partition_by)


def file_path(snapshot_date: date, source: str = SOURCE, base: str | None = None) -> str:
    root = table_path("raw", NAME) if base is None else table_path("raw", NAME, base)
    return f"{root}/snapshot_date={snapshot_date.isoformat()}/{source}.parquet"


def join_icb(infos: Sequence[SymbolInfo], icb: dict[str, str]) -> list[SymbolInfo]:
    return [replace(i, icb_code=icb.get(i.symbol)) for i in infos]


def build_rows(
    infos: Sequence[SymbolInfo], snapshot_date: date, ingest_ts: datetime
) -> list[dict[str, Any]]:
    cols = file_columns()
    rows = []
    for i in infos:
        vals = asdict(i)
        vals["snapshot_date"] = snapshot_date
        vals["ingest_ts"] = ingest_ts
        vals["available_at"] = available_at.company_profile(ingest_ts)
        rows.append({c: vals[c] for c in cols})
    return rows


def rows_to_table(rows: list[dict[str, Any]]):
    import pyarrow as pa

    full = to_arrow(get_schema("raw", NAME))
    schema = pa.schema([f for f in full if f.name in file_columns()])
    return pa.Table.from_pylist(rows, schema=schema)


class CompanyProfileCollector:
    name = NAME

    def __init__(
        self,
        source: SourceClient,
        writer: ParquetWriter,
        board: str | None = "HOSE",
        now: datetime | None = None,
        to_table: Callable[[list[dict[str, Any]]], Any] | None = None,
        base: str | None = None,
    ):
        self.source = source
        self.writer = writer
        self.board = board
        self.now = now or datetime.now(timezone.utc)
        self.snapshot_date = self.now.astimezone(VN_TZ).date()
        self.to_table = to_table or rows_to_table
        self.base = base

    def run(self) -> dict[str, Any]:
        src = self.source
        before = getattr(src, "requests", 0)
        out: dict[str, Any] = {
            "snapshot_date": self.snapshot_date.isoformat(),
            "board": self.board,
            "rows": 0,
            "with_icb": 0,
            "without_icb": [],
            "with_listed_date": 0,
            "requests": 0,
            "failed": 0,
            "stopped_blocked": False,
            "error": None,
            "path": None,
        }
        try:
            infos = src.list_symbols(self.board)
            icb = src.industry_map()  # type: ignore[attr-defined]
            joined = join_icb(infos, icb)
            if joined:
                rows = build_rows(joined, self.snapshot_date, datetime.now(timezone.utc))
                path = file_path(self.snapshot_date, src.name, self.base)
                self.writer.write(self.to_table(rows), path)
                out["path"] = path
            else:
                raise ValueError("danh sách mã rỗng, không ghi snapshot")
        except SourceBlockedError as exc:
            log.error("%s: bị chặn: %s", NAME, exc)
            out.update(
                stopped_blocked=True, failed=1, error=str(exc),
                retry_after_raw=exc.retry_after_raw,
                retry_after_seconds=exc.retry_after_seconds,
            )  # fmt: skip
        except Exception as exc:  # noqa: BLE001 - báo lỗi qua tóm tắt, job trả mã thoát 1
            log.error("%s: lỗi: %s: %s", NAME, type(exc).__name__, exc)
            out.update(failed=1, error=f"{type(exc).__name__}: {exc}")
        else:
            missing = sorted(i.symbol for i in joined if i.icb_code is None)
            out.update(
                rows=len(joined),
                with_icb=len(joined) - len(missing),
                without_icb=missing[:MAX_WITHOUT_ICB_LISTED],
                without_icb_count=len(missing),
                with_listed_date=sum(1 for i in joined if i.listed_date is not None),
            )
        out["requests"] = getattr(src, "requests", 0) - before
        return out


def run_company_profile_summary(
    board: str | None = "HOSE",
    settings=None,
    *,
    writer: ParquetWriter | None = None,
    source: SourceClient | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Chạy một lượt chụp hồ sơ; trả tóm tắt dict (cho job in JSON)."""
    if source is None:
        from stocklake.sources.vndirect import VndirectClient

        source = VndirectClient(max_per_second=1.0)
    return CompanyProfileCollector(source, writer or HdfsParquetWriter(), board, now).run()
