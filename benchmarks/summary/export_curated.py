"""Xuất các bảng curated DQ/ML ra CSV + JSON trong `benchmarks/results/` (chỉ đọc, V7).

Bảng: `dq_report`, `ml_results`, `ml_leakage_guard`. Đọc từ thư mục Parquet cục bộ
`--curated-dir` (`<dir>/<tên bảng>/`, vd bản `hdfs dfs -get` của `/data/curated`) hoặc, nếu không
cho, qua WebHDFS (`stocklake.common.hdfs.read_parquet_dir`). Không ghi gì lên HDFS.

Tên file:
- `dq_report_<YYYYMMDD>.csv|json`: ngày (UTC) của `run_ts` mới nhất.
- `ml_results_<run_id>.csv|json`, `ml_leakage_guard_<run_id>.csv|json`: khi bảng chỉ có một
  `run_id`; nhiều run_id thì dùng ngày như trên (`--run-id` để chỉ lấy một lượt).

Chạy (trên PC, container image dashboard, như `make bench-summary`):

    python benchmarks/summary/export_curated.py [--curated-dir DIR] [--out-dir DIR] \
        [--tables dq_report ml_results ml_leakage_guard] [--run-id ID]

In một dòng JSON: file đã ghi và số dòng mỗi bảng. Thiếu bảng thì bỏ qua, ghi vào `skipped`.
pyarrow chỉ import khi đọc, nên phần tính tên file / ghi CSV test được không cần pyarrow.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

TABLES = ("dq_report", "ml_results", "ml_leakage_guard")
DEFAULT_OUT = Path(__file__).resolve().parents[1] / "results"
# Bảng có run_id của lượt ML: đặt tên file theo run_id khi chỉ có một lượt.
BY_RUN_ID = ("ml_results", "ml_leakage_guard")

Reader = Callable[[str], "tuple[list[str], list[dict[str, Any]]] | None"]


def _ts(v: Any) -> dt.datetime | None:
    if isinstance(v, dt.datetime):
        return v if v.tzinfo else v.replace(tzinfo=dt.timezone.utc)
    if isinstance(v, str) and v:
        try:
            return _ts(dt.datetime.fromisoformat(v))
        except ValueError:
            return None
    return None


def file_tag(table: str, rows: list[dict[str, Any]]) -> str:
    """Phần đuôi tên file: run_id (bảng ML, một lượt) hoặc ngày UTC YYYYMMDD của run_ts mới nhất.

    Không có run_ts thì lấy ngày trong run_id dạng `<loại>-YYYYMMDDT...` lớn nhất; vẫn không có
    thì `all`.
    """
    run_ids = sorted({r.get("run_id") for r in rows if r.get("run_id")})
    if table in BY_RUN_ID and len(run_ids) == 1:
        return run_ids[0]
    stamps = [t for t in (_ts(r.get("run_ts")) for r in rows) if t is not None]
    if stamps:
        return max(stamps).astimezone(dt.timezone.utc).strftime("%Y%m%d")
    days = []
    for rid in run_ids:
        for part in rid.split("-"):
            if len(part) >= 8 and part[:8].isdigit():
                days.append(part[:8])
    return max(days) if days else "all"


def _cell(v: Any) -> Any:
    if v is None:
        return ""
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    return v


def sort_rows(rows: list[dict[str, Any]], columns: list[str]) -> list[dict[str, Any]]:
    """Sắp ổn định theo các cột khoá có mặt (run_id, table_name, check_name, scenario, ...)."""
    keys = [
        c for c in ("run_id", "table_name", "check_name", "scenario", "model", "split", "rule")
        if c in columns
    ]  # fmt: skip
    return sorted(rows, key=lambda r: tuple(str(r.get(k) or "") for k in keys))


def write_table(
    out_dir: Path, table: str, columns: list[str], rows: list[dict[str, Any]]
) -> dict[str, Any]:
    """Ghi `<table>_<tag>.csv` và `.json` (cùng thứ tự dòng). Trả thông tin để in."""
    rows = sort_rows(rows, columns)
    stem = f"{table}_{file_tag(table, rows)}"
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path, json_path = out_dir / f"{stem}.csv", out_dir / f"{stem}.json"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({c: _cell(r.get(c)) for c in columns})
    doc = {
        "table": f"curated.{table}",
        "run_ids": sorted({r.get("run_id") for r in rows if r.get("run_id")}),
        "columns": columns,
        "rows": [{c: r.get(c) for c in columns} for r in rows],
    }
    json_path.write_text(
        json.dumps(doc, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8"
    )
    return {"table": table, "rows": len(rows), "csv": csv_path.name, "json": json_path.name}


# ---------------------------------------------------------------- đọc bảng


def local_reader(curated_dir: Path) -> Reader:
    def read(name: str) -> tuple[list[str], list[dict[str, Any]]] | None:
        import pyarrow.dataset as ds

        path = curated_dir / name
        if not path.exists():
            return None
        table = ds.dataset(str(path), format="parquet", partitioning="hive").to_table()
        return list(table.column_names), table.to_pylist()

    return read


def hdfs_reader() -> Reader:
    def read(name: str) -> tuple[list[str], list[dict[str, Any]]] | None:
        from stocklake.common.hdfs import read_parquet_dir
        from stocklake.contracts import table_path

        try:
            table = read_parquet_dir(table_path("curated", name))
        except FileNotFoundError:
            return None
        return list(table.column_names), table.to_pylist()

    return read


def export(
    reader: Reader, out_dir: Path, tables: list[str], run_id: str | None = None
) -> dict[str, Any]:
    written, skipped = [], []
    for name in tables:
        got = reader(name)
        if got is None:
            skipped.append({"table": name, "reason": "không có bảng"})
            continue
        columns, rows = got
        if run_id and name in BY_RUN_ID:
            rows = [r for r in rows if r.get("run_id") == run_id]
        if not rows:
            skipped.append({"table": name, "reason": "bảng rỗng (sau lọc run_id)"})
            continue
        written.append(write_table(out_dir, name, columns, rows))
    return {"out_dir": str(out_dir), "written": written, "skipped": skipped}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Xuất curated DQ/ML ra CSV + JSON (chỉ đọc)")
    p.add_argument("--curated-dir", type=Path, help="thư mục Parquet cục bộ (mặc định: WebHDFS)")
    p.add_argument("--out-dir", type=Path, default=DEFAULT_OUT)
    p.add_argument("--tables", nargs="+", choices=TABLES, default=list(TABLES))
    p.add_argument("--run-id", help="chỉ lấy lượt ML này (ml_results, ml_leakage_guard)")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    reader = local_reader(a.curated_dir) if a.curated_dir else hdfs_reader()
    res = export(reader, a.out_dir, a.tables, a.run_id)
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return 0 if res["written"] else 1


if __name__ == "__main__":
    sys.exit(main())
