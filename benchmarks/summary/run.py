"""Dựng biểu đồ PNG tổng hợp cho báo cáo từ kết quả benchmark và bảng curated DQ/ML.

Chạy (trên PC, container một lần của image dashboard, PYTHONPATH=/opt/stocklake/src):

    python benchmarks/summary/run.py --results-dir benchmarks/results \
        [--out-dir DIR] [--official-only] [--skip-curated] [--curated-dir DIR]

- Benchmark: mỗi bộ (storage, scaleout, streaming, fault_tolerance job / consumer) lấy file JSON
  mới nhất, ưu tiên chính thức (trial false) hơn chạy thử; `--official-only` bỏ hẳn chạy thử.
- Curated: dq_report, ml_results, ml_leakage_guard đọc qua WebHDFS
  (`stocklake.common.hdfs.read_parquet_dir`), hoặc từ thư mục Parquet cục bộ `--curated-dir`
  (`<dir>/<tên bảng>/`, dùng để test).
- Ghi `summary_<topic>.png` và manifest `summary_<run_ts>.json` (PNG nào, từ nguồn nào, mục nào
  bỏ qua và vì sao). Thiếu bộ/bảng thì bỏ qua và ghi lý do, không dừng.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import traceback
from collections.abc import Callable
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import summary_data as sd  # noqa: E402
import summary_plots as sp  # noqa: E402

BENCH_PLOTTERS: dict[str, Callable[[dict[str, Any], Path], Path]] = {
    "storage": sp.plot_storage,
    "storage_format": sp.plot_storage_format,
    "storage_codec": sp.plot_storage_codec,
    "scaleout": sp.plot_scaleout,
    "streaming": sp.plot_streaming,
    "fault_tolerance": sp.plot_fault_tolerance,
    "fault_consumer": sp.plot_fault_consumer,
}
DQ_COLUMNS = ["run_id", "table_name", "check_name", "metric_value", "threshold", "passed", "run_ts"]
ML_COLUMNS = ["run_id", "scenario", "model", "accuracy", "f1_macro", "auc"]
GUARD_COLUMNS = [
    "run_id",
    "scenario",
    "rule",
    "rows_checked",
    "violations",
    "rows_using_unavailable",
    "rows_using_unavailable_macro_vol",
    "rows_using_unavailable_sp500",
    "expected_violations",
    "run_ts",
]

Reader = Callable[[str, list[str]], "list[dict[str, Any]] | None"]


def log(msg: str) -> None:
    print(f"[summary] {msg}", flush=True)


# ---------------------------------------------------------------- đọc curated


def local_reader(curated_dir: Path) -> Reader:
    """Đọc `<curated_dir>/<name>/` (Parquet, có thể phân vùng hive) bằng pyarrow."""

    def read(name: str, columns: list[str]) -> list[dict[str, Any]] | None:
        import pyarrow.dataset as ds

        path = curated_dir / name
        if not path.exists():
            return None
        dataset = ds.dataset(str(path), format="parquet", partitioning="hive")
        cols = [c for c in columns if c in dataset.schema.names]
        return dataset.to_table(columns=cols).to_pylist()

    return read


def hdfs_reader() -> Reader:
    """Đọc `table_path('curated', name)` qua WebHDFS; đường dẫn không có -> None."""

    def read(name: str, columns: list[str]) -> list[dict[str, Any]] | None:
        from stocklake.common.hdfs import read_parquet_dir
        from stocklake.contracts import table_path

        try:
            table = read_parquet_dir(table_path("curated", name))
        except FileNotFoundError:
            return None
        cols = [c for c in columns if c in table.column_names]
        return table.select(cols).to_pylist()

    return read


# ---------------------------------------------------------------- dựng từng nhóm


class Manifest:
    def __init__(self) -> None:
        self.charts: list[dict[str, Any]] = []
        self.skipped: list[dict[str, Any]] = []

    def chart(self, topic: str, png: Path, **source: Any) -> None:
        self.charts.append({"topic": topic, "png": png.name, **source})
        log(f"đã vẽ {png}")

    def skip(self, topic: str, reason: str) -> None:
        self.skipped.append({"topic": topic, "reason": reason})
        log(f"BỎ QUA {topic}: {reason}")


def _attempt(man: Manifest, topic: str, fn: Callable[[], None]) -> None:
    """Chạy một bước vẽ; lỗi bất kỳ -> ghi bỏ qua kèm lý do, không dừng cả lần chạy."""
    try:
        fn()
    except Exception as exc:  # noqa: BLE001
        man.skip(topic, f"lỗi khi dựng: {type(exc).__name__}: {exc}")
        traceback.print_exc()


def build_bench(results_dir: Path, out_dir: Path, man: Manifest, official_only: bool) -> None:
    if not results_dir.is_dir():
        for topic in sd.BENCH_TOPICS:
            man.skip(topic, f"không có thư mục kết quả {results_dir}")
        return
    docs, bad = sd.scan_results(results_dir)
    for b in bad:
        man.skip(f"file:{b['file']}", b["reason"])
    for topic, (suite, kind) in sd.BENCH_TOPICS.items():
        # streaming: gộp theo tốc độ để lượt đo thêm tốc độ (V9) không thay mất đường 500–10.000
        pick = sd.merge_by_rate if topic == "streaming" else sd.pick_latest
        doc = pick(docs, suite, kind, official_only=official_only)
        if doc is None:
            what = "chính thức (trial false) " if official_only else ""
            man.skip(topic, f"không có file kết quả {what}của bộ {suite} ({kind})")
            continue

        def draw(topic: str = topic, doc: dict[str, Any] = doc) -> None:
            png = BENCH_PLOTTERS[topic](doc, out_dir / f"summary_{topic}.png")
            man.chart(
                topic,
                png,
                source=", ".join(doc.get("_sources") or [Path(doc["_path"]).name]),
                run_id=", ".join(map(str, doc.get("_run_ids") or [doc.get("run_id")])),
                run_ts=doc.get("run_ts"),
                trial=not sd.is_official(doc),
            )

        _attempt(man, topic, draw)


def build_dq(read: Reader, out_dir: Path, man: Manifest) -> None:
    rows = read("dq_report", DQ_COLUMNS)
    if not rows:
        man.skip("dq", "curated/dq_report không có hoặc rỗng")
        man.skip("dq_history", "curated/dq_report không có hoặc rỗng")
        return
    latest = sd.dq_latest_by_kind(rows)
    runs = sd.dq_runs(rows)
    run_ids = {k: v[0]["run_id"] for k, v in latest.items() if v}

    def draw() -> None:
        png = sp.plot_dq(latest, out_dir / "summary_dq.png")
        man.chart("dq", png, source="curated/dq_report", run_ids=run_ids)

    def draw_hist() -> None:
        png = sp.plot_dq_history(runs, out_dir / "summary_dq_history.png")
        man.chart("dq_history", png, source="curated/dq_report", runs=len(runs[-30:]))

    _attempt(man, "dq", draw)
    _attempt(man, "dq_history", draw_hist)


def build_ml(read: Reader, out_dir: Path, man: Manifest) -> None:
    rows = read("ml_results", ML_COLUMNS)
    run_id = sd.latest_ml_run(rows or [])
    if not rows or run_id is None:
        man.skip("ml", "curated/ml_results không có hoặc rỗng")
        man.skip("ml_guard", "không có run ML để đối chiếu")
        return

    def draw() -> None:
        png = sp.plot_ml(sd.ml_grid(rows, run_id), run_id, out_dir / "summary_ml.png")
        man.chart("ml", png, source="curated/ml_results", run_id=run_id)

    _attempt(man, "ml", draw)

    def draw_guard() -> None:
        grows = read("ml_leakage_guard", GUARD_COLUMNS)
        if not grows:
            man.skip("ml_guard", "curated/ml_leakage_guard không có hoặc rỗng")
            return
        sel = sd.guard_rows(grows, run_id)
        if not sel:
            man.skip("ml_guard", f"ml_leakage_guard không có dòng nào của run {run_id}")
            return
        png = sp.plot_ml_guard(sel, run_id, out_dir / "summary_ml_guard.png")
        man.chart("ml_guard", png, source="curated/ml_leakage_guard", run_id=run_id)

    _attempt(man, "ml_guard", draw_guard)


def build_curated(curated_dir: Path | None, out_dir: Path, man: Manifest) -> None:
    try:
        import pyarrow  # noqa: F401
    except ImportError:
        for topic in ("dq", "dq_history", "ml", "ml_guard"):
            man.skip(topic, "không có pyarrow để đọc bảng curated")
        return
    read = local_reader(curated_dir) if curated_dir else hdfs_reader()
    for topic, fn in (("dq", build_dq), ("ml", build_ml)):
        _attempt(man, f"{topic} (đọc dữ liệu)", lambda fn=fn: fn(read, out_dir, man))


# ---------------------------------------------------------------- main


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Biểu đồ PNG tổng hợp benchmark + DQ + ML")
    p.add_argument("--results-dir", type=Path, required=True, help="thư mục JSON kết quả")
    p.add_argument("--out-dir", type=Path, help="thư mục ghi PNG (mặc định = --results-dir)")
    p.add_argument("--official-only", action="store_true", help="chỉ dùng file trial=false")
    p.add_argument("--skip-curated", action="store_true", help="bỏ biểu đồ DQ/ML (không đọc HDFS)")
    p.add_argument("--curated-dir", type=Path, help="đọc bảng curated từ thư mục Parquet cục bộ")
    a = p.parse_args(argv)
    out_dir = a.out_dir or a.results_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    now = dt.datetime.now(dt.timezone.utc)
    man = Manifest()

    build_bench(a.results_dir, out_dir, man, a.official_only)
    if a.skip_curated:
        man.skip("curated", "--skip-curated")
    else:
        build_curated(a.curated_dir, out_dir, man)

    doc = {
        "run_ts": now.isoformat(timespec="seconds"),
        "results_dir": str(a.results_dir),
        "official_only": a.official_only,
        "curated": None if a.skip_curated else str(a.curated_dir or "hdfs:/data/curated"),
        "charts": man.charts,
        "skipped": man.skipped,
    }
    mpath = out_dir / f"summary_{now.strftime('%Y%m%dT%H%M%SZ')}.json"
    mpath.write_text(
        json.dumps(doc, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8"
    )
    log(f"đã ghi manifest {mpath}: {len(man.charts)} biểu đồ, {len(man.skipped)} mục bỏ qua")
    return 0


if __name__ == "__main__":
    sys.exit(main())
