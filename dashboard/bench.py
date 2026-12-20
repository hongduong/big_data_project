"""Đọc kết quả benchmark (`benchmarks/results/<suite>_<run_id>.json`) cho dashboard.

Cấu trúc JSON theo `benchmarks/common.py::write_results`: suite, run_id, run_ts, trial, config,
env, rows[{case, metric, value, unit}], notes, details. Thư mục đọc từ biến môi trường
`BENCH_RESULTS_DIR` (mặc định `/opt/stocklake/benchmarks/results`, mount chỉ đọc trong container
dashboard); không có thì thử `<repo>/benchmarks/results` cạnh thư mục dashboard (chạy cục bộ).

Chỉ thư viện chuẩn: hàm thuần (phẳng hoá rows, tách case, dựng bảng từng bộ) test không cần
streamlit/pandas.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

try:  # test ngoài container không có streamlit: bỏ cache
    import streamlit as st

    _cache = st.cache_data(ttl=60, show_spinner=False)
except ImportError:  # pragma: no cover

    def _cache(fn):
        return fn


ENV_VAR = "BENCH_RESULTS_DIR"
DEFAULT_DIR = "/opt/stocklake/benchmarks/results"
LOCAL_DIR = Path(__file__).resolve().parent.parent / "benchmarks" / "results"
SUITES = ("storage", "scaleout", "streaming", "fault_tolerance")
SUITE_LABELS = {
    "storage": "Lưu trữ (phân vùng, raw/clean, định dạng, codec)",
    "scaleout": "Mở rộng theo số worker",
    "streaming": "Độ trễ streaming",
    "fault_tolerance": "Chịu lỗi",
}

# ---------------------------------------------------------------- thư mục, danh sách file


def results_dir(env: dict[str, str] | None = None, local: Path = LOCAL_DIR) -> Path | None:
    """Thư mục kết quả: $BENCH_RESULTS_DIR (hoặc mặc định container) nếu tồn tại, rồi bản cục bộ.

    Không thư mục nào tồn tại -> None.
    """
    env = os.environ if env is None else env
    for cand in (Path(env.get(ENV_VAR) or DEFAULT_DIR), local):
        if cand.is_dir():
            return cand
    return None


def run_label(trial: Any) -> str:
    """Nhãn theo trường `trial`: True (hoặc thiếu) -> 'chạy thử', False -> 'chính thức'."""
    return "chính thức" if trial is False else "chạy thử"


def result_header(doc: dict[str, Any], path: str) -> dict[str, Any]:
    """Thông tin tóm tắt một file kết quả (không kèm rows/details)."""
    return {
        "suite": doc.get("suite") or "",
        "run_id": doc.get("run_id") or "",
        "run_ts": doc.get("run_ts") or "",
        "trial": doc.get("trial", True),
        "label": run_label(doc.get("trial", True)),
        "rows": len(doc.get("rows") or []),
        "path": path,
    }


def scan_results(directory: Path) -> list[dict[str, Any]]:
    """Đọc phần đầu mọi `*.json` trong thư mục; file không đọc/parse được bị bỏ qua (ghi `error`).

    Xếp theo suite rồi run_ts giảm dần (mới nhất trước).
    """
    out = []
    for p in sorted(directory.glob("*.json")):
        try:
            doc = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            out.append(
                {
                    "suite": "",
                    "run_id": p.stem,
                    "run_ts": "",
                    "trial": True,
                    "label": "lỗi",
                    "rows": 0,
                    "path": str(p),
                    "error": str(exc),
                }
            )
            continue
        # Chỉ file kết quả benchmark (có suite + rows); bỏ manifest summary_*, bản xuất curated
        # (dq_report_*, ml_results_*: có rows nhưng không có suite), data_profile_*.
        if not isinstance(doc, dict) or "rows" not in doc or "suite" not in doc:
            continue
        out.append(result_header(doc, str(p)))
    out.sort(key=lambda h: h["run_ts"], reverse=True)
    out.sort(key=lambda h: h["suite"])
    return out


@_cache
def list_bench_results() -> list[dict[str, Any]]:
    """Danh sách file kết quả benchmark (cache 60 giây); thiếu thư mục -> []."""
    d = results_dir()
    return scan_results(d) if d else []


@_cache
def load_bench_result(path: str) -> dict[str, Any]:
    """Nội dung đầy đủ một file kết quả (JSON)."""
    return json.loads(Path(path).read_text(encoding="utf-8"))


# ---------------------------------------------------------------- hàm thuần


def parse_case(case: str) -> dict[str, str]:
    """'partition=year/query=one_month/cache=cold' -> {'partition': 'year', ...}.

    Phần không có '=' được đặt khoá theo vị trí: 'datanode/kill' -> {'part0': 'datanode',
    'part1': 'kill'}; 'consumer_kill' -> {'part0': 'consumer_kill'}.
    """
    out: dict[str, str] = {}
    for i, seg in enumerate(s for s in case.split("/") if s):
        k, sep, v = seg.partition("=")
        if sep:
            out[k] = v
        else:
            out[f"part{i}"] = seg
    return out


def flatten_rows(doc: dict[str, Any]) -> list[dict[str, Any]]:
    """rows của JSON -> danh sách dict phẳng: case, metric, value, unit + các khoá tách từ case."""
    out = []
    for r in doc.get("rows") or []:
        case = str(r.get("case", ""))
        out.append(
            {
                **parse_case(case),
                "case": case,
                "metric": r.get("metric"),
                "value": r.get("value"),
                "unit": r.get("unit"),
            }
        )
    return out


def pivot_cases(
    flat: Iterable[dict[str, Any]], metrics: Sequence[str] | None = None
) -> list[dict[str, Any]]:
    """Một dict mỗi case (giữ thứ tự xuất hiện), mỗi metric một khoá; `metrics` lọc metric."""
    by_case: dict[str, dict[str, Any]] = {}
    for r in flat:
        if metrics is not None and r["metric"] not in metrics:
            continue
        row = by_case.setdefault(r["case"], {"case": r["case"], **parse_case(r["case"])})
        row[r["metric"]] = r["value"]
    return list(by_case.values())


def _num_key(v: str) -> tuple[int, float | str]:
    try:
        return (0, float(v))
    except ValueError:
        return (1, v)


def storage_sizes(flat: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Bảng số file/dung lượng: case không có `query` mà có metric `files`.

    Thêm `dataset` (tên hiển thị): 'partition=year' -> 'phân vùng year';
    'table=daily_ohlcv/layer=raw' -> 'daily_ohlcv (raw)'; nguồn ghi rõ.
    """
    rows = [r for r in pivot_cases(flat) if "query" not in r and "files" in r]
    for r in rows:
        r["dataset"] = storage_dataset(r)
    return rows


# Biểu đồ PNG của `make bench-summary` cho phần lưu trữ (V3), theo section.
STORAGE_PNGS = {
    "format": "summary_storage_format.png",
    "codec": "summary_storage_codec.png",
}
FORMAT_LABELS = {
    "csv": "CSV",
    "parquet": "Parquet (không phân vùng)",
    "parquet_year_month": "Parquet year/month",
}


def storage_section(r: dict[str, Any]) -> str:
    """'format', 'codec', 'rawclean' hoặc 'partition' theo khoá của case."""
    for key in ("format", "codec"):
        if key in r:
            return key
    return "rawclean" if "layer" in r else "partition"


def storage_png(directory: Path | None, section: str) -> Path | None:
    """File PNG tổng hợp của section (nếu đã vẽ)."""
    name = STORAGE_PNGS.get(section)
    if directory is None or name is None:
        return None
    p = Path(directory) / name
    return p if p.is_file() else None


def storage_dataset(r: dict[str, Any]) -> str:
    if "format" in r:
        return f"định dạng {FORMAT_LABELS.get(r['format'], r['format'])}"
    if "codec" in r:
        return f"codec {r['codec']}"
    if "table" in r and "layer" in r:
        return f"{r['table']} ({r['layer']})"
    if "table" in r and "partition" in r:
        return f"nguồn {r['table']} (phân vùng {r['partition']})"
    if "partition" in r:
        return f"phân vùng {r['partition']}"
    return r.get("case", "")


def storage_reads(flat: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Bảng đọc nguội/nóng: case có `cache`; `section` = 'partition' (so cách phân vùng),
    'rawclean' (raw nhiều file nhỏ vs clean đã gộp), 'format' (CSV / Parquet / Parquet
    year/month) hoặc 'codec' (snappy / zstd); `dataset` như `storage_sizes`."""
    rows = [r for r in pivot_cases(flat) if "cache" in r]
    for r in rows:
        r["section"] = storage_section(r)
        r["dataset"] = storage_dataset(r)
    return rows


def scaleout_table(flat: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Một dòng mỗi W (xếp theo số), `workers` là int; thêm `replicate` từ case nếu có."""
    rows = [r for r in pivot_cases(flat) if "W" in r]
    for r in rows:
        r["workers"] = int(float(r["W"]))
        r["replicate"] = float(r.get("replicate") or 1)
        lo = r.get("median_seconds")
        sd = r.get("stdev_seconds")
        r["lo_seconds"] = None if lo is None or sd is None else lo - sd
        r["hi_seconds"] = None if lo is None or sd is None else lo + sd
    return sorted(rows, key=lambda r: (r["workers"], str(r.get("replicate"))))


def streaming_table(flat: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Một dòng mỗi tốc độ (case `rate=<r>`), xếp theo tốc độ mục tiêu; thêm `achieved_share`."""
    rows = [r for r in pivot_cases(flat) if "rate" in r]
    for r in rows:
        tgt = r.get("target_rate")
        if tgt is None:
            tgt = _num_key(r["rate"])[1] if _num_key(r["rate"])[0] == 0 else None
            r["target_rate"] = tgt
        ach = r.get("achieved_rate")
        r["achieved_share"] = None if not tgt or ach is None else ach / tgt
    return sorted(rows, key=lambda r: _num_key(str(r["rate"])))


FAULT_COLUMNS = (
    "job_succeeded",
    "job_seconds",
    "job_seconds_delta",
    "result_matches_baseline",
    "recovery_seconds",
    "dead_detect_seconds",
    "worker_lost_detect_seconds",
    "failed_tasks",
    "stage_attempts_retried",
    "executors_lost",
    "missing_blocks_peak",
    "under_replicated_blocks_peak",
    "fsck_after_healthy",
    "lost_records",
    "duplicate_records",
    "downtime_seconds",
    "restart_to_catch_up_seconds",
    "kill_to_catch_up_seconds",
)
FAULT_BOOL = ("job_succeeded", "result_matches_baseline", "fsck_after_healthy")


def fault_table(flat: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Bảng kịch bản chịu lỗi: `scenario` (phần đầu case), `phase` (phần sau, vd baseline/kill),
    các cột FAULT_COLUMNS có mặt; cột 1/0 (FAULT_BOOL) đổi thành 'có'/'không'."""
    out = []
    for r in pivot_cases(flat):
        row: dict[str, Any] = {"scenario": r.get("part0", r["case"]), "phase": r.get("part1", "")}
        for c in FAULT_COLUMNS:
            if c not in r:
                continue
            v = r[c]
            row[c] = ("có" if v else "không") if c in FAULT_BOOL and v is not None else v
        out.append(row)
    return out


def present_columns(rows: Iterable[dict[str, Any]], wanted: Sequence[str]) -> list[str]:
    """Các cột trong `wanted` có ở ít nhất một dòng (giữ thứ tự `wanted`)."""
    rows = list(rows)
    return [c for c in wanted if any(c in r for r in rows)]
