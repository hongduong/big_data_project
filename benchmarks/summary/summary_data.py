"""Hàm thuần dựng dữ liệu cho biểu đồ tổng hợp (chỉ thư viện chuẩn, test không cần matplotlib).

Hai nguồn:
- file kết quả benchmark `benchmarks/results/<suite>_<run_id>.json` (cấu trúc theo
  `benchmarks/common.py::write_results`: suite, run_id, run_ts, trial, config, rows[{case,
  metric, value, unit}], notes, details);
- bảng curated đã đọc thành list[dict] (dq_report, ml_results, ml_leakage_guard).

Không import dashboard: các hàm tách case/pivot là bản sao gọn của dashboard/bench.py,
dashboard/views.py.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

# chủ đề biểu đồ benchmark -> (suite, loại lần chạy); fault_tolerance có hai loại file
BENCH_TOPICS: dict[str, tuple[str, str]] = {
    "storage": ("storage", "main"),
    "storage_format": ("storage", "format"),
    "storage_codec": ("storage", "codec"),
    "scaleout": ("scaleout", "main"),
    "streaming": ("streaming", "main"),
    "fault_tolerance": ("fault_tolerance", "job"),
    "fault_consumer": ("fault_tolerance", "consumer"),
}

# ---------------------------------------------------------------- chọn file kết quả


def run_kind(doc: dict[str, Any]) -> str:
    """'consumer' cho lần chạy chịu lỗi consumer (run_id `fault_tolerance-consumer-…` hoặc case
    `consumer_kill`), 'job' cho lần chạy chịu lỗi DataNode/worker, 'main' cho các bộ khác."""
    if doc.get("suite") != "fault_tolerance":
        return "main"
    run_id = str(doc.get("run_id") or "")
    cases = {str(r.get("case", "")) for r in doc.get("rows") or []}
    if run_id.startswith("fault_tolerance-consumer"):
        return "consumer"
    if any(c.startswith("consumer") for c in cases):
        return "consumer"
    return "job"


# Bộ storage: một lần chạy có thể gồm nhiều section; loại theo tiền tố case.
STORAGE_KIND_PREFIX = {
    "main": ("partition=", "table="),
    "format": ("format=",),
    "codec": ("codec=",),
}


def doc_kinds(doc: dict[str, Any]) -> set[str]:
    """Các loại biểu đồ một file kết quả cung cấp. Storage: 'main' (phân vùng, raw/clean),
    'format', 'codec' theo case có trong rows; bộ khác: {run_kind(doc)}."""
    if doc.get("suite") != "storage":
        return {run_kind(doc)}
    # `partition=year_month/table=clean.intraday_1m` là thống kê bảng NGUỒN mà mọi lượt đều ghi
    # (kể cả lượt chỉ format/codec), không phải số đo phân vùng: không tính vào 'main'.
    cases = [
        c
        for c in (str(r.get("case", "")) for r in doc.get("rows") or [])
        if not (c.startswith("partition=") and "/table=" in c)
    ]
    kinds = {k for k, pre in STORAGE_KIND_PREFIX.items() if any(c.startswith(pre) for c in cases)}
    return kinds or {"main"}  # file cũ / case lạ: coi như biểu đồ storage chính


def _rate_of(case: str) -> str | None:
    """'rate=20000' hoặc 'rate=20000/...' -> '20000'; case không có tốc độ -> None."""
    seg = case.split("/", 1)[0]
    return seg[len("rate=") :] if seg.startswith("rate=") else None


def merge_by_rate(
    docs: Iterable[dict[str, Any]], suite: str, kind: str, *, official_only: bool = False
) -> dict[str, Any] | None:
    """Gộp các lượt của (suite, loại) theo tốc độ: mỗi `rate=` lấy từ lượt mới nhất có tốc độ đó.

    Chỉ gộp các lượt cùng mức (chính thức / chạy thử) với lượt `pick_latest` chọn, để một lượt chạy
    thêm tốc độ mới (ví dụ đo ngưỡng bão hoà 20.000, 40.000) không thay mất các tốc độ đã đo. Case
    không có `rate=` lấy từ lượt mới nhất. Trả bản sao của lượt mới nhất, `rows` đã gộp,
    `_sources`/`_run_ids` liệt kê các lượt góp dòng (cũ trước). None nếu không có lượt nào.
    """
    docs = list(docs)
    latest = pick_latest(docs, suite, kind, official_only=official_only)
    if latest is None:
        return None
    level = is_official(latest)
    same = [
        d
        for d in docs
        if d.get("suite") == suite and kind in doc_kinds(d) and is_official(d) == level
    ]
    same.sort(key=lambda d: (str(d.get("run_ts") or ""), str(d.get("run_id") or "")))
    by_rate: dict[str, tuple[int, list[dict[str, Any]]]] = {}
    for i, d in enumerate(same):
        groups: dict[str, list[dict[str, Any]]] = {}
        for r in d.get("rows") or []:
            rate = _rate_of(str(r.get("case", "")))
            if rate is not None:
                groups.setdefault(rate, []).append(r)
        for rate, rs in groups.items():
            by_rate[rate] = (i, rs)
    rows = [r for _, rs in sorted(by_rate.values(), key=lambda x: x[0]) for r in rs]
    rows += [r for r in latest.get("rows") or [] if _rate_of(str(r.get("case", ""))) is None]
    used = sorted({i for i, _ in by_rate.values()})
    return {
        **latest,
        "rows": rows,
        "_sources": [Path(str(same[i].get("_path", ""))).name for i in used],
        "_run_ids": [same[i].get("run_id") for i in used],
    }


def is_official(doc: dict[str, Any]) -> bool:
    """Chỉ `trial` đúng bằng False mới là số đo chính thức (thiếu trường -> chạy thử)."""
    return doc.get("trial", True) is False


def scan_results(directory: Path) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Đọc mọi `*.json` có `rows` trong thư mục. Trả (danh sách doc kèm `_path`, file bỏ qua).

    Bỏ qua: file không parse được, không phải kết quả benchmark (thiếu suite/rows, vd manifest
    `summary_*.json`), lần chạy lỗi (rows rỗng).
    """
    docs: list[dict[str, Any]] = []
    skipped: list[dict[str, str]] = []
    for p in sorted(directory.glob("*.json")):
        try:
            doc = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            skipped.append({"file": p.name, "reason": f"không đọc được JSON: {exc}"})
            continue
        if not isinstance(doc, dict) or "rows" not in doc or "suite" not in doc:
            continue
        if not doc["rows"]:
            skipped.append({"file": p.name, "reason": "rows rỗng (lần chạy lỗi?)"})
            continue
        docs.append({**doc, "_path": str(p)})
    return docs, skipped


def pick_latest(
    docs: Iterable[dict[str, Any]], suite: str, kind: str, *, official_only: bool = False
) -> dict[str, Any] | None:
    """File mới nhất của (suite, loại); ưu tiên chính thức (trial false) hơn chạy thử.

    `official_only`: chỉ xét file chính thức. Mới nhất theo run_ts rồi run_id.
    """
    cands = [d for d in docs if d.get("suite") == suite and kind in doc_kinds(d)]
    if official_only:
        cands = [d for d in cands if is_official(d)]
    if not cands:
        return None
    return max(
        cands,
        key=lambda d: (is_official(d), str(d.get("run_ts") or ""), str(d.get("run_id") or "")),
    )


# ---------------------------------------------------------------- rows -> bảng


def parse_case(case: str) -> dict[str, str]:
    """'partition=year/query=one_month/cache=cold' -> {'partition': 'year', ...}; phần không có
    '=' đặt khoá theo vị trí: 'datanode/kill' -> {'part0': 'datanode', 'part1': 'kill'}."""
    out: dict[str, str] = {}
    for i, seg in enumerate(s for s in case.split("/") if s):
        k, sep, v = seg.partition("=")
        if sep:
            out[k] = v
        else:
            out[f"part{i}"] = seg
    return out


def pivot_cases(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Một dict mỗi case (giữ thứ tự xuất hiện): khoá tách từ case + mỗi metric một khoá."""
    by_case: dict[str, dict[str, Any]] = {}
    for r in rows:
        case = str(r.get("case", ""))
        row = by_case.setdefault(case, {"case": case, **parse_case(case)})
        row[str(r.get("metric"))] = _num(r.get("value"))
    return list(by_case.values())


def _num(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None if v is None else float(v)
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


def _num_key(v: str) -> tuple[int, float | str]:
    try:
        return (0, float(v))
    except ValueError:
        return (1, v)


def storage_label(r: dict[str, Any]) -> str:
    """Tên hiển thị một tập dữ liệu của bộ storage."""
    if "table" in r and "layer" in r:
        return f"{r['table']} ({r['layer']})"
    if "table" in r and "partition" in r:
        return f"nguồn: {r['partition']}"
    if "partition" in r:
        return f"phân vùng {r['partition']}"
    return r.get("case", "")


def storage_sizes(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Số file và MB mỗi tập dữ liệu (case không có `query`, có metric `files`)."""
    out = []
    for r in pivot_cases(rows):
        if "query" in r or "files" not in r or _is_variant(r):
            continue
        b = r.get("bytes")
        out.append(
            {
                "label": storage_label(r),
                "section": "rawclean" if "layer" in r else "partition",
                "files": r["files"],
                "mb": None if b is None else b / 1e6,
            }
        )
    return out


def storage_reads(rows: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Thời gian đọc nguội/nóng, tách hai phần.

    Trả {'partition': {...}, 'rawclean': {...}}; mỗi phần: `groups` (truy vấn / bảng, trục x),
    `series` (bố cục / tầng), `values[(series, cache)][group]` = read_seconds,
    `stdev[(series, cache)][group]`. cache 'cold_nodrop' gộp vào 'cold' (đánh dấu `nodrop`).
    """
    out: dict[str, dict[str, Any]] = {}
    for r in pivot_cases(rows):
        if "cache" not in r or r.get("read_seconds") is None or _is_variant(r):
            continue
        cache = "warm" if r["cache"] == "warm" else "cold"
        if "layer" in r:
            sec, group, series = "rawclean", r.get("table", "?"), r["layer"]
        else:
            sec, group, series = "partition", r.get("query", "?"), r.get("partition", "?")
        part = out.setdefault(
            sec, {"groups": [], "series": [], "values": {}, "stdev": {}, "nodrop": False}
        )
        if group not in part["groups"]:
            part["groups"].append(group)
        if series not in part["series"]:
            part["series"].append(series)
        part["values"].setdefault((series, cache), {})[group] = r["read_seconds"]
        part["stdev"].setdefault((series, cache), {})[group] = r.get("stdev_seconds")
        part["nodrop"] = part["nodrop"] or r["cache"] == "cold_nodrop"
    return out


VARIANT_KEYS = ("format", "codec")
VARIANT_LABELS = {
    "csv": "CSV",
    "parquet": "Parquet",
    "parquet_year_month": "Parquet year/month",
    "snappy": "snappy",
    "zstd": "zstd",
}


def _is_variant(r: dict[str, Any]) -> bool:
    return any(k in r for k in VARIANT_KEYS)


def storage_variant(rows: Iterable[dict[str, Any]], key: str) -> dict[str, Any]:
    """Số liệu của section `format` hoặc `codec` (V1, V2).

    Trả `labels` (bản sao theo thứ tự xuất hiện, vd 'csv'), `sizes[label]` = {files, mb,
    write_seconds, rows}, và `reads` cùng dạng một phần của `storage_reads` (groups = truy vấn,
    series = bản sao); rỗng nếu không có case nào của `key`.
    """
    if key not in VARIANT_KEYS:
        raise ValueError(f"key phải là một trong {VARIANT_KEYS}")
    labels: list[str] = []
    sizes: dict[str, dict[str, Any]] = {}
    reads: dict[str, Any] = {"groups": [], "series": [], "values": {}, "stdev": {}, "nodrop": False}
    for r in pivot_cases(rows):
        if key not in r:
            continue
        label = r[key]
        if label not in labels:
            labels.append(label)
        if "query" not in r and "files" in r:
            b = r.get("bytes")
            sizes[label] = {
                "files": r["files"],
                "mb": None if b is None else b / 1e6,
                "write_seconds": r.get("write_seconds"),
                "rows": r.get("rows"),
            }
        elif "cache" in r and r.get("read_seconds") is not None:
            cache = "warm" if r["cache"] == "warm" else "cold"
            group = r.get("query", "?")
            if group not in reads["groups"]:
                reads["groups"].append(group)
            if label not in reads["series"]:
                reads["series"].append(label)
            reads["values"].setdefault((label, cache), {})[group] = r["read_seconds"]
            reads["stdev"].setdefault((label, cache), {})[group] = r.get("stdev_seconds")
            reads["nodrop"] = reads["nodrop"] or r["cache"] == "cold_nodrop"
    return {"labels": labels, "sizes": sizes, "reads": reads if reads["groups"] else {}}


def scaleout_series(rows: Iterable[dict[str, Any]]) -> dict[float, list[dict[str, Any]]]:
    """{replicate: [ {workers, median, stdev, speedup, efficiency}, … xếp theo workers ]}."""
    out: dict[float, list[dict[str, Any]]] = {}
    for r in pivot_cases(rows):
        if "W" not in r or r.get("median_seconds") is None:
            continue
        rep = r.get("replicate")
        rep = float(rep) if rep is not None else 1.0
        out.setdefault(rep, []).append(
            {
                "workers": int(float(r["W"])),
                "median": r["median_seconds"],
                "stdev": r.get("stdev_seconds"),
                "speedup": r.get("speedup"),
                "efficiency": r.get("efficiency"),
            }
        )
    for pts in out.values():
        pts.sort(key=lambda p: p["workers"])
    return out


def streaming_points(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Một điểm mỗi tốc độ mục tiêu: target, achieved, p50/p95/p99 (giây), xếp theo target."""
    out = []
    for r in pivot_cases(rows):
        if "rate" not in r:
            continue
        tgt = r.get("target_rate")
        if tgt is None and _num_key(r["rate"])[0] == 0:
            tgt = float(r["rate"])
        out.append(
            {
                "target": tgt,
                "achieved": r.get("achieved_rate"),
                "p50": r.get("latency_p50_seconds"),
                "p95": r.get("latency_p95_seconds"),
                "p99": r.get("latency_p99_seconds"),
            }
        )
    return sorted((p for p in out if p["target"] is not None), key=lambda p: p["target"])


FAULT_SCENARIO_LABELS = {"datanode": "Dừng DataNode", "worker": "Dừng Spark worker"}


def fault_scenarios(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Một dòng mỗi kịch bản (case `<scenario>/<baseline|kill>`): giây baseline/kill + chỉ số
    phục hồi của pha kill. Giữ thứ tự xuất hiện."""
    by: dict[str, dict[str, Any]] = {}
    for r in pivot_cases(rows):
        sc, phase = r.get("part0"), r.get("part1")
        if not sc or phase not in ("baseline", "kill"):
            continue
        d = by.setdefault(sc, {"scenario": sc, "label": FAULT_SCENARIO_LABELS.get(sc, sc)})
        d[f"{phase}_seconds"] = r.get("job_seconds")
        d[f"{phase}_succeeded"] = r.get("job_succeeded")
        if phase == "kill":
            for k in (
                "recovery_seconds",
                "dead_detect_seconds",
                "worker_lost_detect_seconds",
                "kill_after_seconds",
                "result_matches_baseline",
                "failed_tasks",
                "executors_lost",
                "under_replicated_blocks_peak",
                "missing_blocks_peak",
                "fsck_after_healthy",
                "job_seconds_delta",
            ):
                if k in r:
                    d[k] = r[k]
    return list(by.values())


def fault_consumer(rows: Iterable[dict[str, Any]]) -> dict[str, Any] | None:
    """Chỉ số của case `consumer_kill` (dict metric -> giá trị) hoặc None."""
    for r in pivot_cases(rows):
        if r["case"].startswith("consumer"):
            return r
    return None


# ---------------------------------------------------------------- DQ

DQ_KINDS = {"dq-intraday-": "nến phút", "dq-tables-": "bảng batch"}
REFERENCE_SUFFIXES = ("__all_data", "__excl_known_periods")


def dq_run_kind(run_id: str) -> str:
    for prefix, kind in DQ_KINDS.items():
        if run_id.startswith(prefix):
            return kind
    return "khác"


def dq_role(check_name: str, threshold: Any) -> str:
    """'tham khảo' (`__all_data`/`__excl_known_periods`), 'chỉ đo' (threshold null) hoặc
    'có ngưỡng' (tính vào kết luận). Giống dashboard/views.py::dq_check_role."""
    if str(check_name).endswith(REFERENCE_SUFFIXES):
        return "tham khảo"
    if _num(threshold) is None:
        return "chỉ đo"
    return "có ngưỡng"


def _ts(v: Any) -> str:
    return "" if v is None else str(v)


def dq_runs(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Tổng hợp mỗi run_id: kind, run_ts (lớn nhất), số kiểm tra có ngưỡng đạt/không đạt, chỉ đo,
    tham khảo. Xếp theo run_ts tăng dần."""
    by: dict[str, dict[str, Any]] = {}
    for r in rows:
        rid = str(r.get("run_id") or "")
        d = by.setdefault(
            rid,
            {
                "run_id": rid,
                "kind": dq_run_kind(rid),
                "run_ts": r.get("run_ts"),
                "passed": 0,
                "failed": 0,
                "measure": 0,
                "reference": 0,
            },
        )
        if _ts(r.get("run_ts")) > _ts(d["run_ts"]):
            d["run_ts"] = r.get("run_ts")
        role = dq_role(r.get("check_name", ""), r.get("threshold"))
        if role == "có ngưỡng":
            d["passed" if r.get("passed") else "failed"] += 1
        elif role == "chỉ đo":
            d["measure"] += 1
        else:
            d["reference"] += 1
    return sorted(by.values(), key=lambda d: (_ts(d["run_ts"]), d["run_id"]))


def dq_latest_by_kind(rows: Iterable[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """{kind: các dòng của run mới nhất loại đó}; mỗi dòng thêm `role`. Thứ tự: có ngưỡng
    (không đạt trước), rồi chỉ đo, rồi tham khảo; trong nhóm theo (table_name, check_name)."""
    rows = list(rows)
    latest: dict[str, str] = {}
    for run in dq_runs(rows):  # tăng dần -> giá trị cuối là mới nhất
        latest[run["kind"]] = run["run_id"]
    order = {"có ngưỡng": 0, "chỉ đo": 1, "tham khảo": 2}
    out: dict[str, list[dict[str, Any]]] = {}
    for kind, rid in latest.items():
        sel = [
            {**r, "role": dq_role(r.get("check_name", ""), r.get("threshold"))}
            for r in rows
            if r.get("run_id") == rid
        ]
        sel.sort(
            key=lambda r: (
                order[r["role"]],
                bool(r.get("passed")),
                str(r.get("table_name") or ""),
                str(r.get("check_name") or ""),
            )
        )
        out[kind] = sel
    return out


# ---------------------------------------------------------------- ML

ML_METRICS = ("accuracy", "f1_macro", "auc")
ML_METRIC_LABELS = {"accuracy": "Accuracy", "f1_macro": "F1-macro", "auc": "AUC"}
ML_MODELS = ("logreg", "majority", "persistence")
SCENARIO_ORDER = ("clean", "leak_random_split", "leak_same_day_macro", "leak_global_scaling")
SPLIT_ORDER = ("validation", "test")


def split_model(value: str) -> tuple[str, str]:
    """'logreg@test' -> ('logreg', 'test'); không có '@' -> (value, '')."""
    model, sep, split = str(value).rpartition("@")
    return (model, split) if sep else (str(value), "")


def _ordered(seen: Iterable[str], pref: Sequence[str]) -> list[str]:
    seen = list(dict.fromkeys(seen))
    return [x for x in pref if x in seen] + sorted(x for x in seen if x not in pref)


def latest_ml_run(rows: Iterable[dict[str, Any]]) -> str | None:
    """run_id mới nhất của ml_results (`ml-<YYYYmmddTHHMMSS>-<hex>` xếp được theo chuỗi)."""
    ids = {str(r.get("run_id")) for r in rows if r.get("run_id")}
    return max(ids) if ids else None


def ml_grid(rows: Iterable[dict[str, Any]], run_id: str) -> dict[str, Any]:
    """Dữ liệu lưới biểu đồ ML của một run: `scenarios`, `models`, `splits` (theo thứ tự chuẩn),
    `values[(split, metric)][(scenario, model)]` (None nếu thiếu)."""
    sel = [r for r in rows if r.get("run_id") == run_id]
    long = []
    for r in sel:
        m, s = split_model(r.get("model", ""))
        long.append({**r, "model_name": m, "split": s})
    scenarios = _ordered((r["scenario"] for r in long), SCENARIO_ORDER)
    models = _ordered((r["model_name"] for r in long), ML_MODELS)
    splits = _ordered((r["split"] for r in long), SPLIT_ORDER)
    values: dict[tuple[str, str], dict[tuple[str, str], float | None]] = {}
    for r in long:
        for m in ML_METRICS:
            key = (r["scenario"], r["model_name"])
            values.setdefault((r["split"], m), {})[key] = _num(r.get(m))
    return {"scenarios": scenarios, "models": models, "splits": splits, "values": values}


def guard_rows(rows: Iterable[dict[str, Any]], run_id: str) -> list[dict[str, Any]]:
    """Dòng ml_leakage_guard của run, xếp theo kịch bản chuẩn; thêm `status`:
    'đúng kỳ vọng' (expected_violations & violations>0, hoặc không kỳ vọng & 0 vi phạm),
    'bất thường' (ngược lại)."""
    sel = [dict(r) for r in rows if r.get("run_id") == run_id]
    order = _ordered((r.get("scenario", "") for r in sel), SCENARIO_ORDER)
    sel.sort(key=lambda r: order.index(r.get("scenario", "")))
    for r in sel:
        v = int(r.get("violations") or 0)
        unavailable = int(r.get("rows_using_unavailable") or 0)
        leaked = v > 0 or unavailable > 0
        ok = bool(r.get("expected_violations")) == leaked
        r["status"] = "đúng kỳ vọng" if ok else "bất thường"
    return sel


# ---------------------------------------------------------------- tiện ích


def trial_suffix(trial: bool) -> str:
    """Hậu tố tiêu đề: lần chạy thử ghi rõ 'CHẠY THỬ'."""
    return " (CHẠY THỬ)" if trial else ""


def fmt_num(v: Any, digits: int = 0) -> str:
    """Số kiểu Việt Nam: nghìn bằng dấu chấm, thập phân bằng dấu phẩy; None -> '—'."""
    f = _num(v)
    if f is None:
        return "—"
    s = f"{f:,.{digits}f}"
    return s.replace(",", "\x00").replace(".", ",").replace("\x00", ".")
