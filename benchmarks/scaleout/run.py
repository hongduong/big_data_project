"""Orchestrator benchmark scale-out, chạy TRÊN HOST (`make bench-scaleout`), chỉ dùng stdlib.

Với mỗi W trong `--workers` (mặc định 1 2 3): `make up W=<W>`, chờ `make health` OK với W worker,
rồi MỘT spark-submit `job_scaleout.py` chạy `--warmup` lần làm nóng + `--runs` lần đo trong cùng
session. Tính trung vị, độ lệch chuẩn mẫu, min, max, tăng tốc so với W nhỏ nhất (thường W=1) và
hiệu suất (tăng tốc / hệ số tăng worker). Kết thúc (kể cả khi lỗi) luôn đưa cụm về `make up W=3`.

Sink noop không tạo gì trên HDFS/Kafka nên `--cleanup` chỉ ghi `details.cleanup` rỗng.
Không dùng `make down`, không xoá volume, không đụng container ngoài dự án.
Phần tính toán (thống kê, tăng tốc, dựng rows) là hàm thuần, test trên Mac.
"""

from __future__ import annotations

import argparse
import statistics
import sys
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import common  # noqa: E402

SUITE = "scaleout"
JOB = f"{common.BENCH_DIR_IN_CONTAINER}/scaleout/job_scaleout.py"
FULL_WORKERS = 3


# ---------------------------------------------------------------- hàm thuần (test được)


def summarize(values: Iterable[float]) -> dict[str, Any]:
    """n, median, stdev (mẫu, None nếu n < 2), min, max, mean."""
    v = [float(x) for x in values]
    if not v:
        return {"n": 0, "median": None, "stdev": None, "min": None, "max": None, "mean": None}
    return {
        "n": len(v),
        "median": statistics.median(v),
        "stdev": statistics.stdev(v) if len(v) >= 2 else None,
        "min": min(v),
        "max": max(v),
        "mean": statistics.fmean(v),
    }


def case_name(workers: int, replicate: int = 1) -> str:
    return f"W={workers}" if replicate == 1 else f"W={workers}/replicate={replicate}"


def parse_job_lines(lines: list[dict[str, Any]]) -> dict[str, Any]:
    """Tách output job: info, các lần đo (bỏ làm nóng), các lần làm nóng, summary."""
    runs = sorted((x for x in lines if x.get("kind") == "run"), key=lambda x: x["i"])
    return {
        "info": next((x for x in lines if x.get("kind") == "info"), {}),
        "summary": next((x for x in lines if x.get("kind") == "summary"), {}),
        "warmup": [float(x["seconds"]) for x in runs if x.get("warmup")],
        "measured": [float(x["seconds"]) for x in runs if not x.get("warmup")],
        "run_executors": [x.get("executors") for x in runs],
    }


def speedups(medians: dict[int, float | None]) -> dict[int, dict[str, float | None]]:
    """Tăng tốc so với W nhỏ nhất có số đo: speedup = median(base) / median(W);
    efficiency = speedup / (W / base). Base = 1 -> efficiency = speedup / W."""
    valid = {w: m for w, m in medians.items() if m}
    if not valid:
        return {w: {"speedup": None, "efficiency": None} for w in medians}
    base = min(valid)
    out: dict[int, dict[str, float | None]] = {}
    for w, m in medians.items():
        if not m:
            out[w] = {"speedup": None, "efficiency": None}
            continue
        s = valid[base] / m
        out[w] = {"speedup": s, "efficiency": s / (w / base)}
    return out


def build_rows(per_w: dict[int, dict[str, Any]], replicate: int = 1) -> list[dict[str, Any]]:
    """Rows theo W: thống kê thời gian, tăng tốc, hiệu suất, số executor, số dòng đầu vào.

    `per_w[W]` = kết quả `parse_job_lines` (+ `submit_seconds`, `health_wait_seconds` nếu có).
    """
    stats = {w: summarize(d["measured"]) for w, d in per_w.items()}
    sp = speedups({w: s["median"] for w, s in stats.items()})
    rows: list[dict[str, Any]] = []
    for w in sorted(per_w):
        d, s, case = per_w[w], stats[w], case_name(w, replicate)
        if s["n"]:
            rows.append(common.row(case, "median_seconds", s["median"], "s"))
            if s["stdev"] is not None:
                rows.append(common.row(case, "stdev_seconds", s["stdev"], "s"))
            rows.append(common.row(case, "min_seconds", s["min"], "s"))
            rows.append(common.row(case, "max_seconds", s["max"], "s"))
            rows.append(common.row(case, "mean_seconds", s["mean"], "s"))
            rows.append(common.row(case, "runs", s["n"], "count"))
            rows.append(common.row(case, "speedup", sp[w]["speedup"], "x"))
            rows.append(common.row(case, "efficiency", sp[w]["efficiency"], "ratio"))
        if d.get("warmup"):
            rows.append(common.row(case, "warmup_seconds", d["warmup"][0], "s"))
        info, summ = d.get("info", {}), d.get("summary", {})
        if info.get("executors") is not None:
            rows.append(common.row(case, "executors", info["executors"], "count"))
        app_cores = (info.get("master") or {}).get("app_cores")
        if app_cores is not None:
            rows.append(common.row(case, "app_cores", app_cores, "count"))
        if info.get("input_partitions") is not None:
            rows.append(common.row(case, "input_partitions", info["input_partitions"], "count"))
        if summ.get("input_rows") is not None:
            rows.append(common.row(case, "input_rows", summ["input_rows"], "count"))
        if summ.get("output_rows") is not None:
            rows.append(common.row(case, "output_rows", summ["output_rows"], "count"))
        rows.append(common.row(case, "replicate", replicate, "x"))
        for key in ("submit_seconds", "health_wait_seconds"):
            if d.get(key) is not None:
                rows.append(common.row(case, key, d[key], "s"))
    return rows


def sanity_notes(per_w: dict[int, dict[str, Any]]) -> list[str]:
    """Cảnh báo: số executor khác W, có app khác chiếm core, số dòng đầu vào khác nhau giữa W."""
    notes = []
    for w, d in sorted(per_w.items()):
        info = d.get("info", {})
        ex = info.get("executors")
        if ex is not None and ex != w:
            notes.append(f"W={w}: job thấy {ex} executor (mong đợi {w})")
        if any(e is not None and e != w for e in d.get("run_executors", [])):
            notes.append(f"W={w}: số executor thay đổi giữa các lần đo {d['run_executors']}")
        others = (info.get("master") or {}).get("other_apps") or []
        if others:
            names = ", ".join(f"{o.get('name')}({o.get('cores')} core)" for o in others)
            notes.append(f"W={w}: có app Spark khác đang chạy cùng lúc: {names}")
    rows_in = {d.get("summary", {}).get("input_rows") for d in per_w.values()} - {None}
    if len(rows_in) > 1:
        notes.append(f"số dòng đầu vào khác nhau giữa các W: {sorted(rows_in)}")
    return notes


# ---------------------------------------------------------------- phần chạy trên cụm


def set_workers(n: int, health_timeout: float) -> float:
    common.log(f"make up W={n}")
    common.make("up", W=n)
    waited = common.wait_health(workers=n, timeout=health_timeout)
    common.log(f"  health OK sau {waited:.0f}s")
    return waited


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Benchmark scale-out 1/2/3 worker")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument(
        "--trial",
        dest="trial",
        action="store_true",
        default=True,
        help="chạy thử (mặc định): kết quả đánh dấu trial",
    )
    mode.add_argument("--official", dest="trial", action="store_false", help="số đo chính thức")
    p.add_argument("--workers", nargs="+", type=int, default=[1, 2, 3], choices=[1, 2, 3])
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--replicate", type=int, default=1, help="nhân bản dữ liệu N lần (union)")
    p.add_argument("--shuffle-partitions", type=int, default=24)
    p.add_argument(
        "--scan-partitions",
        type=int,
        default=24,
        help="spark.sql.files.minPartitionNum (số split đọc không đổi theo W)",
    )
    p.add_argument("--health-timeout", type=float, default=300)
    p.add_argument("--timeout", type=float, default=3600, help="giới hạn giây cho mỗi spark-submit")
    common.add_cleanup_args(p)
    a = p.parse_args(argv)
    if a.replicate < 1 or a.runs < 1 or a.warmup < 0:
        p.error("--replicate, --runs >= 1 và --warmup >= 0")
    return a


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    run_id = common.new_run_id(SUITE)
    per_w: dict[int, dict[str, Any]] = {}
    notes: list[str] = []
    config: dict[str, Any] = {
        "workers": a.workers, "warmup": a.warmup, "runs": a.runs, "replicate": a.replicate,
        "shuffle_partitions": a.shuffle_partitions, "scan_min_partitions": a.scan_partitions,
        "aqe_coalesce_partitions": False, "sink": "noop",
        "job": "intraday_1m -> nến ngày (symbol, replica, trade_date) -> MA20 window",
        "source": "/data/clean/intraday_1m",
    }  # fmt: skip
    failed = False
    jpath = None
    t_start = time.monotonic()
    common.log(f"run_id {run_id}")
    try:
        for w in a.workers:
            health_wait = set_workers(w, a.health_timeout)
            args = ["--warmup", str(a.warmup), "--runs", str(a.runs)]
            args += ["--replicate", str(a.replicate), "--expect-executors", str(w)]
            args += ["--shuffle-partitions", str(a.shuffle_partitions)]
            args += ["--scan-partitions", str(a.scan_partitions)]
            common.log(f"W={w}: spark-submit ({a.warmup} làm nóng + {a.runs} lần đo)")
            lines, secs, _ = common.spark_submit(JOB, args, timeout=a.timeout)
            d = parse_job_lines(lines)
            if not d["measured"]:
                raise RuntimeError(f"W={w}: job không in kết quả đo")
            d["submit_seconds"] = secs
            d["health_wait_seconds"] = health_wait
            per_w[w] = d
            s = summarize(d["measured"])
            common.log(
                f"  W={w}: trung vị {s['median']:.2f}s, min {s['min']:.2f}s, "
                f"max {s['max']:.2f}s, executor {d['info'].get('executors')}"
            )
    except Exception as exc:  # noqa: BLE001
        failed = True
        notes.append(f"LỖI: {type(exc).__name__}: {exc}")
        common.log(f"LỖI: {exc}")
    finally:
        try:
            set_workers(FULL_WORKERS, a.health_timeout)
        except Exception as exc:  # noqa: BLE001
            failed = True
            notes.append(f"LỖI khi đưa cụm về W={FULL_WORKERS}: {exc}")
            common.log(f"LỖI: không đưa được cụm về W={FULL_WORKERS}: {exc}")
        notes += sanity_notes(per_w)
        first = next(iter(per_w.values()), {})
        config["spark_conf"] = first.get("info", {}).get("conf")
        config["elapsed_seconds"] = round(time.monotonic() - t_start, 1)
        jpath, _ = common.write_results(
            SUITE,
            run_id,
            build_rows(per_w, a.replicate),
            config,
            trial=a.trial,
            notes=notes,
            details={str(w): d for w, d in per_w.items()},
        )
    # Job ghi sink noop: không có thư mục HDFS hay topic nào để xoá.
    common.cleanup_run(a, run_id, jpath, ok=not failed)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
