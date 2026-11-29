"""Hàm dùng chung cho các orchestrator benchmark chạy TRÊN HOST (PC), chỉ dùng stdlib.

Mỗi bộ có `benchmarks/<suite>/run.py` (chạy bằng python3 của host qua `make bench-<suite>`): gọi
docker / spark-submit, đọc dòng JSON job in ra, rồi ghi `benchmarks/results/<suite>_<run_id>.json`
và `.csv`. Script job Spark nằm cùng thư mục, spark-driver thấy ở `/opt/stocklake/benchmarks`
(mount chỉ đọc), chỉ in JSON ra stdout, không tự ghi file kết quả.

CSV theo đúng cột contract `curated.benchmark_results`: suite, run_id, case, metric, value, unit,
config (JSON), run_ts.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import subprocess
import time
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[1]
RESULTS_DIR = REPO / "benchmarks" / "results"
BENCH_DIR_IN_CONTAINER = "/opt/stocklake/benchmarks"
DROP_CACHES = "/usr/local/sbin/drop-caches"
PROJECT_CONTAINERS = (
    "kafka", "namenode", "datanode1", "datanode2", "datanode3", "spark-master", "spark-driver",
    "spark-worker1", "spark-worker2", "spark-worker3", "collector", "dashboard",
)  # fmt: skip
CSV_COLUMNS = ("suite", "run_id", "case", "metric", "value", "unit", "config", "run_ts")


def log(msg: str) -> None:
    print(f"[{dt.datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def new_run_id(suite: str) -> str:
    return f"{suite}-{utc_now().strftime('%Y%m%dT%H%M%SZ')}"


def sh(
    cmd: list[str], *, check: bool = True, timeout: float | None = None
) -> subprocess.CompletedProcess[str]:
    """Chạy lệnh trên host từ thư mục repo, trả stdout/stderr dạng text."""
    p = subprocess.run(cmd, cwd=REPO, capture_output=True, text=True, timeout=timeout)  # noqa: S603
    if check and p.returncode != 0:
        tail = "\n".join((p.stdout + "\n" + p.stderr).splitlines()[-40:])
        raise RuntimeError(f"lệnh lỗi (mã {p.returncode}): {' '.join(cmd)}\n{tail}")
    return p


def assert_project_container(name: str) -> None:
    """Chặn mọi thao tác dừng/khởi động với container ngoài dự án (ví dụ portainer)."""
    if name not in PROJECT_CONTAINERS:
        raise ValueError(f"{name} không phải container của dự án, không được đụng tới")


def docker_stop(name: str, *, kill: bool = False) -> None:
    assert_project_container(name)
    sh(["docker", "kill" if kill else "stop", name])


def docker_start(name: str) -> None:
    assert_project_container(name)
    sh(["docker", "start", name])


def json_lines(text: str) -> list[dict[str, Any]]:
    """Mọi dòng stdout là một object JSON (các job của dự án in kết quả theo kiểu này)."""
    out = []
    for line in text.splitlines():
        if line.startswith('{"'):
            try:
                out.append(json.loads(line))
            except ValueError:
                continue
    return out


def spark_submit(
    script: str,
    args: list[str] | None = None,
    *,
    conf: dict[str, str] | None = None,
    timeout: float | None = None,
    check: bool = True,
) -> tuple[list[dict[str, Any]], float, subprocess.CompletedProcess[str]]:
    """spark-submit trong spark-driver. `script`: đường dẫn trong container.

    Trả (các dòng JSON job in ra, số giây cả lệnh gồm khởi động JVM, CompletedProcess).
    """
    cmd = ["docker", "exec", "spark-driver", "spark-submit"]
    for k, v in (conf or {}).items():
        cmd += ["--conf", f"{k}={v}"]
    cmd += [script, *(args or [])]
    t0 = time.monotonic()
    p = sh(cmd, check=check, timeout=timeout)
    return json_lines(p.stdout), time.monotonic() - t0, p


def drop_caches() -> bool:
    """Xoá page cache của host (lệnh sudo duy nhất được phép). False nếu không chạy được."""
    p = sh(["sudo", "-n", DROP_CACHES], check=False)
    return p.returncode == 0


def make(target: str, **variables: Any) -> subprocess.CompletedProcess[str]:
    return sh(["make", target, *[f"{k}={v}" for k, v in variables.items()]], timeout=900)


def health_ok(workers: int | None = None) -> bool:
    args = ["make", "health"] + ([f"W={workers}"] if workers else [])
    return "HEALTH: OK" in sh(args, check=False, timeout=120).stdout


def wait_health(workers: int | None = None, timeout: float = 300.0) -> float:
    """Chờ `make health` OK; trả số giây đã chờ, TimeoutError nếu quá hạn."""
    t0 = time.monotonic()
    while True:
        if health_ok(workers):
            return time.monotonic() - t0
        if time.monotonic() - t0 > timeout:
            raise TimeoutError(f"make health chưa OK sau {timeout:.0f} giây")
        time.sleep(5)


def env_info() -> dict[str, Any]:
    """Thông tin môi trường ghi kèm kết quả: commit, cây có sửa không, image Spark, số worker."""

    def out(cmd: list[str]) -> str:
        p = sh(cmd, check=False)
        return p.stdout.strip() if p.returncode == 0 else ""

    alive = out([
        "docker", "exec", "spark-master", "python3", "-c",
        "import json, urllib.request as u; d = json.load(u.urlopen('http://localhost:8080/json/',"
        " timeout=5)); print(sum(1 for w in d['workers'] if w['state'] == 'ALIVE'))",
    ])  # fmt: skip
    return {
        "git_commit": out(["git", "rev-parse", "--short", "HEAD"]),
        "git_dirty": bool(out(["git", "status", "--porcelain"])),
        "spark_image": out(["docker", "inspect", "-f", "{{.Id}}", "stocklake/spark:dev"])[:19],
        "spark_version": "3.5.9",
        "alive_workers": int(alive) if alive.isdigit() else None,
        "host": out(["uname", "-srm"]),
    }


def row(case: str, metric: str, value: float | int | None, unit: str | None = None) -> dict:
    return {
        "case": case,
        "metric": metric,
        "value": None if value is None else float(value),
        "unit": unit,
    }


def write_results(
    suite: str,
    run_id: str,
    rows: list[dict[str, Any]],
    config: dict[str, Any],
    *,
    trial: bool = True,
    notes: list[str] | None = None,
    details: dict[str, Any] | None = None,
) -> tuple[Path, Path]:
    """Ghi `<suite>_<run_id>.json` (đủ chi tiết) và `.csv` (cột của curated.benchmark_results).

    `trial=True`: chạy thử, chưa phải số đo chính thức (ghi vào config để không lẫn).
    """
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    run_ts = utc_now().isoformat(timespec="seconds")
    config = {**config, "trial": trial}
    doc = {
        "suite": suite,
        "run_id": run_id,
        "run_ts": run_ts,
        "trial": trial,
        "config": config,
        "env": env_info(),
        "rows": rows,
        "notes": notes or [],
        "details": details or {},
    }
    jpath = RESULTS_DIR / f"{suite}_{run_id}.json"
    cpath = RESULTS_DIR / f"{suite}_{run_id}.csv"
    jpath.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    cfg = json.dumps(config, ensure_ascii=False, sort_keys=True)
    with cpath.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(CSV_COLUMNS)
        for r in rows:
            w.writerow([suite, run_id, r["case"], r["metric"], r["value"], r["unit"], cfg, run_ts])
    log(f"đã ghi {jpath.relative_to(REPO)} và {cpath.relative_to(REPO)}")
    return jpath, cpath
