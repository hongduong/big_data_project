"""Hàm dùng chung cho các orchestrator benchmark chạy TRÊN HOST (PC), chỉ dùng stdlib.

Mỗi bộ có `benchmarks/<suite>/run.py` (chạy bằng python3 của host qua `make bench-<suite>`): gọi
docker / spark-submit, đọc dòng JSON job in ra, rồi ghi `benchmarks/results/<suite>_<run_id>.json`
và `.csv`. Script job Spark nằm cùng thư mục, spark-driver thấy ở `/opt/stocklake/benchmarks`
(mount chỉ đọc), chỉ in JSON ra stdout, không tự ghi file kết quả.

CSV theo đúng cột contract `curated.benchmark_results`: suite, run_id, case, metric, value, unit,
config (JSON), run_ts.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import re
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
KAFKA_TOPICS_SH = "/opt/kafka/bin/kafka-topics.sh"
DRIVER_TMP_ROOT = (
    "/tmp/stocklake-bench"  # file metrics của listener trên đĩa container spark-driver
)
# Topic của dự án không bao giờ được xoá bởi --cleanup (kể cả khi tên tình cờ chứa run_id).
PROTECTED_TOPICS = frozenset({"intraday_prices", "market_news", "smoke_test", "__consumer_offsets"})
_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.=-]*$")
_TOPIC_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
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


# ---------------------------------------------------------------- dọn dữ liệu của chính lần chạy
# Mặc định KHÔNG dọn. `--cleanup` chỉ xoá những gì lần chạy này tạo ra, sau khi đã ghi kết quả;
# mọi đường dẫn / tên topic đều qua kiểm tra chặt (hàm *_refusal) trước khi gọi lệnh xoá.


def add_cleanup_args(p: argparse.ArgumentParser) -> None:
    """Thêm `--cleanup` và `--cleanup-on-failure` cho orchestrator."""
    p.add_argument(
        "--cleanup",
        action="store_true",
        help="sau khi ghi kết quả, xoá thư mục HDFS /bench/... và topic Kafka bench-<run_id>* của "
        "chính lần chạy này (mặc định: không xoá)",
    )
    p.add_argument(
        "--cleanup-on-failure",
        action="store_true",
        help="với --cleanup: dọn cả khi lần chạy lỗi (mặc định giữ lại để điều tra)",
    )


def _bad_run_id(run_id: str) -> str | None:
    if not _SEGMENT_RE.match(run_id or "") or ".." in run_id:
        return f"run_id không hợp lệ: {run_id!r}"
    return None


def hdfs_cleanup_refusal(path: str, run_id: str) -> str | None:
    """Lý do từ chối xoá `path` (None nếu được phép).

    Chỉ nhận `/bench/<suite>/<run_id>[/...]`: bắt đầu `/bench/`, không `..`, không glob `*?[`,
    mỗi cấp chỉ gồm [A-Za-z0-9_.=-], ít nhất 3 cấp và cấp thứ 3 đúng bằng run_id.
    """
    if (bad := _bad_run_id(run_id)) is not None:
        return bad
    if not isinstance(path, str) or not path.startswith("/bench/"):
        return "phải bắt đầu bằng /bench/"
    if ".." in path or any(c in path for c in "*?[]{}"):
        return "chứa '..' hoặc ký tự glob"
    parts = path.split("/")[1:]  # ['bench', suite, run_id, ...]
    if len(parts) < 3 or not all(_SEGMENT_RE.match(x) for x in parts):
        return "phải dạng /bench/<suite>/<run_id>[/...] với các cấp hợp lệ"
    if parts[2] != run_id:
        return f"cấp thứ 3 ({parts[2]!r}) không phải run_id {run_id!r}"
    return None


def topic_cleanup_refusal(name: str, run_id: str) -> str | None:
    """Lý do từ chối xoá topic `name`: phải bắt đầu `bench-`, chứa run_id, không thuộc danh sách
    topic của dự án. `run_id` được so sau khi thay ký tự lạ bằng '-' như `topic_name` làm."""
    if (bad := _bad_run_id(run_id)) is not None:
        return bad
    if name in PROTECTED_TOPICS:
        return "topic của dự án"
    if not isinstance(name, str) or not _TOPIC_RE.match(name):
        return "tên topic không hợp lệ"
    if not name.startswith("bench-"):
        return "không bắt đầu bằng bench-"
    if run_id not in name and re.sub(r"[^A-Za-z0-9_-]", "-", run_id) not in name:
        return "không chứa run_id của lần chạy này"
    return None


def driver_tmp_cleanup_refusal(path: str, run_id: str) -> str | None:
    """Chỉ nhận đúng `/tmp/stocklake-bench/<run_id>` trong container spark-driver."""
    if (bad := _bad_run_id(run_id)) is not None:
        return bad
    if path != f"{DRIVER_TMP_ROOT}/{run_id}":
        return f"phải đúng {DRIVER_TMP_ROOT}/{run_id}"
    return None


def cleanup_hdfs(path: str, run_id: str) -> bool:
    """Xoá một thư mục HDFS của lần chạy (-rm -r -skipTrash). True nếu đã xoá, False nếu không
    có sẵn. ValueError nếu đường dẫn bị từ chối; RuntimeError nếu lệnh xoá lỗi."""
    if (why := hdfs_cleanup_refusal(path, run_id)) is not None:
        raise ValueError(f"từ chối xoá HDFS {path!r}: {why}")
    exists = sh(["docker", "exec", "namenode", "hdfs", "dfs", "-test", "-e", path], check=False)
    if exists.returncode != 0:
        return False
    sh(["docker", "exec", "namenode", "hdfs", "dfs", "-rm", "-r", "-skipTrash", path], timeout=600)
    return True


def cleanup_topics(names: list[str], run_id: str) -> tuple[list[str], list[str]]:
    """Xoá các topic Kafka của lần chạy, chỉ những topic đang tồn tại.

    Trả (đã xoá, lỗi). ValueError (chưa xoá gì) nếu có tên bị từ chối.
    """
    for n in names:
        if (why := topic_cleanup_refusal(n, run_id)) is not None:
            raise ValueError(f"từ chối xoá topic {n!r}: {why}")
    if not names:
        return [], []
    base = ["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx256m", "kafka", KAFKA_TOPICS_SH]
    base += ["--bootstrap-server", "localhost:9092"]
    existing = set(sh([*base, "--list"], timeout=120).stdout.split())
    deleted: list[str] = []
    errors: list[str] = []
    for n in names:
        if n not in existing:
            continue
        try:
            sh([*base, "--delete", "--topic", n], timeout=120)
            deleted.append(n)
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            errors.append(f"topic {n}: {str(exc).splitlines()[0]}")
    return deleted, errors


def cleanup_driver_tmp(path: str, run_id: str) -> bool:
    """Xoá thư mục metrics tạm của lần chạy trong spark-driver. True nếu đã xoá."""
    if (why := driver_tmp_cleanup_refusal(path, run_id)) is not None:
        raise ValueError(f"từ chối xoá {path!r} trong spark-driver: {why}")
    if sh(["docker", "exec", "spark-driver", "test", "-e", path], check=False).returncode != 0:
        return False
    sh(["docker", "exec", "spark-driver", "rm", "-rf", path])
    return True


def record_cleanup(json_path: Path | None, info: dict[str, Any]) -> None:
    """Ghi `details.cleanup` vào file JSON kết quả đã ghi (dọn diễn ra sau write_results)."""
    if json_path is None or not json_path.exists():
        return
    doc = json.loads(json_path.read_text(encoding="utf-8"))
    doc.setdefault("details", {})["cleanup"] = info
    json_path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def cleanup_run(
    a: argparse.Namespace,
    run_id: str,
    json_path: Path | None,
    *,
    ok: bool,
    hdfs: list[str] | None = None,
    topics: list[str] | None = None,
    driver_tmp: list[str] | None = None,
) -> dict[str, Any]:
    """Dọn sau khi đã ghi kết quả. Không bao giờ ném lỗi (không đổi mã thoát của bài đo).

    `a.cleanup` tắt -> không gọi lệnh nào. Lần chạy lỗi -> giữ lại (trừ `--cleanup-on-failure`)
    và in đường dẫn. Kết quả ghi vào `details.cleanup` của file JSON.
    """
    hdfs, topics, driver_tmp = hdfs or [], topics or [], driver_tmp or []
    enabled = bool(getattr(a, "cleanup", False))
    info: dict[str, Any] = {"enabled": enabled, "hdfs": [], "topics": [], "driver_tmp": [],
                            "errors": []}  # fmt: skip
    try:
        if enabled and not ok and not getattr(a, "cleanup_on_failure", False):
            info["note"] = "lần chạy lỗi: giữ lại để điều tra (dùng --cleanup-on-failure để dọn)"
            log(f"GIỮ LẠI để điều tra (lần chạy lỗi): HDFS {hdfs}, topic {topics}")
        elif enabled:
            log(f"dọn: HDFS {hdfs}, topic Kafka {topics}, spark-driver {driver_tmp}")
            for path in hdfs:
                try:
                    if cleanup_hdfs(path, run_id):
                        info["hdfs"].append(path)
                except Exception as exc:  # noqa: BLE001
                    info["errors"].append(f"hdfs {path}: {str(exc).splitlines()[0]}")
            try:
                done, errs = cleanup_topics(topics, run_id)
                info["topics"] += done
                info["errors"] += errs
            except Exception as exc:  # noqa: BLE001
                info["errors"].append(f"topics: {str(exc).splitlines()[0]}")
            for path in driver_tmp:
                try:
                    if cleanup_driver_tmp(path, run_id):
                        info["driver_tmp"].append(path)
                except Exception as exc:  # noqa: BLE001
                    info["errors"].append(f"driver_tmp {path}: {str(exc).splitlines()[0]}")
            log(f"đã xoá: HDFS {info['hdfs']}, topic {info['topics']}, "
                f"spark-driver {info['driver_tmp']}")  # fmt: skip
            for e in info["errors"]:
                log(f"CẢNH BÁO: dọn dữ liệu lỗi: {e}")
    except Exception as exc:  # noqa: BLE001
        info["errors"].append(str(exc))
        log(f"CẢNH BÁO: dọn dữ liệu lỗi: {exc}")
    try:
        record_cleanup(json_path, info)
    except Exception as exc:  # noqa: BLE001
        log(f"CẢNH BÁO: không ghi được details.cleanup vào JSON: {exc}")
    return info
