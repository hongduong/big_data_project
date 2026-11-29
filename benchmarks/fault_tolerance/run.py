"""Orchestrator bài đo CHỊU LỖI (chạy TRÊN HOST bằng python3, chỉ stdlib).

Chạy:
    python3 benchmarks/fault_tolerance/run.py                      # cả datanode + worker, trial
    python3 benchmarks/fault_tolerance/run.py --scenarios datanode --official

Kịch bản (mỗi kịch bản chỉ dừng đúng MỘT container của dự án):
- datanode: baseline khi cụm khoẻ -> chạy lại, dừng `--datanode` (mặc định datanode2) giữa job ->
  khởi động lại, đo tới khi live DataNodes = 3 và under-replicated = 0 -> fsck /data.
- worker: baseline 3 worker -> chạy lại, dừng `--worker` (mặc định spark-worker2) giữa job ->
  khởi động lại, đo tới khi master thấy 3 worker ALIVE.
- consumer (tuỳ chọn): gọi `consumer.main()` nếu file `consumer.py` tồn tại (phần của Tuyền).

Thời điểm dừng: job in sự kiện `main_started` khi job Spark chính (đọc + shuffle + ghi) bắt đầu;
orchestrator dừng container sau `--kill-after` giây KỂ TỪ SỰ KIỆN ĐÓ (mặc định tự chọn =
`--kill-fraction` x thời gian phần chính của baseline). Job xong trước lúc dừng -> KHÔNG dừng.

An toàn: preflight bắt buộc (không có cờ bỏ qua); container dừng luôn được khởi động lại trong
`finally` (kể cả job lỗi, Ctrl-C, SIGTERM/SIGHUP), rồi chờ hồi phục + `make health W=3`. Không
bao giờ rm container/volume, không down, không sudo, không xoá dữ liệu HDFS; job chỉ ghi dưới
`/bench/fault_tolerance/<run_id>/` (errorifexists), thư mục này mặc định để nguyên sau bài đo;
`--cleanup` xoá đúng thư mục đó sau khi đã ghi kết quả và cụm đã hồi phục (chỉ khi mã thoát 0 trừ
khi có `--cleanup-on-failure`). Kịch bản consumer dọn phần của nó trong consumer.py (cùng cờ).

Mã thoát: 0 ổn; 1 kịch bản không đạt (job lỗi, kết quả lệch, không dừng kịp giữa job);
2 preflight không đạt (chưa đụng gì); 3 cụm KHÔNG hồi phục (cần người xử lý); 130 Ctrl-C.
"""

from __future__ import annotations

import argparse
import collections
import contextlib
import json
import re
import signal
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
if str(HERE.parent) not in sys.path:
    sys.path.insert(0, str(HERE.parent))

import common  # noqa: E402

SUITE = "fault_tolerance"
JOB_SCRIPT = f"{common.BENCH_DIR_IN_CONTAINER}/fault_tolerance/job_fault.py"
OUT_BASE = "/bench/fault_tolerance"
DATANODES = ("datanode1", "datanode2", "datanode3")
WORKERS = ("spark-worker1", "spark-worker2", "spark-worker3")
# Không bao giờ dừng (kiểm thêm, ngoài danh sách cho phép ở trên).
NEVER_STOP = frozenset({"namenode", "kafka", "spark-master", "spark-driver", "collector"})
SCENARIOS = ("datanode", "worker", "consumer")
EXPECTED_DATANODES = 3
EXPECTED_WORKERS = 3
MIN_REPLICATION = 2
HDFS_SITE = common.REPO / "conf" / "hadoop" / "hdfs-site.xml"
NN_JMX = "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name="
EXIT_OK, EXIT_FAIL, EXIT_PREFLIGHT, EXIT_RECOVERY, EXIT_INTERRUPT = 0, 1, 2, 3, 130


class PreflightError(RuntimeError):
    pass


class RecoveryError(RuntimeError):
    """Cụm chưa hồi phục. `partial` = (kịch bản, rows, details) đo được tới lúc đó."""

    partial: tuple[str, list, dict[str, Any]] | None = None


# ================================================================ hàm thuần (test trên Mac)


def _first_int(pattern: str, text: str) -> int | None:
    m = re.search(pattern, text, re.M)
    return int(m.group(1)) if m else None


def parse_dfsadmin_report(text: str) -> dict[str, Any]:
    """Phân tích `hdfs dfsadmin -report`: số DataNode sống/chết, hostname, block thiếu bản sao."""
    sections: dict[str, list[str]] = {}
    heads = list(re.finditer(r"^(\w+) datanodes \((\d+)\):", text, re.M))
    for i, m in enumerate(heads):
        end = heads[i + 1].start() if i + 1 < len(heads) else len(text)
        body = text[m.end() : end]
        hosts = [h.split(".")[0] for h in re.findall(r"^Hostname:\s*(\S+)", body, re.M)]
        sections[m.group(1).lower()] = hosts
    live = _first_int(r"^Live datanodes \((\d+)\):", text)
    dead = _first_int(r"^Dead datanodes \((\d+)\):", text)
    return {
        "live": live,
        "dead": dead if dead is not None else (0 if live is not None else None),
        "live_hosts": sorted(sections.get("live", [])),
        "dead_hosts": sorted(sections.get("dead", [])),
        "under_replicated": _first_int(r"^\s*Under replicated blocks:\s*(\d+)", text),
        "missing": _first_int(r"^\s*Missing blocks:\s*(\d+)", text),
        "corrupt_replicas": _first_int(r"^\s*Blocks with corrupt replicas:\s*(\d+)", text),
        "dfs_used": _first_int(r"^DFS Used:\s*(\d+)", text),
        "dfs_remaining": _first_int(r"^DFS Remaining:\s*(\d+)", text),
    }


def parse_fsck(text: str) -> dict[str, Any]:
    """Phân tích `hdfs fsck <path>` (phần Replicated Blocks)."""
    m = re.search(r"The filesystem under path '([^']*)' is (\w+)", text)
    status = m.group(2) if m else None
    if status is None:
        m2 = re.search(r"^Status:\s*(\w+)", text, re.M)
        status = m2.group(1) if m2 else None
    out = {
        "status": status,
        "total_files": _first_int(r"^\s*Total files:\s*(\d+)", text),
        "total_blocks": _first_int(r"^\s*Total blocks \(validated\):\s*(\d+)", text),
        "under_replicated": _first_int(r"^\s*Under-replicated blocks:\s*(\d+)", text),
        "missing": _first_int(r"^\s*Missing blocks:\s*(\d+)", text),
        "corrupt": _first_int(r"^\s*Corrupt blocks:\s*(\d+)", text),
        "missing_replicas": _first_int(r"^\s*Missing replicas:\s*(\d+)", text),
    }
    out["healthy"] = status == "HEALTHY" and out["missing"] == 0 and out["corrupt"] == 0
    return out


def parse_ls_low_replication(text: str, min_repl: int = MIN_REPLICATION) -> list[tuple[str, int]]:
    """Từ `hdfs dfs -ls -R`: các FILE có replication < min_repl (thư mục có cột '-', bỏ qua)."""
    out = []
    for line in text.splitlines():
        parts = line.split(None, 7)
        if len(parts) == 8 and parts[0].startswith("-") and parts[1].isdigit():
            if int(parts[1]) < min_repl:
                out.append((parts[7], int(parts[1])))
    return out


def parse_safemode(text: str) -> str | None:
    m = re.search(r"Safe mode is (ON|OFF)", text)
    return m.group(1) if m else None


def parse_nn_jmx(text: str) -> dict[str, Any]:
    """Gộp các bean FSNamesystem / FSNamesystemState (một hoặc nhiều tài liệu JSON nối nhau)."""
    beans: dict[str, Any] = {}
    dec = json.JSONDecoder()
    i, n = 0, len(text)
    while i < n:
        while i < n and text[i].isspace():
            i += 1
        if i >= n:
            break
        doc, i = dec.raw_decode(text, i)
        for b in doc.get("beans", []) if isinstance(doc, dict) else []:
            beans.update(b)
    if not beans:
        raise ValueError("JMX NameNode không có bean nào")

    def g(*keys: str) -> int | None:
        for k in keys:
            if beans.get(k) is not None:
                return int(beans[k])
        return None

    return {
        "live": g("NumLiveDataNodes"),
        "dead": g("NumDeadDataNodes"),
        "stale": g("NumStaleDataNodes"),
        "under_replicated": g("UnderReplicatedBlocks", "LowRedundancyBlocks"),
        "missing": g("MissingBlocks"),
        "corrupt": g("CorruptBlocks"),
        "pending_replication": g("PendingReplicationBlocks"),
        "fs_state": beans.get("FSState"),
    }


def parse_master_json(text: str) -> dict[str, Any]:
    """`http://spark-master:8080/json/`: worker ALIVE (theo host, không trùng), app đang chạy."""
    d = json.loads(text)
    workers = d.get("workers", [])
    alive = [w for w in workers if w.get("state") == "ALIVE"]
    ids: dict[str, list[str]] = {}
    for w in alive:
        ids.setdefault(str(w.get("host")), []).append(str(w.get("id")))
    return {
        "alive_hosts": sorted(ids),
        "alive_ids": {h: sorted(v) for h, v in ids.items()},
        "alive_entries": len(alive),
        "dead_hosts": sorted({str(w.get("host")) for w in workers if w.get("state") == "DEAD"}),
        "active_apps": [
            {"id": a.get("id"), "name": a.get("name"), "state": a.get("state")}
            for a in d.get("activeapps", [])
        ],
    }


def hdfs_conf_props(xml_text: str) -> dict[str, str]:
    root = ET.fromstring(xml_text)
    props = {}
    for p in root.iter("property"):
        name, value = p.findtext("name"), p.findtext("value")
        if name:
            props[name.strip()] = (value or "").strip()
    return props


def expected_dead_seconds(props: dict[str, str]) -> float:
    """NameNode coi DataNode chết sau 2 x recheck-interval + 10 x heartbeat-interval."""
    recheck_ms = float(props.get("dfs.namenode.heartbeat.recheck-interval", "300000"))
    heartbeat_s = float(props.get("dfs.heartbeat.interval", "3"))
    return 2 * recheck_ms / 1000 + 10 * heartbeat_s


def validate_target(scenario: str, name: str) -> str:
    """Chỉ cho dừng datanode1..3 (kịch bản datanode) hoặc spark-worker1..3 (kịch bản worker)."""
    allowed = {"datanode": DATANODES, "worker": WORKERS}.get(scenario)
    if allowed is None:
        raise ValueError(f"kịch bản {scenario!r} không dừng container nào")
    if name in NEVER_STOP or name not in allowed:
        raise ValueError(f"không được dừng {name!r} trong kịch bản {scenario}; chỉ {allowed}")
    common.assert_project_container(name)
    return name


def parse_scenarios(text: str) -> list[str]:
    out = []
    for s in (x.strip() for x in text.split(",")):
        if not s:
            continue
        if s not in SCENARIOS:
            raise ValueError(f"kịch bản không hợp lệ {s!r}; chọn trong {SCENARIOS}")
        if s not in out:
            out.append(s)
    if not out:
        raise ValueError("cần ít nhất một kịch bản")
    return out


def preflight_problems(
    *,
    health_ok: bool,
    report: dict[str, Any],
    safemode: str | None,
    fsck: dict[str, Any],
    low_repl: list[tuple[str, int]],
    jmx: dict[str, Any],
    master: dict[str, Any],
    targets_running: dict[str, bool],
) -> list[str]:
    """Các điều kiện chưa đạt; rỗng = được chạy."""
    p = []
    if not health_ok:
        p.append(f"make health W={EXPECTED_WORKERS} không OK")
    if report.get("live") != EXPECTED_DATANODES or report.get("dead") != 0:
        p.append(
            f"HDFS cần {EXPECTED_DATANODES} DataNode sống, 0 chết "
            f"(live={report.get('live')}, dead={report.get('dead')})"
        )
    if safemode != "OFF":
        p.append(f"HDFS safe mode phải OFF (đang {safemode})")
    if fsck.get("status") != "HEALTHY" or not fsck.get("healthy"):
        p.append(
            f"hdfs fsck /data chưa HEALTHY (status={fsck.get('status')}, "
            f"missing={fsck.get('missing')}, corrupt={fsck.get('corrupt')})"
        )
    if fsck.get("under_replicated") != 0:
        p.append(f"fsck /data: under-replicated = {fsck.get('under_replicated')} (cần 0)")
    if low_repl:
        sample = ", ".join(f"{path} (r={r})" for path, r in low_repl[:3])
        p.append(
            f"{len(low_repl)} file dưới /data có replication < {MIN_REPLICATION} (vd {sample}): "
            "dừng DataNode có thể làm chúng tạm không đọc được; người phụ trách dữ liệu cần "
            "nâng replication trước (bài đo KHÔNG tự sửa)"
        )
    for key in ("under_replicated", "missing", "corrupt"):
        if jmx.get(key) != 0:
            p.append(f"NameNode (toàn cụm) {key} = {jmx.get(key)} (cần 0)")
    if master.get("active_apps"):
        names = ", ".join(f"{a['name']} ({a['id']})" for a in master["active_apps"])
        p.append(f"đang có ứng dụng Spark khác chạy: {names}")
    if len(master.get("alive_hosts", [])) != EXPECTED_WORKERS:
        p.append(f"Spark master cần {EXPECTED_WORKERS} worker ALIVE ({master.get('alive_hosts')})")
    for name, running in targets_running.items():
        if not running:
            p.append(f"container {name} không chạy")
    return p


def auto_kill_after(main_seconds: float | None, fraction: float, minimum: float = 3.0) -> float:
    """Giây sau `main_started` để dừng container: fraction x phần chính của baseline."""
    if not main_seconds or main_seconds <= 0:
        return minimum
    return round(max(minimum, fraction * main_seconds), 1)


def compare_results(base: dict[str, Any] | None, kill: dict[str, Any] | None) -> dict[str, Any]:
    """So kết quả lần dừng với baseline: số dòng, tổng n_bars, tổng volume, checksum."""
    keys = ("out_rows", "input_rows_x_replicate", "volume_sum", "checksum")
    if not base or not kill:
        return {"matches": False, "diffs": ["thiếu kết quả baseline hoặc lần dừng"]}
    diffs = [f"{k}: {base.get(k)} != {kill.get(k)}" for k in keys if base.get(k) != kill.get(k)]
    if any(base.get(k) is None for k in keys):
        diffs.append("baseline thiếu trường checksum")
    input_changed = any(
        base.get(k) != kill.get(k) for k in ("input_bytes", "input_files", "replicate")
    )
    return {"matches": not diffs, "diffs": diffs, "input_changed": input_changed}


def summarize_hdfs_samples(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Từ các mẫu JMX sau khi dừng DataNode (mỗi mẫu có `t` = giây kể từ lúc dừng)."""
    ok = [s for s in samples if s.get("live") is not None]
    dead_t = next(
        (s["t"] for s in ok if (s.get("dead") or 0) > 0 or s["live"] < EXPECTED_DATANODES), None
    )
    stale_t = next((s["t"] for s in ok if (s.get("stale") or 0) > 0), None)
    return {
        "samples": len(samples),
        "dead_detect_seconds": dead_t,
        "stale_detect_seconds": stale_t,
        "live_min": min((s["live"] for s in ok), default=None),
        "under_replicated_peak": max((s.get("under_replicated") or 0 for s in ok), default=None),
        "missing_peak": max((s.get("missing") or 0 for s in ok), default=None),
    }


def worker_back(state: dict[str, Any], target: str, old_ids: list[str]) -> bool:
    """Master thấy `target` ALIVE với id MỚI (worker đăng ký lại) và đủ số worker."""
    ids = (state.get("alive_ids") or {}).get(target, [])
    fresh = [i for i in ids if i not in old_ids]
    return bool(fresh) and len(state.get("alive_hosts") or []) >= EXPECTED_WORKERS


def summarize_worker_samples(
    samples: list[dict[str, Any]], target: str, old_ids: list[str] | None = None
) -> dict[str, Any]:
    """Mẫu master sau khi dừng worker: lúc master không còn thấy worker cũ ALIVE."""
    ok = [s for s in samples if "alive_hosts" in s]
    old = set(old_ids or [])

    def gone(s: dict[str, Any]) -> bool:
        ids = set((s.get("alive_ids") or {}).get(target, []))
        return target not in s["alive_hosts"] or (bool(old) and not (ids & old))

    lost_t = next((s["t"] for s in ok if gone(s)), None)
    return {
        "samples": len(samples),
        "worker_lost_detect_seconds": lost_t,
        "alive_workers_min": min((len(s["alive_hosts"]) for s in ok), default=None),
    }


_KILL_METRICS = (
    ("failed_tasks", None),
    ("killed_tasks", None),
    ("stage_attempts_retried", None),
    ("executors_lost", None),
)


def build_rows(scenario: str, base: dict[str, Any] | None, kill: dict[str, Any] | None) -> list:
    """Dòng kết quả `common.row` cho một kịch bản từ outcome baseline / kill."""
    rows = []
    for phase, o in (("baseline", base), ("kill", kill)):
        if not o:
            continue
        case = f"{scenario}/{phase}"
        res = o.get("result") or {}
        rows.append(common.row(case, "job_seconds", o.get("job_seconds"), "s"))
        rows.append(common.row(case, "job_succeeded", 1 if o.get("succeeded") else 0))
        if res.get("main_seconds") is not None:
            rows.append(common.row(case, "main_seconds", res["main_seconds"], "s"))
        if res.get("out_rows") is not None:
            rows.append(common.row(case, "output_rows", res["out_rows"], "rows"))
        for metric, unit in _KILL_METRICS:
            if res.get(metric) is not None:
                rows.append(common.row(case, metric, res[metric], unit))
    if kill:
        case = f"{scenario}/kill"
        cmp = kill.get("compare") or {}
        rows.append(common.row(case, "result_matches_baseline", 1 if cmp.get("matches") else 0))
        if base and base.get("job_seconds") is not None and kill.get("job_seconds") is not None:
            delta = kill["job_seconds"] - base["job_seconds"]
            rows.append(common.row(case, "job_seconds_delta", round(delta, 3), "s"))
        for metric, (value, unit) in sorted((kill.get("extra") or {}).items()):
            rows.append(common.row(case, metric, value, unit))
    return rows


# ================================================================ chạy lệnh trên cụm


def nn_state() -> dict[str, Any]:
    """Trạng thái NameNode qua JMX (curl trong container namenode, nhanh hơn dfsadmin)."""
    cmd = f"curl -fsS '{NN_JMX}FSNamesystem'; echo; curl -fsS '{NN_JMX}FSNamesystemState'"
    p = common.sh(["docker", "exec", "namenode", "sh", "-c", cmd], check=False, timeout=30)
    if p.returncode != 0:
        return {"error": (p.stderr or p.stdout).strip()[-300:]}
    try:
        return parse_nn_jmx(p.stdout)
    except ValueError as exc:
        return {"error": str(exc)}


def master_state() -> dict[str, Any]:
    code = (
        "import urllib.request as u; "
        "print(u.urlopen('http://localhost:8080/json/', timeout=5).read().decode())"
    )
    p = common.sh(
        ["docker", "exec", "spark-master", "python3", "-c", code], check=False, timeout=30
    )
    if p.returncode != 0:
        return {"error": (p.stderr or p.stdout).strip()[-300:]}
    try:
        return parse_master_json(p.stdout)
    except ValueError as exc:
        return {"error": str(exc)}


def hdfs(*args: str, timeout: float = 300) -> subprocess.CompletedProcess[str]:
    return common.sh(["docker", "exec", "namenode", "hdfs", *args], check=False, timeout=timeout)


def container_running(name: str) -> bool:
    p = common.sh(["docker", "inspect", "-f", "{{.State.Running}}", name], check=False)
    return p.returncode == 0 and p.stdout.strip() == "true"


def hdfs_snapshot(paths: list[str]) -> dict[str, Any]:
    """dfsadmin -report + fsck từng đường dẫn (bằng chứng không mất dữ liệu)."""
    out: dict[str, Any] = {"report": parse_dfsadmin_report(hdfs("dfsadmin", "-report").stdout)}
    for path in paths:
        out[f"fsck {path}"] = parse_fsck(hdfs("fsck", path).stdout)
    return out


@contextlib.contextmanager
def no_interrupt() -> Iterator[None]:
    """Bỏ qua SIGINT trong đoạn dừng/khởi động container (Ctrl-C lần 2 không cắt ngang)."""
    old = signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, old)


def _raise_interrupt(signum: int, _frame: Any) -> None:
    raise KeyboardInterrupt(f"nhận tín hiệu {signum}")


# ================================================================ job Spark chạy nền


class JobProcess:
    """`docker exec spark-driver spark-submit job_fault.py ...` chạy nền, đọc JSON theo thời gian.

    `start_new_session=True`: Ctrl-C ở terminal không giết client docker exec; orchestrator tự
    dừng job (pkill đúng script này trong spark-driver) khi cần.
    """

    def __init__(self, scenario: str, phase: str, out: str, replicate: int) -> None:
        self.cmd = [
            "docker", "exec", "spark-driver", "spark-submit", JOB_SCRIPT,
            "--scenario", scenario, "--phase", phase, "--out", out,
            "--replicate", str(replicate),
        ]  # fmt: skip
        self.t0 = time.monotonic()
        self.seen: dict[str, float] = {}
        self.docs: list[dict[str, Any]] = []
        self.stderr_tail: collections.deque[str] = collections.deque(maxlen=60)
        self._lock = threading.Lock()
        self.proc = subprocess.Popen(  # noqa: S603
            self.cmd,
            cwd=common.REPO,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            start_new_session=True,
        )
        self.end: float | None = None
        self._threads = [
            threading.Thread(target=self._read_stdout, daemon=True),
            threading.Thread(target=self._read_stderr, daemon=True),
        ]
        for t in self._threads:
            t.start()

    def _read_stdout(self) -> None:
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            for d in common.json_lines(line.rstrip("\n")):
                with self._lock:
                    self.docs.append(d)
                    self.seen.setdefault(str(d.get("event")), time.monotonic())

    def _read_stderr(self) -> None:
        assert self.proc.stderr is not None
        for line in self.proc.stderr:
            self.stderr_tail.append(line.rstrip("\n"))

    def done(self) -> bool:
        if self.proc.poll() is not None:
            if self.end is None:
                self.end = time.monotonic()
            return True
        return False

    def has(self, event: str) -> bool:
        with self._lock:
            return event in self.seen

    def wait_event(self, event: str, timeout: float) -> float | None:
        """Thời điểm (monotonic) nhận sự kiện; None nếu job kết thúc / hết giờ trước."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if event in self.seen:
                    return self.seen[event]
            if self.done():
                time.sleep(0.5)  # cho luồng đọc stdout bắt kịp dòng cuối
                with self._lock:
                    return self.seen.get(event)
            time.sleep(0.1)
        return None

    def wait(self, timeout: float) -> int:
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.terminate("hết giờ --job-timeout")
            rc = self.proc.wait(timeout=60)
        self.done()
        for t in self._threads:
            t.join(timeout=10)
        return rc

    def terminate(self, why: str) -> None:
        """Dừng job: pkill đúng script này trong spark-driver (không đụng tiến trình khác)."""
        common.log(f"dừng job Spark ({why})")
        p = common.sh(["docker", "exec", "spark-driver", "pkill", "-f", JOB_SCRIPT], check=False)
        if p.returncode not in (0, 1):
            common.log(f"CẢNH BÁO: pkill trong spark-driver lỗi mã {p.returncode}: {p.stderr}")
        with contextlib.suppress(Exception):
            self.proc.wait(timeout=30)
        if self.proc.poll() is None:
            self.proc.kill()

    def outcome(self) -> dict[str, Any]:
        end = self.end if self.end is not None else time.monotonic()
        with self._lock:
            result = next((d for d in self.docs if d.get("event") == "result"), None)
            error = next((d for d in self.docs if d.get("event") == "error"), None)
        rc = self.proc.returncode
        return {
            "returncode": rc,
            "succeeded": rc == 0 and result is not None,
            "job_seconds": round(end - self.t0, 3),
            "result": result,
            "error": (error or {}).get("error"),
            "stderr_tail": list(self.stderr_tail)[-25:] if rc != 0 or error else [],
        }


# ================================================================ kịch bản


def out_path(run_id: str, scenario: str, phase: str) -> str:
    return f"{OUT_BASE}/{run_id}/{scenario}/{phase}"


def run_baseline(scenario: str, run_id: str, replicate: int, args: argparse.Namespace) -> dict:
    common.log(f"[{scenario}] baseline: chạy job (replicate={replicate})")
    job = JobProcess(scenario, "baseline", out_path(run_id, scenario, "baseline"), replicate)
    try:
        job.wait(args.job_timeout)
    finally:
        if not job.done():
            job.terminate("baseline bị ngắt")
    o = job.outcome()
    res = o.get("result") or {}
    common.log(
        f"[{scenario}] baseline: ok={o['succeeded']} {o['job_seconds']:.1f}s "
        f"(phần chính {res.get('main_seconds')}s, {res.get('out_rows')} dòng)"
        + (f" LỖI: {o['error']}" if o.get("error") else "")
    )
    return o


def _sample(scenario: str, stopped_at: float) -> dict[str, Any]:
    s = nn_state() if scenario == "datanode" else master_state()
    s["t"] = round(time.monotonic() - stopped_at, 2)
    return s


def _observe_dead(stopped_at: float, samples: list[dict[str, Any]], args: argparse.Namespace):
    """Sau khi job xong: chờ thêm (tối đa --observe-dead giây kể từ lúc dừng) cho NameNode coi
    DataNode là chết, lấy thêm một mẫu để thấy số block under-replicated."""
    after_dead = 0
    while time.monotonic() - stopped_at < args.observe_dead:
        s = _sample("datanode", stopped_at)
        samples.append(s)
        if (s.get("dead") or 0) > 0 or (s.get("live") or EXPECTED_DATANODES) < EXPECTED_DATANODES:
            after_dead += 1
            if after_dead >= 2:
                return
        time.sleep(args.poll_interval)


def recover_datanode(target: str, timeout: float, poll: float) -> dict[str, Any]:
    """Khởi động lại DataNode; đo tới khi live = 3 và under-replicated = missing = 0."""
    t0 = time.monotonic()
    _start_container(target)
    live_t = ok_t = None
    samples = []
    while time.monotonic() - t0 < timeout:
        s = nn_state()
        s["t"] = round(time.monotonic() - t0, 2)
        samples.append(s)
        if s.get("live") is not None and s["live"] >= EXPECTED_DATANODES and live_t is None:
            live_t = s["t"]
        if live_t is not None and s.get("under_replicated") == 0 and s.get("missing") == 0:
            ok_t = s["t"]
            break
        time.sleep(poll)
    return {"live_recovery_seconds": live_t, "recovery_seconds": ok_t, "samples": samples}


def recover_worker(
    target: str, timeout: float, poll: float, old_ids: list[str] | None = None
) -> dict[str, Any]:
    """Khởi động lại worker; đo tới khi master thấy `target` ALIVE với id mới và đủ 3 worker.

    Id mới: tránh đếm nhầm bản ghi cũ mà master chưa kịp đánh DEAD (worker.timeout 60s).
    """
    t0 = time.monotonic()
    _start_container(target)
    ok_t = None
    samples = []
    while time.monotonic() - t0 < timeout:
        s = master_state()
        s["t"] = round(time.monotonic() - t0, 2)
        samples.append(s)
        if worker_back(s, target, old_ids or []):
            ok_t = s["t"]
            break
        time.sleep(poll)
    return {"recovery_seconds": ok_t, "samples": samples}


def _start_container(name: str) -> None:
    """docker start (thử lại 3 lần), không cho Ctrl-C cắt ngang."""
    last: Exception | None = None
    with no_interrupt():
        for attempt in range(3):
            try:
                common.log(f"KHỞI ĐỘNG LẠI {name}")
                common.docker_start(name)
                return
            except Exception as exc:  # noqa: BLE001
                last = exc
                common.log(f"docker start {name} lỗi (lần {attempt + 1}): {exc}")
                time.sleep(5)
    raise RecoveryError(f"không khởi động lại được {name}: {last}")


def run_kill(
    scenario: str,
    target: str,
    run_id: str,
    replicate: int,
    kill_after: float,
    args: argparse.Namespace,
) -> dict[str, Any]:
    """Chạy lại job, dừng `target` giữa job, theo dõi; LUÔN khởi động lại trong finally."""
    common.log(f"[{scenario}] kill: chạy job, dừng {target} sau {kill_after}s kể từ main_started")
    job = JobProcess(scenario, "kill", out_path(run_id, scenario, "kill"), replicate)
    info: dict[str, Any] = {"target": target, "kill_after_seconds": kill_after, "killed": False}
    samples: list[dict[str, Any]] = []
    stop_requested = False
    stopped_at = time.monotonic()
    try:
        started = job.wait_event("main_started", timeout=args.start_timeout)
        if started is None:
            common.log(f"[{scenario}] kill: job không tới main_started -> không dừng container")
            if not job.done():
                job.terminate("không thấy main_started")
        else:
            while time.monotonic() < started + kill_after:
                if job.done() or job.has("main_done"):
                    break
                time.sleep(0.1)
            if job.done() or job.has("main_done"):
                common.log(
                    f"[{scenario}] kill: phần chính xong trước khi dừng -> KHÔNG dừng {target}; "
                    "giảm --kill-after hoặc tăng --replicate-*"
                )
            else:
                info["state_before_stop"] = _sample(scenario, time.monotonic())
                common.log(f"[{scenario}] DỪNG {target}")
                stop_requested = True
                with no_interrupt():
                    stopped_at = time.monotonic()
                    info["main_elapsed_at_stop"] = round(stopped_at - started, 2)
                    common.docker_stop(target)
                info["killed"] = True
                info["stop_command_seconds"] = round(time.monotonic() - stopped_at, 2)
                while not job.done():
                    if time.monotonic() - job.t0 > args.job_timeout:
                        job.terminate("hết giờ --job-timeout")
                        break
                    samples.append(_sample(scenario, stopped_at))
                    time.sleep(args.poll_interval)
                info["killed_during_main"] = not job.has("main_done") or (
                    job.seen.get("main_done", 0) > stopped_at
                )
                if scenario == "datanode" and args.observe_dead > 0:
                    _observe_dead(stopped_at, samples, args)
        job.wait(max(1.0, args.job_timeout - (time.monotonic() - job.t0)))
    finally:
        if not job.done():
            job.terminate("kịch bản bị ngắt")
        if stop_requested:
            info["down_seconds"] = round(time.monotonic() - stopped_at, 2)
            # Khởi động lại NGAY; lỗi ở đây là RecoveryError (exit 3) do main xử lý.
            if scenario == "datanode":
                rec = recover_datanode(target, args.recovery_timeout, args.poll_interval)
            else:
                old_ids = (info.get("state_before_stop") or {}).get("alive_ids", {}).get(target)
                rec = recover_worker(
                    target, args.recovery_timeout, args.poll_interval, old_ids or []
                )
            info["recovery"] = rec
    o = job.outcome()
    o["kill"] = info
    o["samples"] = samples
    return o


def _extra_metrics(scenario: str, o: dict[str, Any]) -> dict[str, tuple[Any, str | None]]:
    info = o["kill"]
    extra: dict[str, tuple[Any, str | None]] = {
        "kill_after_seconds": (info["kill_after_seconds"], "s"),
        "killed": (1 if info.get("killed") else 0, None),
        "killed_during_main": (1 if info.get("killed_during_main") else 0, None),
    }
    rec = info.get("recovery") or {}
    if "recovery_seconds" in rec:
        extra["recovery_seconds"] = (rec["recovery_seconds"], "s")
    if scenario == "datanode":
        h = summarize_hdfs_samples(o["samples"])
        o["hdfs_summary"] = h
        extra["under_replicated_blocks_peak"] = (h["under_replicated_peak"], "blocks")
        extra["missing_blocks_peak"] = (h["missing_peak"], "blocks")
        extra["live_datanodes_min"] = (h["live_min"], None)
        extra["dead_detect_seconds"] = (h["dead_detect_seconds"], "s")
        extra["live_recovery_seconds"] = (rec.get("live_recovery_seconds"), "s")
    else:
        old_ids = (info.get("state_before_stop") or {}).get("alive_ids", {}).get(info["target"])
        w = summarize_worker_samples(o["samples"], info["target"], old_ids)
        o["worker_summary"] = w
        extra["alive_workers_min"] = (w["alive_workers_min"], None)
        extra["worker_lost_detect_seconds"] = (w["worker_lost_detect_seconds"], "s")
    return extra


def run_scenario(
    scenario: str, run_id: str, args: argparse.Namespace
) -> tuple[list, dict[str, Any], int]:
    """Một kịch bản đầy đủ; trả (rows, details, mã trạng thái)."""
    target = validate_target(scenario, args.datanode if scenario == "datanode" else args.worker)
    replicate = args.replicate_datanode if scenario == "datanode" else args.replicate_worker
    details: dict[str, Any] = {"target": target, "replicate": replicate}
    base = run_baseline(scenario, run_id, replicate, args)
    details["baseline"] = base
    if not base["succeeded"]:
        common.log(f"[{scenario}] baseline lỗi -> bỏ phần dừng container")
        return build_rows(scenario, base, None), details, EXIT_FAIL

    # Kiểm lại nhanh trước khi dừng: cụm vẫn khoẻ sau baseline.
    jmx, master = nn_state(), master_state()
    if (
        not common.health_ok(EXPECTED_WORKERS)
        or jmx.get("under_replicated") != 0
        or (master.get("active_apps"))
    ):
        common.log(f"[{scenario}] cụm chưa khoẻ / còn app khác sau baseline -> KHÔNG dừng")
        details["pre_kill_check"] = {"jmx": jmx, "master": master}
        return build_rows(scenario, base, None), details, EXIT_FAIL

    main_s = (base.get("result") or {}).get("main_seconds")
    kill_after = args.kill_after or auto_kill_after(main_s, args.kill_fraction)
    if main_s and kill_after >= main_s:
        common.log(f"CẢNH BÁO: --kill-after {kill_after}s >= phần chính baseline {main_s}s")
    try:
        kill = run_kill(scenario, target, run_id, replicate, kill_after, args)
    except RecoveryError as exc:
        exc.partial = (scenario, build_rows(scenario, base, None), details)
        raise
    kill["compare"] = compare_results(base.get("result"), kill.get("result"))
    kill["extra"] = _extra_metrics(scenario, kill)
    details["kill"] = kill

    status = EXIT_OK
    if not kill["kill"].get("killed"):
        status = EXIT_FAIL
    if not kill["succeeded"]:
        common.log(f"[{scenario}] job KHÔNG hoàn thành khi dừng {target}: {kill.get('error')}")
        status = EXIT_FAIL
    elif not kill["compare"]["matches"]:
        common.log(f"[{scenario}] kết quả LỆCH baseline: {kill['compare']['diffs']}")
        if kill["compare"].get("input_changed"):
            common.log(f"[{scenario}] đầu vào đã đổi giữa hai lần chạy (ETL ghi?): chạy lại")
        status = EXIT_FAIL

    rec = kill["kill"].get("recovery")
    try:
        _verify_recovery(scenario, target, run_id, kill, details, args)
    except RecoveryError as exc:
        exc.partial = (scenario, build_rows(scenario, base, kill), details)
        raise
    common.log(
        f"[{scenario}] xong: job_ok={kill['succeeded']} khớp={kill['compare']['matches']} "
        f"{kill['job_seconds']:.1f}s (baseline {base['job_seconds']:.1f}s), "
        f"hồi phục {(rec or {}).get('recovery_seconds', '-')} s"
    )
    return build_rows(scenario, base, kill), details, status


def _verify_recovery(
    scenario: str,
    target: str,
    run_id: str,
    kill: dict[str, Any],
    details: dict[str, Any],
    args: argparse.Namespace,
) -> None:
    """Bắt buộc sau mỗi kịch bản: đã hồi phục, make health W=3 OK, (DN) fsck /data HEALTHY."""
    rec = kill["kill"].get("recovery")
    if rec is not None and rec.get("recovery_seconds") is None:
        raise RecoveryError(f"{target} đã start nhưng chưa hồi phục sau {args.recovery_timeout}s")
    details["health_wait_seconds"] = _wait_health_or_raise(args)
    if scenario == "datanode":
        snap = hdfs_snapshot(["/data", f"{OUT_BASE}/{run_id}"])
        details["hdfs_after"] = snap
        f = snap["fsck /data"]
        kill["extra"]["fsck_after_healthy"] = (1 if f.get("healthy") else 0, None)
        kill["extra"]["fsck_after_missing_blocks"] = (f.get("missing"), "blocks")
        kill["extra"]["fsck_after_corrupt_blocks"] = (f.get("corrupt"), "blocks")
        kill["extra"]["fsck_after_under_replicated"] = (f.get("under_replicated"), "blocks")
        if not f.get("healthy"):
            raise RecoveryError(f"fsck /data sau hồi phục KHÔNG HEALTHY: {f}")


def _wait_health_or_raise(args: argparse.Namespace) -> float:
    try:
        return round(common.wait_health(EXPECTED_WORKERS, timeout=args.recovery_timeout), 1)
    except TimeoutError as exc:
        raise RecoveryError(f"make health W={EXPECTED_WORKERS} chưa OK: {exc}") from exc


def run_consumer(cleanup_args: list[str] | None = None) -> int:
    """Gọi `consumer.main()` (file của Tuyền) nếu có; lỗi import -> bỏ qua kèm cảnh báo."""
    if str(HERE) not in sys.path:
        sys.path.insert(0, str(HERE))
    try:
        import consumer  # type: ignore[import-not-found]
    except Exception as exc:  # noqa: BLE001
        common.log(f"CẢNH BÁO: bỏ qua kịch bản consumer (không import được consumer.py: {exc})")
        return EXIT_OK
    fn = getattr(consumer, "main", None)
    if not callable(fn):
        common.log("CẢNH BÁO: consumer.py không có main(), bỏ qua")
        return EXIT_OK
    old_argv = sys.argv
    sys.argv = [
        str(HERE / "consumer.py"),
        *(cleanup_args or []),
    ]  # không lẫn tham số của run.py vào argparse của nó
    try:
        rc = fn()
    except SystemExit as exc:
        rc = exc.code
    finally:
        sys.argv = old_argv
    return EXIT_OK if rc in (None, 0) else EXIT_FAIL


# ================================================================ preflight + main


def preflight(targets: list[str]) -> dict[str, Any]:
    common.log("preflight: make health, HDFS report/safemode/fsck/replication, Spark master")
    health = common.health_ok(EXPECTED_WORKERS)
    report = parse_dfsadmin_report(hdfs("dfsadmin", "-report").stdout)
    safemode = parse_safemode(hdfs("dfsadmin", "-safemode", "get").stdout)
    fsck = parse_fsck(hdfs("fsck", "/data").stdout)
    ls = hdfs("dfs", "-ls", "-R", "/data", timeout=600)
    low = parse_ls_low_replication(ls.stdout) if ls.returncode == 0 else [("<ls lỗi>", 0)]
    jmx, master = nn_state(), master_state()
    running = {t: container_running(t) for t in targets}
    problems = preflight_problems(
        health_ok=health,
        report=report,
        safemode=safemode,
        fsck=fsck,
        low_repl=low,
        jmx=jmx,
        master=master,
        targets_running=running,
    )
    info = {
        "health_ok": health,
        "report": report,
        "safemode": safemode,
        "fsck_data": fsck,
        "low_replication_files": len(low),
        "jmx": jmx,
        "master": master,
    }
    if problems:
        for p in problems:
            common.log(f"preflight KHÔNG ĐẠT: {p}")
        raise PreflightError("; ".join(problems))
    common.log(
        f"preflight OK: {report['live']} DataNode, fsck HEALTHY ({fsck.get('total_files')} file), "
        f"{len(master['alive_hosts'])} worker, không app khác"
    )
    return info


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bài đo chịu lỗi: dừng 1 DataNode / 1 Spark worker")
    p.add_argument("--scenarios", default="datanode,worker", help="datanode,worker[,consumer]")
    p.add_argument("--datanode", default="datanode2", choices=DATANODES)
    p.add_argument("--worker", default="spark-worker2", choices=WORKERS)
    p.add_argument(
        "--kill-after",
        type=float,
        default=None,
        help="giây sau sự kiện main_started để dừng container (mặc định: tự chọn từ baseline)",
    )
    p.add_argument("--kill-fraction", type=float, default=0.4, help="tỉ lệ khi tự chọn kill-after")
    p.add_argument("--replicate-datanode", type=int, default=1, help="hệ số union, kịch bản DN")
    p.add_argument("--replicate-worker", type=int, default=2, help="hệ số union, kịch bản worker")
    p.add_argument(
        "--observe-dead",
        type=float,
        default=90.0,
        help="sau khi job xong, chờ tối đa bấy nhiêu giây (kể từ lúc dừng) để NameNode coi "
        "DataNode chết trước khi khởi động lại (0 = không chờ)",
    )
    p.add_argument("--recovery-timeout", type=float, default=900.0)
    p.add_argument("--start-timeout", type=float, default=600.0, help="chờ main_started tối đa")
    p.add_argument("--job-timeout", type=float, default=3600.0)
    p.add_argument("--poll-interval", type=float, default=2.0)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--trial", dest="trial", action="store_true", default=True)
    mode.add_argument("--official", dest="trial", action="store_false")
    common.add_cleanup_args(p)
    args = p.parse_args(argv)
    try:
        args.scenario_list = parse_scenarios(args.scenarios)
    except ValueError as exc:
        p.error(str(exc))
    if args.replicate_datanode < 1 or args.replicate_worker < 1:
        p.error("--replicate-* phải >= 1")
    if args.kill_after is not None and args.kill_after <= 0:
        p.error("--kill-after phải > 0")
    if not 0 < args.kill_fraction < 1:
        p.error("--kill-fraction phải trong (0, 1)")
    if not 0 <= args.observe_dead <= 600:
        p.error("--observe-dead phải trong [0, 600]")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, _raise_interrupt)
    run_id = common.new_run_id(SUITE)
    scenarios = args.scenario_list
    targets = []
    for sc in scenarios:
        if sc == "datanode":
            targets.append(validate_target(sc, args.datanode))
        elif sc == "worker":
            targets.append(validate_target(sc, args.worker))
    props = hdfs_conf_props(HDFS_SITE.read_text(encoding="utf-8"))
    config = {
        "scenarios": scenarios,
        "targets": targets,
        "kill_after": args.kill_after,
        "kill_fraction": args.kill_fraction,
        "kill_reference": "giây kể từ sự kiện main_started của job (nhóm job bench_main)",
        "replicate_datanode": args.replicate_datanode,
        "replicate_worker": args.replicate_worker,
        "observe_dead": args.observe_dead,
        "poll_interval": args.poll_interval,
        "dfs.namenode.heartbeat.recheck-interval": props.get(
            "dfs.namenode.heartbeat.recheck-interval"
        ),
        "dfs.heartbeat.interval": props.get("dfs.heartbeat.interval"),
        "expected_dead_detect_seconds": expected_dead_seconds(props),
        "dfs.replication": props.get("dfs.replication"),
        "out_base": f"{OUT_BASE}/{run_id}",
    }
    common.log(f"run_id={run_id} kịch bản={scenarios} đích={targets} trial={args.trial}")
    rows: list = []
    details: dict[str, Any] = {}
    notes = [
        "Một máy vật lý (Docker Compose): minh hoạ cơ chế chịu lỗi, không đại diện cụm nhiều máy.",
        "hdfs-site.xml đã chỉnh heartbeat để phát hiện DataNode chết sau "
        f"~{config['expected_dead_detect_seconds']:.0f}s (mặc định Hadoop 630s).",
    ]
    code = EXIT_OK
    jpath = None
    try:
        try:
            details["preflight"] = preflight(targets)
        except PreflightError as exc:
            common.log(f"DỪNG: preflight không đạt, chưa đụng container nào ({exc})")
            return EXIT_PREFLIGHT
        for i, sc in enumerate(scenarios):
            if i > 0:
                common.log("chờ make health W=3 trước kịch bản tiếp theo")
                details[f"health_before_{sc}"] = _wait_health_or_raise(args)
            if sc == "consumer":
                fwd = [
                    f
                    for f in ("--cleanup", "--cleanup-on-failure")
                    if getattr(args, f[2:].replace("-", "_"))
                ]
                code = max(code, run_consumer(fwd))
                continue
            r, d, status = run_scenario(sc, run_id, args)
            rows += r
            details[sc] = d
            code = max(code, status)
    except RecoveryError as exc:
        if exc.partial:
            sc, r, d = exc.partial
            rows += r
            details[sc] = d
        common.log(f"NGHIÊM TRỌNG: cụm chưa hồi phục: {exc}. Kiểm tra `make health W=3`.")
        notes.append(f"recovery_error: {exc}")
        code = EXIT_RECOVERY
    except KeyboardInterrupt:
        common.log("bị ngắt; container đã dừng (nếu có) đã được khởi động lại; chờ make health W=3")
        notes.append("interrupted")
        code = EXIT_INTERRUPT
        try:
            _wait_health_or_raise(args)
            common.log("make health W=3 OK sau khi ngắt")
        except (RecoveryError, KeyboardInterrupt) as exc:
            common.log(f"NGHIÊM TRỌNG: chưa xác nhận cụm khoẻ ({exc}); chạy `make health W=3`")
            code = EXIT_RECOVERY
    finally:
        if rows:
            try:
                jpath, _ = common.write_results(
                    SUITE, run_id, rows, config, trial=args.trial, notes=notes, details=details
                )
            except Exception as exc:  # noqa: BLE001 - không che mã thoát của bài đo
                common.log(f"LỖI ghi kết quả: {exc}")
                code = max(code, EXIT_FAIL)
    common.cleanup_run(args, run_id, jpath, ok=code == EXIT_OK, hdfs=[f"{OUT_BASE}/{run_id}"])
    if code == EXIT_OK:
        common.log("HOÀN TẤT: mọi kịch bản đạt, cụm đã hồi phục")
    return code


if __name__ == "__main__":
    sys.exit(main())
