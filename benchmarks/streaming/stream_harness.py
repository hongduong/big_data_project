"""Thao tác trên cụm cho benchmark streaming và bài kill consumer (chạy TRÊN HOST, chỉ stdlib).

- Topic Kafka riêng cho mỗi lần đo (tạo, không bao giờ xoá).
- Job streaming `jobs/streaming/intraday_to_raw.py` chạy liên tục ở nền: `docker exec spark-driver
  spark-submit ...` (Popen, log vào file tạm trên host), đầu ra + checkpoint + topic riêng.
  Dừng sạch bằng SIGTERM cho tiến trình Python của job; `kill -9` tiến trình JVM driver
  (SparkSubmit) cho bài chịu lỗi. Không bao giờ dừng container.
- Phát lại `jobs/streaming/replay.py` trong collector với `--topic` và `--max-messages`.
- Job tính latency `benchmarks/streaming/latency_job.py` (spark-submit).
"""

from __future__ import annotations

import json
import re
import subprocess
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import common
import stream_latency as sl

JOB_SCRIPT = "/opt/stocklake/jobs/streaming/intraday_to_raw.py"
REPLAY_SCRIPT = "/opt/stocklake/jobs/streaming/replay.py"
LATENCY_JOB = f"{common.BENCH_DIR_IN_CONTAINER}/streaming/latency_job.py"
KAFKA_TOPICS = "/opt/kafka/bin/kafka-topics.sh"
TOPIC_PARTITIONS = 6  # như intraday_prices (contracts.topics)
DRIVER_TMP = "/tmp/stocklake-bench"  # file metrics của listener, trên đĩa container spark-driver
_ERE_SPECIAL = set(".[]()*+?{}|^$\\")
# pkill -TERM -f bằng Python (đối số 1 = regex trên cmdline); không tự khớp chính nó vì
# cmdline của nó chứa regex đã thoát (`replay\.py`), không phải `replay.py`.
_PY_PKILL = (
    "import os, re, signal, sys\n"
    "p = re.compile(sys.argv[1])\n"
    "for d in os.listdir('/proc'):\n"
    "    if not d.isdigit() or int(d) == os.getpid():\n"
    "        continue\n"
    "    try:\n"
    "        cmd = open(f'/proc/{d}/cmdline', 'rb').read().replace(b'\\0', b' ').decode()\n"
    "        if p.search(cmd):\n"
    "            os.kill(int(d), signal.SIGTERM)\n"
    "    except (OSError, UnicodeDecodeError):\n"
    "        pass\n"
)


def ere_escape(s: str) -> str:
    """Thoát ký tự đặc biệt của regex POSIX ERE (pkill/pgrep -f)."""
    return "".join("\\" + c if c in _ERE_SPECIAL else c for c in s)


def topic_name(run_id: str, label: str) -> str:
    """Tên topic riêng: chỉ [A-Za-z0-9_-], không dấu chấm (tránh xung đột '.'/'_' của Kafka)."""
    name = re.sub(r"[^A-Za-z0-9_-]", "-", f"bench-{run_id}-{label}")
    if len(name) > 200:
        raise ValueError(f"tên topic quá dài: {name}")
    return name


@dataclass(frozen=True)
class StreamPaths:
    """Đường dẫn cô lập của một lần đo: HDFS (đầu ra, checkpoint) + file metrics trên driver."""

    base: str  # HDFS, vd /bench/streaming/<run_id>/rate=2000
    output: str
    checkpoint: str
    topic: str
    metrics_dir: str  # local trong spark-driver

    def metrics_file(self, n: int = 1) -> str:
        return f"{self.metrics_dir}/metrics_{n}.jsonl"


def stream_paths(hdfs_base: str, topic: str, local_key: str) -> StreamPaths:
    base = hdfs_base.rstrip("/")
    return StreamPaths(
        base=base,
        output=f"{base}/out",
        checkpoint=f"{base}/chk",
        topic=topic,
        metrics_dir=f"{DRIVER_TMP}/{local_key}",
    )


def _args_pattern(checkpoint: str, metrics_file: str) -> str:
    # Thứ tự đối số cố định trong stream_command: --checkpoint rồi --metrics-file.
    return f"--checkpoint {ere_escape(checkpoint)} --metrics-file {ere_escape(metrics_file)}( |$)"


def python_pattern(checkpoint: str, metrics_file: str) -> str:
    """Regex tiến trình Python của một lần chạy job (nhận SIGTERM để dừng sạch)."""
    return (
        f"^[^ ]*python[0-9.]* {ere_escape(JOB_SCRIPT)} .*{_args_pattern(checkpoint, metrics_file)}"
    )


def jvm_pattern(checkpoint: str, metrics_file: str) -> str:
    """Regex JVM driver (org.apache.spark.deploy.SparkSubmit) của một lần chạy job."""
    return (
        f"org\\.apache\\.spark\\.deploy\\.SparkSubmit .*{ere_escape(JOB_SCRIPT)} "
        f".*{_args_pattern(checkpoint, metrics_file)}"
    )


def stream_command(paths: StreamPaths, trigger: str, metrics_n: int = 1) -> list[str]:
    return [
        "docker", "exec", "spark-driver", "spark-submit", JOB_SCRIPT,
        "--topic", paths.topic, "--output", paths.output, "--checkpoint", paths.checkpoint,
        "--metrics-file", paths.metrics_file(metrics_n), "--trigger", trigger,
        "--starting-offsets", "earliest",
    ]  # fmt: skip


def replay_command(
    topic: str,
    run_id: str,
    rate: float,
    max_messages: int,
    days: int,
    group: str = "vn30",
    symbols: list[str] | None = None,
) -> list[str]:
    cmd = ["docker", "exec", "collector", "python", REPLAY_SCRIPT, "--topic", topic,
           "--run-id", run_id, "--rate", f"{rate:g}", "--max-messages", str(max_messages),
           "--days", str(days)]  # fmt: skip
    cmd += ["--symbols", ",".join(symbols)] if symbols else ["--group", group]
    return cmd


def wall_ms() -> int:
    return time.time_ns() // 1_000_000


def _tmp_log(prefix: str) -> Path:
    f = tempfile.NamedTemporaryFile(prefix=f"{prefix}-", suffix=".log", delete=False)  # noqa: SIM115
    f.close()
    return Path(f.name)


def _tail(path: Path, n: int = 40) -> str:
    try:
        return "\n".join(path.read_text(encoding="utf-8", errors="replace").splitlines()[-n:])
    except OSError:
        return ""


# ----------------------------------------------------------------- cụm


def active_spark_apps() -> list[str]:
    """Tên các ứng dụng đang chạy trên Spark master (REST JSON trong container spark-master)."""
    p = common.sh([
        "docker", "exec", "spark-master", "python3", "-c",
        "import json, urllib.request as u; d = json.load(u.urlopen('http://localhost:8080/json/',"
        " timeout=5)); print(json.dumps([a.get('name') for a in d.get('activeapps', [])]))",
    ], timeout=60)  # fmt: skip
    return list(json.loads(p.stdout.strip().splitlines()[-1]))


def require_no_spark_apps() -> None:
    """Quy ước nhóm: khi đo streaming không có ứng dụng Spark nào khác đang chạy."""
    apps = active_spark_apps()
    if apps:
        raise RuntimeError(f"đang có ứng dụng Spark khác chạy, dừng chúng trước khi đo: {apps}")


def wait_no_spark_apps(timeout: float = 60.0) -> bool:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if not active_spark_apps():
            return True
        time.sleep(3)
    return False


def create_topic(topic: str, partitions: int = TOPIC_PARTITIONS) -> None:
    """Tạo topic riêng cho lần đo (idempotent). Không xoá topic sau khi đo."""
    common.sh([
        "docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx256m", "kafka", KAFKA_TOPICS,
        "--bootstrap-server", "localhost:9092", "--create", "--if-not-exists", "--topic", topic,
        "--partitions", str(partitions), "--replication-factor", "1",
    ], timeout=120)  # fmt: skip


def hdfs_du(path: str) -> int | None:
    """Dung lượng (byte, chưa nhân bản) của một thư mục HDFS; lỗi -> None."""
    p = common.sh(["docker", "exec", "namenode", "hdfs", "dfs", "-du", "-s", path],
                  check=False, timeout=120)  # fmt: skip
    for line in p.stdout.splitlines():
        parts = line.split()
        if parts and parts[0].isdigit():
            return int(parts[0])
    return None


def driver_pgrep(pattern: str) -> list[int]:
    p = common.sh(["docker", "exec", "spark-driver", "pgrep", "-f", pattern], check=False)
    return [int(x) for x in p.stdout.split() if x.isdigit()]


def driver_pkill(signal: str, pattern: str) -> bool:
    """pkill trong spark-driver (chỉ tiến trình khớp, không bao giờ dừng container)."""
    return common.sh(["docker", "exec", "spark-driver", "pkill", f"-{signal}", "-f", pattern],
                     check=False).returncode == 0  # fmt: skip


# ----------------------------------------------------------------- job streaming ở nền


class StreamJob:
    """Một lần chạy job streaming liên tục ở nền (Popen trên host)."""

    def __init__(self, paths: StreamPaths, trigger: str, metrics_n: int = 1, label: str = "stream"):
        self.paths = paths
        self.trigger = trigger
        self.metrics_n = metrics_n
        self.log_path = _tmp_log(f"stocklake-{label}")
        self.proc: subprocess.Popen | None = None
        self.started_ms: int | None = None

    @property
    def metrics_file(self) -> str:
        return self.paths.metrics_file(self.metrics_n)

    def jvm_pattern(self) -> str:
        return jvm_pattern(self.paths.checkpoint, self.metrics_file)

    def python_pattern(self) -> str:
        return python_pattern(self.paths.checkpoint, self.metrics_file)

    def start(self) -> None:
        cmd = stream_command(self.paths, self.trigger, self.metrics_n)
        common.log(f"khởi động job streaming (log: {self.log_path}): {' '.join(cmd[4:])}")
        self._log_f = self.log_path.open("w", encoding="utf-8")
        self.started_ms = wall_ms()
        self.proc = subprocess.Popen(  # noqa: S603
            cmd, cwd=common.REPO, stdout=self._log_f, stderr=subprocess.STDOUT, text=True
        )

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def metrics(self) -> list[dict[str, Any]]:
        p = common.sh(["docker", "exec", "spark-driver", "cat", self.metrics_file],
                      check=False, timeout=60)  # fmt: skip
        return sl.parse_metrics_lines(p.stdout) if p.returncode == 0 else []

    def _fail(self, msg: str) -> RuntimeError:
        return RuntimeError(
            f"{msg}\n--- log job streaming ({self.log_path}) ---\n{_tail(self.log_path)}"
        )

    def wait_ready(self, timeout: float) -> float:
        """Chờ batch đầu tiên được listener ghi (query đã chạy, executor đã có). Trả số giây."""
        t0 = time.monotonic()
        while True:
            if not self.alive():
                raise self._fail("job streaming đã thoát trước khi sẵn sàng")
            if self.metrics():
                return time.monotonic() - t0
            if time.monotonic() - t0 > timeout:
                raise self._fail(f"job streaming chưa sẵn sàng sau {timeout:.0f} giây")
            time.sleep(2)

    def wait_consumed(
        self, expected: int, timeout: float, poll_s: float = 3.0
    ) -> tuple[bool, float]:
        """Chờ job đọc + commit tới offset `expected` của topic riêng. Trả (đủ chưa, số giây)."""
        t0 = time.monotonic()
        while True:
            if sl.consumed_offsets(self.metrics()) >= expected:
                return True, time.monotonic() - t0
            if not self.alive():
                raise self._fail("job streaming đã thoát khi đang chờ xử lý hết")
            if time.monotonic() - t0 > timeout:
                common.log(f"hết hạn chờ {timeout:.0f} giây, job chưa đọc hết {expected} bản tin")
                return False, time.monotonic() - t0
            time.sleep(poll_s)

    def stop(self, timeout: float = 180.0) -> dict[str, Any]:
        """Dừng sạch: SIGTERM cho tiến trình Python của job (job gọi query.stop()), chờ thoát."""
        if not self.alive():
            return {"clean": False, "exit_code": self.proc.returncode if self.proc else None}
        sent = driver_pkill("TERM", self.python_pattern())
        try:
            code = self.proc.wait(timeout=timeout)
            clean = sent and code == 0
        except subprocess.TimeoutExpired:
            common.log("job streaming không dừng sau SIGTERM, kill -9")
            self.kill9()
            code, clean = self.proc.returncode, False
        self._close_log()
        return {"clean": clean, "exit_code": code}

    def kill9(self) -> dict[str, Any]:
        """kill -9 JVM driver của job (trong spark-driver), rồi tiến trình Python nếu còn."""
        pids = driver_pgrep(self.jvm_pattern())
        killed_ms = wall_ms()
        driver_pkill("KILL", self.jvm_pattern())
        time.sleep(1)
        driver_pkill("KILL", self.python_pattern())
        if self.proc is not None:
            try:
                self.proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.proc.kill()  # chỉ client docker trên host
                self.proc.wait(timeout=30)
        self._close_log()
        return {"killed_ms": killed_ms, "jvm_pids": pids}

    def ensure_stopped(self) -> None:
        """Dọn trong finally: còn tiến trình của job trong container thì dừng (TERM rồi KILL)."""
        try:
            if driver_pgrep(self.jvm_pattern()) or self.alive():
                common.log("dọn job streaming còn chạy")
                if not self.stop(timeout=60)["clean"] and driver_pgrep(self.jvm_pattern()):
                    self.kill9()
        except Exception as e:  # noqa: BLE001 - dọn dẹp không được che lỗi gốc
            common.log(f"không dọn được job streaming: {e}")
        finally:
            self._close_log()

    def summary(self) -> dict[str, Any] | None:
        """Dòng JSON tóm tắt job in khi thoát sạch."""
        try:
            lines = common.json_lines(self.log_path.read_text(encoding="utf-8", errors="replace"))
        except OSError:
            return None
        return lines[-1] if lines else None

    def _close_log(self) -> None:
        f = getattr(self, "_log_f", None)
        if f is not None and not f.closed:
            f.close()


# ----------------------------------------------------------------- replay


class ReplayRun:
    """Replay trong collector, chạy nền (Popen) hoặc chờ xong (`run`)."""

    def __init__(self, cmd: list[str], label: str = "replay"):
        self.cmd = cmd
        self.log_path = _tmp_log(f"stocklake-{label}")
        self.proc: subprocess.Popen | None = None
        self.started_ms: int | None = None

    def start(self) -> None:
        common.log(f"phát lại (log: {self.log_path}): {' '.join(self.cmd[4:])}")
        self._log_f = self.log_path.open("w", encoding="utf-8")
        self.started_ms = wall_ms()
        self.proc = subprocess.Popen(  # noqa: S603
            self.cmd, cwd=common.REPO, stdout=self._log_f, stderr=subprocess.STDOUT, text=True
        )

    def wait(self, timeout: float) -> dict[str, Any]:
        """Chờ replay xong; trả ReplayResult (dict). Không có dòng JSON -> RuntimeError."""
        assert self.proc is not None
        try:
            code = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=30)
            self.terminate_in_container()
            raise RuntimeError(f"replay quá {timeout:.0f} giây\n{_tail(self.log_path)}") from None
        finally:
            self._log_f.close()
        results = [
            x for x in common.json_lines(self.log_path.read_text(encoding="utf-8")) if "sent" in x
        ]
        if not results:
            raise RuntimeError(f"replay không in kết quả (mã {code})\n{_tail(self.log_path)}")
        r = results[-1]
        if code != 0:
            common.log(f"replay thoát mã {code}: failed={r.get('failed')}")
        return r

    def run(self, timeout: float) -> dict[str, Any]:
        self.start()
        return self.wait(timeout)

    def pattern(self) -> str:
        """Regex tiến trình replay của lần chạy này (theo --run-id) trong collector."""
        rid = self.cmd[self.cmd.index("--run-id") + 1]
        return f"{ere_escape(REPLAY_SCRIPT)} .*--run-id {ere_escape(rid)}( |$)"

    def terminate_in_container(self) -> None:
        """Client docker bị kill không dừng tiến trình trong collector: gửi SIGTERM tường minh.

        Image collector (python slim) có thể không có procps nên quét /proc bằng Python.
        """
        common.sh(["docker", "exec", "collector", "python", "-c", _PY_PKILL, self.pattern()],
                  check=False, timeout=60)  # fmt: skip

    def ensure_stopped(self) -> None:
        """Dọn trong finally khi orchestrator lỗi giữa chừng lúc replay còn chạy."""
        if self.proc is not None and self.proc.poll() is None:
            common.log("dừng replay còn chạy")
            self.terminate_in_container()
            try:
                self.proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        f = getattr(self, "_log_f", None)
        if f is not None and not f.closed:
            f.close()


# ----------------------------------------------------------------- latency


def run_latency_job(
    paths: StreamPaths,
    replay_run_id: str,
    metrics_files: list[str],
    window: tuple[int, int] | None = None,
) -> dict[str, Any]:
    args = ["--output", paths.output, "--checkpoint", paths.checkpoint, "--run-id", replay_run_id]
    for f in metrics_files:
        args += ["--metrics-file", f]
    if window:
        args += ["--window-from-ms", str(window[0]), "--window-to-ms", str(window[1])]
    lines, secs, _ = common.spark_submit(LATENCY_JOB, args, timeout=1200)
    found = [x for x in lines if x.get("job") == "stream_latency"]
    if not found:
        raise RuntimeError("latency_job không in dòng JSON kết quả")
    common.log(f"latency_job xong sau {secs:.0f} giây")
    return found[-1]
