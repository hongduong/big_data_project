"""Pipeline ngày (V6): `scripts/daily_pipeline.sh` ở chế độ --dry-run, chặn giờ giao dịch, file
cron, và job `jobs/ingest/universe_symbols.py` (phần thuần)."""

from __future__ import annotations

import importlib.util
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "scripts" / "daily_pipeline.sh"

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None or shutil.which("python3") is None, reason="cần bash, python3"
)


def _run(tmp_path, *args):
    return subprocess.run(
        ["bash", str(SCRIPT), "--log-dir", str(tmp_path / "cron"), *args],
        capture_output=True,
        text=True,
        timeout=60,
    )


def _steps(text):
    return re.findall(r"BẮT ĐẦU ([\w-]+)", text)


def test_dry_run_du_buoc_dung_thu_tu_va_co_log(tmp_path):
    p = _run(tmp_path, "--dry-run", "--days", "5", "--now", "2026-12-21 18:00")
    assert p.returncode == 0, p.stdout + p.stderr
    assert _steps(p.stdout) == [
        "health", "universe", "ingest-daily", "ingest-foreign-flow", "ingest-macro",
        "etl-clean", "etl-clean-ref", "dq", "curated", "counts",
    ]  # fmt: skip
    assert "--start 2026-12-16" in p.stdout
    assert ",VNINDEX,VN30 --start" in p.stdout
    # Khối ngoại và vĩ mô ghi đè cả file: không được cắt bằng --start (lỗi lượt 21/12/2026).
    flow = next(ln for ln in p.stdout.splitlines() if "make ingest-foreign-flow" in ln)
    macro = next(ln for ln in p.stdout.splitlines() if "make ingest-macro" in ln)
    assert "--start" not in flow and "--start" not in macro
    assert "XONG" not in p.stdout  # dry-run không chạy bước nào
    logs = list((tmp_path / "cron").glob("daily_*.log"))
    assert len(logs) == 1
    text = logs[0].read_text(encoding="utf-8")
    assert "pipeline ngày xong" in text
    assert all(re.match(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d ", ln) for ln in text.splitlines())


def test_tu_choi_trong_gio_giao_dich(tmp_path):
    p = _run(tmp_path, "--now", "2026-12-21 10:00")  # thứ 2
    assert p.returncode == 4
    assert "TỪ CHỐI" in p.stdout and _steps(p.stdout) == []
    # dry-run trong giờ giao dịch chỉ cảnh báo
    d = _run(tmp_path, "--dry-run", "--now", "2026-12-21 14:59")
    assert d.returncode == 0 and "CẢNH BÁO" in d.stdout


def test_tham_so_sai(tmp_path):
    assert _run(tmp_path, "--days", "0").returncode == 2
    assert _run(tmp_path, "--days", "abc").returncode == 2
    assert _run(tmp_path, "--la").returncode == 2


def test_file_cron():
    text = (REPO / "conf" / "cron" / "stocklake.cron").read_text(encoding="utf-8")
    jobs = [ln for ln in text.splitlines() if ln and not ln.startswith("#") and "=" not in ln[:12]]
    by_tag = {ln.rsplit("# ", 1)[-1]: ln for ln in jobs}
    assert set(by_tag) == {
        "stocklake-reboot",
        "stocklake-realtime-start",
        "stocklake-realtime-stop",
        "stocklake-daily",
    }
    boot = by_tag["stocklake-reboot"]
    assert boot.startswith("@reboot sleep 120") and "make up && make health" in boot
    assert "logs/cron/reboot.log" in boot
    start, stop, daily = (
        by_tag[f"stocklake-{t}"] for t in ("realtime-start", "realtime-stop", "daily")
    )
    assert start.split()[:5] == ["55", "8", "*", "*", "1-5"] and "make produce-intraday;" in start
    assert stop.split()[:5] == ["5", "15", "*", "*", "1-5"]
    assert stop.index("produce-intraday-stop") < stop.index("stream-intraday-once")
    assert daily.split()[:5] == ["0", "18", "*", "*", "1-5"]
    assert "scripts/daily_pipeline.sh" in daily
    assert "%" not in text  # cron coi % là xuống dòng
    assert "CRON_TZ=Asia/Ho_Chi_Minh" in text


def test_universe_from_rows():
    path = REPO / "jobs" / "ingest" / "universe_symbols.py"
    spec = importlib.util.spec_from_file_location("job_universe_symbols", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    rows = [{"symbol": " fpt"}, {"symbol": "VNM"}, {"symbol": "FPT"}, {"symbol": "VNINDEX"},
            {"symbol": None}, {"symbol": "vn30"}, {}]  # fmt: skip
    assert mod.universe_from_rows(rows) == ["FPT", "VNM"]
