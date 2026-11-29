"""Test thuần Python cho benchmark scale-out (không cần Spark/Docker)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parents[2] / "benchmarks"


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


run = _load("bench_scaleout_run", BENCH / "scaleout" / "run.py")
job = _load("bench_scaleout_job", BENCH / "scaleout" / "job_scaleout.py")


def _by(rows, case, metric):
    hits = [r for r in rows if r["case"] == case and r["metric"] == metric]
    assert len(hits) == 1, (case, metric, hits)
    return hits[0]["value"]


def _lines(w, measured, warm=30.0, rows=66_000_000, others=()):
    out = [
        {
            "kind": "info",
            "executors": w,
            "input_partitions": 24,
            "master": {"app_cores": 2 * w, "other_apps": list(others)},
            "conf": {},
        }
    ]
    out.append({"kind": "run", "i": 0, "warmup": True, "seconds": warm, "executors": w})
    for i, s in enumerate(measured, start=1):
        out.append({"kind": "run", "i": i, "warmup": False, "seconds": s, "executors": w})
    out.append({"kind": "summary", "input_rows": rows, "output_rows": 300_000})
    return out


def test_summarize():
    s = run.summarize([10, 12, 11, 13, 9])
    assert s["median"] == 11 and s["min"] == 9 and s["max"] == 13 and s["n"] == 5
    assert s["stdev"] == pytest.approx(1.5811388, rel=1e-6)
    assert run.summarize([1])["stdev"] is None


def test_parse_job_lines_tach_lam_nong():
    d = run.parse_job_lines(list(reversed(_lines(2, [5.0, 4.0, 6.0]))))
    assert d["warmup"] == [30.0]
    assert d["measured"] == [5.0, 4.0, 6.0]
    assert d["info"]["executors"] == 2 and d["summary"]["input_rows"] == 66_000_000


def test_speedups():
    sp = run.speedups({1: 60.0, 2: 32.0, 3: 24.0})
    assert sp[1] == {"speedup": 1.0, "efficiency": 1.0}
    assert sp[2]["speedup"] == pytest.approx(1.875)
    assert sp[2]["efficiency"] == pytest.approx(0.9375)
    assert sp[3]["speedup"] == pytest.approx(2.5)
    assert sp[3]["efficiency"] == pytest.approx(2.5 / 3)


def test_speedups_khong_co_w1():
    sp = run.speedups({2: 30.0, 3: 20.0, 1: None})
    assert sp[2]["speedup"] == 1.0
    assert sp[3]["speedup"] == pytest.approx(1.5)
    assert sp[3]["efficiency"] == pytest.approx(1.0)
    assert sp[1] == {"speedup": None, "efficiency": None}
    assert run.speedups({1: None}) == {1: {"speedup": None, "efficiency": None}}


def test_build_rows():
    per_w = {
        w: run.parse_job_lines(_lines(w, m))
        for w, m in {
            1: [60, 62, 58, 61, 59],
            2: [32, 31, 33, 30, 34],
            3: [24, 25, 23, 24, 24],
        }.items()
    }
    per_w[2]["submit_seconds"] = 200.0
    rows = run.build_rows(per_w)
    assert _by(rows, "W=1", "median_seconds") == 60
    assert _by(rows, "W=2", "speedup") == pytest.approx(60 / 32)
    assert _by(rows, "W=3", "efficiency") == pytest.approx(60 / 24 / 3)
    assert _by(rows, "W=3", "stdev_seconds") == pytest.approx(0.7071068, rel=1e-6)
    assert _by(rows, "W=3", "executors") == 3
    assert _by(rows, "W=3", "app_cores") == 6
    assert _by(rows, "W=1", "input_rows") == 66_000_000
    assert _by(rows, "W=1", "warmup_seconds") == 30.0
    assert _by(rows, "W=2", "submit_seconds") == 200.0
    assert _by(rows, "W=1", "replicate") == 1
    assert all(set(r) == {"case", "metric", "value", "unit"} for r in rows)


def test_build_rows_replicate():
    rows = run.build_rows({1: run.parse_job_lines(_lines(1, [10, 11]))}, replicate=3)
    assert _by(rows, "W=1/replicate=3", "replicate") == 3
    assert run.case_name(2) == "W=2"


def test_sanity_notes():
    per_w = {1: run.parse_job_lines(_lines(1, [1.0])), 2: run.parse_job_lines(_lines(2, [1.0]))}
    assert run.sanity_notes(per_w) == []
    per_w[2]["info"]["executors"] = 1
    per_w[3] = run.parse_job_lines(
        _lines(3, [1.0], rows=1, others=[{"name": "stream", "cores": 2}])
    )
    notes = run.sanity_notes(per_w)
    assert any("W=2: job thấy 1 executor" in n for n in notes)
    assert any("stream(2 core)" in n for n in notes)
    assert any("số dòng đầu vào khác nhau" in n for n in notes)


def test_parse_args():
    a = run.parse_args([])
    assert a.workers == [1, 2, 3] and a.warmup == 1 and a.runs == 5 and a.replicate == 1
    assert a.shuffle_partitions == 24 and a.trial is True
    assert run.parse_args(["--official", "--replicate", "3"]).replicate == 3
    with pytest.raises(SystemExit):
        run.parse_args(["--workers", "4"])
    with pytest.raises(SystemExit):
        run.parse_args(["--replicate", "0"])


def test_job_conf_co_dinh_so_task():
    c = job.job_conf(24, 24)
    assert c["spark.sql.shuffle.partitions"] == "24"
    assert c["spark.sql.adaptive.coalescePartitions.enabled"] == "false"
    assert c["spark.sql.files.minPartitionNum"] == "24"
    # executor 2 core + 3g để spark-defaults quyết, job không đặt lại
    assert not any(k.startswith("spark.executor.") for k in c)


def test_job_parse_args():
    a = job.parse_args(["--warmup", "1", "--runs", "5", "--expect-executors", "2"])
    assert (a.warmup, a.runs, a.replicate, a.expect_executors) == (1, 5, 1, 2)
    with pytest.raises(SystemExit):
        job.parse_args(["--runs", "0"])
