"""dashboard/bench.py: tìm thư mục kết quả, đọc JSON benchmark, phẳng hoá rows, bảng từng bộ."""

import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DASH = ROOT / "dashboard"


@pytest.fixture(scope="module")
def b():
    spec = importlib.util.spec_from_file_location("dashboard_bench", DASH / "bench.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _row(case, metric, value, unit=None):
    return {"case": case, "metric": metric, "value": value, "unit": unit}


def _doc(suite, run_id, rows, trial=True, run_ts="2026-11-29T09:00:00+00:00"):
    return {
        "suite": suite,
        "run_id": run_id,
        "run_ts": run_ts,
        "trial": trial,
        "config": {"trial": trial},
        "env": {},
        "rows": rows,
        "notes": [],
        "details": {},
    }


# ---------------------------------------------------------------- thư mục, file


def test_results_dir_env_then_local(b, tmp_path):
    env_dir, local = tmp_path / "env", tmp_path / "local"
    local.mkdir()
    assert b.results_dir({b.ENV_VAR: str(env_dir)}, local) == local  # env chưa tồn tại
    env_dir.mkdir()
    assert b.results_dir({b.ENV_VAR: str(env_dir)}, local) == env_dir
    assert b.results_dir({b.ENV_VAR: str(tmp_path / "x")}, tmp_path / "y") is None


def test_run_label(b):
    assert b.run_label(True) == "chạy thử"
    assert b.run_label(None) == "chạy thử"
    assert b.run_label(False) == "chính thức"


def test_scan_results(b, tmp_path):
    (tmp_path / "streaming_s-1.json").write_text(
        json.dumps(
            _doc(
                "streaming",
                "s-1",
                [_row("rate=500", "achieved_rate", 500.0)],
                run_ts="2026-11-28T00:00:00+00:00",
            )
        ),
        encoding="utf-8",
    )
    (tmp_path / "streaming_s-2.json").write_text(
        json.dumps(_doc("streaming", "s-2", [], trial=False)), encoding="utf-8"
    )
    (tmp_path / "storage_x.json").write_text(json.dumps(_doc("storage", "x", [])), "utf-8")
    (tmp_path / "hong.json").write_text("{không phải json", encoding="utf-8")
    (tmp_path / "khac.json").write_text(json.dumps({"a": 1}), encoding="utf-8")  # không có rows
    # bản xuất curated (V7): có rows nhưng không có suite -> không phải kết quả benchmark
    (tmp_path / "ml_results_ml-x.json").write_text(
        json.dumps({"table": "curated.ml_results", "rows": [{"run_id": "ml-x"}]}), encoding="utf-8"
    )
    (tmp_path / "streaming_s-1.csv").write_text("suite\n", encoding="utf-8")
    heads = b.scan_results(tmp_path)
    ok = [h for h in heads if "error" not in h]
    assert [(h["suite"], h["run_id"]) for h in ok] == [
        ("storage", "x"),
        ("streaming", "s-2"),  # mới nhất trước trong cùng suite
        ("streaming", "s-1"),
    ]
    assert ok[1]["label"] == "chính thức" and ok[2]["label"] == "chạy thử"
    assert ok[2]["rows"] == 1
    assert [h["run_id"] for h in heads if "error" in h] == ["hong"]


# ---------------------------------------------------------------- phẳng hoá


def test_parse_case(b):
    assert b.parse_case("partition=year/query=one_month/cache=cold") == {
        "partition": "year",
        "query": "one_month",
        "cache": "cold",
    }
    assert b.parse_case("W=2/replicate=3") == {"W": "2", "replicate": "3"}
    assert b.parse_case("datanode/kill") == {"part0": "datanode", "part1": "kill"}
    assert b.parse_case("consumer_kill") == {"part0": "consumer_kill"}
    assert b.parse_case("partition=year_month/table=clean.intraday_1m") == {
        "partition": "year_month",
        "table": "clean.intraday_1m",
    }


def test_flatten_and_pivot(b):
    doc = _doc(
        "x",
        "r",
        [
            _row("W=1", "median_seconds", 4.5, "s"),
            _row("W=1", "runs", 5.0),
            _row("W=2", "median_seconds", 2.9, "s"),
        ],
    )
    flat = b.flatten_rows(doc)
    assert flat[0] == {
        "W": "1",
        "case": "W=1",
        "metric": "median_seconds",
        "value": 4.5,
        "unit": "s",
    }
    piv = b.pivot_cases(flat)
    assert piv == [
        {"case": "W=1", "W": "1", "median_seconds": 4.5, "runs": 5.0},
        {"case": "W=2", "W": "2", "median_seconds": 2.9},
    ]
    assert b.pivot_cases(flat, ["runs"]) == [{"case": "W=1", "W": "1", "runs": 5.0}]
    assert b.flatten_rows({}) == []


def test_storage_tables(b):
    rows = [
        _row("partition=year_month/table=clean.intraday_1m", "files", 39.0),
        _row("partition=year", "files", 4.0),
        _row("partition=year", "bytes", 2.7e8),
        _row("table=daily_ohlcv/layer=raw", "files", 4680.0),
        _row("build", "submit_seconds", 85.0),
        _row("partition=year/query=one_month", "submit_seconds", 17.8),
        _row("partition=year/query=one_month/cache=cold", "read_seconds", 9.7),
        _row("partition=year/query=one_month/cache=warm", "read_seconds", 2.0),
        _row(
            "table=daily_ohlcv/layer=clean/query=count_avg_by_year/cache=cold", "read_seconds", 7.6
        ),
    ]
    flat = b.flatten_rows(_doc("storage", "s", rows))
    sizes = b.storage_sizes(flat)
    assert [s["dataset"] for s in sizes] == [
        "nguồn clean.intraday_1m (phân vùng year_month)",
        "phân vùng year",
        "daily_ohlcv (raw)",
    ]
    reads = b.storage_reads(flat)
    assert [(r["section"], r["dataset"], r["query"], r["cache"]) for r in reads] == [
        ("partition", "phân vùng year", "one_month", "cold"),
        ("partition", "phân vùng year", "one_month", "warm"),
        ("rawclean", "daily_ohlcv (clean)", "count_avg_by_year", "cold"),
    ]


def test_scaleout_table(b):
    rows = [
        _row("W=3", "median_seconds", 2.0),
        _row("W=3", "stdev_seconds", 0.5),
        _row("W=1", "median_seconds", 4.0),
        _row("W=1", "stdev_seconds", 1.0),
        _row("W=10", "median_seconds", 1.0),
    ]
    t = b.scaleout_table(b.flatten_rows(_doc("scaleout", "s", rows)))
    assert [r["workers"] for r in t] == [1, 3, 10]  # theo số, không theo chuỗi
    assert (t[0]["lo_seconds"], t[0]["hi_seconds"]) == (3.0, 5.0)
    assert t[2]["lo_seconds"] is None  # thiếu stdev
    assert t[0]["replicate"] == 1.0
    t2 = b.scaleout_table(b.flatten_rows(_doc("s", "s", [_row("W=1/replicate=3", "runs", 5)])))
    assert t2[0]["replicate"] == 3.0


def test_streaming_table(b):
    rows = [
        _row("rate=10000", "target_rate", 10000.0),
        _row("rate=10000", "achieved_rate", 9000.0),
        _row("rate=500", "achieved_rate", 500.0),  # thiếu target_rate: lấy từ case
        _row("rate=2000", "latency_p50_seconds", 7.0),
    ]
    t = b.streaming_table(b.flatten_rows(_doc("streaming", "s", rows)))
    assert [r["rate"] for r in t] == ["500", "2000", "10000"]
    assert t[0]["target_rate"] == 500.0 and t[0]["achieved_share"] == 1.0
    assert t[1]["achieved_share"] is None
    assert t[2]["achieved_share"] == pytest.approx(0.9)


def test_fault_table(b):
    rows = [
        _row("datanode/baseline", "job_seconds", 23.0),
        _row("datanode/kill", "job_seconds", 84.0),
        _row("datanode/kill", "result_matches_baseline", 1.0),
        _row("datanode/kill", "fsck_after_healthy", 0.0),
        _row("datanode/kill", "output_rows", 300260.0),  # không thuộc bảng kịch bản
        _row("consumer_kill", "lost_records", 0.0),
        _row("consumer_kill", "duplicate_records", 0.0),
    ]
    t = b.fault_table(b.flatten_rows(_doc("fault_tolerance", "f", rows)))
    assert t[0] == {"scenario": "datanode", "phase": "baseline", "job_seconds": 23.0}
    assert t[1]["result_matches_baseline"] == "có" and t[1]["fsck_after_healthy"] == "không"
    assert "output_rows" not in t[1]
    assert t[2] == {
        "scenario": "consumer_kill",
        "phase": "",
        "lost_records": 0.0,
        "duplicate_records": 0.0,
    }
    assert b.present_columns(t, ("lost_records", "recovery_seconds", "job_seconds")) == [
        "lost_records",
        "job_seconds",
    ]


def test_real_results_if_present(b):
    """Đọc được mọi file JSON thật trong benchmarks/results (nếu có) và dựng bảng không lỗi."""
    d = ROOT / "benchmarks" / "results"
    if not d.is_dir() or not list(d.glob("*.json")):
        pytest.skip("chưa có file kết quả benchmark")
    builders = {
        "storage": b.storage_reads,
        "scaleout": b.scaleout_table,
        "streaming": b.streaming_table,
        "fault_tolerance": b.fault_table,
    }
    for h in b.scan_results(d):
        assert "error" not in h, h
        doc = json.loads(Path(h["path"]).read_text(encoding="utf-8"))
        flat = b.flatten_rows(doc)
        assert len(flat) == len(doc["rows"])
        if h["suite"] in builders and flat:
            assert builders[h["suite"]](flat), h["path"]


def test_storage_format_codec(b, tmp_path):
    rows = [
        _row("format=csv", "files", 3.0),
        _row("format=parquet_year_month", "files", 39.0),
        _row("codec=zstd", "bytes", 2.5e8),
        _row("format=csv/query=one_month/cache=cold", "read_seconds", 9.0),
        _row("codec=zstd/query=one_month/cache=warm", "read_seconds", 1.0),
        _row("partition=year/query=one_month/cache=cold", "read_seconds", 2.0),
    ]
    flat = b.flatten_rows(_doc("storage", "s", rows))
    assert [s["dataset"] for s in b.storage_sizes(flat)] == [
        "định dạng CSV",
        "định dạng Parquet year/month",
    ]
    reads = b.storage_reads(flat)
    assert [(r["section"], r["dataset"]) for r in reads] == [
        ("format", "định dạng CSV"),
        ("codec", "codec zstd"),
        ("partition", "phân vùng year"),
    ]
    assert b.storage_png(tmp_path, "format") is None
    (tmp_path / "summary_storage_format.png").write_bytes(b"\x89PNG")
    assert b.storage_png(tmp_path, "format").name == "summary_storage_format.png"
    assert b.storage_png(tmp_path, "partition") is None
    assert b.storage_png(None, "codec") is None
