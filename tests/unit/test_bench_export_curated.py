"""Xuất curated DQ/ML ra CSV/JSON (`benchmarks/summary/export_curated.py`, V7)."""

from __future__ import annotations

import csv
import datetime as dt
import importlib.util
import json
import sys
from pathlib import Path

import pytest

_PATH = Path(__file__).resolve().parents[2] / "benchmarks/summary/export_curated.py"
spec = importlib.util.spec_from_file_location("bench_export_curated", _PATH)
ex = importlib.util.module_from_spec(spec)
sys.modules["bench_export_curated"] = ex
spec.loader.exec_module(ex)

UTC = dt.timezone.utc
DQ_COLS = ["run_id", "table_name", "check_name", "metric_value", "threshold", "passed", "run_ts"]


def _dq(run_id, check, ts, passed=True, thr=0.99):
    return {"run_id": run_id, "table_name": "clean.daily_ohlcv", "check_name": check,
            "metric_value": 1.0, "threshold": thr, "passed": passed, "run_ts": ts}  # fmt: skip


def test_file_tag():
    ts1 = dt.datetime(2026, 11, 30, 16, 29, tzinfo=UTC)
    ts2 = dt.datetime(2026, 11, 30, 16, 30, tzinfo=UTC)
    dq = [_dq("dq-tables-20261130T162942-e461cb", "a", ts1), _dq("dq-intraday-x", "b", ts2)]
    assert ex.file_tag("dq_report", dq) == "20261130"
    ml = [{"run_id": "ml-20261130T163149-116db1"}] * 3
    assert ex.file_tag("ml_results", ml) == "ml-20261130T163149-116db1"
    two = [{"run_id": "ml-20261129T100000-aaaaaa"}, {"run_id": "ml-20261130T163149-116db1"}]
    assert ex.file_tag("ml_results", two) == "20261130"
    assert ex.file_tag("ml_results", [{"x": 1}]) == "all"
    # run_ts dạng chuỗi ISO, có/không múi giờ
    assert ex.file_tag("dq_report", [{"run_ts": "2026-12-01T01:00:00"}]) == "20261201"


def test_write_table_csv_json_khop(tmp_path):
    ts = dt.datetime(2026, 11, 30, 16, 29, 42, tzinfo=UTC)
    rows = [_dq("r2", "z", ts, passed=False, thr=None), _dq("r1", "b", ts), _dq("r1", "a", ts)]
    info = ex.write_table(tmp_path, "dq_report", DQ_COLS, rows)
    assert info == {"table": "dq_report", "rows": 3, "csv": "dq_report_20261130.csv",
                    "json": "dq_report_20261130.json"}  # fmt: skip
    with (tmp_path / info["csv"]).open(encoding="utf-8") as f:
        got = list(csv.DictReader(f))
    assert [r["check_name"] for r in got] == ["a", "b", "z"]
    assert got[2]["threshold"] == "" and got[2]["passed"] == "False"
    assert got[0]["run_ts"] == "2026-11-30T16:29:42+00:00"
    doc = json.loads((tmp_path / info["json"]).read_text(encoding="utf-8"))
    assert doc["table"] == "curated.dq_report" and doc["run_ids"] == ["r1", "r2"]
    assert doc["columns"] == DQ_COLS and len(doc["rows"]) == 3
    assert doc["rows"][2]["threshold"] is None


def test_export_loc_run_id_va_bo_qua_bang_thieu(tmp_path):
    ml = [
        {"run_id": "ml-a", "scenario": "clean", "auc": 0.54},
        {"run_id": "ml-b", "scenario": "clean", "auc": 0.55},
    ]
    data = {"ml_results": (["run_id", "scenario", "auc"], ml)}
    res = ex.export(lambda n: data.get(n), tmp_path, list(ex.TABLES), run_id="ml-b")
    assert [w["csv"] for w in res["written"]] == ["ml_results_ml-b.csv"]
    assert {s["table"] for s in res["skipped"]} == {"dq_report", "ml_leakage_guard"}
    res2 = ex.export(lambda n: data.get(n), tmp_path, ["ml_results"], run_id="khong-co")
    assert res2["written"] == [] and res2["skipped"][0]["table"] == "ml_results"


def test_local_reader_parquet(tmp_path):
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    d = tmp_path / "ml_leakage_guard"
    d.mkdir()
    pq.write_table(pa.table({"run_id": ["ml-x"], "scenario": ["clean"], "violations": [0]}),
                   d / "part-0.parquet")  # fmt: skip
    cols, rows = ex.local_reader(tmp_path)("ml_leakage_guard")
    assert cols == ["run_id", "scenario", "violations"] and rows[0]["violations"] == 0
    assert ex.local_reader(tmp_path)("dq_report") is None


def test_parse_args():
    a = ex.parse_args([])
    assert a.curated_dir is None and a.tables == list(ex.TABLES)
    assert a.out_dir.name == "results"
