"""Test benchmarks/summary: hàm dựng dữ liệu (thuần) + smoke test vẽ PNG (cần matplotlib)."""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
import sys
from pathlib import Path

import pytest

SUMMARY = Path(__file__).resolve().parents[2] / "benchmarks" / "summary"
RESULTS = SUMMARY.parent / "results"
sys.path.insert(0, str(SUMMARY))  # summary_plots import summary_data theo tên


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


sd = _load("summary_data", SUMMARY / "summary_data.py")


def _doc(suite, run_id, run_ts, trial=True, rows=None):
    rows = rows if rows is not None else [{"case": "x", "metric": "m", "value": 1, "unit": None}]
    return {"suite": suite, "run_id": run_id, "run_ts": run_ts, "trial": trial, "rows": rows}


# ---------------------------------------------------------------- chọn file


def test_pick_latest_prefers_official_then_newest():
    docs = [
        _doc("storage", "storage-1", "2026-11-01T00:00:00", trial=False),
        _doc("storage", "storage-2", "2026-11-05T00:00:00", trial=True),
        _doc("storage", "storage-0", "2026-10-01T00:00:00", trial=False),
    ]
    assert sd.pick_latest(docs, "storage", "main")["run_id"] == "storage-1"
    assert sd.pick_latest(docs[1:2], "storage", "main")["run_id"] == "storage-2"
    assert sd.pick_latest(docs[1:2], "storage", "main", official_only=True) is None
    assert sd.pick_latest(docs, "scaleout", "main") is None


def test_run_kind_separates_fault_consumer():
    job = _doc("fault_tolerance", "fault_tolerance-20261129T093931Z", "t")
    cons = _doc("fault_tolerance", "fault_tolerance-consumer-20261129T093711Z", "t")
    by_case = _doc("fault_tolerance", "x", "t", rows=[{"case": "consumer_kill", "metric": "a"}])
    assert sd.run_kind(job) == "job"
    assert sd.run_kind(cons) == "consumer"
    assert sd.run_kind(by_case) == "consumer"
    assert sd.run_kind(_doc("storage", "s", "t")) == "main"
    assert sd.pick_latest([job, cons], "fault_tolerance", "consumer") is cons


def test_scan_results_skips_bad_empty_and_manifest(tmp_path):
    (tmp_path / "a.json").write_text(json.dumps(_doc("storage", "s1", "t")), encoding="utf-8")
    (tmp_path / "b.json").write_text(json.dumps(_doc("storage", "s2", "t", rows=[])), "utf-8")
    (tmp_path / "c.json").write_text("{not json", encoding="utf-8")
    (tmp_path / "summary_x.json").write_text(json.dumps({"charts": []}), encoding="utf-8")
    docs, skipped = sd.scan_results(tmp_path)
    assert [d["run_id"] for d in docs] == ["s1"]
    assert {s["file"] for s in skipped} == {"b.json", "c.json"}


# ---------------------------------------------------------------- bảng benchmark


def _r(case, metric, value):
    return {"case": case, "metric": metric, "value": value, "unit": None}


def test_storage_sizes_and_reads():
    rows = [
        _r("partition=year", "files", 4),
        _r("partition=year", "bytes", 2_000_000),
        _r("table=daily_ohlcv/layer=raw", "files", 4680),
        _r("partition=year/query=one_month/cache=cold", "read_seconds", 9.7),
        _r("partition=year/query=one_month/cache=warm", "read_seconds", 2.0),
        _r("partition=year/query=one_month/cache=warm", "stdev_seconds", 0.3),
        _r("partition=year_symbol/query=one_month/cache=cold_nodrop", "read_seconds", 19.5),
        _r("table=daily_ohlcv/layer=clean/query=count_avg_by_year/cache=cold", "read_seconds", 7.6),
        _r("partition=year/query=one_month", "submit_seconds", 17.0),
    ]
    sizes = sd.storage_sizes(rows)
    assert [(s["label"], s["files"], s["section"]) for s in sizes] == [
        ("phân vùng year", 4.0, "partition"),
        ("daily_ohlcv (raw)", 4680.0, "rawclean"),
    ]
    assert sizes[0]["mb"] == 2.0 and sizes[1]["mb"] is None
    reads = sd.storage_reads(rows)
    part = reads["partition"]
    assert part["groups"] == ["one_month"] and part["series"] == ["year", "year_symbol"]
    assert part["values"][("year", "warm")]["one_month"] == 2.0
    assert part["stdev"][("year", "warm")]["one_month"] == 0.3
    assert part["values"][("year_symbol", "cold")]["one_month"] == 19.5
    assert part["nodrop"] is True
    assert reads["rawclean"]["values"][("clean", "cold")]["daily_ohlcv"] == 7.6


def test_scaleout_series_groups_by_replicate():
    rows = [
        _r("W=2", "median_seconds", 3.0),
        _r("W=2", "stdev_seconds", 0.4),
        _r("W=2", "speedup", 1.5),
        _r("W=1", "median_seconds", 4.5),
        _r("W=1", "speedup", 1.0),
        _r("W=1/replicate=3", "median_seconds", 12.0),
        _r("W=1/replicate=3", "replicate", 3),
    ]
    s = sd.scaleout_series(rows)
    assert sorted(s) == [1.0, 3.0]
    assert [p["workers"] for p in s[1.0]] == [1, 2]
    assert s[1.0][1]["stdev"] == 0.4 and s[1.0][0]["stdev"] is None
    assert s[3.0][0]["median"] == 12.0


def test_streaming_points_sorted_by_target():
    rows = [
        _r("rate=10000", "latency_p50_seconds", 7.9),
        _r("rate=10000", "achieved_rate", 9833.5),
        _r("rate=500", "target_rate", 500),
        _r("rate=500", "latency_p95_seconds", 11.2),
    ]
    pts = sd.streaming_points(rows)
    assert [p["target"] for p in pts] == [500.0, 10000.0]
    assert pts[1]["achieved"] == 9833.5 and pts[0]["p95"] == 11.2 and pts[0]["achieved"] is None


def test_fault_scenarios_and_consumer():
    rows = [
        _r("datanode/baseline", "job_seconds", 23.3),
        _r("datanode/kill", "job_seconds", 84.1),
        _r("datanode/kill", "recovery_seconds", 18.9),
        _r("datanode/kill", "job_succeeded", 1.0),
        _r("worker/baseline", "job_seconds", 26.6),
    ]
    scs = sd.fault_scenarios(rows)
    assert [s["scenario"] for s in scs] == ["datanode", "worker"]
    assert scs[0]["baseline_seconds"] == 23.3 and scs[0]["kill_seconds"] == 84.1
    assert scs[0]["recovery_seconds"] == 18.9 and scs[0]["kill_succeeded"] == 1.0
    assert "kill_seconds" not in scs[1] or scs[1]["kill_seconds"] is None
    assert sd.fault_consumer([_r("consumer_kill", "lost_records", 0)])["lost_records"] == 0.0
    assert sd.fault_consumer(rows) is None


# ---------------------------------------------------------------- DQ / ML


def _dq(run_id, check, value, thr, passed, ts):
    return {
        "run_id": run_id,
        "table_name": "clean.t",
        "check_name": check,
        "metric_value": value,
        "threshold": thr,
        "passed": passed,
        "run_ts": ts,
    }


def test_dq_roles_runs_and_latest():
    t1, t2 = dt.datetime(2026, 11, 1), dt.datetime(2026, 11, 2)
    rows = [
        _dq("dq-tables-1", "a", 0.9, 0.5, True, t1),
        _dq("dq-tables-1", "b", 0.1, 0.5, False, t1),
        _dq("dq-tables-2", "a", 0.9, 0.5, True, t2),
        _dq("dq-tables-2", "m", 3.0, None, True, t2),
        _dq("dq-tables-2", "a__all_data", 0.8, 0.5, True, t2),
        _dq("dq-intraday-1", "x", 0.1, float("nan"), True, t1),
    ]
    assert sd.dq_role("a__all_data", 0.5) == "tham khảo"
    assert sd.dq_role("m", float("nan")) == "chỉ đo"
    runs = sd.dq_runs(rows)
    assert [r["run_id"] for r in runs][-1] == "dq-tables-2"
    r1 = next(r for r in runs if r["run_id"] == "dq-tables-1")
    assert (r1["passed"], r1["failed"], r1["kind"]) == (1, 1, "bảng batch")
    latest = sd.dq_latest_by_kind(rows)
    assert set(latest) == {"bảng batch", "nến phút"}
    assert [r["role"] for r in latest["bảng batch"]] == ["có ngưỡng", "chỉ đo", "tham khảo"]
    assert latest["nến phút"][0]["role"] == "chỉ đo"


def _ml(run_id, scenario, model, acc):
    return {
        "run_id": run_id,
        "scenario": scenario,
        "model": model,
        "accuracy": acc,
        "f1_macro": acc,
        "auc": None,
    }


def test_ml_grid_and_latest_run():
    rows = [
        _ml("ml-20261101T000000-aaaaaa", "clean", "logreg@test", 0.1),
        _ml("ml-20261102T000000-bbbbbb", "leak_global_scaling", "logreg@test", 0.6),
        _ml("ml-20261102T000000-bbbbbb", "clean", "majority@validation", 0.5),
        _ml("ml-20261102T000000-bbbbbb", "clean", "logreg@test", 0.55),
    ]
    rid = sd.latest_ml_run(rows)
    assert rid == "ml-20261102T000000-bbbbbb"
    g = sd.ml_grid(rows, rid)
    assert g["scenarios"] == ["clean", "leak_global_scaling"]
    assert g["models"] == ["logreg", "majority"]
    assert g["splits"] == ["validation", "test"]
    assert g["values"][("test", "accuracy")][("clean", "logreg")] == 0.55
    assert g["values"][("test", "auc")][("clean", "logreg")] is None
    assert sd.split_model("persistence@validation") == ("persistence", "validation")
    assert sd.split_model("x") == ("x", "")


def test_guard_rows_status():
    rows = [
        {"run_id": "r", "scenario": "leak_global_scaling", "violations": 5,
         "expected_violations": True},
        {"run_id": "r", "scenario": "clean", "violations": 0, "expected_violations": False},
        {"run_id": "r", "scenario": "leak_random_split", "violations": 3,
         "expected_violations": False},
        {"run_id": "r", "scenario": "leak_same_day_macro", "violations": 0,
         "rows_using_unavailable": 10, "expected_violations": True},
        {"run_id": "other", "scenario": "clean", "violations": 0},
    ]  # fmt: skip
    g = sd.guard_rows(rows, "r")
    assert [r["scenario"] for r in g] == list(sd.SCENARIO_ORDER)
    assert [r["status"] for r in g] == ["đúng kỳ vọng", "bất thường", "đúng kỳ vọng",
                                        "đúng kỳ vọng"]  # fmt: skip


def test_fmt_num_and_trial_suffix():
    assert sd.fmt_num(1234567.891, 2) == "1.234.567,89"
    assert sd.fmt_num(None) == "—"
    assert sd.trial_suffix(True) == " (CHẠY THỬ)" and sd.trial_suffix(False) == ""


# ---------------------------------------------------------------- smoke: vẽ PNG


def _run_module():
    pytest.importorskip("matplotlib")
    return _load("bench_summary_run", SUMMARY / "run.py")


def test_smoke_bench_charts_from_trial_results(tmp_path):
    run = _run_module()
    if not any(RESULTS.glob("*.json")):
        pytest.skip("không có file kết quả benchmark")
    assert run.main(["--results-dir", str(RESULTS), "--out-dir", str(tmp_path),
                     "--skip-curated"]) == 0  # fmt: skip
    manifests = list(tmp_path.glob("summary_2*.json"))
    assert len(manifests) == 1
    man = json.loads(manifests[0].read_text(encoding="utf-8"))
    for c in man["charts"]:
        png = tmp_path / c["png"]
        assert png.stat().st_size > 10_000 and png.read_bytes()[:4] == b"\x89PNG"
        assert c["source"].endswith(".json")
    topics = {c["topic"] for c in man["charts"]} | {s["topic"] for s in man["skipped"]}
    assert set(sd.BENCH_TOPICS) <= topics


def test_official_only_skips_trial(tmp_path):
    run = _run_module()
    res = tmp_path / "res"
    res.mkdir()
    (res / "storage_s.json").write_text(json.dumps(_doc("storage", "s", "t")), encoding="utf-8")
    assert run.main(["--results-dir", str(res), "--official-only", "--skip-curated"]) == 0
    man = json.loads(next(res.glob("summary_2*.json")).read_text(encoding="utf-8"))
    assert man["charts"] == []
    assert {s["topic"] for s in man["skipped"]} >= set(sd.BENCH_TOPICS)


def _write_curated(root: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    ts = dt.datetime(2026, 11, 29, 3, 0)
    dq = [
        _dq("dq-tables-20261129T030000-a", "rows_ok", 0.99, 0.95, True, ts),
        _dq("dq-tables-20261129T030000-a", "dup_share", 0.2, 0.01, False, ts),
        _dq("dq-tables-20261129T030000-a", "measure", 12.0, None, True, ts),
        _dq("dq-intraday-20261129T030000-b", "gap", 0.001, 0.01, True, ts),
    ]
    rid = "ml-20261129T100000-cccccc"
    ml = [
        _ml(rid, sc, f"{m}@{s}", 0.5 + 0.01 * i)
        for i, (sc, m, s) in enumerate(
            (sc, m, s) for sc in sd.SCENARIO_ORDER for m in sd.ML_MODELS for s in sd.SPLIT_ORDER
        )
    ]
    guard = [
        {"run_id": rid, "scenario": "clean", "rule": "r", "rows_checked": 100, "violations": 0,
         "rows_using_unavailable": None, "rows_using_unavailable_macro_vol": None,
         "rows_using_unavailable_sp500": None, "expected_violations": False, "run_ts": ts},
        {"run_id": rid, "scenario": "leak_global_scaling", "rule": "r", "rows_checked": 100,
         "violations": 100, "rows_using_unavailable": None,
         "rows_using_unavailable_macro_vol": None, "rows_using_unavailable_sp500": None,
         "expected_violations": True, "run_ts": ts},
    ]  # fmt: skip
    for name, rows in (("dq_report", dq), ("ml_results", ml), ("ml_leakage_guard", guard)):
        d = root / name
        d.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(rows), d / "part-0.parquet")


def test_smoke_curated_charts_from_local_parquet(tmp_path):
    run = _run_module()
    cur = tmp_path / "curated"
    _write_curated(cur)
    res = tmp_path / "res"
    res.mkdir()
    out = tmp_path / "out"
    assert run.main(["--results-dir", str(res), "--out-dir", str(out),
                     "--curated-dir", str(cur)]) == 0  # fmt: skip
    man = json.loads(next(out.glob("summary_2*.json")).read_text(encoding="utf-8"))
    got = {c["topic"]: c for c in man["charts"]}
    assert set(got) == {"dq", "dq_history", "ml", "ml_guard"}
    assert got["ml"]["run_id"] == got["ml_guard"]["run_id"] == "ml-20261129T100000-cccccc"
    for c in got.values():
        assert (out / c["png"]).stat().st_size > 10_000


def test_smoke_curated_plots_from_records(tmp_path):
    """Vẽ DQ/ML từ list[dict] (không cần pyarrow)."""
    _run_module()
    sp = _load("summary_plots", SUMMARY / "summary_plots.py")
    ts = dt.datetime(2026, 11, 29)
    dq = [
        _dq("dq-tables-1", "a", 0.9, 0.5, True, ts),
        _dq("dq-tables-1", "b", 0.1, 0.5, False, ts),
        _dq("dq-tables-1", "m", 3.0, None, True, ts),
    ]
    sp.plot_dq(sd.dq_latest_by_kind(dq), tmp_path / "dq.png")
    sp.plot_dq_history(sd.dq_runs(dq), tmp_path / "dqh.png")
    ml = [_ml("r", "clean", "logreg@test", 0.55), _ml("r", "clean", "majority@test", 0.5)]
    sp.plot_ml(sd.ml_grid(ml, "r"), "r", tmp_path / "ml.png")
    g = sd.guard_rows([{"run_id": "r", "scenario": "clean", "violations": 0}], "r")
    sp.plot_ml_guard(g, "r", tmp_path / "g.png")
    for n in ("dq", "dqh", "ml", "g"):
        assert (tmp_path / f"{n}.png").stat().st_size > 5_000


# ---------------------------------------------------------------- storage: định dạng, codec (V3)


def _variant_rows():
    rows = []
    for fmt, files, mb, ws in (("csv", 3, 2400, 95.0), ("parquet", 3, 300, 40.0),
                               ("parquet_year_month", 39, 335, 45.0)):  # fmt: skip
        rows += [_r(f"format={fmt}", "files", files), _r(f"format={fmt}", "bytes", mb * 1e6),
                 _r(f"format={fmt}", "write_seconds", ws)]  # fmt: skip
        for q in ("one_symbol_year", "one_month"):
            rows.append(_r(f"format={fmt}/query={q}/cache=cold", "read_seconds", ws / 10))
            rows.append(_r(f"format={fmt}/query={q}/cache=warm", "read_seconds", ws / 20))
    for c, mb in (("snappy", 335), ("zstd", 250)):
        rows += [_r(f"codec={c}", "files", 39), _r(f"codec={c}", "bytes", mb * 1e6),
                 _r(f"codec={c}", "write_seconds", 45.0),
                 _r(f"codec={c}/query=one_month/cache=cold_nodrop", "read_seconds", 3)]  # fmt: skip
    return rows


def test_doc_kinds_storage_theo_case():
    main = _doc("storage", "s1", "t", rows=[_r("partition=year", "files", 4)])
    fc = _doc("storage", "s2", "t", rows=_variant_rows())
    both = _doc("storage", "s3", "t", rows=[_r("table=x/layer=raw", "files", 1), *_variant_rows()])
    assert sd.doc_kinds(main) == {"main"}
    assert sd.doc_kinds(fc) == {"format", "codec"}
    assert sd.doc_kinds(both) == {"main", "format", "codec"}
    assert sd.doc_kinds(_doc("storage", "s", "t")) == {"main"}  # case lạ
    assert sd.doc_kinds(_doc("scaleout", "s", "t")) == {"main"}
    # lượt format/codec mới hơn không thay biểu đồ storage chính
    fc_new = _doc("storage", "s9", "2026-12-23T00:00:00", trial=False, rows=_variant_rows())
    main_old = _doc("storage", "s0", "2026-11-30T00:00:00", trial=False,
                    rows=[_r("partition=year", "files", 4)])  # fmt: skip
    assert sd.pick_latest([fc_new, main_old], "storage", "main") is main_old
    assert sd.pick_latest([fc_new, main_old], "storage", "format") is fc_new
    assert sd.pick_latest([fc_new, main_old], "storage", "codec") is fc_new
    # lượt thật có thêm dòng thống kê bảng nguồn: vẫn chỉ là format/codec
    src = _r("partition=year_month/table=clean.intraday_1m", "rows", 26921142)
    fc_real = _doc("storage", "s10", "2026-12-24T00:00:00", trial=False,
                   rows=[src, *_variant_rows()])  # fmt: skip
    assert sd.doc_kinds(fc_real) == {"format", "codec"}
    assert sd.pick_latest([fc_real, main_old], "storage", "main") is main_old
    assert {"storage_format", "storage_codec"} <= set(sd.BENCH_TOPICS)


def test_storage_variant_va_khong_lan_vao_storage_chinh():
    rows = _variant_rows() + [_r("partition=year", "files", 4)]
    f = sd.storage_variant(rows, "format")
    assert f["labels"] == ["csv", "parquet", "parquet_year_month"]
    assert f["sizes"]["csv"] == {"files": 3.0, "mb": 2400.0, "write_seconds": 95.0, "rows": None}
    assert f["reads"]["groups"] == ["one_symbol_year", "one_month"]
    assert f["reads"]["values"][("csv", "cold")]["one_month"] == 9.5
    assert f["reads"]["values"][("parquet", "warm")]["one_symbol_year"] == 2.0
    assert f["reads"]["nodrop"] is False
    c = sd.storage_variant(rows, "codec")
    assert c["labels"] == ["snappy", "zstd"] and c["sizes"]["zstd"]["mb"] == 250.0
    assert c["reads"]["nodrop"] is True
    assert sd.storage_variant([_r("partition=year", "files", 4)], "codec") == {
        "labels": [], "sizes": {}, "reads": {}
    }  # fmt: skip
    with pytest.raises(ValueError):
        sd.storage_variant(rows, "partition")
    # storage chính chỉ thấy phân vùng
    assert [s["label"] for s in sd.storage_sizes(rows)] == ["phân vùng year"]
    assert sd.storage_reads(rows) == {}


def test_smoke_storage_format_codec_png(tmp_path):
    run = _run_module()
    res = tmp_path / "res"
    res.mkdir()
    doc = _doc("storage", "storage-20261223T090000Z", "2026-12-23T09:00:00", trial=False,
               rows=_variant_rows())  # fmt: skip
    doc["config"] = {"copy_years": [2025], "query_symbol": "FPT", "query_year": 2025}
    (res / "storage_x.json").write_text(json.dumps(doc), encoding="utf-8")
    assert run.main(["--results-dir", str(res), "--official-only", "--skip-curated"]) == 0
    man = json.loads(next(res.glob("summary_2*.json")).read_text(encoding="utf-8"))
    charts = {c["topic"]: c for c in man["charts"]}
    assert set(charts) == {"storage_format", "storage_codec"}
    assert charts["storage_format"]["png"] == "summary_storage_format.png"
    assert charts["storage_codec"]["run_id"] == "storage-20261223T090000Z"
    for c in charts.values():
        assert (res / c["png"]).read_bytes()[:4] == b"\x89PNG"
    assert "storage" in {s["topic"] for s in man["skipped"]}


def test_merge_by_rate_gop_cac_luot_chinh_thuc():
    def doc(run_id, ts, rates, trial=False):
        rows = [
            {"case": f"rate={r}", "metric": "latency_p50_seconds", "value": r / 1000} for r in rates
        ]
        return {"suite": "streaming", "run_id": run_id, "run_ts": ts, "trial": trial,
                "rows": rows, "_path": f"/x/streaming_{run_id}.json"}  # fmt: skip

    old = doc("s1", "2026-11-30T00:00:00", [500, 10000])
    new = doc("s2", "2026-12-20T00:00:00", [10000, 20000])
    thu = doc("s3", "2026-12-21T00:00:00", [99], trial=True)
    m = sd.merge_by_rate([old, new, thu], "streaming", "main")
    assert m["run_id"] == "s2"
    assert sorted(r["case"] for r in m["rows"]) == ["rate=10000", "rate=20000", "rate=500"]
    assert m["_run_ids"] == ["s1", "s2"]
    assert m["_sources"] == ["streaming_s1.json", "streaming_s2.json"]
    assert [p["target"] for p in sd.streaming_points(m["rows"])] == [500, 10000, 20000]
    assert sd.merge_by_rate([], "streaming", "main") is None
