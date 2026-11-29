"""Phần thuần của benchmark streaming và bài kill consumer (không cần Docker/Spark)."""

import importlib.util
import json
import py_compile
import re
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
BENCH = REPO / "benchmarks"
for _p in (BENCH, BENCH / "streaming"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import common  # noqa: E402
import stream_harness as h  # noqa: E402
import stream_latency as sl  # noqa: E402


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


run_mod = _load("bench_streaming_run", BENCH / "streaming" / "run.py")
consumer = _load("bench_fault_consumer", BENCH / "fault_tolerance" / "consumer.py")


# ------------------------------------------------------------------ phân vị


def test_percentile_nearest_rank():
    hist = [(v, 1) for v in range(1, 101)]
    assert sl.percentile_nearest_rank(hist, 0.5) == 50
    assert sl.percentile_nearest_rank(hist, 0.95) == 95
    assert sl.percentile_nearest_rank(hist, 0.99) == 99
    assert sl.percentile_nearest_rank(hist, 1.0) == 100
    assert sl.percentile_nearest_rank([], 0.5) is None
    # Có trọng số, không sắp sẵn.
    assert sl.percentile_nearest_rank([(900, 1), (100, 9)], 0.9) == 100
    assert sl.percentile_nearest_rank([(900, 1), (100, 9)], 0.91) == 900
    with pytest.raises(ValueError):
        sl.percentile_nearest_rank(hist, 0)


def test_latency_summary_in_seconds():
    s = sl.latency_summary([(1000, 50), (3000, 45), (9000, 5), (7, 0)])
    assert s["records"] == 100
    assert (s["p50"], s["p95"], s["p99"], s["max"], s["min"]) == (1.0, 3.0, 9.0, 9.0, 1.0)
    assert s["mean"] == pytest.approx((50 * 1 + 45 * 3 + 5 * 9) / 100)
    assert sl.latency_summary([])["p50"] is None


def test_median():
    assert sl.median([3, 1, 2]) == 2
    assert sl.median([4, 1, 2, 3]) == 2.5
    assert sl.median([]) is None


# ------------------------------------------------------------------ metrics, checkpoint, gán batch


def _m(bid, start, dur, rows=10, end=None, run="a"):
    return {"run_id": run, "batch_id": bid, "trigger_start_ms": start, "trigger_execution_ms": dur,
            "commit_ms": start + dur, "num_input_rows": rows, "end_offset_total": end}  # fmt: skip


def test_parse_metrics_lines_skips_bad():
    text = json.dumps(_m(0, 1, 2)) + "\nrác\n{hỏng\n" + json.dumps(_m(1, 5, 2)) + "\n"
    assert [m["batch_id"] for m in sl.parse_metrics_lines(text)] == [0, 1]


def test_consumed_offsets_prefers_end_offset():
    assert sl.consumed_offsets([_m(0, 0, 1, 0, 0), _m(1, 10, 1, 500, 500)]) == 500
    # Dòng cũ không có end_offset_total: cộng số dòng.
    assert sl.consumed_offsets([_m(0, 0, 1, 7), _m(1, 10, 1, 5)]) == 12
    assert sl.consumed_offsets([]) == 0


def test_batch_stats_counts_only_data_batches():
    st = sl.batch_stats([_m(0, 0, 3000, 0), _m(1, 10, 1000, 5), _m(2, 20, 2000, 5),
                         _m(3, 30, 4000, 5)])  # fmt: skip
    assert st["data_batches"] == 3 and st["input_rows"] == 15
    assert st["batch_duration_median_seconds"] == 2.0 and st["batch_duration_max_seconds"] == 4.0


def test_parse_offset_log():
    text = 'v1\n{"batchWatermarkMs":0,"batchTimestampMs":1795489200250,"conf":{}}\n{"t":{"0":5}}'
    assert sl.parse_offset_log("hdfs://namenode:8020/bench/x/chk/offsets/12", text) == (
        12,
        1795489200250,
    )
    assert sl.parse_offset_log("/chk/offsets/.12.crc", text) is None
    assert sl.parse_offset_log("/chk/offsets/3", "v1") is None
    assert sl.parse_offset_log("/chk/offsets/3", "v1\nkhông-json") is None


def test_assign_commits_exact_rerun_checkpoint_and_time_fallback():
    # Lần chạy 1: batch 0, 1 có listener; batch 2 đang chạy thì driver bị kill.
    run1 = [_m(0, 1_000, 500), _m(1, 11_000, 800)]
    # Lần chạy 2: chạy lại batch 2 (giữ batchTimestampMs cũ 21_005), rồi batch 3.
    run2 = [_m(2, 60_000, 3_000, run="b"), _m(3, 70_000, 900, run="b")]
    offsets = {0: 1_002, 1: 11_003, 2: 21_005, 3: 70_004, 4: 80_001}
    mtimes = {4: 80_950}  # batch 4: listener không kịp ghi, lấy mtime commits/4
    table = sl.batch_commit_table(offsets, run1 + run2, mtimes)
    assert table[21_005]["batch_id"] == 2 and table[21_005]["commit_ms"] == 63_000
    assert table[80_001]["commit_source"] == "checkpoint"
    got = sl.assign_commits([1_002, 21_005, 70_004, 80_001, 11_500, 99_999], table, run1 + run2)
    assert got[1_002]["commit_ms"] == 1_500 and got[1_002]["commit_source"] == "listener"
    assert got[21_005]["commit_ms"] == 63_000  # batch chạy lại -> commit của lần chạy 2
    assert got[80_001]["commit_ms"] == 80_950
    assert got[11_500]["batch_id"] == 1 and got[11_500]["commit_source"] == "listener-by-time"
    assert 99_999 not in got


def test_batch_commit_table_takes_earliest_commit_for_duplicate_ids():
    t = sl.batch_commit_table({5: 100}, [_m(5, 90, 50, run="a"), _m(5, 90, 20, run="b")])
    assert t[100]["commit_ms"] == 110


# ------------------------------------------------------------------ chọn tập phát lại


def test_plan_replay_has_enough_days():
    p = sl.plan_replay(10_000, 60, 30)
    assert p["messages"] == 600_000
    assert p["days"] * 30 * sl.BARS_PER_SYMBOL_DAY >= p["messages"]
    assert p["days"] == 101
    assert sl.plan_replay(500, 60, 30) == {"messages": 30_000, "days": 6}
    with pytest.raises(ValueError):
        sl.plan_replay(0, 60, 30)


def test_symbols_count_and_trigger_seconds():
    assert sl.symbols_count("vn30") == 30 and sl.symbols_count("vn30", ["FPT", "VNM"]) == 2
    with pytest.raises(ValueError):
        sl.symbols_count("hose")
    assert sl.trigger_seconds("10 seconds") == 10.0
    assert sl.trigger_seconds("1 second") == 1.0
    assert sl.trigger_seconds("500 milliseconds") == 0.5
    assert sl.trigger_seconds("500 ms") == 0.5
    assert sl.trigger_seconds("2 minutes") == 120.0
    with pytest.raises(ValueError):
        sl.trigger_seconds("10")


# ------------------------------------------------------------------ phục hồi + kết luận


def test_catch_up_commit_ms():
    batches = [
        {"batch_id": 1, "commit_ms": 12_000, "min_produced_ms": 5_000},  # trước kill
        {"batch_id": 2, "commit_ms": 63_000, "min_produced_ms": 15_000},  # chạy lại, tồn đọng
        {"batch_id": 3, "commit_ms": 71_000, "min_produced_ms": 59_000},  # còn tồn đọng
        {"batch_id": 4, "commit_ms": 81_000, "min_produced_ms": 70_500},  # đã bắt kịp
        {"batch_id": None, "commit_ms": None, "min_produced_ms": 1},
    ]
    assert sl.catch_up_commit_ms(batches, first_post_batch_id=2, resume_ms=60_000) == 71_000
    assert sl.catch_up_commit_ms(batches, first_post_batch_id=4, resume_ms=60_000) is None


def test_fault_verdict_is_derived_from_numbers():
    assert "exactly-once" in sl.fault_verdict(100, 100, 100, True)
    assert "at-least-once" in sl.fault_verdict(100, 100, 103, True)
    assert "3 bản trùng" in sl.fault_verdict(100, 100, 103, True)
    assert sl.fault_verdict(100, 97, 97, True).startswith("MẤT 3")
    assert "hết hạn chờ" in sl.fault_verdict(100, 100, 100, False)


def test_recovery_summary_and_fault_rows():
    before = [_m(0, 1_000, 500, 0), _m(1, 11_000, 800)]
    after = [_m(3, 70_000, 900, run="b"), _m(2, 60_000, 3_000, run="b")]
    batches = [
        {"batch_id": 2, "commit_ms": 63_000, "min_produced_ms": 15_000},
        {"batch_id": 3, "commit_ms": 70_900, "min_produced_ms": 59_500},
    ]
    rec = consumer.recovery_summary(kill_ms=20_000, restart_ms=35_000, metrics_before=before,
                                    metrics_after=after, batches=batches)  # fmt: skip
    assert rec["downtime_seconds"] == 15.0
    assert rec["resume_ms"] == 60_000 and rec["restart_to_resume_seconds"] == 25.0
    assert rec["restart_to_first_commit_seconds"] == 28.0
    assert rec["catch_up_ms"] == 70_900 and rec["restart_to_catch_up_seconds"] == 35.9
    assert rec["kill_to_catch_up_seconds"] == 50.9
    assert rec["last_batch_id_before_kill"] == 1 and rec["first_batch_id_after_restart"] == 2

    down = {"records": 30_000, "p50": 30.0, "p95": 40.0}
    res = {"sent": 120_000, "records": 119_990, "records_total": 120_005, "recovery": rec,
           "latency": {"p50": 7.0}, "latency_down": down}  # fmt: skip
    rows = consumer.fault_rows(res)
    by = {r["metric"]: r for r in rows}
    assert by["lost_records"]["value"] == 10.0 and by["duplicate_records"]["value"] == 15.0
    assert by["latency_down_p95_seconds"]["value"] == 40.0
    assert all(r["case"] == "consumer_kill" for r in rows)
    assert set(rows[0]) == {"case", "metric", "value", "unit"}


def test_fault_run_id_and_result_file_name():
    rid = common.new_run_id("fault_tolerance-consumer")
    assert rid.startswith("fault_tolerance-consumer-") and rid.endswith("Z")
    assert h.topic_name(rid, "consumer") == f"bench-{rid}-consumer"


# ------------------------------------------------------------------ lệnh, regex tiến trình


def test_topic_name_is_kafka_safe():
    t = h.topic_name("streaming-20261129T101010Z", "r2000")
    assert t == "bench-streaming-20261129T101010Z-r2000"
    assert re.fullmatch(r"[A-Za-z0-9_-]+", h.topic_name("a.b/c d", "x"))


def test_stream_and_replay_commands():
    paths = h.stream_paths("/bench/streaming/R/rate=500/", "bench-R-r500", "R/rate=500")
    assert paths.output == "/bench/streaming/R/rate=500/out"
    assert paths.checkpoint == "/bench/streaming/R/rate=500/chk"
    assert paths.metrics_file(2) == "/tmp/stocklake-bench/R/rate=500/metrics_2.jsonl"
    cmd = h.stream_command(paths, "10 seconds")
    assert cmd[:5] == ["docker", "exec", "spark-driver", "spark-submit", h.JOB_SCRIPT]
    assert "--available-now" not in cmd
    for flag, val in (("--topic", "bench-R-r500"), ("--output", paths.output),
                      ("--checkpoint", paths.checkpoint), ("--trigger", "10 seconds"),
                      ("--starting-offsets", "earliest")):  # fmt: skip
        assert cmd[cmd.index(flag) + 1] == val
    r = h.replay_command("T", "rid", 10000.0, 600000, 101, "vn30")
    assert r[:5] == ["docker", "exec", "collector", "python", h.REPLAY_SCRIPT]
    assert r[r.index("--rate") + 1] == "10000" and r[r.index("--max-messages") + 1] == "600000"
    assert r[r.index("--group") + 1] == "vn30" and "--symbols" not in r
    r2 = h.replay_command("T", "rid", 500, 10, 2, symbols=["FPT", "VNM"])
    assert r2[r2.index("--symbols") + 1] == "FPT,VNM" and "--group" not in r2


def test_process_patterns_match_only_their_run():
    paths = h.stream_paths("/bench/streaming/R/rate=500", "T", "R/rate=500")
    args = " ".join(h.stream_command(paths, "10 seconds", 1)[5:])
    args2 = " ".join(h.stream_command(paths, "10 seconds", 2)[5:])
    py = f"/usr/bin/python3 {h.JOB_SCRIPT} {args}"
    jvm = (f"/opt/java/openjdk/bin/java -cp /opt/spark/conf/:/opt/spark/jars/* -Xmx1g "
           f"org.apache.spark.deploy.SparkSubmit {h.JOB_SCRIPT} {args}")  # fmt: skip
    m1 = paths.metrics_file(1)
    # Regex ERE dùng ở đây cũng là regex Python hợp lệ cùng nghĩa.
    assert re.search(h.python_pattern(paths.checkpoint, m1), py)
    assert not re.search(h.python_pattern(paths.checkpoint, m1), jvm)
    assert re.search(h.jvm_pattern(paths.checkpoint, m1), jvm)
    assert not re.search(h.jvm_pattern(paths.checkpoint, m1), py)
    # Lần chạy lại (metrics_2) cùng checkpoint không bị khớp nhầm.
    assert not re.search(h.jvm_pattern(paths.checkpoint, m1), jvm.replace(args, args2))
    other = paths.checkpoint.replace("rate=500", "rate=5000")
    assert not re.search(h.jvm_pattern(other, m1), jvm)


def test_ere_escape_and_py_pkill_script():
    assert h.ere_escape("a.b(c)") == "a\\.b\\(c\\)"
    assert h.ere_escape("/bench/x/rate=500") == "/bench/x/rate=500"
    compile(h._PY_PKILL, "<pkill>", "exec")
    rr = h.ReplayRun(h.replay_command("T", "fault-1-consumer", 2000, 10, 2))
    pat = rr.pattern()
    assert re.search(pat, " ".join(rr.cmd[3:]))
    assert not re.search(pat, f"python -c x {pat}")  # không tự khớp lệnh quét /proc


# ------------------------------------------------------------------ dòng kết quả streaming


def test_rate_rows_and_notes():
    res = {"latency": {"p50": 7.2, "p95": 16.9, "p99": 18.0, "max": 20.0, "mean": 8.0},
           "target_rate": 10000, "achieved_rate": 6100.0, "sent": 600000, "records": 600000,
           "records_total": 600000, "unmatched_records": 0, "micro_batches": 8,
           "batch_median_s": 1.5, "trigger_seconds": 10.0, "output_bytes": 12345,
           "planned_messages": 600000, "drained": True, "stop": {"clean": True}}  # fmt: skip
    rows = run_mod.rate_rows("rate=10000", res)
    by = {r["metric"]: r for r in rows}
    for name in ("latency_p50_seconds", "latency_p95_seconds", "achieved_rate", "records"):
        assert name in by
    assert by["latency_p95_seconds"]["value"] == 16.9 and by["latency_p95_seconds"]["unit"] == "s"
    assert by["achieved_rate"]["unit"] == "msg/s" and by["records"]["value"] == 600000.0
    assert by["trigger_interval_seconds"]["value"] == 10.0
    assert all(r["case"] == "rate=10000" for r in rows)
    notes = run_mod.rate_notes("rate=10000", res)
    assert len(notes) == 1 and "6100" in notes[0]
    bad = dict(res, achieved_rate=10000, sent=500, records=499, drained=False, unmatched_records=3)
    assert len(run_mod.rate_notes("rate=10000", bad)) == 4


def test_parse_rates():
    assert run_mod.parse_rates("500, 2000,5000,10000") == [500, 2000, 5000, 10000]
    with pytest.raises(ValueError):
        run_mod.parse_rates("0")


def test_latency_job_compiles(tmp_path):
    src = str(BENCH / "streaming" / "latency_job.py")
    py_compile.compile(src, cfile=str(tmp_path / "latency_job.pyc"), doraise=True)


def test_bench_modules_use_only_stdlib():
    code = (
        "import sys\n"
        f"sys.path[:0] = [{str(BENCH)!r}, {str(BENCH / 'streaming')!r}]\n"
        "import stream_latency, stream_harness\n"
        "bad = [m for m in ('pyspark', 'pyarrow', 'confluent_kafka', 'stocklake') "
        "if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    import subprocess

    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
