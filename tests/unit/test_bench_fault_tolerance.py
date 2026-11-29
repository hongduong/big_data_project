"""Test hàm thuần của bài đo chịu lỗi (benchmarks/fault_tolerance): chạy trên Mac, không cần cụm."""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parents[2] / "benchmarks"


def _load(name: str, path: Path):
    if str(BENCH) not in sys.path:
        sys.path.insert(0, str(BENCH))
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


run = _load("bench_fault_run", BENCH / "fault_tolerance" / "run.py")
job = _load("bench_fault_job", BENCH / "fault_tolerance" / "job_fault.py")

REPORT_OK = """Configured Capacity: 1500000000000 (1.36 TB)
Present Capacity: 1200000000000 (1.09 TB)
DFS Remaining: 1100000000000 (1.00 TB)
DFS Used: 2900000000 (2.70 GB)
DFS Used%: 0.24%
Replicated Blocks:
\tUnder replicated blocks: 0
\tBlocks with corrupt replicas: 0
\tMissing blocks: 0
\tMissing blocks (with replication factor 1): 0
\tLow redundancy blocks with highest priority to recover: 0
\tPending deletion blocks: 0
Erasure Coded Block Groups:
\tLow redundancy block groups: 0
\tBlock groups with corrupt internal blocks: 0
\tMissing block groups: 0

-------------------------------------------------
Live datanodes (3):

Name: 172.18.0.5:9866 (datanode1.stocklake)
Hostname: datanode1
Decommission Status : Normal
DFS Used: 1000000000 (953.67 MB)

Name: 172.18.0.6:9866 (datanode2.stocklake)
Hostname: datanode2
Decommission Status : Normal

Name: 172.18.0.7:9866 (datanode3.stocklake)
Hostname: datanode3
Decommission Status : Normal
"""

REPORT_DEAD = """DFS Remaining: 700000000000 (651.93 GB)
DFS Used: 1900000000 (1.77 GB)
Replicated Blocks:
\tUnder replicated blocks: 152
\tBlocks with corrupt replicas: 0
\tMissing blocks: 0
\tMissing blocks (with replication factor 1): 3
-------------------------------------------------
Live datanodes (2):

Name: 172.18.0.5:9866 (datanode1.stocklake)
Hostname: datanode1

Name: 172.18.0.7:9866 (datanode3.stocklake)
Hostname: datanode3

Dead datanodes (1):

Name: 172.18.0.6:9866 (datanode2.stocklake)
Hostname: datanode2.stocklake
"""

FSCK_OK = """Connecting to namenode via http://namenode:9870/fsck?ugi=hadoop&path=%2Fdata
FSCK started by hadoop (auth:SIMPLE) from /172.18.0.3 for path /data at Sun Nov 29 2026
.........................

Status: HEALTHY
 Number of data-nodes:\t3
 Number of racks:\t\t1
 Total dirs:\t\t\t420
 Total symlinks:\t\t0

Replicated Blocks:
 Total size:\t912345678 B
 Total files:\t1234
 Total blocks (validated):\t1240 (avg. block size 735762 B)
 Minimally replicated blocks:\t1240 (100.0 %)
 Over-replicated blocks:\t0 (0.0 %)
 Under-replicated blocks:\t0 (0.0 %)
 Mis-replicated blocks:\t\t0 (0.0 %)
 Default replication factor:\t2
 Average block replication:\t2.0
 Missing blocks:\t\t0
 Corrupt blocks:\t\t0
 Missing replicas:\t\t0 (0.0 %)
 Blocks queued for replication:\t0

Erasure Coded Block Groups:
 Total size:\t0 B
 Total files:\t0
 Missing block groups:\t\t0
FSCK ended at Sun Nov 29 2026 in 85 milliseconds


The filesystem under path '/data' is HEALTHY
"""

FSCK_UNDER = FSCK_OK.replace(
    " Under-replicated blocks:\t0 (0.0 %)", " Under-replicated blocks:\t17 (1.4 %)"
)
FSCK_CORRUPT = (
    FSCK_OK.replace(" Missing blocks:\t\t0", " Missing blocks:\t\t2")
    .replace("Status: HEALTHY", "Status: CORRUPT")
    .replace("is HEALTHY", "is CORRUPT")
)

LS_R = """drwxr-xr-x   - stocklake supergroup          0 2026-11-20 10:00 /data/clean
drwxr-xr-x   - stocklake supergroup          0 2026-11-20 10:00 /data/clean/intraday_1m
-rw-r--r--   2 stocklake supergroup    1234567 2026-11-20 10:00 /data/clean/intraday_1m/year=2024/month=1/part-0.parquet
-rw-r--r--   1 stocklake supergroup        120 2026-11-20 10:00 /data/clean/intraday_1m/_build state.json
-rw-r--r--   3 stocklake supergroup        999 2026-11-20 10:00 /data/raw/x.parquet
"""  # noqa: E501

JMX = (
    '{"beans": [{"name": "Hadoop:service=NameNode,name=FSNamesystem", '
    '"UnderReplicatedBlocks": 40, "MissingBlocks": 0, "CorruptBlocks": 0, '
    '"PendingReplicationBlocks": 5}]}\n'
    '{"beans": [{"name": "Hadoop:service=NameNode,name=FSNamesystemState", '
    '"NumLiveDataNodes": 2, "NumDeadDataNodes": 1, "NumStaleDataNodes": 0, '
    '"FSState": "Operational"}]}'
)


def master_json(workers, apps=()):
    return json.dumps(
        {
            "workers": [{"id": i, "host": h, "state": s} for i, h, s in workers],
            "activeapps": [{"id": a, "name": a, "state": "RUNNING"} for a in apps],
        }
    )


THREE = [("w1", "spark-worker1", "ALIVE"), ("w2", "spark-worker2", "ALIVE")]
THREE += [("w3", "spark-worker3", "ALIVE")]


# ---------------------------------------------------------------- parse


def test_parse_report_healthy():
    r = run.parse_dfsadmin_report(REPORT_OK)
    assert r["live"] == 3 and r["dead"] == 0
    assert r["live_hosts"] == ["datanode1", "datanode2", "datanode3"]
    assert r["under_replicated"] == 0 and r["missing"] == 0
    assert r["dfs_used"] == 2900000000 and r["dfs_remaining"] == 1100000000000


def test_parse_report_dead_node():
    r = run.parse_dfsadmin_report(REPORT_DEAD)
    assert (r["live"], r["dead"]) == (2, 1)
    assert r["dead_hosts"] == ["datanode2"]  # bỏ hậu tố domain
    assert r["under_replicated"] == 152
    assert r["missing"] == 0  # không lẫn "Missing blocks (with replication factor 1)"


def test_parse_report_garbage():
    r = run.parse_dfsadmin_report("Connection refused")
    assert r["live"] is None and r["dead"] is None


def test_parse_fsck():
    f = run.parse_fsck(FSCK_OK)
    assert f["status"] == "HEALTHY" and f["healthy"]
    assert (f["total_files"], f["total_blocks"]) == (1234, 1240)
    assert (f["under_replicated"], f["missing"], f["corrupt"]) == (0, 0, 0)
    assert run.parse_fsck(FSCK_UNDER)["under_replicated"] == 17
    bad = run.parse_fsck(FSCK_CORRUPT)
    assert bad["status"] == "CORRUPT" and not bad["healthy"] and bad["missing"] == 2
    assert not run.parse_fsck("")["healthy"]


def test_parse_ls_low_replication():
    low = run.parse_ls_low_replication(LS_R)
    assert low == [("/data/clean/intraday_1m/_build state.json", 1)]
    assert run.parse_ls_low_replication(LS_R, min_repl=3) == [
        ("/data/clean/intraday_1m/year=2024/month=1/part-0.parquet", 2),
        ("/data/clean/intraday_1m/_build state.json", 1),
    ]


def test_parse_safemode():
    assert run.parse_safemode("Safe mode is OFF\n") == "OFF"
    assert run.parse_safemode("Safe mode is ON") == "ON"
    assert run.parse_safemode("error") is None


def test_parse_nn_jmx_merges_beans():
    s = run.parse_nn_jmx(JMX)
    assert s == {
        "live": 2,
        "dead": 1,
        "stale": 0,
        "under_replicated": 40,
        "missing": 0,
        "corrupt": 0,
        "pending_replication": 5,
        "fs_state": "Operational",
    }
    lr = run.parse_nn_jmx('{"beans": [{"LowRedundancyBlocks": 3}]}')
    assert lr["under_replicated"] == 3
    with pytest.raises(ValueError):
        run.parse_nn_jmx('{"beans": []}')


def test_parse_master_json():
    m = run.parse_master_json(
        master_json(THREE + [("old2", "spark-worker2", "DEAD")], apps=["app-1"])
    )
    assert m["alive_hosts"] == ["spark-worker1", "spark-worker2", "spark-worker3"]
    assert m["alive_ids"]["spark-worker2"] == ["w2"]
    assert m["dead_hosts"] == ["spark-worker2"]
    assert m["active_apps"][0]["id"] == "app-1"


def test_expected_dead_seconds_from_repo_conf():
    props = run.hdfs_conf_props(run.HDFS_SITE.read_text(encoding="utf-8"))
    assert props["dfs.replication"] == "2"
    assert run.expected_dead_seconds(props) == pytest.approx(40.0)
    assert run.expected_dead_seconds({}) == pytest.approx(630.0)


# ---------------------------------------------------------------- an toàn


@pytest.mark.parametrize(
    "scenario,name",
    [
        ("datanode", "namenode"),
        ("datanode", "spark-worker2"),
        ("worker", "spark-master"),
        ("worker", "datanode2"),
        ("worker", "portainer"),
        ("datanode", "kafka"),
        ("consumer", "datanode2"),
    ],
)
def test_validate_target_rejects(scenario, name):
    with pytest.raises(ValueError):
        run.validate_target(scenario, name)


def test_validate_target_allows():
    for n in run.DATANODES:
        assert run.validate_target("datanode", n) == n
    for n in run.WORKERS:
        assert run.validate_target("worker", n) == n


def test_parse_args_defaults_and_choices():
    a = run.parse_args([])
    assert a.scenario_list == ["datanode", "worker"]
    assert (a.datanode, a.worker, a.trial) == ("datanode2", "spark-worker2", True)
    assert run.parse_args(["--official"]).trial is False
    for bad in (
        ["--datanode", "namenode"],
        ["--worker", "spark-master"],
        ["--scenarios", "kafka"],
        ["--scenarios", ","],
        ["--kill-after", "0"],
        ["--replicate-worker", "0"],
    ):
        with pytest.raises(SystemExit):
            run.parse_args(bad)
    assert run.parse_scenarios("worker, datanode,worker") == ["worker", "datanode"]


def test_job_out_path_guard():
    assert job.check_out_path("/bench/fault_tolerance/r1/datanode/kill") == (
        "/bench/fault_tolerance/r1/datanode/kill"
    )
    for bad in (
        "/data/clean/x",
        "/bench/fault_tolerance",
        "/bench/fault_tolerance/../../data",
        "x",
    ):
        with pytest.raises(ValueError):
            job.check_out_path(bad)
    assert run.out_path("r1", "worker", "kill").startswith(job.OUT_PREFIX)


# ---------------------------------------------------------------- preflight


def _pf(**over):
    kw = {
        "health_ok": True,
        "report": run.parse_dfsadmin_report(REPORT_OK),
        "safemode": "OFF",
        "fsck": run.parse_fsck(FSCK_OK),
        "low_repl": [],
        "jmx": {"live": 3, "dead": 0, "under_replicated": 0, "missing": 0, "corrupt": 0},
        "master": run.parse_master_json(master_json(THREE)),
        "targets_running": {"datanode2": True, "spark-worker2": True},
    }
    kw.update(over)
    return run.preflight_problems(**kw)


def test_preflight_ok():
    assert _pf() == []


@pytest.mark.parametrize(
    "over,needle",
    [
        ({"health_ok": False}, "make health"),
        ({"report": run.parse_dfsadmin_report(REPORT_DEAD)}, "DataNode sống"),
        ({"safemode": "ON"}, "safe mode"),
        ({"safemode": None}, "safe mode"),
        ({"fsck": run.parse_fsck(FSCK_CORRUPT)}, "HEALTHY"),
        ({"fsck": run.parse_fsck(FSCK_UNDER)}, "under-replicated"),
        ({"low_repl": [("/data/a", 1)]}, "replication < 2"),
        ({"jmx": {"error": "x"}}, "NameNode"),
        ({"master": run.parse_master_json(master_json(THREE, apps=["other"]))}, "ứng dụng"),
        ({"master": run.parse_master_json(master_json(THREE[:2]))}, "worker ALIVE"),
        ({"targets_running": {"datanode2": False}}, "không chạy"),
    ],
)
def test_preflight_problems(over, needle):
    probs = _pf(**over)
    assert probs and any(needle in p for p in probs)


# ---------------------------------------------------------------- so sánh, tóm tắt, rows


RES = {
    "out_rows": 400,
    "input_rows_x_replicate": 66000,
    "volume_sum": 10**12,
    "checksum": 123456789,
    "input_bytes": 335,
    "input_files": 40,
    "replicate": 1,
    "main_seconds": 30.0,
    "failed_tasks": 0,
    "executors_lost": 0,
}


def test_compare_results():
    assert run.compare_results(RES, dict(RES))["matches"]
    c = run.compare_results(RES, {**RES, "checksum": 1, "main_seconds": 99})
    assert not c["matches"] and c["diffs"] == ["checksum: 123456789 != 1"]
    assert run.compare_results(RES, {**RES, "input_bytes": 1})["input_changed"]
    assert not run.compare_results(RES, None)["matches"]


def test_auto_kill_after():
    assert run.auto_kill_after(30.0, 0.4) == 12.0
    assert run.auto_kill_after(2.0, 0.4) == 3.0
    assert run.auto_kill_after(None, 0.4) == 3.0


def test_summarize_hdfs_samples():
    samples = [
        {"t": 0.5, "live": 3, "dead": 0, "stale": 0, "under_replicated": 0, "missing": 0},
        {"t": 31.0, "live": 3, "dead": 0, "stale": 1, "under_replicated": 0, "missing": 0},
        {"t": 41.2, "live": 2, "dead": 1, "stale": 0, "under_replicated": 150, "missing": 0},
        {"error": "timeout", "t": 43.0},
        {"t": 45.0, "live": 2, "dead": 1, "stale": 0, "under_replicated": 90, "missing": 0},
    ]
    h = run.summarize_hdfs_samples(samples)
    assert h["dead_detect_seconds"] == 41.2 and h["stale_detect_seconds"] == 31.0
    assert (h["live_min"], h["under_replicated_peak"], h["missing_peak"]) == (2, 150, 0)
    assert run.summarize_hdfs_samples([])["dead_detect_seconds"] is None


def test_worker_samples_and_back():
    before = run.parse_master_json(master_json(THREE))
    stale = {**before, "t": 1.0}  # master chưa thấy worker2 mất
    gone = {**run.parse_master_json(master_json(THREE[::2])), "t": 2.5}
    w = run.summarize_worker_samples([stale, gone], "spark-worker2", ["w2"])
    assert w["worker_lost_detect_seconds"] == 2.5 and w["alive_workers_min"] == 2
    # Khởi động lại: bản ghi cũ còn ALIVE không được tính là đã về.
    assert not run.worker_back(before, "spark-worker2", ["w2"])
    back = run.parse_master_json(master_json([*THREE[::2], ("w2b", "spark-worker2", "ALIVE")]))
    assert run.worker_back(back, "spark-worker2", ["w2"])
    assert not run.worker_back(gone, "spark-worker2", ["w2"])


def test_build_rows():
    base = {"job_seconds": 40.0, "succeeded": True, "result": RES}
    kill = {
        "job_seconds": 55.5,
        "succeeded": True,
        "result": {**RES, "failed_tasks": 3, "executors_lost": 1, "stage_attempts_retried": 1},
        "compare": {"matches": True},
        "extra": {"recovery_seconds": (12.0, "s"), "under_replicated_blocks_peak": (150, "blocks")},
    }
    rows = run.build_rows("datanode", base, kill)
    got = {(r["case"], r["metric"]): r["value"] for r in rows}
    assert got[("datanode/baseline", "job_seconds")] == 40.0
    assert got[("datanode/baseline", "job_succeeded")] == 1.0
    assert got[("datanode/kill", "job_seconds_delta")] == 15.5
    assert got[("datanode/kill", "result_matches_baseline")] == 1.0
    assert got[("datanode/kill", "failed_tasks")] == 3.0
    assert got[("datanode/kill", "executors_lost")] == 1.0
    assert got[("datanode/kill", "recovery_seconds")] == 12.0
    assert got[("datanode/kill", "under_replicated_blocks_peak")] == 150.0
    assert set(rows[0]) == {"case", "metric", "value", "unit"}
    failed = run.build_rows("worker", {"job_seconds": 5.0, "succeeded": False}, None)
    assert {(r["case"], r["metric"], r["value"]) for r in failed} == {
        ("worker/baseline", "job_seconds", 5.0),
        ("worker/baseline", "job_succeeded", 0.0),
    }


# ---------------------------------------------------------------- REST (job)


def test_summarize_stages_and_executors():
    stages = [
        {"stageId": 1, "attemptId": 0, "status": "COMPLETE", "numFailedTasks": 2},
        {"stageId": 2, "attemptId": 0, "status": "FAILED", "numFailedTasks": 1},
        {"stageId": 2, "attemptId": 1, "status": "COMPLETE", "numKilledTasks": 1},
    ]
    s = job.summarize_stages(stages)
    assert s == {
        "failed_tasks": 3,
        "killed_tasks": 1,
        "stage_attempts_retried": 1,
        "stage_attempts_failed": 1,
        "stage_attempts": 3,
    }
    execs = [
        {"id": "driver", "hostPort": "spark-driver:1", "isActive": True},
        {"id": "0", "hostPort": "172.18.0.9:4000", "isActive": True, "failedTasks": 0},
        {"id": "1", "hostPort": "spark-worker2:4000", "isActive": False, "failedTasks": 2,
         "removeReason": "Worker shutting down"},
    ]  # fmt: skip
    e = job.summarize_executors(execs)
    assert (e["executors_total"], e["executors_lost"], e["executor_failed_tasks"]) == (2, 1, 2)
    assert e["executors_lost_detail"] == [
        {"id": "1", "host": "spark-worker2", "reason": "Worker shutting down"}
    ]
