"""Test thuần Python cho `--cleanup` của benchmark (không Docker: `common.sh` được giả)."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parents[2] / "benchmarks"
sys.path.insert(0, str(BENCH))
import common  # noqa: E402

RUN = "storage-20261129T091818Z"


class FakeSh:
    """Giả `common.sh`: ghi lại lệnh; `topics` là kết quả `--list`; `hdfs_exists` cho -test -e."""

    def __init__(self, topics: list[str] | None = None, hdfs_exists: bool = True):
        self.calls: list[list[str]] = []
        self.topics = topics or []
        self.hdfs_exists = hdfs_exists
        self.fail_delete: set[str] = set()

    def __call__(self, cmd, *, check=True, timeout=None):
        self.calls.append(list(cmd))
        rc, out = 0, ""
        if "--list" in cmd:
            out = "\n".join(self.topics) + "\n"
        elif "-test" in cmd or "test" in cmd[-3:-1]:
            rc = 0 if self.hdfs_exists else 1
        elif "--delete" in cmd and cmd[-1] in self.fail_delete:
            raise RuntimeError("lệnh lỗi (mã 1)\nboom")
        return subprocess.CompletedProcess(cmd, rc, out, "")


@pytest.fixture
def fake(monkeypatch):
    f = FakeSh()
    monkeypatch.setattr(common, "sh", f)
    return f


def _args(**kw):
    return argparse.Namespace(**{"cleanup": False, "cleanup_on_failure": False, **kw})


@pytest.mark.parametrize(
    "path",
    [
        f"/bench/storage/{RUN}",
        f"/bench/storage/{RUN}/by_year",
        f"/bench/streaming/{RUN}/rate=2000/out",
    ],
)
def test_hdfs_path_ok(path):
    assert common.hdfs_cleanup_refusal(path, RUN) is None


@pytest.mark.parametrize(
    "path",
    [
        "/", "/data", "/data/clean/intraday_1m", "/checkpoints", "/locks", "/tmp", "/bench",
        "/bench/", "/bench/storage", "/bench/storage/", f"/bench/{RUN}", "bench/storage/" + RUN,
        "/bench/storage/other-run", f"/bench/storage/{RUN}x", f"/bench/storage/../{RUN}",
        f"/bench/storage/{RUN}/../../data", f"/bench/storage/{RUN}/*", f"/bench/*/{RUN}",
        f"/bench/storage/{RUN}/a?b", f"/bench/storage/{RUN}/[a]", f"/bench/storage/{RUN}//x",
        f"/bench/storage/{RUN}/ x", f"/bench/storage/{RUN}/", f"/data/bench/storage/{RUN}",
        f"/bench/storage/{RUN}/..", f"/bench/a..b/{RUN}",
    ],
)  # fmt: skip
def test_hdfs_path_refused(path):
    assert common.hdfs_cleanup_refusal(path, RUN) is not None


@pytest.mark.parametrize("run_id", ["", "..", "a/b", "*", "x y", ".hidden", "a..b"])
def test_bad_run_id_refused(run_id):
    assert common.hdfs_cleanup_refusal(f"/bench/storage/{run_id}", run_id) is not None
    assert common.topic_cleanup_refusal(f"bench-{run_id}-x", run_id) is not None


def test_topic_ok():
    assert common.topic_cleanup_refusal(f"bench-{RUN}-r500", RUN) is None
    assert common.topic_cleanup_refusal(f"bench-{RUN}-consumer", RUN) is None
    # run_id có ký tự lạ: topic_name thay bằng '-'
    assert common.topic_cleanup_refusal("bench-a-b-r1", "a.b") is None


@pytest.mark.parametrize(
    "name",
    [
        "intraday_prices", "market_news", "smoke_test", "__consumer_offsets", "",
        f"{RUN}-r500", f"xbench-{RUN}", "bench-other-run-r500", "bench-", f"bench-{RUN}/x",
        f"bench-{RUN} ", f"bench-{RUN}*", f"BENCH-{RUN}",
    ],
)  # fmt: skip
def test_topic_refused(name):
    assert common.topic_cleanup_refusal(name, RUN) is not None


def test_protected_topic_refused_even_if_run_id_matches():
    assert common.topic_cleanup_refusal("smoke_test", "smoke_test") is not None


def test_driver_tmp_refusal():
    assert common.driver_tmp_cleanup_refusal(f"/tmp/stocklake-bench/{RUN}", RUN) is None
    for bad in ("/tmp", "/tmp/stocklake-bench", f"/tmp/stocklake-bench/{RUN}/x", f"/tmp/{RUN}"):
        assert common.driver_tmp_cleanup_refusal(bad, RUN) is not None


def test_cleanup_hdfs_command(fake):
    assert common.cleanup_hdfs(f"/bench/storage/{RUN}", RUN) is True
    assert fake.calls[-1] == [
        "docker", "exec", "namenode", "hdfs", "dfs", "-rm", "-r", "-skipTrash",
        f"/bench/storage/{RUN}",
    ]  # fmt: skip


def test_cleanup_hdfs_absent_not_deleted(monkeypatch):
    f = FakeSh(hdfs_exists=False)
    monkeypatch.setattr(common, "sh", f)
    assert common.cleanup_hdfs(f"/bench/storage/{RUN}", RUN) is False
    assert not any("-rm" in c for c in f.calls)


def test_cleanup_hdfs_refused_runs_nothing(fake):
    with pytest.raises(ValueError):
        common.cleanup_hdfs("/data", RUN)
    assert fake.calls == []


def test_cleanup_topics_only_existing(monkeypatch):
    f = FakeSh(topics=["intraday_prices", f"bench-{RUN}-r500", "market_news"])
    monkeypatch.setattr(common, "sh", f)
    names = [f"bench-{RUN}-r500", f"bench-{RUN}-r2000"]
    deleted, errors = common.cleanup_topics(names, RUN)
    assert (deleted, errors) == ([f"bench-{RUN}-r500"], [])
    dels = [c for c in f.calls if "--delete" in c]
    assert dels == [[
        "docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx256m", "kafka",
        "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
        "--delete", "--topic", f"bench-{RUN}-r500",
    ]]  # fmt: skip


def test_cleanup_topics_refused_deletes_nothing(fake):
    with pytest.raises(ValueError):
        common.cleanup_topics([f"bench-{RUN}-r1", "intraday_prices"], RUN)
    assert fake.calls == []


def test_cleanup_topics_collects_delete_errors(monkeypatch):
    t = f"bench-{RUN}-r1"
    f = FakeSh(topics=[t])
    f.fail_delete.add(t)
    monkeypatch.setattr(common, "sh", f)
    deleted, errors = common.cleanup_topics([t], RUN)
    assert deleted == [] and len(errors) == 1


def _json(tmp_path):
    p = tmp_path / "r.json"
    p.write_text(json.dumps({"details": {"x": 1}}), encoding="utf-8")
    return p


def test_cleanup_off_calls_nothing(fake, tmp_path):
    p = _json(tmp_path)
    info = common.cleanup_run(
        _args(), RUN, p, ok=True, hdfs=[f"/bench/storage/{RUN}"], topics=[f"bench-{RUN}-r1"]
    )
    assert fake.calls == []
    assert info["enabled"] is False
    doc = json.loads(p.read_text(encoding="utf-8"))
    assert doc["details"]["cleanup"]["enabled"] is False and doc["details"]["x"] == 1


def test_cleanup_on_success(monkeypatch, tmp_path):
    f = FakeSh(topics=[f"bench-{RUN}-r1"])
    monkeypatch.setattr(common, "sh", f)
    p = _json(tmp_path)
    info = common.cleanup_run(
        _args(cleanup=True), RUN, p, ok=True,
        hdfs=[f"/bench/storage/{RUN}"], topics=[f"bench-{RUN}-r1"],
    )  # fmt: skip
    assert info["hdfs"] == [f"/bench/storage/{RUN}"]
    assert info["topics"] == [f"bench-{RUN}-r1"] and info["errors"] == []
    doc = json.loads(p.read_text(encoding="utf-8"))
    assert doc["details"]["cleanup"] == info


def test_cleanup_keeps_on_failure(fake, tmp_path):
    p = _json(tmp_path)
    info = common.cleanup_run(_args(cleanup=True), RUN, p, ok=False, hdfs=[f"/bench/storage/{RUN}"])
    assert fake.calls == []
    assert info["enabled"] is True and info["hdfs"] == [] and "note" in info


def test_cleanup_on_failure_flag(fake):
    info = common.cleanup_run(
        _args(cleanup=True, cleanup_on_failure=True), RUN, None, ok=False,
        hdfs=[f"/bench/storage/{RUN}"],
    )  # fmt: skip
    assert info["hdfs"] == [f"/bench/storage/{RUN}"]


def test_cleanup_refusal_becomes_error_not_exception(fake):
    info = common.cleanup_run(
        _args(cleanup=True), RUN, None, ok=True, hdfs=["/data"], topics=["intraday_prices"]
    )
    assert fake.calls == []
    assert info["hdfs"] == [] and info["topics"] == [] and len(info["errors"]) == 2


def test_cleanup_command_failure_is_warning(monkeypatch):
    def boom(cmd, *, check=True, timeout=None):
        raise RuntimeError("docker chết")

    monkeypatch.setattr(common, "sh", boom)
    info = common.cleanup_run(
        _args(cleanup=True), RUN, None, ok=True, hdfs=[f"/bench/storage/{RUN}"]
    )
    assert info["errors"] and info["hdfs"] == []


def test_add_cleanup_args_defaults_off():
    p = argparse.ArgumentParser()
    common.add_cleanup_args(p)
    a = p.parse_args([])
    assert a.cleanup is False and a.cleanup_on_failure is False
    assert p.parse_args(["--cleanup"]).cleanup is True
