"""Chịu lỗi: kill -9 consumer streaming giữa chừng rồi chạy lại cùng checkpoint (chạy TRÊN HOST).

`python3 benchmarks/fault_tolerance/consumer.py` (hoặc `make bench-fault-consumer`). Kịch bản:

1. kiểm không có ứng dụng Spark nào khác; tạo topic riêng `bench-<run_id>-consumer`;
2. khởi động `intraday_to_raw.py` liên tục, đầu ra + checkpoint cô lập dưới
   `/bench/fault_tolerance/<run_id>/consumer/` (out, chk); chờ batch đầu tiên;
3. phát lại N = rate × seconds bản tin ở nền (mặc định 2.000 msg/giây × 60 giây);
4. khi job đã đọc ≥ `--kill-at-fraction` × N bản tin: `kill -9` JVM driver (SparkSubmit) của job
   trong spark-driver (không dừng container), rồi tiến trình Python của job nếu còn;
5. chờ `--downtime` giây, khởi động lại job với CÙNG checkpoint (file metrics thứ hai);
6. chờ replay xong và job đọc hết topic, dừng sạch (SIGTERM);
7. `latency_job.py` đếm bản ghi theo replay_run_id và tính latency (cả hai lần chạy), cửa sổ
   riêng cho bản tin gửi lúc không có consumer (từ lúc kill tới lúc batch đầu của lần chạy lại
   bắt đầu).

Số đo: gửi (= giao thành công tới Kafka), bản ghi phân biệt, mất = gửi − phân biệt,
trùng = tổng − phân biệt, thời gian từ lúc khởi động lại tới batch đầu commit, tới lúc bắt kịp,
latency p50/p95 của bản tin gửi lúc job chết. Kết luận rút từ số đo (`fault_verdict`).

`--cleanup` (mặc định tắt): sau khi ghi kết quả xoá `/bench/fault_tolerance/<run_id>`, topic
`bench-<run_id>-consumer` và `/tmp/stocklake-bench/<run_id>` trong spark-driver; chỉ khi thành công
trừ khi có `--cleanup-on-failure`.

Kết quả: suite `fault_tolerance`, run_id `fault_tolerance-consumer-<ts>` ->
`benchmarks/results/fault_tolerance_fault_tolerance-consumer-<ts>.json` + `.csv`.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
for _p in (HERE.parent, HERE.parent / "streaming"):  # common + hàm dùng chung của streaming
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import common  # noqa: E402
import stream_harness as h  # noqa: E402
import stream_latency as sl  # noqa: E402

SUITE = "fault_tolerance"
CASE = "consumer_kill"


def _s(ms: int | None) -> float | None:
    return None if ms is None else round(ms / 1000.0, 3)


def _parse_symbols(text: str) -> list[str]:
    return [x.strip().upper() for x in text.split(",") if x.strip()]


def recovery_summary(
    *,
    kill_ms: int,
    restart_ms: int,
    metrics_before: list[dict[str, Any]],
    metrics_after: list[dict[str, Any]],
    batches: list[dict[str, Any]],
) -> dict[str, Any]:
    """Các mốc phục hồi (thuần): từ metrics hai lần chạy và thống kê batch của latency_job.

    - restart_to_first_commit: commit batch đầu tiên của lần chạy lại − lúc gọi khởi động lại
      (gồm khởi động JVM + executor).
    - restart_to_resume: lúc batch đầu tiên của lần chạy lại bắt đầu − lúc khởi động lại.
    - catch_up: commit của batch cuối cùng (lần chạy lại) còn chứa bản tin gửi trước lúc resume.
    """
    after = sorted(
        (m for m in metrics_after if m.get("trigger_start_ms") is not None),
        key=lambda m: m["trigger_start_ms"],
    )
    first = after[0] if after else None
    resume_ms = first["trigger_start_ms"] if first else None
    first_commit_ms = first.get("commit_ms") if first else None
    first_post_id = first.get("batch_id") if first else None
    catch_ms = (
        sl.catch_up_commit_ms(batches, int(first_post_id), int(resume_ms))
        if first_post_id is not None and resume_ms is not None
        else None
    )
    before_ids = [int(m["batch_id"]) for m in metrics_before if m.get("batch_id") is not None]
    return {
        "kill_ms": kill_ms,
        "restart_ms": restart_ms,
        "resume_ms": resume_ms,
        "first_commit_ms": first_commit_ms,
        "catch_up_ms": catch_ms,
        "downtime_seconds": _s(restart_ms - kill_ms),
        "restart_to_resume_seconds": _s(resume_ms - restart_ms) if resume_ms else None,
        "restart_to_first_commit_seconds": (
            _s(first_commit_ms - restart_ms) if first_commit_ms else None
        ),
        "restart_to_catch_up_seconds": _s(catch_ms - restart_ms) if catch_ms else None,
        "kill_to_catch_up_seconds": _s(catch_ms - kill_ms) if catch_ms else None,
        "last_batch_id_before_kill": max(before_ids) if before_ids else None,
        "first_batch_id_after_restart": first_post_id,
        "first_batch_rows_after_restart": first.get("num_input_rows") if first else None,
    }


def fault_rows(res: dict[str, Any]) -> list[dict[str, Any]]:
    rec = res.get("recovery") or {}
    lat = res.get("latency") or {}
    win = res.get("latency_down") or {}
    sent, distinct, total = res.get("sent"), res.get("records"), res.get("records_total")
    lost = sent - distinct if sent is not None and distinct is not None else None
    dup = total - distinct if total is not None and distinct is not None else None
    r = common.row
    return [
        r(CASE, "sent", sent, "messages"),
        r(CASE, "records_distinct", distinct, "records"),
        r(CASE, "records_total", total, "records"),
        r(CASE, "lost_records", lost, "records"),
        r(CASE, "duplicate_records", dup, "records"),
        r(CASE, "downtime_seconds", rec.get("downtime_seconds"), "s"),
        r(CASE, "restart_to_resume_seconds", rec.get("restart_to_resume_seconds"), "s"),
        r(CASE, "restart_to_first_commit_seconds", rec.get("restart_to_first_commit_seconds"), "s"),
        r(CASE, "restart_to_catch_up_seconds", rec.get("restart_to_catch_up_seconds"), "s"),
        r(CASE, "kill_to_catch_up_seconds", rec.get("kill_to_catch_up_seconds"), "s"),
        r(CASE, "down_records", win.get("records"), "records"),
        r(CASE, "latency_down_p50_seconds", win.get("p50"), "s"),
        r(CASE, "latency_down_p95_seconds", win.get("p95"), "s"),
        r(CASE, "latency_down_max_seconds", win.get("max"), "s"),
        r(CASE, "latency_p50_seconds", lat.get("p50"), "s"),
        r(CASE, "latency_p95_seconds", lat.get("p95"), "s"),
        r(CASE, "achieved_rate", res.get("achieved_rate"), "msg/s"),
        r(CASE, "unmatched_records", res.get("unmatched_records"), "records"),
        r(CASE, "output_bytes", res.get("output_bytes"), "bytes"),
    ]


def wait_until_consumed(job: h.StreamJob, target: int, timeout: float) -> float:
    """Chờ job (lần chạy đầu) đọc + commit tới offset `target`; trả số giây đã chờ."""
    t0 = time.monotonic()
    while sl.consumed_offsets(job.metrics()) < target:
        if not job.alive():
            raise RuntimeError("job streaming thoát trước thời điểm kill")
        if time.monotonic() - t0 > timeout:
            raise TimeoutError(f"job chưa đọc tới {target} bản tin sau {timeout:.0f} giây")
        time.sleep(1)
    return time.monotonic() - t0


def run(a: argparse.Namespace, run_id: str) -> dict[str, Any]:
    n_sym = sl.symbols_count(a.group, a.symbols)
    plan = sl.plan_replay(a.rate, a.seconds, n_sym, a.bars_per_day, a.days_extra)
    topic = h.topic_name(run_id, "consumer")
    paths = h.stream_paths(f"/bench/fault_tolerance/{run_id}/consumer", topic, f"{run_id}/consumer")
    replay_run_id = f"{run_id}-consumer"
    kill_target = max(1, int(plan["messages"] * a.kill_at_fraction))
    common.log(f"== kill consumer: {plan['messages']} bản tin ở {a.rate:g} msg/giây, kill khi đọc "
               f"{kill_target}, downtime {a.downtime:g} giây, topic {topic}")  # fmt: skip

    h.require_no_spark_apps()
    h.create_topic(topic)
    job1 = h.StreamJob(paths, a.trigger, metrics_n=1, label="consumer-1")
    job2 = h.StreamJob(paths, a.trigger, metrics_n=2, label="consumer-2")
    replay = h.ReplayRun(
        h.replay_command(topic, replay_run_id, a.rate, plan["messages"], plan["days"],
                         a.group, a.symbols),
        label="replay-consumer",
    )  # fmt: skip
    out: dict[str, Any] = {
        "topic": topic, "paths": vars(paths), "replay_run_id": replay_run_id,
        "planned_messages": plan["messages"], "replay_days": plan["days"], "target_rate": a.rate,
        "kill_target_offset": kill_target, "trigger": a.trigger,
        "logs": {"stream_1": str(job1.log_path), "stream_2": str(job2.log_path),
                 "replay": str(replay.log_path)},
    }  # fmt: skip
    try:
        job1.start()
        out["ready_seconds"] = round(job1.wait_ready(a.ready_timeout), 1)
        time.sleep(a.warmup)
        replay.start()
        wait_until_consumed(job1, kill_target, a.seconds * 4 + 300)
        out["kill"] = job1.kill9()
        kill_ms = out["kill"]["killed_ms"]
        common.log(f"đã kill -9 driver (pid {out['kill']['jvm_pids']}); chờ {a.downtime:g} giây")
        out["jvm_left_after_kill"] = h.driver_pgrep(job1.jvm_pattern())
        time.sleep(a.downtime)
        out["apps_after_downtime"] = h.active_spark_apps()
        restart_ms = h.wall_ms()
        job2.start()
        out["ready2_seconds"] = round(job2.wait_ready(a.ready_timeout), 1)
        rep = replay.wait(timeout=a.seconds * 4 + 600)
        out["replay"] = rep
        out["sent"] = int(rep["delivered"])
        out["achieved_rate"] = rep.get("achieved_rate")
        drained, drain_s = job2.wait_consumed(out["sent"], a.drain_timeout)
        out["drained"], out["drain_seconds"] = drained, round(drain_s, 1)
        out["stop"] = job2.stop()
    finally:
        replay.ensure_stopped()
        job1.ensure_stopped()
        job2.ensure_stopped()
    m1, m2 = job1.metrics(), job2.metrics()
    out["metrics_before"], out["metrics_after"] = m1, m2

    first_after = min(
        (m["trigger_start_ms"] for m in m2 if m.get("trigger_start_ms")), default=None
    )
    window = (kill_ms, first_after) if first_after else (kill_ms, restart_ms)
    out["down_window_ms"] = list(window)
    lat = h.run_latency_job(paths, replay_run_id, [job1.metrics_file, job2.metrics_file], window)
    out["latency"], out["latency_down"] = lat["latency"], lat["window"]
    out["records"], out["records_total"] = lat["raw_distinct"], lat["raw_total"]
    out["unmatched_records"] = lat["unmatched_records"]
    out["latency_job"] = {k: v for k, v in lat.items() if k not in ("latency", "window")}
    out["recovery"] = recovery_summary(
        kill_ms=kill_ms, restart_ms=restart_ms, metrics_before=m1, metrics_after=m2,
        batches=lat["batches"],
    )  # fmt: skip
    out["verdict"] = sl.fault_verdict(
        out["sent"], out["records"], out["records_total"], out.get("drained", False)
    )
    out["output_bytes"] = h.hdfs_du(paths.output)
    out["base_bytes"] = h.hdfs_du(paths.base)
    common.log(f"kết luận: {out['verdict']}")
    return out


def cleanup_consumer(
    a: argparse.Namespace, run_id: str, jpath: Path | None, *, ok: bool
) -> dict[str, Any]:
    """Dọn những gì lần chạy consumer tạo ra (HDFS, topic, metrics trong spark-driver)."""
    return common.cleanup_run(
        a,
        run_id,
        jpath,
        ok=ok,
        hdfs=[f"/bench/fault_tolerance/{run_id}"],
        topics=[h.topic_name(run_id, "consumer")],
        driver_tmp=[f"{h.DRIVER_TMP}/{run_id}"],
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--rate", type=float, default=2000.0, help="msg/giây")
    p.add_argument("--seconds", type=float, default=60.0, help="Thời lượng phát lại")
    p.add_argument("--downtime", type=float, default=15.0, help="Giây chờ sau kill -9")
    p.add_argument("--kill-at-fraction", type=float, default=0.3,
                   help="Kill khi job đã đọc tỉ lệ này của N bản tin")  # fmt: skip
    p.add_argument("--trigger", default="10 seconds", help="processingTime của job streaming")
    p.add_argument("--group", choices=sorted(sl.GROUP_SIZES), default="vn30")
    p.add_argument("--symbols", type=_parse_symbols, help="Danh sách mã (ghi đè --group)")
    p.add_argument("--bars-per-day", type=int, default=sl.BARS_PER_SYMBOL_DAY)
    p.add_argument("--days-extra", type=int, default=1)
    p.add_argument("--ready-timeout", type=float, default=300.0)
    p.add_argument("--warmup", type=float, default=5.0)
    p.add_argument("--drain-timeout", type=float, default=300.0)
    p.add_argument("--run-id", help="Mặc định fault_tolerance-consumer-<UTC ts>")
    common.add_cleanup_args(p)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--trial", dest="trial", action="store_true", default=True)
    mode.add_argument("--official", dest="trial", action="store_false")
    a = p.parse_args(argv)
    if not 0 < a.kill_at_fraction < 1:
        p.error("--kill-at-fraction phải trong (0, 1)")

    run_id = a.run_id or common.new_run_id("fault_tolerance-consumer")
    common.log(f"chịu lỗi consumer {run_id} ({'chạy thử' if a.trial else 'CHÍNH THỨC'})")
    try:
        h.require_no_spark_apps()
    except RuntimeError as e:
        common.log(f"LỖI: {e}")
        return 2

    config = {
        "scenario": "kill -9 driver streaming, chạy lại cùng checkpoint",
        "rate": a.rate, "seconds": a.seconds, "downtime_seconds": a.downtime,
        "kill_at_fraction": a.kill_at_fraction, "trigger": a.trigger,
        "trigger_seconds": sl.trigger_seconds(a.trigger),
        "group": None if a.symbols else a.group, "symbols": a.symbols,
        "hdfs_base": f"/bench/fault_tolerance/{run_id}/consumer",
        "starting_offsets": "earliest (topic riêng)",
        "down_window": "produced_ts trong [lúc kill, lúc batch đầu của lần chạy lại bắt đầu]",
    }  # fmt: skip
    try:
        res = run(a, run_id)
    except Exception as e:  # noqa: BLE001 - vẫn ghi kết quả lỗi
        common.log(f"LỖI: {e}")
        first = str(e).splitlines()[0] if str(e) else type(e).__name__
        jpath, _ = common.write_results(
            SUITE, run_id, [], config, trial=a.trial, notes=[f"lỗi: {first}"],
            details={"error": str(e)},
        )  # fmt: skip
        cleanup_consumer(a, run_id, jpath, ok=False)
        return 1
    notes = [res["verdict"]]
    if res.get("unmatched_records"):
        notes.append(f"{res['unmatched_records']} bản ghi không gán được batch (latency thiếu)")
    if res["recovery"].get("catch_up_ms") is None:
        notes.append("không xác định được lúc bắt kịp (không có tồn đọng khi chạy lại?)")
    jpath, _ = common.write_results(SUITE, run_id, fault_rows(res), config, trial=a.trial,
                                    notes=notes, details=res)  # fmt: skip
    cleanup_consumer(a, run_id, jpath, ok=bool(res.get("drained")))
    return 0 if res.get("drained") else 1


if __name__ == "__main__":
    sys.exit(main())
