"""Benchmark streaming: latency đầu-cuối p50/p95 ở nhiều tốc độ phát lại (chạy TRÊN HOST).

`make bench-streaming` = `python3 benchmarks/streaming/run.py`. Mỗi tốc độ:

1. kiểm không có ứng dụng Spark nào khác đang chạy (quy ước nhóm);
2. tạo topic Kafka riêng `bench-<run_id>-r<rate>` (6 partition, mặc định không xoá sau khi đo);
3. khởi động `intraday_to_raw.py` chạy liên tục (processingTime `--trigger`) ở nền với đầu ra
   `/bench/streaming/<run_id>/rate=<r>/out`, checkpoint `.../chk`, topic riêng, startingOffsets
   earliest; chờ batch đầu tiên (query + executor sẵn sàng) rồi chờ thêm `--warmup` giây;
4. phát lại đúng rate × seconds bản tin (`--max-messages`) từ `--days` ngày VN30 gần nhất;
5. chờ job đọc + commit hết (offset cuối = số đã gửi) hoặc hết `--drain-timeout`;
6. dừng job sạch (SIGTERM), chạy `latency_job.py` tính latency theo `replay_run_id`;
7. ghi dung lượng `/bench/streaming/<run_id>/rate=<r>` (mặc định không xoá gì).

`--cleanup` (sau khi đã ghi kết quả, chỉ khi mọi tốc độ thành công trừ khi có
`--cleanup-on-failure`): xoá `/bench/streaming/<run_id>`, các topic `bench-<run_id>-r<rate>` và
thư mục metrics `/tmp/stocklake-bench/<run_id>` trong spark-driver.

Kết quả: `benchmarks/results/streaming_<run_id>.json` + `.csv` (common.write_results).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
for _p in (HERE.parent, HERE):  # benchmarks/ (common) và benchmarks/streaming/
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import common  # noqa: E402
import stream_harness as h  # noqa: E402
import stream_latency as sl  # noqa: E402

SUITE = "streaming"
DEFAULT_RATES = "500,2000,5000,10000"
LATENCY_DEFINITION = (
    "latency một bản ghi = commit của micro-batch chứa nó (trigger_start + triggerExecution, "
    "StreamingQueryListener) − produced_ts; phân vị nearest-rank trên toàn bộ bản ghi"
)
STREAM_CONF_NOTE = "spark.cores.max=2, spark.sql.shuffle.partitions=2 (STREAM_CONF của job)"


def parse_rates(text: str) -> list[int]:
    rates = [int(float(x)) for x in text.split(",") if x.strip()]
    if not rates or any(r <= 0 for r in rates):
        raise ValueError(f"--rates không hợp lệ: {text!r}")
    return rates


def parse_symbols(text: str) -> list[str]:
    return [x.strip().upper() for x in text.split(",") if x.strip()]


def rate_rows(case: str, res: dict[str, Any]) -> list[dict[str, Any]]:
    """Dòng kết quả (common.row) của một tốc độ từ dict kết quả `run_rate`."""
    lat = res.get("latency") or {}
    rows = [
        common.row(case, "latency_p50_seconds", lat.get("p50"), "s"),
        common.row(case, "latency_p95_seconds", lat.get("p95"), "s"),
        common.row(case, "latency_p99_seconds", lat.get("p99"), "s"),
        common.row(case, "latency_max_seconds", lat.get("max"), "s"),
        common.row(case, "latency_mean_seconds", lat.get("mean"), "s"),
        common.row(case, "target_rate", res.get("target_rate"), "msg/s"),
        common.row(case, "achieved_rate", res.get("achieved_rate"), "msg/s"),
        common.row(case, "sent", res.get("sent"), "messages"),
        common.row(case, "records", res.get("records"), "records"),
        common.row(case, "records_total", res.get("records_total"), "records"),
        common.row(case, "unmatched_records", res.get("unmatched_records"), "records"),
        common.row(case, "micro_batches", res.get("micro_batches"), "batches"),
        common.row(case, "batch_duration_median_seconds", res.get("batch_median_s"), "s"),
        common.row(case, "batch_duration_max_seconds", res.get("batch_max_s"), "s"),
        common.row(case, "trigger_interval_seconds", res.get("trigger_seconds"), "s"),
        common.row(case, "drain_seconds", res.get("drain_seconds"), "s"),
        common.row(case, "output_bytes", res.get("output_bytes"), "bytes"),
    ]
    return rows


def rate_notes(case: str, res: dict[str, Any]) -> list[str]:
    """Cảnh báo rút ra từ số đo của một tốc độ."""
    notes = []
    target, achieved = res.get("target_rate") or 0, res.get("achieved_rate") or 0
    if target and achieved < 0.95 * target:
        notes.append(
            f"{case}: replay chỉ đạt {achieved:.0f} msg/giây (< 95% mục tiêu {target:.0f}); "
            "collector 0,5 CPU có thể là giới hạn"
        )
    if res.get("sent") is not None and res.get("planned_messages") is not None:
        if res["sent"] < res["planned_messages"]:
            notes.append(
                f"{case}: chỉ gửi {res['sent']} / {res['planned_messages']} bản tin "
                "(lịch sử không đủ ngày, tăng --days-extra hoặc đổi --group/--symbols)"
            )
    if not res.get("drained", True):
        notes.append(f"{case}: hết hạn chờ trước khi job đọc hết topic, latency thiếu đuôi")
    if res.get("unmatched_records"):
        notes.append(f"{case}: {res['unmatched_records']} bản ghi không gán được batch")
    if res.get("records") is not None and res.get("sent") is not None:
        if res["records"] != res["sent"]:
            notes.append(f"{case}: bản ghi phân biệt {res['records']} khác số gửi {res['sent']}")
    if res.get("stop") and not res["stop"].get("clean"):
        notes.append(f"{case}: job streaming không dừng sạch ({res['stop']})")
    return notes


def run_rate(args: argparse.Namespace, run_id: str, rate: int) -> dict[str, Any]:
    """Đo một tốc độ; trả dict kết quả (kể cả chi tiết theo batch)."""
    case = f"rate={rate}"
    n_sym = sl.symbols_count(args.group, args.symbols)
    plan = sl.plan_replay(rate, args.seconds, n_sym, args.bars_per_day, args.days_extra)
    topic = h.topic_name(run_id, f"r{rate}")
    paths = h.stream_paths(f"/bench/streaming/{run_id}/rate={rate}", topic, f"{run_id}/rate={rate}")
    replay_run_id = f"{run_id}-r{rate}"
    common.log(f"== {case}: {plan['messages']} bản tin, {plan['days']} ngày, topic {topic}")

    h.require_no_spark_apps()
    h.create_topic(topic)
    job = h.StreamJob(paths, args.trigger, label=f"stream-r{rate}")
    replay = h.ReplayRun(
        h.replay_command(topic, replay_run_id, rate, plan["messages"], plan["days"],
                         args.group, args.symbols),
        label=f"replay-r{rate}",
    )  # fmt: skip
    out: dict[str, Any] = {
        "case": case, "topic": topic, "paths": vars(paths) | {"metrics_file": job.metrics_file},
        "replay_run_id": replay_run_id, "planned_messages": plan["messages"],
        "replay_days": plan["days"], "target_rate": rate,
        "trigger": args.trigger, "trigger_seconds": sl.trigger_seconds(args.trigger),
        "stream_log": str(job.log_path), "replay_log": str(replay.log_path),
    }  # fmt: skip
    try:
        job.start()
        out["ready_seconds"] = round(job.wait_ready(args.ready_timeout), 1)
        common.log(f"job sẵn sàng sau {out['ready_seconds']} giây; chờ thêm {args.warmup} giây")
        time.sleep(args.warmup)
        rep = replay.run(timeout=args.seconds * 4 + 600)
        out["replay"] = rep
        out["sent"] = int(rep["delivered"])
        out["achieved_rate"] = rep.get("achieved_rate")
        common.log(f"replay: gửi {rep['sent']}, giao {rep['delivered']}, "
                   f"đạt {rep.get('achieved_rate')} msg/giây")  # fmt: skip
        drained, drain_s = job.wait_consumed(out["sent"], args.drain_timeout)
        out["drained"], out["drain_seconds"] = drained, round(drain_s, 1)
        out["stop"] = job.stop()
    finally:
        replay.ensure_stopped()
        job.ensure_stopped()
    out["job_summary"] = job.summary()
    metrics = job.metrics()
    stats = sl.batch_stats(metrics)
    out["micro_batches"] = stats["data_batches"]
    out["batch_median_s"] = stats["batch_duration_median_seconds"]
    out["batch_max_s"] = stats["batch_duration_max_seconds"]
    out["metrics"] = metrics

    lat = h.run_latency_job(paths, replay_run_id, [job.metrics_file])
    out["latency"] = lat["latency"]
    out["records"] = lat["raw_distinct"]
    out["records_total"] = lat["raw_total"]
    out["unmatched_records"] = lat["unmatched_records"]
    out["latency_job"] = {k: v for k, v in lat.items() if k != "latency"}
    out["output_bytes"] = h.hdfs_du(paths.output)
    out["base_bytes"] = h.hdfs_du(paths.base)
    common.log(
        f"{case}: p50 {out['latency'].get('p50')} s, p95 {out['latency'].get('p95')} s, "
        f"{out['records']} bản ghi, {out['micro_batches']} batch"
    )
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--rates", default=DEFAULT_RATES, help="msg/giây, cách nhau dấu phẩy")
    p.add_argument("--seconds", type=float, default=60.0, help="Thời lượng phát lại mỗi tốc độ")
    p.add_argument("--trigger", default="10 seconds", help="processingTime của job streaming")
    p.add_argument("--group", choices=sorted(sl.GROUP_SIZES), default="vn30")
    p.add_argument("--symbols", type=parse_symbols, help="Danh sách mã (ghi đè --group)")
    p.add_argument("--bars-per-day", type=int, default=sl.BARS_PER_SYMBOL_DAY,
                   help="Ước lượng nến/mã/ngày để chọn số ngày phát lại")  # fmt: skip
    p.add_argument("--days-extra", type=int, default=1, help="Ngày dư khi chọn số ngày")
    p.add_argument("--ready-timeout", type=float, default=300.0)
    p.add_argument("--warmup", type=float, default=5.0, help="Chờ thêm sau batch đầu (giây)")
    p.add_argument("--drain-timeout", type=float, default=300.0)
    p.add_argument("--cooldown", type=float, default=10.0, help="Nghỉ giữa hai tốc độ (giây)")
    p.add_argument("--run-id", help="Mặc định streaming-<UTC ts>")
    common.add_cleanup_args(p)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--trial", dest="trial", action="store_true", default=True)
    mode.add_argument("--official", dest="trial", action="store_false")
    a = p.parse_args(argv)

    rates = parse_rates(a.rates)
    run_id = a.run_id or common.new_run_id(SUITE)
    common.log(f"benchmark streaming {run_id}: rates={rates}, {a.seconds:g} giây, "
               f"trigger {a.trigger!r}, {'chạy thử' if a.trial else 'CHÍNH THỨC'}")  # fmt: skip
    try:
        h.require_no_spark_apps()
    except RuntimeError as e:
        common.log(f"LỖI: {e}")
        return 2

    rows: list[dict[str, Any]] = []
    notes: list[str] = []
    details: dict[str, Any] = {}
    failed = False
    for i, rate in enumerate(rates):
        case = f"rate={rate}"
        if i:
            if not h.wait_no_spark_apps(120):
                common.log("ứng dụng Spark trước chưa rời master sau 120 giây")
            time.sleep(a.cooldown)
        try:
            res = run_rate(a, run_id, rate)
        except Exception as e:  # noqa: BLE001 - ghi lỗi rồi đo tốc độ kế tiếp
            failed = True
            common.log(f"LỖI {case}: {e}")
            details[case] = {"error": str(e)}
            notes.append(f"{case}: lỗi {str(e).splitlines()[0]}")
            continue
        details[case] = res
        rows += rate_rows(case, res)
        notes += rate_notes(case, res)

    config = {
        "rates": rates,
        "seconds": a.seconds,
        "trigger": a.trigger,
        "trigger_seconds": sl.trigger_seconds(a.trigger),
        "group": None if a.symbols else a.group,
        "symbols": a.symbols,
        "bars_per_symbol_day": a.bars_per_day,
        "warmup_seconds": a.warmup,
        "starting_offsets": "earliest (topic riêng mỗi tốc độ)",
        "hdfs_base": f"/bench/streaming/{run_id}",
        "stream_conf": STREAM_CONF_NOTE,
        "latency_definition": LATENCY_DEFINITION,
    }
    jpath, _ = common.write_results(
        SUITE, run_id, rows, config, trial=a.trial, notes=notes, details=details
    )
    for n in notes:
        common.log(f"ghi chú: {n}")
    common.cleanup_run(
        a,
        run_id,
        jpath,
        ok=not failed,
        hdfs=[f"/bench/streaming/{run_id}"],
        topics=[h.topic_name(run_id, f"r{r}") for r in rates],
        driver_tmp=[f"{h.DRIVER_TMP}/{run_id}"],
    )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
