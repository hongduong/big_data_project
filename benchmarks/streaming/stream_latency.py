"""Hàm thuần (chỉ stdlib) của benchmark streaming: phân vị latency, gán batch, chọn tập phát lại.

Dùng chung cho orchestrator trên host (`run.py`, `fault_tolerance/consumer.py`, Python 3.14) và
job Spark `latency_job.py` trong spark-driver (Python 3.10+), nên không import gì ngoài stdlib.

Định nghĩa latency (Planning 5b): latency của một bản ghi = thời điểm commit của micro-batch chứa
nó − `produced_ts`; commit = `trigger_start_ms + trigger_execution_ms` do listener ghi
(`MetricsRecorder` trong `stocklake.streaming.sinks.kafka_to_raw`). Phân vị tính đúng (nearest
rank) trên toàn bộ bản ghi, từ histogram theo mili giây.

Gán bản ghi vào batch: mỗi bản ghi raw có `spark_batch_ts` = `batchTimestampMs` của batch (cố định
trong batch, ghi trong checkpoint `offsets/<batch_id>`). Ưu tiên khớp đúng theo offset log; batch
chạy lại sau khi driver chết giữ nguyên `batchTimestampMs` cũ nên vẫn khớp đúng batch_id. Không có
offset log (đã bị dọn sau 100 batch) thì gán theo thời gian: batch có trigger_start ≤ t ≤ commit.
Listener không kịp ghi (driver bị kill ngay sau commit) thì commit lấy từ mtime `commits/<id>`.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

# Số nến trung bình một mã một ngày đo được: VN30 20 ngày = 130.269 bản tin / 30 mã ≈ 217.
# Lấy thấp hơn một chút để số ngày ước lượng dư, `--max-messages` cắt đúng số cần.
BARS_PER_SYMBOL_DAY = 200
GROUP_SIZES = {"sample": 10, "vn30": 30}
QUANTILES = (0.5, 0.95, 0.99)


# ----------------------------------------------------------------- phân vị


def percentile_nearest_rank(hist: Iterable[tuple[int, int]], q: float) -> int | None:
    """Phân vị q (0 < q ≤ 1) kiểu nearest rank trên histogram [(giá trị, số lần)].

    = giá trị nhỏ nhất v sao cho số bản ghi ≤ v đạt ceil(q × N). Histogram rỗng -> None.
    """
    if not 0 < q <= 1:
        raise ValueError("q phải trong (0, 1]")
    items = sorted((int(v), int(c)) for v, c in hist if int(c) > 0)
    n = sum(c for _, c in items)
    if n == 0:
        return None
    rank = max(1, math.ceil(q * n))
    seen = 0
    for v, c in items:
        seen += c
        if seen >= rank:
            return v
    return items[-1][0]


def latency_summary(hist_ms: Iterable[tuple[int, int]]) -> dict[str, Any]:
    """Tóm tắt histogram latency (ms) -> giây: records, p50, p95, p99, max, mean, min."""
    items = [(int(v), int(c)) for v, c in hist_ms if int(c) > 0]
    n = sum(c for _, c in items)
    if n == 0:
        return {"records": 0, "p50": None, "p95": None, "p99": None, "max": None, "mean": None,
                "min": None}  # fmt: skip
    out: dict[str, Any] = {"records": n}
    for q in QUANTILES:
        out[f"p{round(q * 100)}"] = percentile_nearest_rank(items, q) / 1000.0
    out["max"] = max(v for v, _ in items) / 1000.0
    out["min"] = min(v for v, _ in items) / 1000.0
    out["mean"] = round(sum(v * c for v, c in items) / n / 1000.0, 3)
    return out


def median(values: Sequence[float]) -> float | None:
    xs = sorted(values)
    if not xs:
        return None
    mid = len(xs) // 2
    return float(xs[mid]) if len(xs) % 2 else (xs[mid - 1] + xs[mid]) / 2.0


# ----------------------------------------------------------------- metrics listener


def parse_metrics_lines(text: str) -> list[dict[str, Any]]:
    """Nội dung file metrics JSON Lines của job streaming -> danh sách dict (bỏ dòng hỏng)."""
    out = []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            out.append(json.loads(line))
        except ValueError:
            continue
    return out


def consumed_offsets(metrics: Iterable[Mapping[str, Any]]) -> int:
    """Tổng offset lớn nhất đã đọc tới (topic riêng bắt đầu từ 0 => = số bản tin đã đọc).

    Dòng metrics cũ không có `end_offset_total` thì cộng `num_input_rows` (chỉ đúng cho một lần
    chạy không bị dừng giữa chừng).
    """
    ms = list(metrics)
    ends = [int(m["end_offset_total"]) for m in ms if m.get("end_offset_total") is not None]
    if ends:
        return max(ends)
    return sum(int(m.get("num_input_rows") or 0) for m in ms)


def batch_stats(metrics: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Số micro-batch có dữ liệu, tổng dòng, thời lượng batch trung vị (giây, batch có dữ liệu)."""
    data = [m for m in metrics if int(m.get("num_input_rows") or 0) > 0]
    durs = [m["trigger_execution_ms"] / 1000.0 for m in data if m.get("trigger_execution_ms")]
    return {
        "data_batches": len(data),
        "input_rows": sum(int(m["num_input_rows"]) for m in data),
        "batch_duration_median_seconds": median(durs),
        "batch_duration_max_seconds": max(durs) if durs else None,
    }


# ----------------------------------------------------------------- checkpoint + gán batch


def parse_offset_log(name: str, text: str) -> tuple[int, int] | None:
    """File `<chk>/offsets/<batch_id>` -> (batch_id, batchTimestampMs); không đọc được -> None.

    Nội dung: dòng 1 `v1`, dòng 2 metadata JSON có `batchTimestampMs`, các dòng sau là offset.
    """
    base = name.rstrip("/").rsplit("/", 1)[-1]
    if not base.isdigit():
        return None
    lines = text.splitlines()
    if len(lines) < 2:
        return None
    try:
        meta = json.loads(lines[1])
    except ValueError:
        return None
    ts = meta.get("batchTimestampMs") if isinstance(meta, Mapping) else None
    return (int(base), int(ts)) if ts is not None else None


def batch_commit_table(
    offset_ts: Mapping[int, int],
    metrics: Iterable[Mapping[str, Any]],
    commit_mtimes: Mapping[int, int] | None = None,
) -> dict[int, dict[str, Any]]:
    """batchTimestampMs -> {batch_id, trigger_start_ms, commit_ms, commit_source}.

    commit_source: `listener` (Planning 5b) hoặc `checkpoint` (mtime commits/<id>, khi listener
    không kịp ghi). Cùng batch_id có nhiều dòng (hai lần chạy) thì lấy commit sớm nhất.
    """
    by_id: dict[int, Mapping[str, Any]] = {}
    for m in metrics:
        bid, commit = m.get("batch_id"), m.get("commit_ms")
        if bid is None or commit is None:
            continue
        cur = by_id.get(int(bid))
        if cur is None or commit < cur["commit_ms"]:
            by_id[int(bid)] = m
    commit_mtimes = commit_mtimes or {}
    out: dict[int, dict[str, Any]] = {}
    for bid, ts in offset_ts.items():
        m = by_id.get(bid)
        if m is not None:
            entry = {"batch_id": bid, "trigger_start_ms": m.get("trigger_start_ms"),
                     "commit_ms": int(m["commit_ms"]), "commit_source": "listener"}  # fmt: skip
        elif bid in commit_mtimes:
            commit = int(commit_mtimes[bid])
            entry = {"batch_id": bid, "trigger_start_ms": None, "commit_ms": commit,
                     "commit_source": "checkpoint"}  # fmt: skip
        else:
            continue
        out[int(ts)] = entry
    return out


def assign_commits(
    batch_ts_values: Iterable[int],
    table: Mapping[int, Mapping[str, Any]],
    metrics: Iterable[Mapping[str, Any]],
) -> dict[int, dict[str, Any]]:
    """Mỗi giá trị spark_batch_ts (ms) -> batch + commit; không gán được thì vắng mặt.

    Khớp đúng theo bảng offset log trước; còn lại gán theo thời gian (batch có trigger_start
    muộn nhất mà trigger_start ≤ t ≤ commit), commit_source thêm hậu tố `-by-time`.
    """
    windows = sorted(
        (int(m["trigger_start_ms"]), int(m["commit_ms"]), m.get("batch_id"))
        for m in metrics
        if m.get("trigger_start_ms") is not None and m.get("commit_ms") is not None
    )
    out: dict[int, dict[str, Any]] = {}
    for t in batch_ts_values:
        t = int(t)
        if t in table:
            out[t] = dict(table[t])
            continue
        best = None
        for start, commit, bid in windows:
            if start <= t <= commit:
                best = (start, commit, bid)
        if best is not None:
            out[t] = {"batch_id": best[2], "trigger_start_ms": best[0], "commit_ms": best[1],
                      "commit_source": "listener-by-time"}  # fmt: skip
    return out


# ----------------------------------------------------------------- chọn tập phát lại


def symbols_count(group: str, symbols: Sequence[str] | None = None) -> int:
    if symbols:
        return len(symbols)
    if group not in GROUP_SIZES:
        raise ValueError(f"group không hợp lệ: {group!r} ({'|'.join(GROUP_SIZES)})")
    return GROUP_SIZES[group]


def plan_replay(
    rate: float,
    seconds: float,
    n_symbols: int,
    bars_per_symbol_day: int = BARS_PER_SYMBOL_DAY,
    margin_days: int = 1,
) -> dict[str, int]:
    """Số bản tin cần (= rate × seconds) và số ngày giao dịch gần nhất đủ để có chừng ấy bản tin.

    Replay gửi `--max-messages` = messages nên ngày dư chỉ tốn thêm thời gian đọc lịch sử.
    """
    if rate <= 0 or seconds <= 0 or n_symbols <= 0 or bars_per_symbol_day <= 0:
        raise ValueError("rate, seconds, n_symbols, bars_per_symbol_day phải > 0")
    messages = max(1, round(rate * seconds))
    days = math.ceil(messages / (n_symbols * bars_per_symbol_day)) + margin_days
    return {"messages": messages, "days": days}


def trigger_seconds(trigger: str) -> float:
    """'10 seconds' / '500 milliseconds' / '1 minute' -> giây."""
    parts = trigger.strip().lower().split()
    if len(parts) != 2:
        raise ValueError(f"trigger không hiểu được: {trigger!r}")
    n, unit = float(parts[0]), parts[1]
    factors = {"millisecond": 0.001, "ms": 0.001, "second": 1.0, "sec": 1.0, "s": 1.0,
               "minute": 60.0, "min": 60.0}  # fmt: skip
    if unit not in factors and unit.endswith("s"):
        unit = unit[:-1]
    if unit not in factors:
        raise ValueError(f"đơn vị trigger không hiểu được: {trigger!r}")
    return n * factors[unit]


# ----------------------------------------------------------------- phục hồi sau khi kill consumer


def catch_up_commit_ms(
    batches: Iterable[Mapping[str, Any]], first_post_batch_id: int, resume_ms: int
) -> int | None:
    """Thời điểm job khởi động lại đã xử lý xong phần tồn đọng.

    Tồn đọng = bản tin gửi trước `resume_ms` (lúc batch đầu tiên của lần chạy lại bắt đầu) mà
    lần chạy trước chưa commit. `batches`: thống kê theo batch ở đầu ra (batch_id, commit_ms,
    min_produced_ms). Bắt kịp = commit muộn nhất trong các batch của lần chạy lại (batch_id ≥
    `first_post_batch_id`) có chứa bản tin gửi trước `resume_ms`. Không có batch nào như vậy
    (không có tồn đọng) -> None.
    """
    commits = [
        int(b["commit_ms"])
        for b in batches
        if b.get("batch_id") is not None
        and int(b["batch_id"]) >= first_post_batch_id
        and b.get("commit_ms") is not None
        and b.get("min_produced_ms") is not None
        and int(b["min_produced_ms"]) <= resume_ms
    ]
    return max(commits) if commits else None


def fault_verdict(sent: int, distinct: int, total: int, drained: bool) -> str:
    """Kết luận từ số đo (không giả định): mất / trùng bản ghi ở đầu ra."""
    lost, dup = sent - distinct, total - distinct
    tail = "" if drained else " (CHÚ Ý: hết hạn chờ trước khi job đọc hết topic)"
    if lost > 0:
        return f"MẤT {lost} bản ghi ({dup} bản trùng): không đạt at-least-once{tail}"
    if lost < 0:
        return f"Đầu ra có {-lost} bản ghi phân biệt NHIỀU hơn số đã gửi: cần kiểm lại{tail}"
    if dup > 0:
        return f"Không mất bản ghi, có {dup} bản trùng: at-least-once{tail}"
    return (
        "Không mất, không trùng bản ghi ở đầu ra: exactly-once vào file sink "
        f"(checkpoint + _spark_metadata), nên cũng thoả at-least-once{tail}"
    )
