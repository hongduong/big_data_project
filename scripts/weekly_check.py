"""Phần tóm tắt của scripts/weekly_check.sh (chỉ dùng thư viện chuẩn, chạy trên host).

Đọc log cron, log realtime và đầu ra của `make health`, `make counts`, `hdfs dfsadmin -report`,
`df`; so số dòng với lần kiểm trước; in bảng ngắn. Mã thoát 1 nếu có cảnh báo.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
from pathlib import Path

DISK_WARN_PCT = 80
# Dòng log của stocklake.common.http khi nguồn chặn: "... bị chặn (HTTP 403)".
BLOCKED = re.compile(r"\[(\w+)\] GET .*\(HTTP (403|429)\)")


def summarize_daily(text: str) -> dict:
    """Mã thoát (suy từ dòng kết của daily_pipeline.sh), giờ xong, 429/403, DQ của một log."""
    code, note = None, "không có dòng kết: đang chạy hoặc bị ngắt"
    end = ""
    blocked: dict[str, int] = {}
    dq = {}
    for line in text.splitlines():
        if m := BLOCKED.search(line):
            key = f"{m[1]} {m[2]}"
            blocked[key] = blocked.get(key, 0) + 1
        elif line.startswith('{"run_id": "dq-'):
            try:
                d = json.loads(line)
            except ValueError:
                continue
            checks = [r for r in d.get("results", []) if r.get("threshold") is not None]
            kind = "intraday" if d["run_id"].startswith("dq-intraday") else "tables"
            dq[kind] = (sum(bool(r["passed"]) for r in checks), len(checks))
        elif m := re.search(r"^(\S+ \S+) (== pipeline ngày xong|LỖI ở bước|TỪ CHỐI)(.*)", line):
            if m[2] == "TỪ CHỐI":
                code, note = (3 if "lượt pipeline khác" in m[3] else 4), "từ chối chạy"
            elif m[2] == "LỖI ở bước":
                if "các bước sau không chạy" not in m[3]:
                    continue  # bước tải lỗi, pipeline vẫn chạy tiếp
                rc = re.search(r"\(mã (\d+)\)", m[3])
                code, note = (int(rc[1]) if rc else 1), "dừng ở bước" + m[3].split("(")[0]
            else:
                failed = m[3].partition("bước tải lỗi:")[2].strip()
                code, note = (5, f"bước tải lỗi: {failed}") if failed else (0, "")
            end = m[1][11:]
    return {"code": code, "note": note, "end": end, "blocked": blocked, "dq": dq}


def summarize_realtime(text: str) -> dict:
    polls = re.findall(r"Intraday poll: gửi (\d+), giao (\d+), lỗi (\d+)", text)
    return {
        "polls": len(polls),
        "delivered": sum(int(p[1]) for p in polls),
        "errors": sum(int(p[2]) for p in polls),
        "blocked": len(BLOCKED.findall(text)),
    }


def compare_counts(now: dict, prev: dict | None) -> tuple[list[tuple], list[str]]:
    """Dòng bảng (tên, trước, nay, ngày cuối) và cảnh báo khi bảng giảm, mất hoặc đọc lỗi."""
    old = {f"{t['layer']}.{t['table']}": t.get("rows") for t in (prev or {}).get("tables", [])}
    rows, warns = [], []
    seen = set()
    for t in now.get("tables", []):
        name = f"{t['layer']}.{t['table']}"
        seen.add(name)
        n, before = t.get("rows"), old.get(name)
        rows.append((name, before, n, str(t.get("last") or "")[:10]))
        if n is not None and before is not None and n < before:
            warns.append(f"{name} GIẢM {before:,} -> {n:,} ({n - before:,} dòng)")
    warns += [f"{name} có ở lần trước, nay không đọc được" for name in old if name not in seen]
    warns += [f"make counts báo lỗi: {e}" for e in now.get("errors", [])]
    return rows, warns


def last_json(text: str) -> dict | None:
    for line in reversed(text.splitlines()):
        if line.startswith('{"') and '"tables"' in line:
            try:
                return json.loads(line)
            except ValueError:
                return None
    return None


def previous_counts(log_dir: Path, baseline_dir: Path) -> tuple[str, dict | None]:
    """Lần kiểm trước trong log_dir; chưa có thì lấy file counts mới nhất đã commit."""
    for folder in (log_dir, baseline_dir):
        for path in sorted(folder.glob("counts_*.json"), reverse=True):
            try:
                return path.name, json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
    return "", None


def read(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def cron_section(cron_dir: Path, realtime_dir: Path, now: dt.datetime, days: int):
    lines, warns = [], []
    # Ngày trước log đầu tiên là trước khi cài cron: không tính là thiếu lượt.
    first = min((p.name[6:14] for p in cron_dir.glob("daily_*.log")), default="")
    window = [now.date() - dt.timedelta(days=i) for i in range(days - 1, -1, -1)]
    for day in window:
        logs = sorted(cron_dir.glob(f"daily_{day:%Y%m%d}_*.log"))
        for path in logs:
            s = summarize_daily(read(path))
            blocked = ", ".join(f"{k} x{v}" for k, v in s["blocked"].items()) or "0"
            dq = " ".join(f"{k} {a}/{b}" for k, (a, b) in s["dq"].items()) or "-"
            code = "?" if s["code"] is None else s["code"]
            start = path.stem[-6:]
            lines.append(
                f"  {day} {start[:2]}:{start[2:4]} -> {s['end'][:5] or '?':5}  mã {code}"
                f"  429/403: {blocked}  DQ: {dq}  {s['note']}".rstrip()
            )
            if s["code"] != 0:
                warns.append(f"pipeline {day}: mã {code} ({s['note']})")
            if s["blocked"]:
                warns.append(f"pipeline {day}: nguồn chặn {blocked}")
            warns += [f"DQ {k} {day}: đạt {a}/{b}" for k, (a, b) in s["dq"].items() if a < b]
        due = f"{day:%Y%m%d}" >= first and (day < now.date() or now.hour >= 19)
        if not logs and day.isoweekday() <= 5 and due:
            lines.append(f"  {day} KHÔNG CÓ LƯỢT (PC hoặc cron tắt?)")
            warns.append(f"pipeline {day}: không có lượt chạy")
        rt = read(realtime_dir / f"{day}.log")
        if rt:
            r = summarize_realtime(rt)
            lines.append(
                f"  {day} realtime: {r['polls']} lượt poll, {r['delivered']:,} nến,"
                f" lỗi giao {r['errors']}, 429/403: {r['blocked']}"
            )
            if r["errors"] or r["blocked"]:
                warns.append(f"realtime {day}: lỗi giao {r['errors']}, 429/403 {r['blocked']}")
    # Lần cuối cụm được bật lại sau khi PC khởi động (@reboot).
    boot = [ln for ln in read(cron_dir / "reboot.log").splitlines() if ln.startswith("HEALTH:")]
    if boot:
        lines.append(f"  @reboot: {len(boot)} lần có kết quả, lần cuối {boot[-1]}")
        if boot[-1] != "HEALTH: OK":
            warns.append("lần @reboot gần nhất: cụm không đạt health (xem cron/reboot.log)")
    if "SinkCheckpointMismatch" in read(realtime_dir / "cron.log"):
        warns.append("realtime/cron.log có SinkCheckpointMismatch: dừng, không xoá checkpoint")
    return lines, warns


def disk_section(hdfs: str, df: str):
    lines, warns = [], []

    def field(name):
        m = re.search(rf"^{re.escape(name)}: *(\d+)", hdfs, re.M)
        return int(m[1]) if m else None

    used, left = field("DFS Used"), field("DFS Remaining")
    if used is None or left is None:
        warns.append("không đọc được dung lượng HDFS")
    else:
        pct = 100 * used / max(used + left, 1)
        lines.append(f"  HDFS: dùng {used / 1e9:.2f}GB, còn {left / 1e9:.0f}GB ({pct:.1f}%)")
        if pct >= DISK_WARN_PCT:
            warns.append(f"HDFS đã dùng {pct:.0f}%")
        for name in ("Missing blocks", "Under replicated blocks"):
            m = re.search(rf"^\s*{name}: *(\d+)", hdfs, re.M)
            if m and int(m[1]):
                warns.append(f"HDFS {name}: {m[1]}")
    parts = df.splitlines()[-1].split() if df.strip() else []
    if len(parts) >= 5 and parts[4].endswith("%"):
        lines.append(
            f"  Đĩa host: dùng {int(parts[2]) / 1048576:.0f}GiB,"
            f" còn {int(parts[3]) / 1048576:.0f}GiB ({parts[4]})"
        )
        if int(parts[4][:-1]) >= DISK_WARN_PCT:
            warns.append(f"đĩa host đã dùng {parts[4]}")
    else:
        warns.append("không đọc được dung lượng đĩa host")
    return lines, warns


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    for name in ("work-dir", "log-dir", "cron-dir", "realtime-dir", "baseline-dir"):
        ap.add_argument(f"--{name}", type=Path, required=True)
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--now", help="YYYY-MM-DD HH:MM (dùng khi test)")
    a = ap.parse_args(argv)
    now = dt.datetime.strptime(a.now, "%Y-%m-%d %H:%M") if a.now else dt.datetime.now()
    warns: list[str] = []

    print(f"== kiểm hằng tuần {now:%Y-%m-%d %H:%M}")
    health = read(a.work_dir / "health.txt")
    if read(a.work_dir / "health.rc").strip() == "0":
        print("Cụm: HEALTH: OK")
    else:
        print("Cụm: HEALTH: FAIL")
        print("\n".join(f"  {ln}" for ln in health.splitlines()[-20:]))
        warns.append("make health không đạt")

    print(f"Log cron {a.days} ngày:")
    lines, w = cron_section(a.cron_dir, a.realtime_dir, now, a.days)
    print("\n".join(lines) or "  (không có log)")
    warns += w

    counts = last_json(read(a.work_dir / "counts.txt"))
    if counts is None or read(a.work_dir / "counts.rc").strip() != "0":
        warns.append("make counts lỗi, không so được số dòng")
        print("\n".join(f"  {ln}" for ln in read(a.work_dir / "counts.txt").splitlines()[-10:]))
    if counts is not None:
        prev_name, prev = previous_counts(a.log_dir, a.baseline_dir)
        rows, w = compare_counts(counts, prev)
        warns += w
        print(f"Số dòng (so với {prev_name or 'chưa có lần trước'}):")
        print(f"  {'bảng':<32}{'trước':>12}{'nay':>12}{'đổi':>10}  ngày cuối")
        for name, before, n, last in rows:
            diff = "-" if before is None or n is None else f"{n - before:+,}"
            old = "-" if before is None else f"{before:,}"
            new = "-" if n is None else f"{n:,}"
            print(f"  {name:<32}{old:>12}{new:>12}{diff:>10}  {last}")
        out = a.log_dir / f"counts_{now:%Y%m%d_%H%M%S}.json"
        out.write_text(json.dumps(counts, ensure_ascii=False) + "\n", encoding="utf-8")

    print("Dung lượng:")
    lines, w = disk_section(read(a.work_dir / "hdfs.txt"), read(a.work_dir / "df.txt"))
    print("\n".join(lines))
    warns += w

    print(f"KẾT QUẢ: {len(warns)} cảnh báo" if warns else "KẾT QUẢ: OK, không có cảnh báo")
    for msg in warns:
        print(f"  CẢNH BÁO: {msg}")
    return 1 if warns else 0


if __name__ == "__main__":
    sys.exit(main())
