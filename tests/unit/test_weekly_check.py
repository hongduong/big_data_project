"""Kiểm hằng tuần: phần tóm tắt scripts/weekly_check.py (không cần cụm)."""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("weekly_check", REPO / "scripts" / "weekly_check.py")
wc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(wc)

OK_LOG = "2026-12-22 18:34:42 == pipeline ngày xong\n"
SOFT_LOG = (
    "2026-12-21 11:17:34,545Z ERROR stocklake.common.http: [fred] GET x bị chặn (HTTP 403)\n"
    "2026-12-21 11:17:34,546Z ERROR stocklake.x: [macro_daily] fred bị chặn: HTTP 403\n"
    "2026-12-21 18:17:34 LỖI ở bước 'ingest-macro' (mã 2); vẫn chạy tiếp, xem JSON\n"
    "2026-12-21 18:24:08 == pipeline ngày xong, có bước tải lỗi: ingest-macro\n"
)
HDFS = "DFS Remaining: 900 (900 B)\nDFS Used: 100 (100 B)\n\tMissing blocks: 0\n"
DF = "Filesystem 1024-blocks Used Available Capacity Mounted\n/dev/x 100 16 84 16% /\n"


def _counts(**rows):
    tables = [
        {"layer": "clean", "table": k, "rows": v, "last": "2026-12-22"} for k, v in rows.items()
    ]
    return {"ts": "t", "tables": tables, "errors": []}


def test_ma_thoat_suy_tu_dong_ket():
    assert wc.summarize_daily(OK_LOG)["code"] == 0
    soft = wc.summarize_daily(SOFT_LOG)
    assert (soft["code"], soft["blocked"]) == (5, {"fred 403": 1})
    hard = "2026-12-21 18:09:00 LỖI ở bước 'etl-clean' (mã 7); dừng, các bước sau không chạy\n"
    assert wc.summarize_daily(hard)["code"] == 7
    assert (
        wc.summarize_daily("2026-12-21 18:00:00 TỪ CHỐI: đang có lượt pipeline khác")["code"] == 3
    )
    assert wc.summarize_daily("2026-12-21 10:00:00 TỪ CHỐI: đang trong giờ giao dịch")["code"] == 4
    assert wc.summarize_daily("2026-12-21 18:00:00 BẮT ĐẦU health")["code"] is None
    # số 403 trong JSON số dòng không phải lỗi nguồn
    assert wc.summarize_daily('{"rows": 403, "n": 429}\n' + OK_LOG)["blocked"] == {}


def test_dq_dem_kiem_co_nguong():
    d = {"run_id": "dq-intraday-x", "results": [
        {"threshold": 0, "passed": False}, {"threshold": 1, "passed": True},
        {"threshold": None, "passed": True}]}  # fmt: skip
    assert wc.summarize_daily(json.dumps(d))["dq"] == {"intraday": (1, 2)}


def test_so_dong_giam_hoac_mat_bang_thi_canh_bao():
    rows, warns = wc.compare_counts(_counts(a=9, b=5), _counts(a=10, b=5, c=1))
    assert [r[:3] for r in rows] == [("clean.a", 10, 9), ("clean.b", 5, 5)]
    assert len(warns) == 2 and "clean.a GIẢM 10 -> 9" in warns[0] and "clean.c" in warns[1]
    assert wc.compare_counts(_counts(a=1), None)[1] == []


def _run(tmp_path, counts, now="2026-12-22 20:00"):
    dirs = {n: tmp_path / n for n in ("work", "log", "cron", "realtime", "baseline")}
    for d in dirs.values():
        d.mkdir(exist_ok=True)
    w = dirs["work"]
    for name, text in {"health.txt": "HEALTH: OK", "health.rc": "0", "counts.rc": "0",
                       "counts.txt": "== x\n" + json.dumps(counts), "hdfs.txt": HDFS,
                       "df.txt": DF}.items():  # fmt: skip
        (w / name).write_text(text, encoding="utf-8")
    (dirs["cron"] / "daily_20261222_180001.log").write_text(OK_LOG, encoding="utf-8")
    args = [x for n, d in dirs.items() for x in (f"--{n}-dir", str(d))]
    return wc.main([*args, "--days", "1", "--now", now])


def test_main_luu_moc_va_so_voi_lan_truoc(tmp_path, capsys):
    assert _run(tmp_path, _counts(a=10)) == 0
    assert "KẾT QUẢ: OK" in capsys.readouterr().out
    assert _run(tmp_path, _counts(a=8), now="2026-12-22 21:00") == 1
    out = capsys.readouterr().out
    assert "counts_20261222_200000.json" in out and "clean.a GIẢM 10 -> 8" in out
    # ngày thứ 4 không có log pipeline
    assert _run(tmp_path, _counts(a=8), now="2026-12-23 20:00") == 1
    assert "2026-12-23: không có lượt chạy" in capsys.readouterr().out


def test_ngay_truoc_khi_cai_cron_khong_tinh_la_thieu(tmp_path):
    (tmp_path / "daily_20261221_180001.log").write_text(OK_LOG, encoding="utf-8")
    now = dt.datetime(2026, 12, 23, 20, 0)
    warns = wc.cron_section(tmp_path, tmp_path, now, 7)[1]
    assert warns == [f"pipeline 2026-12-{d}: không có lượt chạy" for d in (22, 23)]


def test_dung_luong_day():
    lines, warns = wc.disk_section(HDFS, DF.replace("16%", "91%"))
    assert len(lines) == 2 and warns == ["đĩa host đã dùng 91%"]
    assert len(wc.disk_section("", "")[1]) == 2
