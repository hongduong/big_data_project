"""Phần Python thuần của check close phút cuối ngày vs close nến ngày (chỉ đo)."""

import datetime as dt
import json

import pytest

from stocklake.dq.checks import intraday_close as ic
from stocklake.dq.notes import DqNotes, KnownPriceBasisDiff

D0 = dt.date(2026, 1, 5)


def day(i):
    return D0 + dt.timedelta(days=i)  # chỉ cần các ngày liên tiếp theo thứ tự


def series(ratios, start=0):
    """[(ngày, minute_close, daily_close)] với daily_close = 100 và minute_close = 100 * ratio."""
    return [(day(start + i), 100.0 * r, 100.0) for i, r in enumerate(ratios)]


def test_fixed_ratio_run():
    runs = ic.find_runs({"A": series([0.9646] * 7)})
    assert len(runs) == 1
    r = runs[0]
    assert (r.symbol, r.start, r.end, r.sessions) == ("A", day(0), day(6), 7)
    assert r.ratio == pytest.approx(0.9646)


def test_ratio_one_gives_nothing():
    by = {"A": series([1.0] * 30), "B": series([1.0005] * 30)}  # B: trong 0,1% nên không lệch
    assert ic.find_runs(by) == []
    assert ic.count_days(by) == (60, 0)


def test_noisy_ratios_give_no_run():
    # lệch nhưng mỗi ngày một giá trị, ngày kề nhau cách nhau > 0,1%
    noisy = [0.95, 1.03, 0.98, 1.05, 0.92, 1.04, 0.97, 1.02]
    assert ic.find_runs({"A": series(noisy)}) == []
    assert ic.count_days({"A": series(noisy)}) == (8, 8)


def test_jitter_within_tolerance_stays_one_run():
    runs = ic.find_runs({"A": series([0.9600, 0.9604, 0.9597, 0.9601, 0.9600, 0.9603])})
    assert [r.sessions for r in runs] == [6]
    assert runs[0].ratio == pytest.approx(0.96, abs=1e-4)


def test_run_broken_by_matching_day():
    ratios = [0.96] * 6 + [1.0] + [0.96] * 5
    runs = ic.find_runs({"A": series(ratios)})
    assert [(r.start, r.end, r.sessions) for r in runs] == [
        (day(0), day(5), 6),
        (day(7), day(11), 5),
    ]
    # ngày thứ 12 cũng khớp: run sau ngắn 4 phiên thì bị bỏ
    runs = ic.find_runs({"A": series([0.96] * 6 + [1.0] + [0.96] * 4)})
    assert [r.sessions for r in runs] == [6]


def test_two_runs_with_different_ratios_in_one_symbol():
    runs = ic.find_runs({"A": series([0.9] * 5 + [0.8] * 6)})
    assert [(r.sessions, round(r.ratio, 2), r.start) for r in runs] == [
        (5, 0.9, day(0)),
        (6, 0.8, day(5)),
    ]


def test_run_shorter_than_min_sessions():
    assert ic.find_runs({"A": series([0.96] * (ic.MIN_RUN_SESSIONS - 1))}) == []
    assert len(ic.find_runs({"A": series([0.96] * ic.MIN_RUN_SESSIONS)})) == 1
    assert len(ic.find_runs({"A": series([0.96] * 3)}, min_sessions=3)) == 1


def test_invalid_close_breaks_run_and_symbols_independent():
    rows = series([0.96] * 3) + [(day(3), 0.0, 100.0)] + series([0.96] * 3, start=4)
    assert ic.find_runs({"A": rows}) == []
    by = {"A": series([0.96] * 5), "B": series([1.1] * 5)}
    assert [(r.symbol, r.sessions) for r in ic.find_runs(by)] == [("A", 5), ("B", 5)]
    assert ic.count_days({"A": rows}) == (6, 6)


def test_greedy_median_is_deterministic():
    ratios = [0.96, 0.9605, 0.961, 0.9615, 0.962, 0.9625, 0.963]
    a = ic.find_runs({"A": series(ratios)})
    assert a == ic.find_runs({"A": series(ratios)})
    # trôi chậm: ngày cuối cách median quá 0,1% thì run đóng, không bị kéo dài mãi
    assert sum(r.sessions for r in a) <= len(ratios)


def notes_with(*diffs):
    return DqNotes(known_price_basis_diffs=diffs)


VBB = KnownPriceBasisDiff("VBB", None, dt.date(2026, 11, 6), 0.9646, "nen_ngay_chua_ap", "ghi chu")


def test_known_entry_matching_and_unexplained_count():
    n = notes_with(VBB)
    inside = ic.CloseRun("VBB", day(0), dt.date(2026, 11, 6), 8, 0.9647)
    assert ic.match_known(n, inside) is VBB
    # ngoài khoảng ngày / sai tỉ lệ / khác mã: không khớp
    assert ic.match_known(n, ic.CloseRun("VBB", day(0), dt.date(2026, 11, 9), 8, 0.9646)) is None
    assert ic.match_known(n, ic.CloseRun("VBB", day(0), dt.date(2026, 11, 6), 8, 0.9700)) is None
    assert ic.match_known(n, ic.CloseRun("XYZ", day(0), dt.date(2026, 11, 6), 8, 0.9646)) is None
    start_bound = KnownPriceBasisDiff("AAA", day(3), day(20), 0.5, "x")
    assert (
        ic.match_known(notes_with(start_bound), ic.CloseRun("AAA", day(2), day(9), 8, 0.5)) is None
    )
    assert ic.match_known(notes_with(start_bound), ic.CloseRun("AAA", day(3), day(9), 8, 0.5))


def test_summarize_close_metrics():
    ny = dt.date(2026, 10, 10)
    vbb = [(ny + dt.timedelta(days=i), 96.46, 100.0) for i in range(22)]  # 22 phiên, khớp mục
    by = {
        "VBB": vbb,
        "NEW": series([0.9] * 12),  # 12 phiên, chưa giải thích
        "NEW2": series([1.2] * 5),  # 5 phiên, chưa giải thích
        "OK": series([1.0] * 10),
    }
    res = {r.check_name: r for r in ic.summarize_close(by, notes_with(VBB), "rid")}
    assert {n: r.metric_value for n, r in res.items()} == {
        "intraday_close_days_compared": 49.0,
        "intraday_close_days_off": 39.0,
        "intraday_close_symbols_fixed_ratio_run": 3.0,
        "intraday_close_symbols_fixed_ratio_run_10": 2.0,
        "intraday_close_symbols_fixed_ratio_run_20": 1.0,
        "intraday_close_symbols_fixed_ratio_run_60": 0.0,
        "intraday_close_symbols_fixed_ratio_run_unexplained": 2.0,
    }
    un = res.pop("intraday_close_symbols_fixed_ratio_run_unexplained")
    assert un.threshold == 0.0 and un.passed is False and un.run_id == "rid"  # có ngưỡng: 2 > 0
    assert all(r.threshold is None and r.passed and r.run_id == "rid" for r in res.values())
    assert un.table_name == "intraday_1m"
    # mọi run đều có ghi chú, hoặc nới ngưỡng: đạt
    ok = {r.check_name: r for r in ic.summarize_close({"OK": by["OK"]}, notes_with(VBB), "rid")}
    assert (
        ok["intraday_close_symbols_fixed_ratio_run_unexplained"].metric_value == 0.0
        and ok["intraday_close_symbols_fixed_ratio_run_unexplained"].passed is True
    )
    loose = ic.summarize_close(by, notes_with(VBB), "rid", max_unexplained_symbols=2)
    assert {r.check_name: r for r in loose}[
        "intraday_close_symbols_fixed_ratio_run_unexplained"
    ].passed is True
    assert all(r.table_name == "intraday_1m" for r in res.values())


def test_summarize_close_empty():
    res = ic.summarize_close({}, DqNotes())
    assert [r.metric_value for r in res] == [0.0] * 7


def test_runs_json_sorted_capped_and_annotated():
    n = notes_with(VBB)
    vbb = [(dt.date(2026, 11, 1) + dt.timedelta(days=i), 96.4612, 100.0) for i in range(5)]
    runs = ic.find_runs({"VBB": vbb, "NEW": series([0.9] * 9)})
    out = ic.runs_json(runs, n)
    assert out["close_ratio_runs_total"] == 2
    first, second = out["close_ratio_runs"]
    assert (first["symbol"], first["sessions"], first["ratio"]) == ("NEW", 9, 0.9)
    assert first["label"] is None and first["note"] is None
    assert second["symbol"] == "VBB" and second["ratio"] == 0.9646
    assert second["start"] == "2026-11-01" and second["end"] == "2026-11-05"
    assert second["label"] == "nen_ngay_chua_ap" and second["note"] == "ghi chu"
    json.dumps(out)
    capped = ic.runs_json(runs, n, limit=1)
    assert capped["close_ratio_runs_total"] == 2 and len(capped["close_ratio_runs"]) == 1
