"""Test thuần Python cho benchmark lưu trữ (không cần Spark/Docker)."""

from __future__ import annotations

import datetime as dt
import importlib.util
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parents[2] / "benchmarks"


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


run = _load("bench_storage_run", BENCH / "storage" / "run.py")
job = _load("bench_storage_job", BENCH / "storage" / "job_storage.py")


def _by(rows, case, metric):
    hits = [r for r in rows if r["case"] == case and r["metric"] == metric]
    assert len(hits) == 1, (case, metric, hits)
    return hits[0]["value"]


# ---------------------------------------------------------------- thống kê / chọn tham số


def test_summarize():
    s = run.summarize([3, 1, 2])
    assert s["n"] == 3 and s["median"] == 2 and s["min"] == 1 and s["max"] == 3
    assert s["stdev"] == pytest.approx(1.0)
    assert run.summarize([5])["stdev"] is None
    assert run.summarize([])["median"] is None


def test_parse_partitions_bo_dong_la():
    text = "\n".join([
        "/data/clean/intraday_1m/year=2024/month=12",
        "/data/clean/intraday_1m/year=2024/month=1",
        "hdfs://namenode:8020/data/clean/intraday_1m/year=2025/month=03",
        "/data/clean/intraday_1m/year=2025/_SUCCESS",
        "ls: something",
    ])  # fmt: skip
    assert run.parse_partitions(text) == [(2024, 1), (2024, 12), (2025, 3)]


def test_pick_period_nam_gan_nhat_du_12_thang():
    parts = [(2023, m) for m in range(9, 13)]
    parts += [(2024, m) for m in range(1, 13)] + [(2025, m) for m in range(1, 13)]
    parts += [(2026, m) for m in range(1, 12)]
    assert run.pick_period(parts) == (2025, 12)
    # thu hẹp --years: không năm nào đủ -> năm nhiều tháng nhất
    assert run.pick_period(parts, years=[2023, 2026]) == (2026, 11)
    # năm cho sẵn -> tháng cuối của năm đó
    assert run.pick_period(parts, year=2023) == (2023, 12)
    with pytest.raises(ValueError):
        run.pick_period(parts, year=2019)
    with pytest.raises(ValueError):
        run.pick_period(parts, years=[2010])


def test_pick_period_hoa_chon_nam_gan_hon():
    parts = [(2023, 1), (2023, 2), (2024, 5), (2024, 6)]
    assert run.pick_period(parts) == (2024, 6)


def test_pick_symbol():
    assert run.pick_symbol(None) == "FPT"
    assert run.pick_symbol(["VNM", "FPT"]) == "FPT"
    assert run.pick_symbol(["VNM", "HPG"]) == "VNM"


def test_cold_label():
    assert run.cold_label([True, True]) == "cold"
    assert run.cold_label([True, False]) == "cold_nodrop"
    assert run.cold_label([]) == "cold_nodrop"


# ---------------------------------------------------------------- dựng rows


def _job_lines(reads, matched=100):
    lines = [
        {"kind": "iter", "iter": i, "plan_seconds": 0.5, "action_seconds": r - 0.5,
         "read_seconds": r, "result_rows": 1, "matched_rows": matched}
        for i, r in enumerate(reads)
    ]  # fmt: skip
    lines.append({"kind": "stats", "lock_waited_s": 0.0})
    lines.append({"kind": "spark", "executors": 3, "conf": {"spark.executor.cores": "2"}})
    return lines


def test_query_rows_cold_warm():
    g = "partition=year/query=one_symbol_year"
    p1 = run.parse_query_lines(_job_lines([4.0, 2.0, 1.0]))
    p2 = run.parse_query_lines(_job_lines([6.0, 3.0, 1.5]))
    samples = run.sample_from_run(g, 0, True, 20.0, p1) + run.sample_from_run(g, 1, True, 22.0, p2)
    rows = run.query_rows(samples)
    assert _by(rows, f"{g}/cache=cold", "read_seconds") == 5.0
    assert _by(rows, f"{g}/cache=cold", "n") == 2
    assert _by(rows, f"{g}/cache=cold", "stdev_seconds") == pytest.approx(2**0.5)
    assert _by(rows, f"{g}/cache=warm", "read_seconds") == pytest.approx(1.75)
    assert _by(rows, f"{g}/cache=warm", "n") == 4
    assert _by(rows, f"{g}/cache=warm", "plan_seconds") == 0.5
    assert _by(rows, g, "submit_seconds") == 21.0
    assert all(set(r) == {"case", "metric", "value", "unit"} for r in rows)


def test_query_rows_khong_xoa_duoc_cache():
    g = "table=daily_ohlcv/layer=raw/query=count_avg_by_year"
    samples = run.sample_from_run(g, 0, False, 10.0, run.parse_query_lines(_job_lines([3, 1])))
    rows = run.query_rows(samples)
    assert _by(rows, f"{g}/cache=cold_nodrop", "read_seconds") == 3.0
    assert not [r for r in rows if r["case"].endswith("cache=cold")]
    # chỉ 1 lần đo -> không có stdev
    assert not [r for r in rows if r["metric"] == "stdev_seconds"]


def test_build_rows():
    lines = [
        {"kind": "source", "rows": 1000, "stats": {"files": 39, "bytes": 335_000_000,
                                                   "space_consumed_bytes": 670_000_000}},
        {"kind": "build", "layout": "by_year", "rows": 1000, "write_seconds": 30.5,
         "stats": {"files": 4, "bytes": 300_000_000, "space_consumed_bytes": 600_000_000,
                   "dirs": 5}},
        {"kind": "build", "layout": "by_year_symbol", "rows": 1000, "write_seconds": 60.0,
         "stats": {"files": 1600, "bytes": 320_000_000, "space_consumed_bytes": 640_000_000,
                   "dirs": 1605}},
        {"kind": "spark", "executors": 3},
    ]  # fmt: skip
    rows = run.build_rows(lines)
    assert _by(rows, "partition=year", "write_seconds") == 30.5
    assert _by(rows, "partition=year", "files") == 4
    assert _by(rows, "partition=year_symbol", "files") == 1600
    assert _by(rows, "partition=year_symbol", "avg_file_bytes") == 200_000
    assert _by(rows, "partition=year_symbol", "dirs") == 1605
    assert _by(rows, "partition=year_month/table=clean.intraday_1m", "rows") == 1000
    assert _by(rows, "partition=year_month/table=clean.intraday_1m", "bytes") == 335_000_000


def test_stats_rows_khong_co_file():
    assert run.stats_rows("x", {}) == []
    rows = run.stats_rows("x", {"files": 0, "bytes": 0})
    assert _by(rows, "x", "avg_file_bytes") is None


def test_result_mismatches():
    a = run.sample_from_run(
        "partition=year/query=one_month",
        0,
        True,
        1.0,
        run.parse_query_lines(_job_lines([1, 1], matched=10)),
    )
    b = run.sample_from_run(
        "partition=year_symbol/query=one_month",
        0,
        True,
        1.0,
        run.parse_query_lines(_job_lines([1, 1], matched=10)),
    )
    assert run.result_mismatches(a + b) == []
    c = run.sample_from_run(
        "partition=year_symbol/query=one_month",
        1,
        True,
        1.0,
        run.parse_query_lines(_job_lines([1], matched=11)),
    )
    assert len(run.result_mismatches(a + c)) == 1


def test_parse_args_mac_dinh_va_chan_bench_root():
    a = run.parse_args([])
    assert a.trial is True and a.repeats == 2 and a.rounds == 1
    assert a.sections == ["partition", "rawclean"]
    assert run.parse_args(["--official"]).trial is False
    with pytest.raises(SystemExit):
        run.parse_args(["--bench-root", "/data/x"])


# ---------------------------------------------------------------- hàm thuần của job


def test_check_bench_path():
    assert job.check_bench_path("/bench/storage/r1/") == "/bench/storage/r1"
    for bad in ("/data/clean/x", "/bench/../data", "bench/x", "/benchx/a"):
        with pytest.raises(ValueError):
            job.check_bench_path(bad)


def test_month_bounds():
    assert job.month_bounds(2024, 2) == (dt.date(2024, 2, 1), dt.date(2024, 2, 29))
    assert job.month_bounds(2025, 12) == (dt.date(2025, 12, 1), dt.date(2025, 12, 31))


def test_dataset_table():
    assert job.dataset_table("copy") is None
    assert job.dataset_table("raw_daily_ohlcv") == ("raw", "daily_ohlcv")
    assert job.dataset_table("clean_foreign_flow") == ("clean", "foreign_flow")
    assert {job.dataset_table(d)[1] for d in job.DATASETS if d != "copy"} == set(job.VALUE_COL)


def test_job_parse_args():
    a = job.parse_args(
        [
            "query",
            "--dataset",
            "copy",
            "--path",
            "/bench/x",
            "--query",
            "one_month",
            "--year",
            "2025",
            "--month",
            "3",
        ]
    )
    assert a.cmd == "query" and a.repeats == 2 and a.month == 3
    b = job.parse_args(["build", "--out", "/bench/storage/r"])
    assert b.layouts == ["by_year", "by_year_symbol"]
    assert set(job.LAYOUTS) == set(run.LAYOUTS)


# ---------------------------------------------------------------- section format / codec (V1, V2)


def test_selected_variants_va_ten_case():
    assert run.selected_variants(["partition"], list(run.FORMATS), list(run.CODECS)) == []
    v = run.selected_variants(["format", "codec"], list(run.FORMATS), list(run.CODECS))
    assert v == [
        "fmt_csv", "fmt_parquet", "fmt_parquet_year_month", "codec_snappy", "codec_zstd",
    ]  # fmt: skip
    assert set(v) == set(job.VARIANTS)
    assert [run.variant_case(x) for x in v] == [
        "format=csv", "format=parquet", "format=parquet_year_month", "codec=snappy", "codec=zstd",
    ]  # fmt: skip
    assert run.variant_format("fmt_csv") == "csv"
    assert {run.variant_format(x) for x in v if x != "fmt_csv"} == {"parquet"}
    assert all(job.VARIANTS[x][0] == run.variant_format(x) for x in v)
    with pytest.raises(ValueError):
        run.variant_case("by_year")


def test_job_variants_dinh_dang_codec_phan_vung():
    assert job.VARIANTS["fmt_csv"] == ("csv", (), None)
    assert job.VARIANTS["fmt_parquet"][1] == ()
    assert job.VARIANTS["fmt_parquet_year_month"][1] == ("year", "month")
    assert job.VARIANTS["codec_snappy"][2] == "snappy"
    assert job.VARIANTS["codec_zstd"] == ("parquet", ("year", "month"), "zstd")


def test_unpartitioned_files():
    assert job.unpartitioned_files(0) == 1
    assert job.unpartitioned_files(10_000_000) == 1
    assert job.unpartitioned_files(10_000_001) == 2
    assert job.unpartitioned_files(26_921_142) == 3


def test_build_rows_variant():
    lines = [
        {"kind": "variant", "variant": "fmt_csv", "format": "csv", "rows": 1000,
         "write_seconds": 90.0, "stats": {"files": 3, "bytes": 2_400_000_000,
                                          "space_consumed_bytes": 4_800_000_000, "dirs": 1}},
        {"kind": "variant", "variant": "codec_zstd", "format": "parquet", "rows": 1000,
         "write_seconds": 40.0, "stats": {"files": 39, "bytes": 250_000_000, "dirs": 43}},
    ]  # fmt: skip
    rows = run.build_rows(lines)
    assert _by(rows, "format=csv", "write_seconds") == 90.0
    assert _by(rows, "format=csv", "files") == 3
    assert _by(rows, "format=csv", "bytes") == 2_400_000_000
    assert _by(rows, "format=csv", "rows") == 1000
    assert _by(rows, "codec=zstd", "bytes") == 250_000_000
    assert _by(rows, "codec=zstd", "dirs") == 43


def test_query_rows_format_cold_warm():
    g = "format=csv/query=one_month"
    samples = run.sample_from_run(g, 0, True, 30.0, run.parse_query_lines(_job_lines([9, 5, 4])))
    rows = run.query_rows(samples)
    assert _by(rows, f"{g}/cache=cold", "read_seconds") == 9
    assert _by(rows, f"{g}/cache=warm", "read_seconds") == 4.5


def test_result_mismatches_so_cheo_moi_ban_sao_tru_rawclean():
    def s(group, matched):
        return run.sample_from_run(
            group, 0, True, 1.0, run.parse_query_lines(_job_lines([1], matched=matched))
        )

    ok = s("partition=year/query=one_month", 10) + s("format=csv/query=one_month", 10)
    ok += s("codec=zstd/query=one_month", 10) + s("table=daily_ohlcv/layer=raw/query=x", 99)
    ok += s("table=daily_ohlcv/layer=clean/query=x", 98)
    assert run.result_mismatches(ok) == []
    bad = ok + s("format=parquet/query=one_month", 11)
    assert len(run.result_mismatches(bad)) == 1


def test_parse_args_format_codec():
    a = run.parse_args(["--sections", "format", "codec", "--years", "2025", "--cleanup"])
    assert a.sections == ["format", "codec"] and a.formats == list(run.FORMATS)
    assert a.codecs == ["snappy", "zstd"] and a.cleanup
    b = run.parse_args(["--sections", "codec", "--codecs", "zstd"])
    assert run.selected_variants(b.sections, b.formats, b.codecs) == ["codec_zstd"]
    with pytest.raises(SystemExit):
        run.parse_args(["--formats", "orc"])


def test_job_parse_args_variants_va_format():
    b = job.parse_args(
        ["build", "--out", "/bench/storage/r", "--layouts", "--variants", "fmt_csv", "codec_zstd"]
    )
    assert b.layouts == [] and b.variants == ["fmt_csv", "codec_zstd"]
    assert job.parse_args(["build", "--out", "/bench/storage/r"]).variants == []
    q = job.parse_args(["query", "--dataset", "copy", "--path", "/bench/x", "--query",
                        "one_month", "--format", "csv"])  # fmt: skip
    assert q.format == "csv"
    assert job.parse_args(["query", "--dataset", "copy", "--query", "one_month"]).format == (
        "parquet"
    )
