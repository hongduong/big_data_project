"""Data profile clean/curated (V10): hàm thuần, ghi file, vẽ PNG, profile_df trên Spark cục bộ."""

import csv
import datetime as dt
import importlib.util
import json
import sys
from pathlib import Path

import pytest

from stocklake.analytics.icb import industry_name
from stocklake.contracts.schemas import CLEAN_DAILY_OHLCV, CURATED_MARKET_DAILY
from stocklake.dq import profile as pf

ROOT = Path(__file__).parents[2]


def _load(rel: str, name: str):
    sys.path.insert(0, str(ROOT / "benchmarks"))
    sys.path.insert(0, str(ROOT / "benchmarks" / "summary"))
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _doc():
    return {
        "kind": "data_profile",
        "ts": "2026-12-20T10:00:00+00:00",
        "tables": [
            {
                "table": "clean.daily_ohlcv",
                "rows": 6,
                "columns": 11,
                "value_columns": 6,
                "bytes": 2048,
                "files": 2,
                "null_rate": {"close": 0.0, "dq_flags": 0.5},
                "by_year": {"2024": 2, "2025": 4},
                "by_source": {"vci": 5, "vndirect": 1},
                "per_symbol": pf.summarize_counts([4, 2]),
                "per_symbol_counts": {"FPT": 4, "VNM": 2},
            },
            {
                "table": "clean.intraday_1m",
                "rows": 3,
                "by_year": {"2025": 3},
                "per_symbol": pf.summarize_counts([3]),
                "per_symbol_counts": {"FPT": 3},
            },
        ],
        "by_industry": [
            {"industry": "Công nghệ", "symbols": 1, "rows_daily_ohlcv": 4},
            {"industry": "Không rõ", "symbols": 1, "rows_daily_ohlcv": 2},
        ],
        "missing": ["curated.ml_results"],
        "errors": [],
    }


def test_value_columns_bo_khoa_phan_vung_va_meta():
    assert pf.value_columns(CLEAN_DAILY_OHLCV) == [
        "open",
        "high",
        "low",
        "close",
        "raw_close",
        "volume",
    ]
    assert "trade_date" not in pf.value_columns(CURATED_MARKET_DAILY)
    assert len(pf.value_columns(CURATED_MARKET_DAILY)) == 7


def test_summarize_counts():
    assert pf.summarize_counts([5, 1, 3, 2]) == {
        "n": 4,
        "min": 1,
        "median": 2.5,
        "max": 5,
        "mean": 2.75,
    }
    assert pf.summarize_counts([]) == {
        "n": 0,
        "min": None,
        "median": None,
        "max": None,
        "mean": None,
    }


def test_industry_rows_bo_chi_so_ma_trung_va_khong_ro_cuoi():
    profile = [
        {"symbol": "FPT", "icb_code": "9500"},
        {"symbol": "CMG", "icb_code": "9500"},
        {"symbol": "VCB", "icb_code": "8300"},
        {"symbol": "XYZ", "icb_code": None},
        {"symbol": "VNINDEX", "icb_code": None},
        {"symbol": "fpt", "icb_code": "8300"},  # trùng FPT: giữ mã ICB đầu tiên
    ]
    per = {"clean.daily_ohlcv": {"FPT": 10, "CMG": 5, "VCB": 7, "VNINDEX": 99}}
    out = pf.industry_rows(profile, per, industry_name)
    assert out == [
        {"industry": "Công nghệ", "symbols": 2, "rows_daily_ohlcv": 15},
        {"industry": "Ngân hàng", "symbols": 1, "rows_daily_ohlcv": 7},
        {"industry": "Không rõ", "symbols": 1, "rows_daily_ohlcv": 0},
    ]


def test_long_rows_du_cac_muc():
    rows = pf.long_rows(_doc())
    sections = {(r["table"], r["section"]) for r in rows}
    assert ("clean.daily_ohlcv", "size") in sections
    assert ("clean.daily_ohlcv", "null_rate") in sections
    assert ("clean.daily_ohlcv", "by_source") in sections
    assert ("clean.company_profile", "by_industry") in sections
    assert {"table": "clean.daily_ohlcv", "section": "by_year", "key": "2025", "metric": "rows",
            "value": 4} in rows  # fmt: skip
    assert not any(r["metric"] == "per_symbol_counts" for r in rows)


def test_run_pick_va_ghi_file(tmp_path):
    run = _load("benchmarks/profile/run.py", "profile_run")
    assert run.pick_profile([{"a": 1}, _doc()])["kind"] == "data_profile"
    assert run.pick_profile([{"kind": "khac"}]) is None
    jpath, cpath = run.write_profile(_doc(), tmp_path, "20261220T100000Z")
    assert jpath.name == "data_profile_20261220T100000Z.json"
    assert json.loads(jpath.read_text(encoding="utf-8"))["tables"][0]["rows"] == 6
    with cpath.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert rows[0].keys() == {"table", "section", "key", "metric", "value"}
    assert "suite" not in json.loads(jpath.read_text(encoding="utf-8"))  # dashboard bỏ qua


def test_plots_year_series_va_latest(tmp_path):
    pl = _load("benchmarks/profile/plots.py", "profile_plots")
    years, series = pl.year_series(_doc())
    assert years == ["2024", "2025"]
    assert series == [("Nến ngày", [2, 4]), ("Nến 1 phút", [0, 3])]
    assert pl.latest_profile(tmp_path) is None
    for name in ("data_profile_20261201T000000Z.json", "data_profile_20261220T000000Z.json"):
        (tmp_path / name).write_text("{}", encoding="utf-8")
    assert pl.latest_profile(tmp_path).name == "data_profile_20261220T000000Z.json"


def test_plots_ve_ba_png(tmp_path):
    pytest.importorskip("matplotlib")
    pl = _load("benchmarks/profile/plots.py", "profile_plots")
    (tmp_path / "data_profile_20261220T100000Z.json").write_text(json.dumps(_doc()), "utf-8")
    assert pl.main(["--results-dir", str(tmp_path)]) == 0
    for name in (
        "summary_data_by_year.png",
        "summary_data_per_symbol.png",
        "summary_data_industry.png",
    ):
        assert (tmp_path / name).stat().st_size > 1000


@pytest.mark.spark
def test_profile_df_tren_spark_cuc_bo():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from stocklake.contracts import to_spark

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("test_data_profile")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        ts = dt.datetime(2025, 1, 2, 9, tzinfo=dt.timezone.utc)

        def row(sym, d, close, src):
            return (sym, d, 1.0, 1.0, 1.0, close, close, 100, src, ts, None)

        data = [
            row("FPT", dt.date(2024, 12, 31), 1.0, "vci"),
            row("FPT", dt.date(2025, 1, 2), None, "vci"),
            row("VNM", dt.date(2025, 1, 2), 2.0, "vndirect"),
        ]
        from pyspark.sql.types import StructField, StructType

        # contract đặt close không null; test cần một ô null để đo null_rate
        schema = StructType(
            [StructField(f.name, f.dataType, True) for f in to_spark(CLEAN_DAILY_OHLCV).fields]
        )
        df = spark.createDataFrame(data, schema)
        out = pf.profile_df(df, CLEAN_DAILY_OHLCV, keep_per_symbol=True)
        assert out["rows"] == 3
        assert out["null_rate"]["close"] == pytest.approx(1 / 3, abs=1e-6)
        assert out["by_year"] == {"2024": 1, "2025": 2}
        assert out["by_source"] == {"vci": 2, "vndirect": 1}
        assert out["per_symbol_counts"] == {"FPT": 2, "VNM": 1}
        assert out["per_symbol"]["max"] == 2
    finally:
        spark.stop()


def test_industry_rows_khong_co_ham_ten_giu_ma():
    out = pf.industry_rows([{"symbol": "FPT", "icb_code": "9500"}, {"symbol": "X"}], {})
    assert [g["industry"] for g in out] == ["9500", "Không rõ"]


def test_hang_so_khop_module_goc():
    from stocklake.analytics.icb import UNKNOWN_INDUSTRY
    from stocklake.etl.raw_to_clean._common import LOCK_PREFIX

    assert pf.UNKNOWN_INDUSTRY == UNKNOWN_INDUSTRY
    assert pf.LOCK_PREFIX == LOCK_PREFIX
