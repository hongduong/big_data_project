"""Đếm raw intraday_prices theo nguồn và theo ngày (`jobs/dq/table_counts.py`, V5)."""

import datetime as dt
import importlib.util
from pathlib import Path

import pytest

_PATH = Path(__file__).parents[2] / "jobs/dq/table_counts.py"


def _load():
    spec = importlib.util.spec_from_file_location("job_table_counts", _PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_breakdown_from_rows_gom_theo_nguon_va_sap_theo_ngay():
    tc = _load()
    rows = [
        (dt.date(2026, 12, 21), "vci", 30),
        (dt.date(2026, 11, 20), "replay", 100),
        (dt.date(2026, 12, 21), "replay", 5),
        (dt.date(2026, 11, 20), "vci", 7),
    ]
    out = tc.breakdown_from_rows(rows)
    assert out["by_source"] == {"replay": 105, "vci": 37}
    assert list(out["by_source"]) == ["replay", "vci"]
    assert out["by_date"] == [
        {"date": "2026-11-20", "source": "replay", "rows": 100},
        {"date": "2026-11-20", "source": "vci", "rows": 7},
        {"date": "2026-12-21", "source": "replay", "rows": 5},
        {"date": "2026-12-21", "source": "vci", "rows": 30},
    ]


def test_breakdown_from_rows_null_va_rong():
    tc = _load()
    assert tc.breakdown_from_rows([]) == {"by_source": {}, "by_date": []}
    out = tc.breakdown_from_rows([(None, None, 2), (dt.date(2026, 1, 5), "vci", 1)])
    assert out["by_source"] == {"vci": 1, None: 2}
    assert out["by_date"][-1] == {"date": None, "source": None, "rows": 2}


def test_breakdown_chi_cho_raw_intraday_prices():
    tc = _load()
    assert tc.BREAKDOWN == {("raw", "intraday_prices"): ("source", "trade_date")}


@pytest.mark.spark
def test_count_raw_intraday_prices_co_by_source(tmp_path, monkeypatch):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    tc = _load()
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("test_table_counts")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        utc = dt.timezone.utc
        data = [
            ("FPT", dt.datetime(2026, 12, 21, 2, 0, tzinfo=utc), "vci", dt.date(2026, 12, 21)),
            ("FPT", dt.datetime(2026, 12, 21, 2, 1, tzinfo=utc), "vci", dt.date(2026, 12, 21)),
            ("VNM", dt.datetime(2026, 11, 20, 2, 0, tzinfo=utc), "replay", dt.date(2026, 11, 20)),
        ]
        df = spark.createDataFrame(
            data, "symbol string, bar_ts timestamp, source string, trade_date date"
        )
        path = (tmp_path / "raw" / "intraday_prices").as_uri()  # file://, không theo fs mặc định
        df.write.partitionBy("trade_date").parquet(path)

        from stocklake.contracts.schemas import RAW_INTRADAY_PRICES

        monkeypatch.setattr(tc, "table_path", lambda layer, name: path)
        out = tc._count(spark, RAW_INTRADAY_PRICES)
        assert out["rows"] == 3
        assert out["by_source"] == {"replay": 1, "vci": 2}
        assert out["by_date"] == [
            {"date": "2026-11-20", "source": "replay", "rows": 1},
            {"date": "2026-12-21", "source": "vci", "rows": 2},
        ]
    finally:
        spark.stop()
