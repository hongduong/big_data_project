"""Job chịu lỗi: tổng hợp + checksum tất định (không đổi theo cách chia partition)."""

import datetime as dt
import importlib.util
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")

JOB = Path(__file__).resolve().parents[2] / "benchmarks" / "fault_tolerance" / "job_fault.py"
_spec = importlib.util.spec_from_file_location("bench_fault_job_spark", JOB)
job = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(job)

UTC = dt.timezone.utc


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[2]")
        .appName("test_bench_fault")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    yield s
    s.stop()


def _bars(spark):
    rows = []
    for sym in ("AAA", "BBB"):
        for day in (1, 2):
            for m in range(5):
                ts = dt.datetime(2024, 1, day, 2, m, tzinfo=UTC)
                px = 10.0 + day + m * 0.1
                rows.append((sym, ts, dt.date(2024, 1, day), px, px + 1, px - 1, px + 0.5, 100 * m))
    cols = "symbol bar_ts trade_date open high low close volume".split()
    return spark.createDataFrame(rows, cols)


def test_aggregate_and_checksum_deterministic(spark):
    df = _bars(spark)
    a = job.checksum_of(job.build_aggregate(df, 1))
    b = job.checksum_of(job.build_aggregate(df.repartition(7), 1))
    assert a == b
    assert a["out_rows"] == 4 and a["input_rows_x_replicate"] == 20
    first = job.build_aggregate(df, 1).filter("symbol = 'AAA' AND trade_date = '2024-01-01'")
    r = first.collect()[0]
    assert (r["n_bars"], r["volume_sum"], r["open_first"], r["close_last"]) == (
        5,
        1000,
        11.0,
        pytest.approx(11.9),
    )
    c = job.checksum_of(job.build_aggregate(df, 3))
    assert c["out_rows"] == 12 and c["input_rows_x_replicate"] == 60
    assert c["checksum"] != a["checksum"]
