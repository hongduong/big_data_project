"""Job raw -> clean cho trading_calendar và market_news (Spark local, tmp_path)."""

import datetime as dt

import pytest

from stocklake.contracts import get_schema, to_spark

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")

UTC = dt.timezone.utc


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .appName("test_etl_calendar_news")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


def assert_contract(df, name, extra=()):
    schema = get_schema("clean", name)
    assert df.columns[: len(schema.column_names)] == list(schema.column_names)
    for f in to_spark(schema).fields:
        assert df.schema[f.name].dataType == f.dataType, f.name
    for c in extra:
        assert c in df.columns


# ---------------------------------------------------------------- trading_calendar


def write_daily(spark, base, rows):
    """rows: (symbol, trade_date); ghi clean daily_ohlcv phân vùng year (cột khác là giá giả)."""
    from pyspark.sql import functions as F

    schema = to_spark(get_schema("clean", "daily_ohlcv"))
    cols = {f.name: f for f in schema.fields}
    df = spark.createDataFrame(rows, "symbol string, trade_date date")
    for name, f in cols.items():
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast(f.dataType))
    df = df.withColumn("year", F.year("trade_date"))
    df.write.mode("overwrite").partitionBy("year").parquet(f"{base}/clean/daily_ohlcv")


def test_calendar_weekend_and_holiday(spark, tmp_path):
    from stocklake.etl.raw_to_clean.trading_calendar import run_trading_calendar_raw_to_clean

    base = f"file://{tmp_path}"
    # Thứ 2 05/01 -> Thứ 2 12/01/2026; thiếu Thứ 4 07/01 (ngày lễ giả định), Thứ 7/CN nghỉ.
    d = dt.date
    vn = [d(2026, 1, 5), d(2026, 1, 6), d(2026, 1, 8), d(2026, 1, 9), d(2026, 1, 12)]
    rows = [("VNINDEX", x) for x in vn] + [("FPT", d(2026, 1, 7)), ("FPT", d(2026, 1, 20))]
    write_daily(spark, base, rows)

    res = run_trading_calendar_raw_to_clean(spark, False, base=base)

    assert res["first_date"] == "2026-01-05"
    assert res["last_date"] == "2026-01-12"
    assert res["days"] == 8
    assert res["trading_days"] == 5
    assert res["non_trading_weekdays"] == 1
    assert res["recent_non_trading_weekdays"] == ["2026-01-07"]
    assert res["lock_lost"] is False and "skipped" not in res

    out = spark.read.parquet(f"{base}/clean/trading_calendar")
    assert_contract(out, "trading_calendar")
    got = {r["trade_date"]: r["is_trading_day"] for r in out.collect()}
    assert len(got) == 8
    assert got[d(2026, 1, 7)] is False  # ngày lễ
    assert got[d(2026, 1, 10)] is False and got[d(2026, 1, 11)] is False  # cuối tuần
    assert got[d(2026, 1, 9)] is True


def test_calendar_skips_without_vnindex(spark, tmp_path):
    from stocklake.etl.raw_to_clean.trading_calendar import run_trading_calendar_raw_to_clean

    base = f"file://{tmp_path}"
    res = run_trading_calendar_raw_to_clean(spark, False, base=base)  # chưa có daily
    assert res["skipped"] == "no_vnindex"

    write_daily(spark, base, [("FPT", dt.date(2026, 1, 5))])  # có daily nhưng không có VNINDEX
    res = run_trading_calendar_raw_to_clean(spark, False, base=base)
    assert res["skipped"] == "no_vnindex" and res["days"] == 0
    assert not (tmp_path / "clean" / "trading_calendar").exists()


# ---------------------------------------------------------------- market_news


def at(day, hour=0, minute=0):
    return dt.datetime(2026, 1, day, hour, minute, tzinfo=UTC)


def news_row(nid, pub, produced, offset=0, feed="cafef", title="t", link="l", summary="s"):
    return (
        nid,
        feed,
        title,
        link,
        summary,
        pub,
        produced,
        dt.date(2026, 1, 31),  # ingest_date (bị bỏ khi ghi: nằm ở đường dẫn)
        feed,  # source = feed
        produced,  # ingest_ts
        produced,  # available_at
        0,  # kafka_partition
        offset,
        produced,  # kafka_ts
        produced,  # spark_batch_ts
    )


def write_news(spark, base, ingest_date, rows):
    from pyspark.sql import types as T

    raw = to_spark(get_schema("raw", "market_news"))
    fields = [T.StructField(f.name, f.dataType, True) for f in raw.fields]
    df = spark.createDataFrame(rows, T.StructType(fields)).drop("ingest_date")
    df.write.mode("overwrite").parquet(f"{base}/raw/market_news/ingest_date={ingest_date}")


def test_market_news_dedupe_invalid_and_vn_month(spark, tmp_path):
    from stocklake.etl.raw_to_clean.market_news import run_market_news_raw_to_clean

    base = f"file://{tmp_path}"
    # Biên nửa đêm VN: 31/01 16:59 UTC = 31/01 23:59 VN (tháng 1); 31/01 17:00 UTC = 01/02 00:00 VN.
    jan = dt.datetime(2026, 1, 31, 16, 59, tzinfo=UTC)
    feb = dt.datetime(2026, 1, 31, 17, 0, tzinfo=UTC)
    write_news(
        spark,
        base,
        "2026-02-01",
        [
            news_row("a", jan, at(31, 18), offset=5),  # a: lần thấy SAU
            news_row("b", feb, at(31, 18), offset=6, feed="vnexpress"),
            news_row(None, feb, at(31, 18), offset=7),  # thiếu news_id -> loại
        ],
    )
    write_news(
        spark,
        base,
        "2026-01-31",
        [
            news_row("a", jan, at(31, 12), offset=1, title="first seen"),  # a: lần thấy SỚM
            news_row("c", feb, at(31, 12), offset=3, link=None),  # thiếu link -> loại
            news_row("d", None, at(31, 12), offset=4),  # thiếu published_ts -> loại
        ],
    )

    res = run_market_news_raw_to_clean(spark, False, base=base)

    assert res["raw_rows"] == 6
    assert res["clean_rows"] == 2
    assert res["rejected"] == 3
    assert res["duplicates_dropped"] == 1
    assert res["feeds"] == {"cafef": 1, "vnexpress": 1}
    assert res["partitions"] == 2
    assert res["first_published"] == jan.isoformat()
    assert res["last_published"] == feb.isoformat()
    assert res["lock_lost"] is False and "skipped" not in res

    out = spark.read.parquet(f"{base}/clean/market_news")
    assert_contract(out, "market_news", extra=("year", "month"))
    rows = {r["news_id"]: r for r in out.collect()}
    assert rows["a"]["title"] == "first seen"  # produced_ts sớm nhất thắng
    assert (rows["a"]["year"], rows["a"]["month"]) == (2026, 1)
    assert (rows["b"]["year"], rows["b"]["month"]) == (2026, 2)


def test_market_news_skips_without_raw(spark, tmp_path):
    from stocklake.etl.raw_to_clean.market_news import run_market_news_raw_to_clean

    res = run_market_news_raw_to_clean(spark, False, base=f"file://{tmp_path}")
    assert res["skipped"] == "no_raw"
    assert res["raw_rows"] == 0 and res["clean_rows"] == 0
