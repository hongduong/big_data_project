"""Test Spark local cho phần market_news của sinks.kafka_to_raw (PC: Python 3.10, pyspark 3.5.9)."""

import json
from datetime import date, datetime, timezone

import pytest

from stocklake.contracts.convert import to_spark
from stocklake.contracts.schemas import RAW_MARKET_NEWS

pytestmark = pytest.mark.spark

UTC = timezone.utc


def _ms(*args) -> int:
    return int(datetime(*args, tzinfo=UTC).timestamp() * 1000)


PUB = _ms(2026, 11, 29, 1, 15)  # 08:15 VN ngày 29/11


def _msg(nid, **over):
    m = {
        "news_id": nid,
        "feed": "cafef",
        "title": f"Tin {nid}",
        "link": f"https://cafef.vn/{nid}",
        "summary": "Tóm tắt",
        "published_ts": PUB,
        "produced_ts": PUB + 60_000,
        "available_at": PUB,
    }
    m.update(over)
    return m


def _enc(m) -> bytearray:
    return bytearray(json.dumps(m).encode("utf-8"))


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[2]")
        .appName("test_streaming_news")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture()
def kafka_df(spark):
    from pyspark.sql import types as T

    schema = T.StructType(
        [
            T.StructField("key", T.BinaryType()),
            T.StructField("value", T.BinaryType()),
            T.StructField("topic", T.StringType()),
            T.StructField("partition", T.IntegerType()),
            T.StructField("offset", T.LongType()),
            T.StructField("timestamp", T.TimestampType()),
            T.StructField("timestampType", T.IntegerType()),
        ]
    )
    no_link = _msg("x")
    del no_link["link"]
    # kafka_ts (UTC naive): 20:00 UTC ngày 28/11 = 03:00 VN ngày 29/11
    ts_late = datetime(2026, 11, 28, 20, 0, 0)
    ts_early = datetime(2026, 11, 28, 16, 0, 0)  # 23:00 VN ngày 28/11
    values = [
        (_enc(_msg("n1")), ts_late),  # 0 hợp lệ
        (_enc(_msg("n1")), ts_late),  # 1 trùng của 0
        (_enc(_msg("n2", summary=None)), ts_early),  # 2 hợp lệ, summary null
        (bytearray(b"{not json"), ts_late),  # 3 hỏng
        (_enc(no_link), ts_late),  # 4 thiếu trường bắt buộc
        (_enc(_msg("n3", published_ts="abc")), ts_late),  # 5 sai kiểu
        (None, ts_late),  # 6 value null
    ]
    rows = [(bytearray(b"K"), v, "market_news", 0, i, ts, 0) for i, (v, ts) in enumerate(values)]
    return spark.createDataFrame(rows, schema)


def test_parse_columns_and_types(kafka_df):
    from stocklake.streaming.sinks.kafka_to_raw import parse_news

    out = parse_news(kafka_df)
    assert out.columns == list(RAW_MARKET_NEWS.column_names)
    want = {f.name: f.dataType for f in to_spark(RAW_MARKET_NEWS).fields}
    assert {f.name: f.dataType for f in out.schema.fields} == want
    assert out.count() == 3  # 0, 1, 2; chưa khử trùng


def test_parse_values_and_ingest_date(spark, kafka_df):
    from pyspark.sql import functions as F

    from stocklake.streaming.sinks.kafka_to_raw import parse_news

    for tz in ("UTC", "America/Los_Angeles"):
        spark.conf.set("spark.sql.session.timeZone", tz)
        try:
            rows = (
                parse_news(kafka_df)
                .select(
                    "news_id",
                    "source",
                    "summary",
                    "ingest_date",
                    "kafka_offset",
                    F.expr("unix_millis(published_ts)").alias("pub_ms"),
                    F.expr("unix_millis(produced_ts)").alias("prod_ms"),
                    F.expr("unix_millis(available_at)").alias("avail_ms"),
                    "spark_batch_ts",
                    "ingest_ts",
                )
                .collect()
            )
        finally:
            spark.conf.set("spark.sql.session.timeZone", "UTC")
        by_off = {r["kafka_offset"]: r for r in rows}
        assert sorted(by_off) == [0, 1, 2]
        assert by_off[0]["ingest_date"] == date(2026, 11, 29)
        assert by_off[2]["ingest_date"] == date(2026, 11, 28)
        assert by_off[0]["source"] == "cafef"
        assert by_off[2]["summary"] is None
        assert by_off[0]["pub_ms"] == PUB and by_off[0]["avail_ms"] == PUB
        assert by_off[0]["prod_ms"] == PUB + 60_000
        assert all(r["spark_batch_ts"] is not None and r["ingest_ts"] is not None for r in rows)


def test_rejected_records_exposed(kafka_df):
    from stocklake.streaming.sinks.kafka_to_raw import rejected_news

    bad = rejected_news(kafka_df)
    assert bad.columns == ["value", "kafka_partition", "kafka_offset", "kafka_ts"]
    assert sorted(r["kafka_offset"] for r in bad.collect()) == [3, 4, 5, 6]


def test_dedup_by_news_id(kafka_df):
    from stocklake.streaming.sinks.kafka_to_raw import dedup_news, parse_news

    out = dedup_news(parse_news(kafka_df))
    assert sorted(r["news_id"] for r in out.select("news_id").collect()) == ["n1", "n2"]


def test_observe_does_not_change_result(kafka_df):
    from stocklake.streaming.sinks.kafka_to_raw import parse_news

    assert parse_news(kafka_df, observe_name="news_parse_test").count() == 3
