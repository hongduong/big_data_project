"""Job raw -> clean cho foreign_flow, company_profile, macro_daily (Spark local, tmp_path)."""

import datetime as dt

import pytest

from stocklake.contracts import get_schema, to_spark

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")

UTC = dt.timezone.utc
D1 = dt.date(2026, 1, 5)
D2 = dt.date(2026, 1, 6)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .appName("test_etl_small_tables")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield s
    s.stop()


def ts(sec=0):
    return dt.datetime(2026, 1, 10, 0, 0, sec, tzinfo=UTC)


def write_raw(spark, schema_name, rel_dir, rows, base, drop=()):
    """Ghi `rows` (tuple theo đúng cột raw) vào <base>/raw/<table>/<rel_dir>, bỏ cột `drop`
    (cột phân vùng nằm ở đường dẫn, không có trong file)."""
    from pyspark.sql import types as T

    raw = to_spark(get_schema("raw", schema_name))
    fields = [T.StructField(f.name, f.dataType, True) for f in raw.fields]
    df = spark.createDataFrame(rows, T.StructType(fields))
    df = df.drop(*drop)
    df.write.mode("overwrite").parquet(f"{base}/raw/{schema_name}/{rel_dir}")


def read_clean(spark, name, base):
    return spark.read.parquet(f"{base}/clean/{name}")


def assert_contract(df, name, extra=()):
    schema = get_schema("clean", name)
    assert df.columns[: len(schema.column_names)] == list(schema.column_names)
    for f in to_spark(schema).fields:
        assert df.schema[f.name].dataType == f.dataType, f.name
    for c in extra:
        assert c in df.columns


# ---------------------------------------------------------------- foreign_flow


def flow_row(
    symbol="FPT", d=D1, bv=100, sv=40, net=60, bval=1000.0, sval=400.0, ingest=0, room=5.0
):
    return (
        symbol,
        d,
        bv,
        sv,
        net,
        bval,
        sval,
        bval - sval,
        room,
        "vndirect",
        ts(ingest),
        ts(ingest),
    )


def test_foreign_flow_dedupe_rejects_and_mismatch(spark, tmp_path):
    from stocklake.etl.raw_to_clean.foreign_flow import run_foreign_flow_raw_to_clean

    base = f"file://{tmp_path}"
    cols = ("source",)
    write_raw(
        spark,
        "foreign_flow",
        "source=vndirect/year=2026/FPT.parquet",
        [
            flow_row("FPT", D1, ingest=1),
            flow_row("FPT", D1, bv=200, sv=50, net=150, ingest=5),  # bản mới hơn thắng
            flow_row("FPT", D2, net=999),  # net_mismatch: giữ dòng
            flow_row("FPT", dt.date(2026, 1, 7), bv=-1),  # loại: âm
            flow_row("FPT", None, ingest=1),  # loại: thiếu ngày
        ],
        base,
        drop=cols,
    )
    write_raw(
        spark,
        "foreign_flow",
        "source=vndirect/year=2026/VNINDEX.parquet",
        [flow_row("VNINDEX", D1, room=None)],
        base,
        drop=cols,
    )
    res = run_foreign_flow_raw_to_clean(spark, False, base=base)
    assert res["raw_rows"] == 6
    assert res["rejected"] == 2
    assert res["duplicates_dropped"] == 1
    assert res["clean_rows"] == 3
    assert res["net_mismatch"] == 1
    assert res["symbols"] == 2
    assert res["first_trade_date"] == "2026-01-05"
    assert res["last_trade_date"] == "2026-01-06"
    assert res["partitions"] == 1
    assert res["lock_lost"] is False
    out = read_clean(spark, "foreign_flow", base)
    assert_contract(out, "foreign_flow", extra=("year",))
    rows = {(r["symbol"], r["trade_date"]): r for r in out.collect()}
    assert rows[("FPT", D1)]["buy_vol"] == 200
    assert rows[("VNINDEX", D1)]["room_left"] is None
    assert {r["year"] for r in rows.values()} == {2026}


def test_foreign_flow_no_raw(spark, tmp_path):
    from stocklake.etl.raw_to_clean.foreign_flow import run_foreign_flow_raw_to_clean

    res = run_foreign_flow_raw_to_clean(spark, False, base=f"file://{tmp_path}")
    assert res["skipped"] == "no_raw"
    assert res["raw_rows"] == 0 and res["clean_rows"] == 0


# ---------------------------------------------------------------- company_profile


def prof_row(symbol, snap, exchange="HOSE", icb="1234", listed=dt.date(2010, 1, 1), ingest=0):
    return (
        symbol,
        snap,
        exchange,
        f"Cty {symbol}",
        icb,
        listed,
        "vndirect",
        ts(ingest),
        ts(ingest),
    )


def test_company_profile_latest_snapshot(spark, tmp_path):
    from stocklake.etl.raw_to_clean.company_profile import run_company_profile_raw_to_clean

    base = f"file://{tmp_path}"
    old, new = dt.date(2026, 1, 1), dt.date(2026, 1, 8)
    write_raw(
        spark,
        "company_profile",
        "snapshot_date=2026-01-01/vndirect.parquet",
        [prof_row("AAA", old, exchange="HNX"), prof_row("BBB", old)],
        base,
        drop=("snapshot_date",),
    )
    write_raw(
        spark,
        "company_profile",
        "snapshot_date=2026-01-08/vndirect.parquet",
        [prof_row("AAA", new, exchange="HOSE", icb=None, listed=None)],
        base,
        drop=("snapshot_date",),
    )
    res = run_company_profile_raw_to_clean(spark, False, base=base)
    assert res["raw_rows"] == 3
    assert res["clean_rows"] == 2
    assert res["snapshots"] == 2
    assert res["latest_snapshot"] == "2026-01-08"
    assert res["null_exchange"] == 0
    assert res["null_icb_code"] == 1
    assert res["null_listed_date"] == 1
    out = read_clean(spark, "company_profile", base)
    assert_contract(out, "company_profile")
    rows = {r["symbol"]: r for r in out.collect()}
    assert rows["AAA"]["exchange"] == "HOSE"
    assert rows["AAA"]["snapshot_date"] == new
    assert rows["BBB"]["snapshot_date"] == old


def test_company_profile_no_raw(spark, tmp_path):
    from stocklake.etl.raw_to_clean.company_profile import run_company_profile_raw_to_clean

    res = run_company_profile_raw_to_clean(spark, False, base=f"file://{tmp_path}")
    assert res["skipped"] == "no_raw"
    assert res["clean_rows"] == 0


# ---------------------------------------------------------------- macro_daily


def macro_row(series, d, value, source="yahoo", ingest=0):
    return (series, d, value, source, ts(ingest), ts(ingest))


def test_macro_union_dedupe_null_drop(spark, tmp_path):
    from stocklake.etl.raw_to_clean.macro import run_macro_raw_to_clean

    base = f"file://{tmp_path}"
    write_raw(
        spark,
        "macro_daily",
        "source=yahoo/TNX.parquet",
        [
            macro_row("^TNX", D1, 4.0),
            macro_row("^TNX", D1, 4.5, ingest=9),  # trùng: bản mới thắng
            macro_row("^TNX", D2, None),  # value null: bỏ
            macro_row("^VIX", D1, float("nan")),  # không hữu hạn: bỏ
        ],
        base,
        drop=("source",),
    )
    write_raw(
        spark,
        "macro_daily",
        "source=fred/DGS10.parquet",
        [macro_row("DGS10", D1, 4.1, "fred"), macro_row("DGS10", D2, 4.2, "fred")],
        base,
        drop=("source",),
    )
    res = run_macro_raw_to_clean(spark, False, base=base)
    assert res["raw_rows"] == 6
    assert res["duplicates_dropped"] == 1
    assert res["null_values_dropped"] == 1
    assert res["non_finite_dropped"] == 1
    assert res["rejected"] == 0
    assert res["clean_rows"] == 3
    assert res["series"] == {
        "DGS10": {"rows": 2, "first": "2026-01-05", "last": "2026-01-06"},
        "^TNX": {"rows": 1, "first": "2026-01-05", "last": "2026-01-05"},
    }
    out = read_clean(spark, "macro_daily", base)
    assert_contract(out, "macro_daily")
    rows = {(r["series_id"], r["obs_date"]): r["value"] for r in out.collect()}
    assert rows[("^TNX", D1)] == 4.5
    assert ("^TNX", D2) not in rows


def test_macro_no_raw(spark, tmp_path):
    from stocklake.etl.raw_to_clean.macro import run_macro_raw_to_clean

    res = run_macro_raw_to_clean(spark, False, base=f"file://{tmp_path}")
    assert res["skipped"] == "no_raw"
    assert res["series"] == {} and res["clean_rows"] == 0
