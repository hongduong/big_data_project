"""Đếm dòng mọi bảng raw/clean/curated của contract (cho `make counts`), in MỘT dòng JSON.

Mỗi bảng có trên HDFS: số dòng; nếu có cột ngày (trade_date, obs_date, snapshot_date,
ingest_date, hoặc cột thời điểm bar_ts/published_ts/run_ts) thì ngày đầu/cuối; nếu có cột symbol
hoặc series_id thì số giá trị phân biệt. Bảng chưa có thì nằm ở `missing`; bảng đọc lỗi nằm ở
`errors` (job không dừng). Thư mục ghi bằng streaming (có `_spark_metadata`, vd raw
intraday_prices, market_news) đọc bằng `spark.read.parquet(path)` thường để Spark theo nhật ký
metadata (bỏ file của batch hỏng); thư mục khác đọc kèm basePath (cột phân vùng từ đường dẫn) và
bỏ file tạm (`pathGlobFilter=*.parquet`), raw thêm mergeSchema. Bảng streaming có thư mục
`_restored/` (khôi phục từ bản sao lưu, quyết định 21) thì đếm gộp gốc bảng với các thư mục đó.

Bảng trong `BREAKDOWN` (raw intraday_prices) có thêm `by_source` (số dòng theo `source`, vd
`replay`, `vci`) và `by_date` (số dòng theo `trade_date` và `source`, ngày tăng dần): phân biệt
dữ liệu phát lại với nến realtime của producer (V4).

Chạy: spark-submit jobs/dq/table_counts.py
"""

import json
from datetime import datetime, timezone

from stocklake.contracts import ALL_SCHEMAS, table_path
from stocklake.contracts.paths import DATA_LAYERS, RESTORED_DIR

DATE_COLS = ("trade_date", "obs_date", "snapshot_date", "ingest_date")
TS_COLS = ("bar_ts", "published_ts", "run_ts")
KEY_COLS = ("symbol", "series_id")
# (layer, bảng) -> (cột nguồn, cột ngày) để đếm thêm theo nguồn và theo ngày.
BREAKDOWN = {("raw", "intraday_prices"): ("source", "trade_date")}


def breakdown_from_rows(rows):
    """Gom các dòng (ngày, nguồn, số dòng) thành `by_source` và `by_date`.

    Nguồn hay ngày null ghi là None. `by_date` sắp theo ngày (None cuối) rồi theo nguồn.
    """
    by_source: dict = {}
    by_date = []
    for day, src, n in rows:
        n = int(n)
        by_source[src] = by_source.get(src, 0) + n
        by_date.append({"date": None if day is None else str(day), "source": src, "rows": n})
    by_date.sort(key=lambda r: (r["date"] is None, r["date"] or "", r["source"] or ""))
    by_source = dict(sorted(by_source.items(), key=lambda kv: (kv[0] is None, kv[0] or "")))
    return {"by_source": by_source, "by_date": by_date}


def breakdown(df, source_col, date_col):
    """Số dòng theo (ngày, nguồn) của một DataFrame, dạng `breakdown_from_rows`."""
    rows = df.groupBy(date_col, source_col).count().collect()
    return breakdown_from_rows((r[date_col], r[source_col], r["count"]) for r in rows)


def _exists(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return bool(p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p))


def _read(spark, layer, path):
    restored = _exists(spark, f"{path}/{RESTORED_DIR}")
    if restored:
        # Đầu ra sink cũ khôi phục từ bản sao lưu (quyết định 21): đọc gộp với gốc bảng.
        from stocklake.etl.raw_to_clean._common import read_stream_table

        df = read_stream_table(spark, path)
        if df is None:
            raise RuntimeError(f"{path}: không có dữ liệu ở gốc bảng lẫn {RESTORED_DIR}/")
        return df, "spark_metadata+restored"
    if _exists(spark, f"{path}/_spark_metadata"):
        return spark.read.parquet(path), "spark_metadata"
    reader = spark.read.option("basePath", path).option("pathGlobFilter", "*.parquet")
    if layer == "raw":
        reader = reader.option("mergeSchema", "true")
    return reader.parquet(path), "files"


def _count(spark, schema):
    from pyspark.sql import functions as F

    path = table_path(schema.layer, schema.name)
    df, mode = _read(spark, schema.layer, path)
    cols = set(df.columns)
    date_col = next((c for c in (*DATE_COLS, *TS_COLS) if c in cols), None)
    key_col = next((c for c in KEY_COLS if c in cols), None)
    aggs = [F.count(F.lit(1)).alias("rows")]
    if date_col:
        aggs += [F.min(date_col).alias("first"), F.max(date_col).alias("last")]
    if key_col:
        aggs.append(F.countDistinct(key_col).alias("distinct"))
    r = df.agg(*aggs).collect()[0]
    out = {
        "layer": schema.layer,
        "table": schema.name,
        "path": path,
        "read": mode,
        "rows": int(r["rows"]),
    }
    if date_col:
        out.update(
            date_col=date_col,
            first=None if r["first"] is None else str(r["first"]),
            last=None if r["last"] is None else str(r["last"]),
        )
    if key_col:
        out.update(distinct_col=key_col, distinct=int(r["distinct"] or 0))
    cols_bd = BREAKDOWN.get((schema.layer, schema.name))
    if cols_bd and set(cols_bd) <= cols:
        out.update(breakdown(df, *cols_bd))
    return out


def main():
    from stocklake.common.spark import get_spark  # import muộn: test hàm thuần không cần pyspark

    spark = get_spark("table_counts")
    tables, missing, errors = [], [], []
    for schema in ALL_SCHEMAS:
        if schema.layer not in DATA_LAYERS:
            continue
        path = table_path(schema.layer, schema.name)
        name = f"{schema.layer}.{schema.name}"
        try:
            if not _exists(spark, path):
                missing.append(name)
                continue
            tables.append(_count(spark, schema))
        except Exception as exc:  # noqa: BLE001
            msg = str(exc)
            if "infer schema" in msg or "Path does not exist" in msg:
                missing.append(name)  # thư mục có nhưng chưa có file Parquet nào
            else:
                errors.append({"table": name, "error": msg[:500]})
    print(
        json.dumps(
            {
                "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "tables": tables,
                "missing": missing,
                "errors": errors,
            },
            default=str,
        )
    )


if __name__ == "__main__":
    main()
