"""Thống kê và phân bố dữ liệu lớp clean/curated (V10). Chỉ đọc, không ghi HDFS.

Mỗi bảng của contract (clean, curated) có trên HDFS:
- số dòng, số cột, số cột giá trị (bỏ khoá, cột phân vùng, cột meta/nhãn), dung lượng (file Parquet,
  ContentSummary của HDFS gồm cả replication);
- tỷ lệ null từng cột;
- số dòng theo năm (cột phân vùng `year`, hoặc năm của cột ngày đầu tiên có trong bảng);
- số dòng theo nguồn (cột `source`, `feed` hoặc `series_id`);
- số dòng mỗi mã (cột `symbol`): số mã, min / trung vị / max / trung bình; bảng trong
  `PER_SYMBOL_DETAIL` giữ thêm số dòng từng mã để vẽ phân bố.
Thêm `by_industry`: số mã và số dòng nến ngày, nến phút theo ngành ICB cấp 2 (clean
company_profile). Hàm đổi mã sang tên ngành do job truyền vào (`stocklake.analytics.icb`): dq
không import analytics.

Bảng clean đọc dưới khoá đọc `clean.<bảng>` như DQ. pyspark chỉ import trong hàm; các hàm thuần
(`value_columns`, `summarize_counts`, `industry_rows`, `long_rows`) test được không cần Spark.
"""

from __future__ import annotations

import statistics
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import nullcontext
from typing import Any

from stocklake.contracts.schemas import TableSchema

LAYERS = ("clean", "curated")
# Cột không tính là "giá trị/đặc trưng": meta, cờ, nhãn mục tiêu.
META_COLS = frozenset(
    {"source", "ingest_ts", "available_at", "feature_available_at", "dq_flags", "label_up_t5"}
)
DATE_COLS = ("trade_date", "obs_date", "snapshot_date", "published_ts", "run_ts", "bar_ts")
SOURCE_COLS = ("source", "feed", "series_id")
PER_SYMBOL_DETAIL = frozenset({"clean.daily_ohlcv", "clean.intraday_1m"})
INDEX_SYMBOLS = ("VNINDEX", "VN30")  # = stocklake.analytics._common.INDEX_SYMBOLS
UNKNOWN_INDUSTRY = "Không rõ"  # = stocklake.analytics.icb.UNKNOWN_INDUSTRY
LOCK_PREFIX = "clean."  # = stocklake.etl.raw_to_clean._common.LOCK_PREFIX


# ---------------------------------------------------------------- hàm thuần


def value_columns(schema: TableSchema) -> list[str]:
    """Cột giá trị (đặc trưng) của bảng: bỏ khoá chính, cột phân vùng, cột meta/nhãn."""
    skip = set(schema.primary_key) | set(schema.partition_by) | META_COLS
    return [c.name for c in schema.columns if c.name not in skip]


def summarize_counts(counts: Iterable[int]) -> dict[str, Any]:
    """n, min, trung vị, max, trung bình của các số đếm (rỗng -> n = 0, còn lại None)."""
    v = sorted(int(x) for x in counts)
    if not v:
        return {"n": 0, "min": None, "median": None, "max": None, "mean": None}
    return {
        "n": len(v),
        "min": v[0],
        "median": statistics.median(v),
        "max": v[-1],
        "mean": round(statistics.fmean(v), 3),
    }


def industry_rows(
    profile_rows: Iterable[Mapping[str, Any]],
    per_symbol: Mapping[str, Mapping[str, int]],
    name_of: Callable[[Any], str] | None = None,
) -> list[dict[str, Any]]:
    """Gom theo ngành ICB cấp 2: số mã và tổng số dòng của từng bảng trong `per_symbol`.

    `profile_rows`: các dòng clean company_profile (symbol, icb_code); mã chỉ số bị bỏ, mã trùng chỉ
    tính một lần (giữ icb_code đầu tiên khác null). `per_symbol`: {bảng: {mã: số dòng}}.
    `name_of`: mã ICB -> tên ngành (mặc định: giữ mã; null -> `Không rõ`).
    Sắp theo số mã giảm dần, rồi tên ngành; `Không rõ` (icb null/lạ) cuối cùng.
    """
    icb: dict[str, Any] = {}
    for r in profile_rows:
        sym = str(r.get("symbol") or "").strip().upper()
        if not sym or sym in INDEX_SYMBOLS:
            continue
        if icb.get(sym) is None:
            icb[sym] = r.get("icb_code")
    groups: dict[str, dict[str, Any]] = {}
    for sym, code in icb.items():
        name = name_of(code) if name_of else (str(code) if code else UNKNOWN_INDUSTRY)
        g = groups.setdefault(name, {"industry": name, "symbols": 0})
        g["symbols"] += 1
        for table, counts in per_symbol.items():
            g[f"rows_{table.split('.')[-1]}"] = g.get(f"rows_{table.split('.')[-1]}", 0) + int(
                counts.get(sym, 0)
            )
    return sorted(
        groups.values(),
        key=lambda g: (g["industry"] == UNKNOWN_INDUSTRY, -g["symbols"], g["industry"]),
    )


def long_rows(profile: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Dạng dài cho CSV: một dòng (table, section, key, metric, value) mỗi số."""
    out: list[dict[str, Any]] = []

    def add(table: str, section: str, key: Any, metric: str, value: Any) -> None:
        out.append(
            {"table": table, "section": section, "key": "" if key is None else str(key),
             "metric": metric, "value": value}
        )  # fmt: skip

    for t in profile.get("tables", []):
        name = t["table"]
        for m in ("rows", "columns", "value_columns", "files", "bytes", "space_consumed_bytes"):
            if t.get(m) is not None:
                add(name, "size", None, m, t[m])
        for col, rate in (t.get("null_rate") or {}).items():
            add(name, "null_rate", col, "null_rate", rate)
        for y, n in (t.get("by_year") or {}).items():
            add(name, "by_year", y, "rows", n)
        for s, n in (t.get("by_source") or {}).items():
            add(name, "by_source", s, "rows", n)
        for m, v in (t.get("per_symbol") or {}).items():
            add(name, "per_symbol", None, m, v)
    for g in profile.get("by_industry", []):
        for m, v in g.items():
            if m != "industry":
                add("clean.company_profile", "by_industry", g["industry"], m, v)
    for e in profile.get("errors", []):
        add(e.get("table", ""), "error", None, "error", e.get("error"))
    return out


# ---------------------------------------------------------------- Spark


def _fs_and_path(spark: Any, path: str) -> tuple[Any, Any]:
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()), p


def path_exists(spark: Any, path: str) -> bool:
    fs, p = _fs_and_path(spark, path)
    return bool(fs.exists(p))


def path_size(spark: Any, path: str) -> dict[str, int]:
    """Số file Parquet, byte của chúng, và dung lượng chiếm thật (gồm replication)."""
    fs, p = _fs_and_path(spark, path)
    cs = fs.getContentSummary(p)
    files = size = 0
    it = fs.listFiles(p, True)
    while it.hasNext():
        st = it.next()
        name = st.getPath().getName()
        if name.endswith(".parquet") and not name.startswith(("_", ".")):
            files += 1
            size += int(st.getLen())
    return {"files": files, "bytes": size, "space_consumed_bytes": int(cs.getSpaceConsumed())}


def _year_expr(df: Any) -> Any:
    from pyspark.sql import functions as F

    if "year" in df.columns:
        return F.col("year").cast("int")
    col = next((c for c in DATE_COLS if c in df.columns), None)
    return None if col is None else F.year(F.col(col))


def profile_df(df: Any, schema: TableSchema, *, keep_per_symbol: bool = False) -> dict[str, Any]:
    """Số dòng, tỷ lệ null, theo năm, theo nguồn, theo mã của một DataFrame."""
    from pyspark.sql import functions as F

    cols = [c.name for c in schema.columns if c.name in df.columns]
    aggs = [F.count(F.lit(1)).alias("__rows")]
    aggs += [F.sum(F.col(c).isNull().cast("long")).alias(f"__null_{i}") for i, c in enumerate(cols)]
    r = df.agg(*aggs).collect()[0]
    rows = int(r["__rows"])
    out: dict[str, Any] = {
        "rows": rows,
        "columns": len(schema.columns),
        "value_columns": len(value_columns(schema)),
        "null_rate": {
            c: (round(int(r[f"__null_{i}"] or 0) / rows, 6) if rows else None)
            for i, c in enumerate(cols)
        },
    }
    year = _year_expr(df)
    if year is not None:
        by = df.groupBy(year.alias("y")).count().collect()
        out["by_year"] = {
            str(x["y"]): int(x["count"])
            for x in sorted(by, key=lambda x: (x["y"] is None, x["y"] or 0))
        }
    src = next((c for c in SOURCE_COLS if c in df.columns), None)
    if src is not None:
        by = df.groupBy(src).count().collect()
        out["source_col"] = src
        out["by_source"] = {
            str(x[src]): int(x["count"])
            for x in sorted(by, key=lambda x: (-int(x["count"]), str(x[src])))
        }
    if "symbol" in df.columns:
        per = {str(x["symbol"]): int(x["count"]) for x in df.groupBy("symbol").count().collect()}
        out["per_symbol"] = summarize_counts(per.values())
        if keep_per_symbol:
            out["per_symbol_counts"] = dict(sorted(per.items()))
    return out


def read_table(spark: Any, path: str) -> Any:
    """Bảng clean/curated: basePath (cột phân vùng từ đường dẫn), chỉ file *.parquet."""
    return spark.read.option("basePath", path).option("pathGlobFilter", "*.parquet").parquet(path)


def run_profile(
    spark: Any,
    tables: Sequence[str] | None = None,
    industry_name: Callable[[Any], str] | None = None,
) -> dict[str, Any]:
    """Thống kê mọi bảng clean/curated có trên HDFS (hoặc chỉ `tables`, dạng `layer.name`).

    `industry_name`: mã ICB -> tên ngành cho `by_industry` (xem `industry_rows`).
    """
    from stocklake.common import locks
    from stocklake.contracts import ALL_SCHEMAS, table_path

    fs = locks.hadoop_fs(spark)
    out: dict[str, Any] = {"tables": [], "missing": [], "errors": []}
    per_symbol: dict[str, dict[str, int]] = {}
    profile_rows: list[dict[str, Any]] = []
    for schema in ALL_SCHEMAS:
        name = f"{schema.layer}.{schema.name}"
        if schema.layer not in LAYERS or (tables and name not in tables):
            continue
        path = table_path(schema.layer, schema.name)
        try:
            if not path_exists(spark, path):
                out["missing"].append(name)
                continue
            lock = (
                locks.read_lock(fs, f"{LOCK_PREFIX}{schema.name}")
                if schema.layer == "clean"
                else nullcontext()
            )
            with lock:
                df = read_table(spark, path)
                t = profile_df(df, schema, keep_per_symbol=name in PER_SYMBOL_DETAIL)
                if name == "clean.company_profile":
                    profile_rows = [r.asDict() for r in df.select("symbol", "icb_code").collect()]
            t = {"table": name, "path": path, **t, **path_size(spark, path)}
            if "per_symbol_counts" in t:
                per_symbol[name] = t["per_symbol_counts"]
            out["tables"].append(t)
        except Exception as exc:  # noqa: BLE001
            msg = str(exc)
            if "infer schema" in msg or "Path does not exist" in msg:
                out["missing"].append(name)
            else:
                out["errors"].append({"table": name, "error": msg[:500]})
    if profile_rows:
        out["by_industry"] = industry_rows(profile_rows, per_symbol, industry_name)
    return out
