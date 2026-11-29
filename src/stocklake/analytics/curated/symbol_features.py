"""clean -> curated/symbol_daily_features: feature theo (symbol, phiên t) cho mô hình T+5.

Phạm vi: cổ phiếu của universe (quyết định A), chỉ phần TỪ ngày niêm yết HOSE (quyết định
29/11/2026: nến và dòng khối ngoại có trade_date >= `listed_date` của clean company_profile; null
-> giữ hết; cắt trước mọi cửa sổ nên phiên HOSE đầu tiên có ret_1d null và các feature lịch sử
null tới khi đủ phiên HOSE; xem `_common`); phiên = các nến của chính mã đó, cửa sổ đếm theo
số nến của mã. Giá đã điều chỉnh bước giá giả đã biết (quyết định B) trước mọi phép tính.

Feature (c_k = close của nến thứ k trước t của cùng mã; null nếu chưa đủ lịch sử):
- ret_1d, ret_5d, ret_20d = c_t / c_{t-k} - 1 với k = 1, 5, 20 (null nếu c_{t-k} <= 0).
- vol_20d = độ lệch chuẩn MẪU của 20 ret_1d gần nhất kết thúc tại t (cần đủ 20 giá trị).
- volume_ratio_20d = volume_t / trung bình volume của 20 nến TRƯỚC t (không gồm t); null nếu
  chưa đủ 20 nến hoặc trung bình = 0.
- foreign_net_5d = tổng net_val của 5 dòng khối ngoại gần nhất của mã có trade_date < t (khối
  ngoại ngày t chỉ có lúc 18:00 > 15:30); null nếu 5 dòng đó chưa đủ (trước lịch sử khối ngoại).
  Không ép dòng gần nhất phải đúng phiên t-1: số dòng mà dòng gần nhất cũ hơn phiên trước của mã
  được báo ở `foreign_flow.stale_rows`.
- macro_vol_20d = trung bình trên 6 chuỗi yahoo (MACRO_SERIES) của độ lệch chuẩn mẫu 20
  log-change gần nhất ln(v_i / v_{i-1}) (các quan sát liên tiếp theo obs_date của chuỗi), lấy
  trạng thái của chuỗi tại quan sát mới nhất mà MỌI quan sát trong cửa sổ (21 quan sát) có
  available_at <= t 15:30 giờ VN (as-of theo available_at, không theo ngày lịch: phiên Mỹ D
  dùng được từ D+1 08:00 VN). Null nếu một trong 6 chuỗi chưa đủ 20 log-change hợp lệ.
- sp500_ret_1d = lợi suất 1 phiên của S&P 500 (chuỗi `^GSPC`): v_i / v_{i-1} - 1 (quan sát
  liên tiếp theo obs_date của chuỗi), lấy tại quan sát mới nhất mà cả 2 quan sát dùng để tính có
  available_at <= t 15:30 giờ VN (as-of theo available_at như macro_vol_20d; thường là phiên Mỹ
  đóng cửa đêm trước t). Null nếu quan sát đó không có quan sát liền trước hoặc v_{i-1} <= 0.
- label_up_t5 = 1 nếu c_{t+5} > c_t, 0 nếu không; null nếu chưa có nến t+5. KHÔNG là feature,
  không tính vào feature_available_at.
- feature_available_at = max available_at của mọi dòng đầu vào: các nến t-20..t (đủ cho mọi cửa
  sổ giá/khối lượng), 5 dòng khối ngoại đã dùng (khi foreign_net_5d khác null), các quan sát vĩ mô
  đã dùng (khi macro_vol_20d khác null), 2 quan sát S&P 500 đã dùng (khi sp500_ret_1d khác
  null).

Chặn rò rỉ (quyết định C): thời điểm dự đoán của (symbol, t) là t 15:30 giờ VN; job đếm bằng
một phép gộp Spark số dòng có feature_available_at null hoặc > thời điểm dự đoán. Có dù chỉ một
dòng -> `LeakageGuardError`, KHÔNG ghi gì (job thoát mã khác 0).

Khoá đọc clean (LOCK_ORDER): daily_ohlcv, company_profile, foreign_flow, macro_daily; đầu vào được
persist + đếm trong khoá rồi nhả. Ghi: ~4 file, chia theo khoảng (symbol, trade_date), ghi thư mục
tạm rồi đổi chỗ (xem `write_overwrite_swap`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stocklake.analytics._common import (
    PREDICTION_TIME_VN,
    MissingCleanTable,
    before_listing_col,
    clean_read_locks,
    contract_select,
    cut_to_hose_listing,
    empty_hose_listing_report,
    hose_listing_report,
    prediction_ts_col,
    read_table,
    universe_listing,
    waited_s,
    write_overwrite_swap,
)
from stocklake.analytics.price_steps import (
    FACTOR_COL,
    KnownPriceStep,
    apply_price_steps,
    load_price_steps,
)
from stocklake.common.logging import get_logger
from stocklake.contracts import get_schema, table_path, to_spark
from stocklake.contracts.paths import DATA_BASE

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

CURATED = get_schema("curated", "symbol_daily_features")
CLEAN_TABLES = ("daily_ohlcv", "company_profile", "foreign_flow", "macro_daily")
MACRO_SERIES = ("^TNX", "DX-Y.NYB", "BZ=F", "^GSPC", "^VIX", "VND=X")
SP500_SERIES = "^GSPC"  # thuộc MACRO_SERIES nên đã có trong bảng vĩ mô đã lọc
FEATURES = (
    "ret_1d",
    "ret_5d",
    "ret_20d",
    "vol_20d",
    "volume_ratio_20d",
    "foreign_net_5d",
    "macro_vol_20d",
    "sp500_ret_1d",
)
WINDOW = 20
FLOW_WINDOW = 5
OUTPUT_FILES = 4
DROPPED_SYMBOLS_MAX = 50


class LeakageGuardError(RuntimeError):
    """Có dòng feature_available_at > thời điểm dự đoán; `result` mang số đếm và mẫu."""

    def __init__(self, message: str, result: dict[str, Any]) -> None:
        super().__init__(message)
        self.result = result


# ---------------------------------------------------------------- phép tính (thuần DataFrame)


def bar_features(stocks: DataFrame) -> DataFrame:
    """Feature từ nến ngày. `stocks`: symbol, trade_date, close, volume, available_at (đã điều
    chỉnh). Thêm ret_*, vol_20d, volume_ratio_20d, label_up_t5, bar_avail, prev_trade_date."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("symbol").orderBy("trade_date")

    def ret(k: int):
        prev = F.lag("close", k).over(w)
        return F.when(prev > 0, F.col("close") / prev - F.lit(1.0))

    df = (
        stocks.withColumn("ret_1d", ret(1))
        .withColumn("ret_5d", ret(5))
        .withColumn("ret_20d", ret(WINDOW))
        .withColumn("prev_trade_date", F.lag("trade_date", 1).over(w))
    )
    w_cur = w.rowsBetween(-(WINDOW - 1), 0)
    df = df.withColumn(
        "vol_20d",
        F.when(F.count("ret_1d").over(w_cur) == WINDOW, F.stddev_samp("ret_1d").over(w_cur)),
    )
    w_prev = w.rowsBetween(-WINDOW, -1)
    mean_prev = F.avg("volume").over(w_prev)
    df = df.withColumn(
        "volume_ratio_20d",
        F.when(
            (F.count("volume").over(w_prev) == WINDOW) & (mean_prev > 0),
            F.col("volume") / mean_prev,
        ),
    )
    # Mọi nến mà các cửa sổ trên có thể chạm tới: t-20..t.
    df = df.withColumn("bar_avail", F.max("available_at").over(w.rowsBetween(-WINDOW, 0)))
    lead = F.lead("close", FLOW_WINDOW).over(w)
    return df.withColumn(
        "label_up_t5",
        F.when(lead.isNotNull(), F.when(lead > F.col("close"), 1).otherwise(0)),
    )


def attach_foreign_flow(bars: DataFrame, flows: DataFrame) -> DataFrame:
    """Thêm foreign_net_5d, flow_avail, flow_date vào `bars` (as-of chặt: dòng khối ngoại có
    trade_date < t). `flows`: symbol, trade_date, net_val, available_at."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    wf = Window.partitionBy("symbol").orderBy("trade_date").rowsBetween(-(FLOW_WINDOW - 1), 0)
    f = flows.select(
        "symbol",
        "trade_date",
        F.lit(1).alias("_k"),
        F.struct(
            F.col("trade_date").alias("flow_date"),
            F.when(F.count("net_val").over(wf) == FLOW_WINDOW, F.sum("net_val").over(wf)).alias(
                "net5"
            ),
            F.max("available_at").over(wf).alias("avail5"),
        ).alias("_flow"),
    )
    # Cùng ngày: nến (_k = 0) đứng TRƯỚC dòng khối ngoại (_k = 1) -> khối ngoại ngày t không dùng.
    u = bars.withColumn("_k", F.lit(0)).unionByName(f, allowMissingColumns=True)
    w = (
        Window.partitionBy("symbol")
        .orderBy("trade_date", "_k")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    u = u.withColumn("_asof", F.last("_flow", ignorenulls=True).over(w)).filter(F.col("_k") == 0)
    net5 = F.col("_asof.net5")
    return u.select(
        *bars.columns,
        net5.alias("foreign_net_5d"),
        F.when(net5.isNotNull(), F.col("_asof.avail5")).alias("flow_avail"),
        F.when(net5.isNotNull(), F.col("_asof.flow_date")).alias("flow_date"),
    )


def macro_series_state(macro: DataFrame) -> DataFrame:
    """Trạng thái từng chuỗi tại mỗi quan sát: series_id, obs_date, std20, avail20.

    `macro`: series_id, obs_date, value, available_at (đã lọc MACRO_SERIES, value khác null).
    std20 = độ lệch chuẩn mẫu của 20 log-change gần nhất (null nếu chưa đủ 20 giá trị hợp lệ);
    avail20 = max available_at của 21 quan sát mà std20 dùng.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("series_id").orderBy("obs_date")
    prev = F.lag("value").over(w)
    m = macro.withColumn(
        "lchg", F.when((prev > 0) & (F.col("value") > 0), F.log(F.col("value") / prev))
    )
    w20 = w.rowsBetween(-(WINDOW - 1), 0)
    return m.select(
        "series_id",
        "obs_date",
        F.when(F.count("lchg").over(w20) == WINDOW, F.stddev_samp("lchg").over(w20)).alias("std20"),
        F.max("available_at").over(w.rowsBetween(-WINDOW, 0)).alias("avail20"),
    )


def macro_by_date(state: DataFrame, dates: DataFrame) -> DataFrame:
    """As-of theo available_at: mỗi trade_date của `dates` -> macro_vol_20d, macro_avail.

    Với mỗi chuỗi lấy dòng trạng thái cuối cùng (theo avail20 rồi obs_date) có avail20 <= t
    15:30 giờ VN; macro_vol_20d = trung bình std20 của 6 chuỗi, null nếu thiếu chuỗi nào.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    series = state.sparkSession.createDataFrame([(s,) for s in MACRO_SERIES], "series_id string")
    d = (
        dates.select("trade_date")
        .distinct()
        .crossJoin(series)
        .select(
            "series_id",
            "trade_date",
            prediction_ts_col("trade_date").alias("_t"),
            F.lit(1).alias("_k"),
        )
    )
    s = state.select(
        "series_id",
        F.col("avail20").alias("_t"),
        F.lit(0).alias("_k"),
        F.col("obs_date").alias("_o"),
        F.struct("obs_date", "std20", "avail20").alias("_m"),
    )
    # Cùng thời điểm: quan sát (_k = 0) đứng trước ngày -> available_at == t 15:30 được dùng (<=).
    w = (
        Window.partitionBy("series_id")
        .orderBy("_t", "_k", "_o")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    u = d.unionByName(s, allowMissingColumns=True)
    u = u.withColumn("_asof", F.last("_m", ignorenulls=True).over(w)).filter(F.col("_k") == 1)
    n_ok = F.count(F.col("_asof.std20"))
    return u.groupBy("trade_date").agg(
        F.when(n_ok == len(MACRO_SERIES), F.avg(F.col("_asof.std20"))).alias("macro_vol_20d"),
        F.when(n_ok == len(MACRO_SERIES), F.max(F.col("_asof.avail20"))).alias("macro_avail"),
    )


def sp500_ret_state(macro: DataFrame) -> DataFrame:
    """Lợi suất 1 phiên của S&P 500 tại mỗi quan sát: series_id, obs_date, ret1, avail2.

    `macro`: series_id, obs_date, value, available_at (value khác null; chuỗi khác `^GSPC` bị
    bỏ). ret1 = value / value của quan sát liền trước (theo obs_date) - 1, null nếu không có quan
    sát trước hoặc giá trị đó <= 0; avail2 = max available_at của 2 quan sát mà ret1 dùng (chỉ
    quan sát hiện tại nếu không có quan sát trước).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("series_id").orderBy("obs_date")
    prev = F.lag("value").over(w)
    return macro.filter(F.col("series_id") == SP500_SERIES).select(
        "series_id",
        "obs_date",
        F.when(prev > 0, F.col("value") / prev - F.lit(1.0)).alias("ret1"),
        F.greatest("available_at", F.lag("available_at").over(w)).alias("avail2"),
    )


def sp500_by_date(state: DataFrame, dates: DataFrame) -> DataFrame:
    """As-of theo available_at: mỗi trade_date của `dates` -> sp500_ret_1d, sp500_avail.

    Lấy dòng cuối cùng (theo avail2 rồi obs_date) của `sp500_ret_state` có avail2 <= t 15:30
    giờ VN; sp500_avail = avail2 của dòng đó (null khi sp500_ret_1d null).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    d = (
        dates.select("trade_date")
        .distinct()
        .select(
            F.lit(SP500_SERIES).alias("series_id"),
            "trade_date",
            prediction_ts_col("trade_date").alias("_t"),
            F.lit(1).alias("_k"),
        )
    )
    s = state.select(
        "series_id",
        F.col("avail2").alias("_t"),
        F.lit(0).alias("_k"),
        F.col("obs_date").alias("_o"),
        F.struct("obs_date", "ret1", "avail2").alias("_m"),
    )
    # Cùng thời điểm: quan sát (_k = 0) đứng trước ngày -> available_at == t 15:30 được dùng (<=).
    w = (
        Window.partitionBy("series_id")
        .orderBy("_t", "_k", "_o")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    u = d.unionByName(s, allowMissingColumns=True)
    u = u.withColumn("_asof", F.last("_m", ignorenulls=True).over(w)).filter(F.col("_k") == 1)
    ret = F.col("_asof.ret1")
    return u.select(
        "trade_date",
        ret.alias("sp500_ret_1d"),
        F.when(ret.isNotNull(), F.col("_asof.avail2")).alias("sp500_avail"),
    )


def compute_symbol_features(
    stocks: DataFrame, flows: DataFrame | None, macro: DataFrame | None
) -> DataFrame:
    """Dựng bảng feature (cột contract + `flow_stale` để báo cáo).

    `stocks`: symbol, trade_date, close, volume, available_at (universe, đã điều chỉnh).
    `flows`: symbol, trade_date, net_val, available_at (universe) hoặc None.
    `macro`: series_id, obs_date, value, available_at (6 chuỗi yahoo) hoặc None.
    """
    from pyspark.sql import functions as F

    bars = bar_features(stocks)
    if flows is not None:
        df = attach_foreign_flow(bars, flows)
    else:
        df = (
            bars.withColumn("foreign_net_5d", F.lit(None).cast("double"))
            .withColumn("flow_avail", F.lit(None).cast("timestamp"))
            .withColumn("flow_date", F.lit(None).cast("date"))
        )
    if macro is not None:
        dates = stocks.select("trade_date")
        per_date = macro_by_date(macro_series_state(macro), dates)
        sp500 = sp500_by_date(sp500_ret_state(macro), dates)
        df = df.join(F.broadcast(per_date), "trade_date", "left").join(
            F.broadcast(sp500), "trade_date", "left"
        )
    else:
        df = (
            df.withColumn("macro_vol_20d", F.lit(None).cast("double"))
            .withColumn("macro_avail", F.lit(None).cast("timestamp"))
            .withColumn("sp500_ret_1d", F.lit(None).cast("double"))
            .withColumn("sp500_avail", F.lit(None).cast("timestamp"))
        )
    df = df.withColumn(
        "feature_available_at",
        F.greatest("bar_avail", "flow_avail", "macro_avail", "sp500_avail"),
    ).withColumn(
        "flow_stale",
        F.coalesce(F.col("flow_date") < F.col("prev_trade_date"), F.lit(False)),
    )
    types = {f.name: f.dataType for f in to_spark(CURATED).fields}
    return df.select(
        *[F.col(c).cast(types[c]).alias(c) for c in CURATED.column_names], "flow_stale"
    )


# ---------------------------------------------------------------- job


def check_leakage(feats: DataFrame) -> dict[str, Any]:
    """Một phép gộp Spark: số dòng kiểm và số dòng vi phạm (feature_available_at null hoặc >
    t 15:30 giờ VN); kèm tối đa 5 dòng mẫu khi có vi phạm."""
    from pyspark.sql import functions as F

    fa = F.col("feature_available_at")
    bad = fa.isNull() | (fa > prediction_ts_col("trade_date"))
    row = feats.agg(
        F.count(F.lit(1)).alias("n"), F.sum(F.when(bad, 1).otherwise(0)).alias("bad")
    ).collect()[0]
    out: dict[str, Any] = {
        "rule": f"feature_available_at <= trade_date {PREDICTION_TIME_VN:%H:%M} Asia/Ho_Chi_Minh",
        "rows_checked": int(row["n"]),
        "violations": int(row["bad"] or 0),
        "sample": [],
    }
    if out["violations"]:
        fmt = "yyyy-MM-dd'T'HH:mm:ss"  # theo timezone của session (UTC trên cụm)
        sample = (
            feats.filter(bad)
            .select(
                "symbol",
                F.col("trade_date").cast("string").alias("trade_date"),
                F.date_format("feature_available_at", fmt).alias("feature_available_at"),
                F.date_format(prediction_ts_col("trade_date"), fmt).alias("prediction_time"),
            )
            .limit(5)
            .collect()
        )
        out["sample"] = [r.asDict() for r in sample]
    return out


def _empty_result(steps: tuple[KnownPriceStep, ...]) -> dict[str, Any]:
    return {
        "table": "curated.symbol_daily_features",
        "rows": 0,
        "symbols": 0,
        "first_trade_date": None,
        "last_trade_date": None,
        "null_counts": dict.fromkeys(FEATURES, 0),
        "ret_1d_abs_gt_10pct": 0,
        "ret_1d_abs_gt_7_5pct": 0,
        "label": {"non_null": 0, "ones": 0, "share_up": None},
        "hose_listing_filter": empty_hose_listing_report(),
        "leakage_guard": {"rows_checked": 0, "violations": 0, "sample": []},
        "known_price_steps": {
            "entries": [s.to_json() for s in steps],
            "adjusted_rows": 0,
            "adjusted_symbols": [],
        },
        "universe": {
            "symbols": 0,
            "daily_rows_in": 0,
            "daily_rows_used": 0,
            "daily_rows_dropped": 0,
            "dropped_symbols": [],
        },
        "foreign_flow": {"rows_used": 0, "stale_rows": 0},
        "macro": {
            "series_expected": list(MACRO_SERIES),
            "series_found": [],
            "sp500_series": SP500_SERIES,
        },
        "files": OUTPUT_FILES,
        "lock_waited_s": 0.0,
        "written": False,
        "path": None,
    }


def run_symbol_daily_features(
    spark: SparkSession,
    *,
    base: str = DATA_BASE,
    lock_fs: Any = None,
    price_steps: tuple[KnownPriceStep, ...] | None = None,
    files: int = OUTPUT_FILES,
) -> dict[str, Any]:
    """Dựng, kiểm rò rỉ rồi ghi đè curated/symbol_daily_features; trả dict JSON-serialisable.

    `lock_fs`: None -> khoá HDFS, False -> không khoá (test), hoặc một LockFs. `price_steps`
    None -> đọc conf/app/dq_notes.yaml. Vi phạm chặn rò rỉ -> `LeakageGuardError` (chưa ghi gì);
    thiếu clean daily_ohlcv/company_profile -> `MissingCleanTable`.
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    steps = load_price_steps() if price_steps is None else tuple(price_steps)
    result = _empty_result(steps)
    result["files"] = int(files)
    persisted: list[DataFrame] = []

    def keep(df: DataFrame) -> DataFrame:
        df = df.persist(StorageLevel.MEMORY_AND_DISK)
        persisted.append(df)
        return df

    try:
        with clean_read_locks(spark, CLEAN_TABLES, lock_fs) as handles:
            daily = read_table(
                spark,
                "clean",
                "daily_ohlcv",
                base,
                ("symbol", "trade_date", "close", "volume", "available_at"),
            )
            profile = read_table(spark, "clean", "company_profile", base, ("symbol", "listed_date"))
            if daily is None or profile is None:
                pairs = (("daily_ohlcv", daily), ("company_profile", profile))
                missing = [n for n, d in pairs if d is None]
                raise MissingCleanTable(f"Thiếu bảng clean bắt buộc: {missing}")
            flow_raw = read_table(
                spark,
                "clean",
                "foreign_flow",
                base,
                ("symbol", "trade_date", "net_val", "available_at"),
            )
            macro_cols = ("series_id", "obs_date", "value", "available_at")
            macro_raw = read_table(spark, "clean", "macro_daily", base, macro_cols)

            universe = keep(universe_listing(profile))
            result["universe"]["symbols"] = universe.count()
            tagged = keep(
                daily.join(universe.withColumn("_in_universe", F.lit(True)), "symbol", "left")
            )
            counts = tagged.agg(
                F.count(F.lit(1)).alias("n"),
                F.sum(F.when(F.col("_in_universe").isNull(), 1).otherwise(0)).alias("dropped"),
            ).collect()[0]
            result["universe"]["daily_rows_in"] = int(counts["n"])
            result["universe"]["daily_rows_dropped"] = int(counts["dropped"] or 0)
            result["hose_listing_filter"] = hose_listing_report(
                tagged.filter(F.col("_in_universe").isNotNull()), universe
            )
            dropped = (
                tagged.filter(F.col("_in_universe").isNull())
                .select("symbol")
                .distinct()
                .orderBy("symbol")
                .limit(DROPPED_SYMBOLS_MAX)
                .collect()
            )
            result["universe"]["dropped_symbols"] = [r["symbol"] for r in dropped]

            flows = None
            if flow_raw is not None:
                flows = keep(cut_to_hose_listing(flow_raw, universe))
                result["foreign_flow"]["rows_used"] = flows.count()
            macro = None
            if macro_raw is not None:
                macro = keep(
                    macro_raw.filter(
                        F.col("series_id").isin(*MACRO_SERIES) & F.col("value").isNotNull()
                    )
                )
                found = macro.select("series_id").distinct().collect()
                result["macro"]["series_found"] = sorted(r["series_id"] for r in found)
                if not result["macro"]["series_found"]:
                    macro = None
            result["lock_waited_s"] = waited_s(handles)

        # Ngoài khoá: chỉ dùng bản đã persist.
        stocks = apply_price_steps(
            tagged.filter(F.col("_in_universe").isNotNull() & ~before_listing_col()).drop(
                "_in_universe", "listed_date"
            ),
            steps,
        )
        result["universe"]["daily_rows_used"] = (
            result["universe"]["daily_rows_in"]
            - result["universe"]["daily_rows_dropped"]
            - result["hose_listing_filter"]["rows_before_listing_dropped"]
        )
        adj = stocks.filter(F.col(FACTOR_COL) != 1.0)
        result["known_price_steps"]["adjusted_rows"] = adj.count()
        result["known_price_steps"]["adjusted_symbols"] = sorted(
            r["symbol"] for r in adj.select("symbol").distinct().collect()
        )

        feats = keep(
            compute_symbol_features(
                stocks.select("symbol", "trade_date", "close", "volume", "available_at"),
                flows,
                macro,
            )
        )
        null_aggs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in FEATURES]
        st = feats.agg(
            F.count(F.lit(1)).alias("n"),
            F.countDistinct("symbol").alias("symbols"),
            F.min("trade_date").alias("first"),
            F.max("trade_date").alias("last"),
            F.count("label_up_t5").alias("label_n"),
            F.sum(F.coalesce(F.col("label_up_t5"), F.lit(0))).alias("label_ones"),
            F.sum(F.when(F.col("flow_stale"), 1).otherwise(0)).alias("stale"),
            F.sum(F.when(F.abs(F.col("ret_1d")) > 0.10, 1).otherwise(0)).alias("jump10"),
            F.sum(F.when(F.abs(F.col("ret_1d")) > 0.075, 1).otherwise(0)).alias("jump75"),
            *null_aggs,
        ).collect()[0]
        result["rows"] = int(st["n"])
        result["symbols"] = int(st["symbols"])
        if st["first"] is not None:
            result["first_trade_date"] = st["first"].isoformat()
            result["last_trade_date"] = st["last"].isoformat()
        result["ret_1d_abs_gt_10pct"] = int(st["jump10"] or 0)
        result["ret_1d_abs_gt_7_5pct"] = int(st["jump75"] or 0)
        result["null_counts"] = {c: int(st[c] or 0) for c in FEATURES}
        n_label = int(st["label_n"] or 0)
        ones = int(st["label_ones"] or 0)
        result["label"] = {
            "non_null": n_label,
            "ones": ones,
            "share_up": round(ones / n_label, 6) if n_label else None,
        }
        result["foreign_flow"]["stale_rows"] = int(st["stale"] or 0)

        guard = check_leakage(feats)
        result["leakage_guard"] = guard
        if guard["violations"]:
            msg = (
                f"Chặn rò rỉ: {guard['violations']}/{guard['rows_checked']} dòng có "
                "feature_available_at > t 15:30 giờ VN; KHÔNG ghi curated.symbol_daily_features"
            )
            log.error("%s; mẫu: %s", msg, guard["sample"])
            raise LeakageGuardError(msg, result)

        if result["rows"]:
            path = table_path("curated", CURATED.name, base)
            out = (
                contract_select(feats, CURATED)
                .repartitionByRange(max(1, int(files)), "symbol", "trade_date")
                .sortWithinPartitions("symbol", "trade_date")
            )
            write_overwrite_swap(spark, out, path)
            result["written"] = True
            result["path"] = path
    finally:
        for df in persisted:
            df.unpersist()
    log.info("curated symbol_daily_features: %s", result)
    return result
