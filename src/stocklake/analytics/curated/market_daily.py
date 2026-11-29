"""clean -> curated/market_daily: tổng hợp thị trường theo phiên.

Định nghĩa (một dòng mỗi ngày `is_trading_day` của clean trading_calendar):
- Cắt theo niêm yết HOSE (quyết định 29/11/2026): mỗi cổ phiếu chỉ dùng nến có trade_date >=
  `listed_date` của clean company_profile (null -> giữ hết), cắt TRƯỚC khi tính close phiên trước
  nên phiên HOSE đầu tiên của mã không thuộc tập nào; xem `_common`. Dòng VNINDEX không bị cắt.
- Tập mã của phiên D: cổ phiếu trong universe (quyết định A: có trong clean company_profile, bỏ
  VNINDEX/VN30) có nến ngày D VÀ có giá đóng cửa phiên trước của chính mã đó (phiên đầu tiên của
  một mã không thuộc tập nào). Giá đã điều chỉnh bước giá giả đã biết (quyết định B) trước khi so.
- advancers / decliners / unchanged: close_D so với close phiên trước của cùng mã; "đứng giá" khi
  |close_D - close_prev| <= 1e-9 × close_prev (dung sai số thực).
- total_volume: tổng volume của tập mã đó; total_value: tổng close × volume — XẤP XỈ, vì clean chỉ
  có giá ĐÃ ĐIỀU CHỈNH và không có cột giá trị khớp lệnh (`total_value_basis` =
  "adjusted_close_x_volume"); giá trị xa trong quá khứ bị kéo thấp theo các lần điều chỉnh.
- foreign_net_val: `net_val` của dòng `VNINDEX` (toàn thị trường) trong clean foreign_flow; null
  trước khi có dữ liệu khối ngoại (2018-08-30) hoặc thiếu dòng ngày đó.
- vnindex_close: close của dòng `VNINDEX` trong clean daily_ohlcv (không điều chỉnh).
- Phiên lịch không có nến cổ phiếu nào: advancers/decliners/unchanged = 0, tổng = 0.
- Thiếu trading_calendar (hoặc không có ngày giao dịch): dùng các ngày có nến VNINDEX
  (`calendar_source` = "vnindex_bars").

Khoá đọc clean (theo LOCK_ORDER): daily_ohlcv, company_profile, foreign_flow, trading_calendar;
đầu vào được persist + đếm trong khoá rồi nhả. Ghi: bảng nhỏ (~3k dòng), một file, sắp theo
trade_date, ghi thư mục tạm rồi đổi chỗ (xem `write_overwrite_swap`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stocklake.analytics._common import (
    INDEX_SYMBOL,
    TOTAL_VALUE_BASIS,
    MissingCleanTable,
    before_listing_col,
    clean_read_locks,
    contract_select,
    empty_hose_listing_report,
    hose_listing_report,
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
from stocklake.contracts import get_schema, table_path
from stocklake.contracts.paths import DATA_BASE

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

CURATED = get_schema("curated", "market_daily")
CLEAN_TABLES = ("daily_ohlcv", "company_profile", "foreign_flow", "trading_calendar")
UNCHANGED_REL_TOL = 1e-9


def compute_market_daily(
    stocks: DataFrame,
    vnindex: DataFrame,
    market_flow: DataFrame | None,
    calendar: DataFrame,
) -> DataFrame:
    """Dựng market_daily từ các khung đã chuẩn bị.

    `stocks`: (symbol, trade_date, close, volume) của universe, ĐÃ điều chỉnh bước giá.
    `vnindex`: (trade_date, vnindex_close). `market_flow`: (trade_date, foreign_net_val) hoặc
    None. `calendar`: (trade_date) các phiên giao dịch.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("symbol").orderBy("trade_date")
    s = stocks.withColumn("prev_close", F.lag("close").over(w)).filter(
        F.col("prev_close").isNotNull() & F.col("close").isNotNull()
    )
    diff = F.col("close") - F.col("prev_close")
    tol = F.abs(F.col("prev_close")) * F.lit(UNCHANGED_REL_TOL)
    agg = s.groupBy("trade_date").agg(
        F.sum(F.when(diff > tol, 1).otherwise(0)).alias("advancers"),
        F.sum(F.when(diff < -tol, 1).otherwise(0)).alias("decliners"),
        F.sum(F.when(F.abs(diff) <= tol, 1).otherwise(0)).alias("unchanged"),
        F.sum("volume").alias("total_volume"),
        F.sum(F.col("close") * F.col("volume")).alias("total_value"),
    )
    out = calendar.select("trade_date").distinct().join(agg, "trade_date", "left")
    if market_flow is not None:
        out = out.join(market_flow, "trade_date", "left")
    else:
        out = out.withColumn("foreign_net_val", F.lit(None).cast("double"))
    out = out.join(vnindex, "trade_date", "left")
    out = out.select(
        "trade_date",
        F.coalesce(F.col("advancers"), F.lit(0)).alias("advancers"),
        F.coalesce(F.col("decliners"), F.lit(0)).alias("decliners"),
        F.coalesce(F.col("unchanged"), F.lit(0)).alias("unchanged"),
        F.coalesce(F.col("total_volume"), F.lit(0)).alias("total_volume"),
        F.coalesce(F.col("total_value"), F.lit(0.0)).alias("total_value"),
        "foreign_net_val",
        "vnindex_close",
    )
    return contract_select(out, CURATED)


def _empty_result(steps: tuple[KnownPriceStep, ...]) -> dict[str, Any]:
    return {
        "table": "curated.market_daily",
        "rows": 0,
        "first_trade_date": None,
        "last_trade_date": None,
        "calendar_source": None,
        "sessions_without_stock_bars": 0,
        "null_foreign_net_val": 0,
        "null_vnindex_close": 0,
        "total_value_basis": TOTAL_VALUE_BASIS,
        "universe_symbols": 0,
        "daily_rows_in": 0,
        "daily_rows_used": 0,
        "daily_rows_dropped_universe": 0,
        "hose_listing_filter": empty_hose_listing_report(),
        "known_price_steps": {
            "entries": [s.to_json() for s in steps],
            "adjusted_rows": 0,
            "adjusted_symbols": [],
        },
        "lock_waited_s": 0.0,
        "written": False,
        "path": None,
    }


def run_market_daily(
    spark: SparkSession,
    *,
    base: str = DATA_BASE,
    lock_fs: Any = None,
    price_steps: tuple[KnownPriceStep, ...] | None = None,
) -> dict[str, Any]:
    """Dựng và ghi đè curated/market_daily; trả dict JSON-serialisable.

    `lock_fs`: None -> khoá HDFS, False -> không khoá (test), hoặc một LockFs. `price_steps`
    None -> đọc `known_price_basis_diffs` từ conf/app/dq_notes.yaml. Thiếu clean daily_ohlcv
    hoặc company_profile -> `MissingCleanTable`.
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    steps = load_price_steps() if price_steps is None else tuple(price_steps)
    result = _empty_result(steps)
    persisted: list[DataFrame] = []
    try:
        with clean_read_locks(spark, CLEAN_TABLES, lock_fs) as handles:
            daily = read_table(
                spark, "clean", "daily_ohlcv", base, ("symbol", "trade_date", "close", "volume")
            )
            profile = read_table(spark, "clean", "company_profile", base, ("symbol", "listed_date"))
            if daily is None or profile is None:
                pairs = (("daily_ohlcv", daily), ("company_profile", profile))
                missing = [n for n, d in pairs if d is None]
                raise MissingCleanTable(f"Thiếu bảng clean bắt buộc: {missing}")
            flow = read_table(
                spark, "clean", "foreign_flow", base, ("symbol", "trade_date", "net_val")
            )
            cal = read_table(spark, "clean", "trading_calendar", base)

            universe = universe_listing(profile).persist(StorageLevel.MEMORY_AND_DISK)
            persisted.append(universe)
            result["universe_symbols"] = universe.count()

            # Mọi dòng daily, gắn cờ thuộc universe; đọc clean daily MỘT lần.
            tagged = daily.join(
                universe.withColumn("_in_universe", F.lit(True)), "symbol", "left"
            ).persist(StorageLevel.MEMORY_AND_DISK)
            persisted.append(tagged)
            counts = tagged.agg(
                F.count(F.lit(1)).alias("n"),
                F.sum(F.when(F.col("_in_universe").isNull(), 1).otherwise(0)).alias("dropped"),
            ).collect()[0]
            result["daily_rows_in"] = int(counts["n"])
            result["daily_rows_dropped_universe"] = int(counts["dropped"] or 0)
            in_universe = tagged.filter(F.col("_in_universe").isNotNull())
            result["hose_listing_filter"] = hose_listing_report(in_universe, universe)
            vnindex = tagged.filter(F.col("symbol") == INDEX_SYMBOL).select(
                "trade_date", F.col("close").alias("vnindex_close")
            )
            market_flow = None
            if flow is not None:
                market_flow = (
                    flow.filter(F.col("symbol") == INDEX_SYMBOL)
                    .select("trade_date", F.col("net_val").alias("foreign_net_val"))
                    .persist(StorageLevel.MEMORY_AND_DISK)
                )
                persisted.append(market_flow)
                market_flow.count()
            calendar = None
            if cal is not None:
                calendar = (
                    cal.filter(F.col("is_trading_day"))
                    .select("trade_date")
                    .persist(StorageLevel.MEMORY_AND_DISK)
                )
                persisted.append(calendar)
                if calendar.count() == 0:
                    calendar = None
            result["lock_waited_s"] = waited_s(handles)
        # Ngoài khoá: chỉ dùng bản đã persist.
        stocks = apply_price_steps(
            tagged.filter(F.col("_in_universe").isNotNull() & ~before_listing_col()).drop(
                "_in_universe", "listed_date"
            ),
            steps,
        )
        adj = stocks.filter(F.col(FACTOR_COL) != 1.0)
        result["daily_rows_used"] = (
            result["daily_rows_in"]
            - result["daily_rows_dropped_universe"]
            - result["hose_listing_filter"]["rows_before_listing_dropped"]
        )
        result["known_price_steps"]["adjusted_rows"] = adj.count()
        result["known_price_steps"]["adjusted_symbols"] = sorted(
            r["symbol"] for r in adj.select("symbol").distinct().collect()
        )
        if calendar is None:
            calendar = vnindex.select("trade_date")
            result["calendar_source"] = "vnindex_bars"
        else:
            result["calendar_source"] = "trading_calendar"
        out = compute_market_daily(
            stocks.select("symbol", "trade_date", "close", "volume"),
            vnindex,
            market_flow,
            calendar,
        ).persist(StorageLevel.MEMORY_AND_DISK)
        persisted.append(out)
        stats = out.agg(
            F.count(F.lit(1)).alias("n"),
            F.min("trade_date").alias("first"),
            F.max("trade_date").alias("last"),
            F.sum(
                F.when(
                    F.col("advancers") + F.col("decliners") + F.col("unchanged") == 0, 1
                ).otherwise(0)
            ).alias("empty"),
            F.sum(F.when(F.col("foreign_net_val").isNull(), 1).otherwise(0)).alias("null_fnv"),
            F.sum(F.when(F.col("vnindex_close").isNull(), 1).otherwise(0)).alias("null_vni"),
        ).collect()[0]
        result["rows"] = int(stats["n"])
        if stats["first"] is not None:
            result["first_trade_date"] = stats["first"].isoformat()
            result["last_trade_date"] = stats["last"].isoformat()
        result["sessions_without_stock_bars"] = int(stats["empty"] or 0)
        result["null_foreign_net_val"] = int(stats["null_fnv"] or 0)
        result["null_vnindex_close"] = int(stats["null_vni"] or 0)
        if result["rows"]:
            path = table_path("curated", CURATED.name, base)
            write_overwrite_swap(spark, out.coalesce(1).sortWithinPartitions("trade_date"), path)
            result["written"] = True
            result["path"] = path
    finally:
        for df in persisted:
            df.unpersist()
    log.info("curated market_daily: %s", result)
    return result
