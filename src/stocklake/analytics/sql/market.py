"""Phân tích thị trường bằng Spark SQL: toàn sàn, độ rộng, thanh khoản, khối ngoại.

Mỗi truy vấn là một chuỗi SQL thật (hằng số tên `Q_*`, gom trong `QUERIES` để in vào báo cáo),
chạy bằng `spark.sql` trên các temp view:
- `market_daily`: curated/market_daily (PHẢI có; thiếu -> kết quả `ok: false` kèm lỗi, job thoát 1).
- `stock_daily`: clean daily_ohlcv của universe (quyết định A), close đã điều chỉnh bước giá giả
  đã biết (quyết định B): symbol, trade_date, close, volume.
- `stock_flow`: clean foreign_flow của universe: symbol, trade_date, net_val.
- `profile`: clean company_profile của universe: symbol, exchange, icb_code.
- `icb_names`: bảng tên ngành tĩnh (icb_code, industry_name) từ `stocklake.analytics.icb`; kết
  quả có `industry_name` cạnh mỗi `icb_code` (mã lạ/null -> "Không rõ").
Cắt niêm yết HOSE (quyết định 29/11/2026): `stock_daily` và `stock_flow` chỉ có dòng với
trade_date >= listed_date của mã (listed_date null -> giữ hết), xem `_common`.
Khối ngoại toàn thị trường lấy từ `market_daily.foreign_net_val` (dòng VNINDEX của foreign_flow).

"Giá trị" = close điều chỉnh × volume: XẤP XỈ (clean không có cột giá trị khớp lệnh), giống
`total_value` của market_daily. "250 phiên gần nhất" = 250 dòng market_daily mới nhất có ít
nhất một cổ phiếu được tính; giá trị bình quân ngày = tổng giá trị / số phiên của cửa sổ (phiên mã
không giao dịch tính là 0). Lợi suất VNINDEX của năm = close phiên cuối / close phiên đầu của
chính năm đó - 1.

Khoá: khoá đọc `clean.daily_ohlcv`, `clean.company_profile`, `clean.foreign_flow` (LOCK_ORDER)
giữ suốt lúc chạy truy vấn (kết quả nhỏ, gom về driver trong khoá). Curated không có khoá.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stocklake.analytics._common import (
    TOTAL_VALUE_BASIS,
    clean_read_locks,
    cut_to_hose_listing,
    jsonable,
    read_table,
    universe_listing,
    waited_s,
)
from stocklake.analytics.icb import ICB_SUPERSECTORS, UNKNOWN_INDUSTRY
from stocklake.analytics.price_steps import KnownPriceStep, apply_price_steps, load_price_steps
from stocklake.common.logging import get_logger
from stocklake.contracts import table_path
from stocklake.contracts.paths import DATA_BASE

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)

CLEAN_TABLES = ("daily_ohlcv", "company_profile", "foreign_flow")
WINDOW_SESSIONS = 250
VIEWS = ("market_daily", "stock_daily", "stock_flow", "profile", "icb_names")

# Cửa sổ 250 phiên gần nhất (dùng lại trong nhiều truy vấn).
_LAST_SESSIONS = f"""
last_sessions AS (
    SELECT trade_date
    FROM market_daily
    WHERE advancers + decliners + unchanged > 0
    ORDER BY trade_date DESC
    LIMIT {WINDOW_SESSIONS}
),
win AS (
    SELECT min(trade_date) AS start_date, max(trade_date) AS end_date, count(*) AS n_sessions
    FROM last_sessions
)"""

_WINDOW_VALUES = f"""WITH {_LAST_SESSIONS},
v AS (
    SELECT d.symbol, d.trade_date, d.close * d.volume AS value, win.n_sessions
    FROM stock_daily d
    CROSS JOIN win
    WHERE d.trade_date BETWEEN win.start_date AND win.end_date
)"""

Q_WINDOW = f"""WITH {_LAST_SESSIONS}
SELECT start_date, end_date, n_sessions FROM win"""

# (a) Toàn sàn theo năm
Q_MARKET_YEARLY = """
WITH idx AS (
    SELECT year(trade_date) AS year,
           min_by(vnindex_close, trade_date) AS vnindex_first,
           max_by(vnindex_close, trade_date) AS vnindex_last
    FROM market_daily
    WHERE vnindex_close IS NOT NULL
    GROUP BY year(trade_date)
),
agg AS (
    SELECT year(trade_date) AS year,
           count(*) AS sessions,
           avg(total_value) AS avg_total_value,
           avg(total_volume) AS avg_total_volume
    FROM market_daily
    GROUP BY year(trade_date)
)
SELECT a.year,
       a.sessions,
       i.vnindex_first,
       i.vnindex_last,
       round((i.vnindex_last / i.vnindex_first - 1) * 100, 2) AS vnindex_return_pct,
       a.avg_total_value,
       a.avg_total_volume
FROM agg a
LEFT JOIN idx i ON a.year = i.year
ORDER BY a.year"""

# (b) Độ rộng theo năm
Q_BREADTH_YEARLY = """
SELECT year(trade_date) AS year,
       count(*) AS sessions,
       round(avg(advancers / (advancers + decliners + unchanged)), 4) AS avg_advancers_share,
       sum(CASE WHEN advancers > 2 * decliners THEN 1 ELSE 0 END) AS sessions_adv_gt_2x_dec,
       sum(CASE WHEN decliners > 2 * advancers THEN 1 ELSE 0 END) AS sessions_dec_gt_2x_adv
FROM market_daily
WHERE advancers + decliners + unchanged > 0
GROUP BY year(trade_date)
ORDER BY year"""

# (b) 10 phiên lệch một phía nhất: |tăng - giảm| / số mã
Q_BREADTH_ONE_SIDED = """
SELECT trade_date, advancers, decliners, unchanged, side, round(net_share, 4) AS net_breadth
FROM (
    SELECT trade_date, advancers, decliners, unchanged,
           (advancers - decliners) / (advancers + decliners + unchanged) AS net_share,
           CASE WHEN advancers >= decliners THEN 'tang' ELSE 'giam' END AS side
    FROM market_daily
    WHERE advancers + decliners + unchanged > 0
) t
ORDER BY abs(net_share) DESC, trade_date DESC
LIMIT 10"""

# (c) Top 20 mã theo giá trị bình quân ngày, 250 phiên gần nhất
Q_LIQUIDITY_TOP_SYMBOLS = f"""{_WINDOW_VALUES}
SELECT v.symbol,
       p.icb_code,
       coalesce(n.industry_name, '{UNKNOWN_INDUSTRY}') AS industry_name,
       count(*) AS sessions_traded,
       sum(v.value) / max(v.n_sessions) AS avg_daily_value
FROM v
LEFT JOIN profile p ON v.symbol = p.symbol
LEFT JOIN icb_names n ON p.icb_code = n.icb_code
GROUP BY v.symbol, p.icb_code, n.industry_name
ORDER BY avg_daily_value DESC, v.symbol
LIMIT 20"""

# (c) Giá trị theo mã ngành ICB, 250 phiên gần nhất
Q_LIQUIDITY_BY_INDUSTRY = f"""{_WINDOW_VALUES},
ind AS (
    SELECT coalesce(p.icb_code, 'khong_ro') AS icb_code,
           count(DISTINCT v.symbol) AS symbols,
           sum(v.value) / max(v.n_sessions) AS avg_daily_value
    FROM v
    LEFT JOIN profile p ON v.symbol = p.symbol
    GROUP BY coalesce(p.icb_code, 'khong_ro')
)
SELECT ind.icb_code,
       coalesce(n.industry_name, '{UNKNOWN_INDUSTRY}') AS industry_name,
       ind.symbols,
       ind.avg_daily_value,
       round(ind.avg_daily_value / sum(ind.avg_daily_value) OVER (), 4) AS value_share
FROM ind
LEFT JOIN icb_names n ON ind.icb_code = n.icb_code
ORDER BY ind.avg_daily_value DESC, ind.icb_code"""

# (d) Khối ngoại toàn thị trường theo năm (dòng VNINDEX), số phiên mua/bán ròng
Q_FOREIGN_MARKET_YEARLY = """
SELECT year(trade_date) AS year,
       count(*) AS sessions_with_flow,
       sum(foreign_net_val) AS net_value,
       sum(CASE WHEN foreign_net_val > 0 THEN 1 ELSE 0 END) AS net_buy_sessions,
       sum(CASE WHEN foreign_net_val < 0 THEN 1 ELSE 0 END) AS net_sell_sessions
FROM market_daily
WHERE foreign_net_val IS NOT NULL
GROUP BY year(trade_date)
ORDER BY year"""

# (d) Top 10 mã mua ròng và top 10 bán ròng, 250 phiên gần nhất
Q_FOREIGN_TOP_SYMBOLS = f"""WITH {_LAST_SESSIONS},
s AS (
    SELECT f.symbol, sum(f.net_val) AS net_value, count(*) AS sessions
    FROM stock_flow f
    CROSS JOIN win
    WHERE f.trade_date BETWEEN win.start_date AND win.end_date
    GROUP BY f.symbol
),
r AS (
    SELECT *,
           row_number() OVER (ORDER BY net_value DESC, symbol) AS rn_buy,
           row_number() OVER (ORDER BY net_value ASC, symbol) AS rn_sell
    FROM s
)
SELECT 'mua_rong' AS side, rn_buy AS rank_no, symbol, net_value, sessions
FROM r WHERE rn_buy <= 10 AND net_value > 0
UNION ALL
SELECT 'ban_rong' AS side, rn_sell AS rank_no, symbol, net_value, sessions
FROM r WHERE rn_sell <= 10 AND net_value < 0
ORDER BY side, rank_no"""

QUERIES: dict[str, str] = {
    "Q_WINDOW": Q_WINDOW,
    "Q_MARKET_YEARLY": Q_MARKET_YEARLY,
    "Q_BREADTH_YEARLY": Q_BREADTH_YEARLY,
    "Q_BREADTH_ONE_SIDED": Q_BREADTH_ONE_SIDED,
    "Q_LIQUIDITY_TOP_SYMBOLS": Q_LIQUIDITY_TOP_SYMBOLS,
    "Q_LIQUIDITY_BY_INDUSTRY": Q_LIQUIDITY_BY_INDUSTRY,
    "Q_FOREIGN_MARKET_YEARLY": Q_FOREIGN_MARKET_YEARLY,
    "Q_FOREIGN_TOP_SYMBOLS": Q_FOREIGN_TOP_SYMBOLS,
}

# Chủ đề -> {khoá kết quả: tên truy vấn}
TOPICS: dict[str, dict[str, str]] = {
    "toan_san": {"yearly": "Q_MARKET_YEARLY"},
    "do_rong": {"yearly": "Q_BREADTH_YEARLY", "top_one_sided": "Q_BREADTH_ONE_SIDED"},
    "thanh_khoan": {
        "top_symbols": "Q_LIQUIDITY_TOP_SYMBOLS",
        "by_industry": "Q_LIQUIDITY_BY_INDUSTRY",
    },
    "khoi_ngoai": {
        "market_yearly": "Q_FOREIGN_MARKET_YEARLY",
        "top_symbols": "Q_FOREIGN_TOP_SYMBOLS",
    },
}


def _rows(spark: SparkSession, name: str) -> list[dict[str, Any]]:
    return [jsonable(r) for r in spark.sql(QUERIES[name]).collect()]


def run_market_sql(
    spark: SparkSession,
    *,
    base: str = DATA_BASE,
    lock_fs: Any = None,
    price_steps: tuple[KnownPriceStep, ...] | None = None,
) -> dict[str, Any]:
    """Chạy các truy vấn của 4 chủ đề; trả dict JSON-serialisable.

    Thiếu curated/market_daily (hoặc clean daily_ohlcv/company_profile) -> `{"ok": false,
    "error": ...}` (không ném lỗi; job in JSON rồi thoát mã 1). `lock_fs` như các job curated.
    """
    from pyspark.sql import functions as F

    steps = load_price_steps() if price_steps is None else tuple(price_steps)
    result: dict[str, Any] = {
        "ok": False,
        "error": None,
        "total_value_basis": TOTAL_VALUE_BASIS,
        "known_price_steps": [s.to_json() for s in steps],
        "window": None,
        "topics": {},
        "queries": {t: dict(q) for t, q in TOPICS.items()},
        "lock_waited_s": 0.0,
    }
    md = read_table(spark, "curated", "market_daily", base)
    if md is None:
        result["error"] = (
            f"Chưa có bảng curated market_daily ở {table_path('curated', 'market_daily', base)}: "
            "chạy trước `spark-submit jobs/analytics/build_curated.py --tables market_daily`"
        )
        log.error(result["error"])
        return result
    try:
        with clean_read_locks(spark, CLEAN_TABLES, lock_fs) as handles:
            daily = read_table(
                spark, "clean", "daily_ohlcv", base, ("symbol", "trade_date", "close", "volume")
            )
            profile = read_table(
                spark,
                "clean",
                "company_profile",
                base,
                ("symbol", "exchange", "icb_code", "listed_date"),
            )
            if daily is None or profile is None:
                result["error"] = "Thiếu clean daily_ohlcv hoặc company_profile"
                log.error(result["error"])
                return result
            flow = read_table(
                spark, "clean", "foreign_flow", base, ("symbol", "trade_date", "net_val")
            )
            listing = universe_listing(profile)
            universe = listing.select("symbol")
            md.createOrReplaceTempView("market_daily")
            apply_price_steps(cut_to_hose_listing(daily, listing), steps).select(
                "symbol", "trade_date", "close", "volume"
            ).createOrReplaceTempView("stock_daily")
            profile.select("symbol", "exchange", "icb_code").withColumn(
                "symbol", F.upper(F.trim("symbol"))
            ).join(universe, "symbol", "left_semi").createOrReplaceTempView("profile")
            spark.createDataFrame(
                list(ICB_SUPERSECTORS.items()), "icb_code string, industry_name string"
            ).createOrReplaceTempView("icb_names")
            if flow is None:
                flow = spark.createDataFrame([], "symbol string, trade_date date, net_val double")
            cut_to_hose_listing(flow, listing).createOrReplaceTempView("stock_flow")

            win = _rows(spark, "Q_WINDOW")
            result["window"] = win[0] if win else None
            for topic, parts in TOPICS.items():
                result["topics"][topic] = {key: _rows(spark, q) for key, q in parts.items()}
            result["lock_waited_s"] = waited_s(handles)
    finally:
        for v in VIEWS:
            spark.catalog.dropTempView(v)
    kn = result["topics"]["khoi_ngoai"]
    top = kn.pop("top_symbols")
    kn["top_net_buy"] = [r for r in top if r["side"] == "mua_rong"]
    kn["top_net_sell"] = [r for r in top if r["side"] == "ban_rong"]
    result["queries"]["khoi_ngoai"] = {
        "market_yearly": "Q_FOREIGN_MARKET_YEARLY",
        "top_net_buy": "Q_FOREIGN_TOP_SYMBOLS",
        "top_net_sell": "Q_FOREIGN_TOP_SYMBOLS",
    }
    result["ok"] = True
    log.info("market sql: window=%s", result["window"])
    return result
