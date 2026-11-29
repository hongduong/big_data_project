"""Nhóm CROSS_SOURCE của DQ các bảng batch (chỉ đo): đối chiếu nến ngày VCI ↔ VNDirect trên RAW.

Raw daily_ohlcv có hai nguồn cho các mã VN30 (VNDirect: open..close là giá ĐÃ điều chỉnh
adOpen..adClose, đơn vị nghìn đồng `kvnd`; VCI: đồng `vnd`). Giá được đổi sang đồng theo
`price_unit` (UNIT_FACTORS; đơn vị lạ -> null, không so được). Chỉ so các mã có ở CẢ HAI nguồn,
từ START. Nếu một (mã, ngày, nguồn) có nhiều dòng thì lấy dòng `ingest_ts` lớn nhất.

Hai nguồn có thể áp hệ số điều chỉnh hơi khác nhau ở lịch sử cũ (đã thấy lệch hằng 0,4–1% ở vài
mã), nên so cả mức giá lẫn lợi suất ngày:
- lệch close = |close_vci / close_vnd − 1| trên mọi (mã, ngày) có cả hai close > 0;
- lệch lợi suất = |r_vci − r_vnd|, r tính giữa hai cặp LIÊN TIẾP của cùng mã (cùng khoảng ngày
  cho hai nguồn); > 1 điểm % là ngày hai nguồn điều chỉnh khác nhau;
- volume: bằng hẳn; lệch tương đối |a − b| / max(a, b) (0 khi cả hai bằng 0);
- ngày chỉ có ở một nguồn: đếm trong cửa sổ chung [max(ngày đầu), min(ngày cuối)] của mã;
- chuỗi tỉ lệ close_vci / close_vnd đứng yên khác 1 qua nhiều phiên (lệch hằng): dùng lại
  `intraday_close.find_runs` (tỉ lệ lệch > 0,1%, cùng run trong ±0,1% quanh median) với
  RUN_MIN_SESSIONS phiên.

Phần Spark (`source_pairs`) thu về driver mọi (mã, ngày) của các mã chung (~75 nghìn dòng);
phần còn lại là Python thuần. pyspark chỉ import trong hàm.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from stocklake.dq.checks import CheckGroup, CheckResult
from stocklake.dq.checks import intraday_close as close_runs
from stocklake.dq.checks.tables_common import Suggested, iso, measure, quantile, share

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

GROUP = CheckGroup.CROSS_SOURCE
TABLE_NAME = "raw.daily_ohlcv"
SOURCE_A = "vci"
SOURCE_B = "vndirect"
START = date(2015, 1, 1)
UNIT_FACTORS = {"vnd": 1.0, "kvnd": 1000.0}
CLOSE_LEVELS = (0.001, 0.01)  # tỉ lệ cặp có lệch close <= mức
RETURN_LEVEL_MATCH = 0.001  # 0,1 điểm %
RETURN_LEVEL_DIFF = 0.01  # 1 điểm %
VOLUME_LEVEL = 0.01
RUN_MIN_SESSIONS = 20  # "lệch hằng" khi tỉ lệ đứng yên >= chừng này phiên liên tiếp
TOP_RETURN_DIFFS = 30
MAX_RUNS_IN_REPORT = 100

SYMBOLS = "cross_source_symbols_compared"
PAIRS = "cross_source_pairs_compared"
ONLY_A = "cross_source_days_only_vci"
ONLY_B = "cross_source_days_only_vndirect"
CLOSE_LE_0_1 = "cross_source_close_rel_diff_share_le_0_1pct"
CLOSE_LE_1 = "cross_source_close_rel_diff_share_le_1pct"
CLOSE_P50 = "cross_source_close_rel_diff_p50"
CLOSE_P95 = "cross_source_close_rel_diff_p95"
CLOSE_MAX = "cross_source_close_rel_diff_max"
RET_LE_0_1 = "cross_source_return_diff_share_le_0_1pp"
RET_P95 = "cross_source_return_diff_p95"
RET_GT_1 = "cross_source_return_diff_gt_1pp_days"
VOL_EXACT = "cross_source_volume_exact_share"
VOL_WITHIN_1 = "cross_source_volume_within_1pct_share"
VOL_P95 = "cross_source_volume_rel_diff_p95"
SYMBOLS_RUN = "cross_source_symbols_constant_ratio_run"

CHECK_NAMES: tuple[str, ...] = (
    SYMBOLS,
    PAIRS,
    ONLY_A,
    ONLY_B,
    CLOSE_LE_0_1,
    CLOSE_LE_1,
    CLOSE_P50,
    CLOSE_P95,
    CLOSE_MAX,
    RET_LE_0_1,
    RET_P95,
    RET_GT_1,
    VOL_EXACT,
    VOL_WITHIN_1,
    VOL_P95,
    SYMBOLS_RUN,
)

# Ngưỡng ĐỀ XUẤT (chưa áp dụng).
# Lệch hằng 0,4–1% ở lịch sử cũ của vài mã là đã biết -> p95 lệch close <= 1%.
SUGGESTED_CLOSE_P95 = 0.01
# Hai nguồn cùng áp sự kiện thì lợi suất ngày trùng nhau; 1% số ngày cho các ngày áp lệch.
SUGGESTED_RETURN_SHARE_LE_0_1PP = 0.99
# Chưa đo: hai nguồn có thể khác cách tính khớp lệnh thoả thuận; đặt tạm 95%.
SUGGESTED_VOLUME_WITHIN_1PCT = 0.95
SUGGESTED: tuple[Suggested, ...] = (
    Suggested(
        CLOSE_P95,
        TABLE_NAME,
        "<=",
        SUGGESTED_CLOSE_P95,
        "lệch hằng 0,4–1% ở lịch sử cũ của vài mã là đã biết; p95 vượt 1% là lệch diện rộng",
    ),
    Suggested(
        RET_LE_0_1,
        TABLE_NAME,
        ">=",
        SUGGESTED_RETURN_SHARE_LE_0_1PP,
        "cùng sự kiện thì lợi suất ngày trùng; chừa 1% số ngày cho ngày hai nguồn áp lệch",
    ),
    Suggested(
        VOL_WITHIN_1,
        TABLE_NAME,
        ">=",
        SUGGESTED_VOLUME_WITHIN_1PCT,
        "chưa đo; đặt tạm 95% vì hai nguồn có thể tính khác phần khớp thoả thuận",
    ),
)


# --------------------------------------------------------------------------- phần Spark


def source_pairs(
    raw_df: DataFrame,
    start: date = START,
    symbols: Sequence[str] | None = None,
    source_a: str = SOURCE_A,
    source_b: str = SOURCE_B,
) -> list[dict[str, Any]]:
    """(mã, ngày) của các mã có ở cả hai nguồn, nối ngoài: symbol, trade_date, a_close,
    b_close, a_volume, b_volume (giá đã đổi sang đồng; null ở bên không có dòng). Thu về driver
    theo (symbol, trade_date).

    `raw_df` cần symbol, trade_date, source, close, volume, price_unit, ingest_ts.
    """
    from pyspark.sql import functions as F

    unit = F.lower(F.trim(F.col("price_unit")))
    factor = F.lit(None).cast("double")
    for name, value in UNIT_FACTORS.items():
        factor = F.when(unit == name, F.lit(value)).otherwise(factor)
    d = raw_df.select(
        "symbol",
        F.col("trade_date").cast("date").alias("trade_date"),
        "source",
        (F.col("close").cast("double") * factor).alias("close"),
        F.col("volume").cast("long").alias("volume"),
        F.coalesce(
            F.col("ingest_ts").cast("timestamp"), F.lit("1970-01-01 00:00:00").cast("timestamp")
        ).alias("t"),
    )
    d = d.filter((F.col("trade_date") >= F.lit(start)) & F.col("source").isin(source_a, source_b))
    if symbols:
        d = d.filter(F.col("symbol").isin(list(symbols)))
    best = (
        d.groupBy("symbol", "trade_date", "source")
        .agg(F.max(F.struct("t", "close", "volume")).alias("m"))
        .select("symbol", "trade_date", "source", "m.close", "m.volume")
    )

    def side(src: str, prefix: str) -> DataFrame:
        return best.filter(F.col("source") == src).select(
            "symbol",
            "trade_date",
            F.col("close").alias(f"{prefix}_close"),
            F.col("volume").alias(f"{prefix}_volume"),
        )

    a, b = side(source_a, "a"), side(source_b, "b")
    common = a.select("symbol").distinct().join(b.select("symbol").distinct(), "symbol")
    j = a.join(common, "symbol").join(
        b.join(common, "symbol"), ["symbol", "trade_date"], "full_outer"
    )
    rows = j.orderBy("symbol", "trade_date").collect()
    return [r.asDict() for r in rows]


# --------------------------------------------------------------------- phần Python thuần


def _valid(x: Any) -> bool:
    return x is not None and not (isinstance(x, float) and math.isnan(x)) and x > 0


def _vol_rel(a: int, b: int) -> float:
    m = max(abs(a), abs(b))
    return 0.0 if m == 0 else abs(a - b) / m


def compare_sources(
    rows: Iterable[Mapping[str, Any]], run_min_sessions: int = RUN_MIN_SESSIONS
) -> dict[str, Any]:
    """Số liệu đối chiếu từ `source_pairs` (Python thuần).

    Trả {totals: {...}, per_symbol: [...], top_return_diffs: [...], runs: [CloseRun...]}.
    """
    by_symbol: dict[str, list[Mapping[str, Any]]] = {}
    for r in rows:
        by_symbol.setdefault(r["symbol"], []).append(r)
    close_diffs: list[float] = []
    ret_diffs: list[float] = []
    vol_rels: list[float] = []
    vol_exact = 0
    top: list[dict[str, Any]] = []
    per_symbol: list[dict[str, Any]] = []
    pairs_by_symbol: dict[str, list[tuple[date, float, float]]] = {}
    only_a = only_b = outside = 0
    for sym in sorted(by_symbol):
        items = sorted(by_symbol[sym], key=lambda r: r["trade_date"])
        a_days = [r["trade_date"] for r in items if r.get("a_close") is not None]
        b_days = [r["trade_date"] for r in items if r.get("b_close") is not None]
        lo = max(min(a_days), min(b_days)) if a_days and b_days else None
        hi = min(max(a_days), max(b_days)) if a_days and b_days else None
        s_only_a = s_only_b = 0
        s_close: list[float] = []
        s_ret_gt = 0
        s_vol_n = s_vol_exact = s_vol_within = 0
        pairs: list[tuple[date, float, float]] = []
        prev: tuple[date, float, float] | None = None
        for r in items:
            d, ac, bc = r["trade_date"], r.get("a_close"), r.get("b_close")
            has_a, has_b = ac is not None, bc is not None
            if has_a != has_b:
                if lo is not None and lo <= d <= hi:
                    s_only_a += has_a
                    s_only_b += has_b
                else:
                    outside += 1
            if not (_valid(ac) and _valid(bc)):
                continue
            ac, bc = float(ac), float(bc)
            cd = abs(ac / bc - 1.0)
            close_diffs.append(cd)
            s_close.append(cd)
            pairs.append((d, ac, bc))
            if prev is not None:
                ra, rb = ac / prev[1] - 1.0, bc / prev[2] - 1.0
                rd = abs(ra - rb)
                ret_diffs.append(rd)
                if rd > RETURN_LEVEL_DIFF:
                    s_ret_gt += 1
                    top.append(
                        {
                            "symbol": sym,
                            "trade_date": iso(d),
                            "prev_date": iso(prev[0]),
                            "vci_close": ac,
                            "vndirect_close": bc,
                            "vci_prev_close": prev[1],
                            "vndirect_prev_close": prev[2],
                            "r_vci": round(ra, 6),
                            "r_vndirect": round(rb, 6),
                            "return_diff": round(rd, 6),
                        }
                    )
            prev = (d, ac, bc)
            av, bv = r.get("a_volume"), r.get("b_volume")
            if av is not None and bv is not None:
                rel = _vol_rel(int(av), int(bv))
                vol_rels.append(rel)
                s_vol_n += 1
                s_vol_exact += int(av) == int(bv)
                s_vol_within += rel <= VOLUME_LEVEL
                vol_exact += int(av) == int(bv)
        only_a += s_only_a
        only_b += s_only_b
        pairs_by_symbol[sym] = pairs
        per_symbol.append(
            {
                "symbol": sym,
                "pairs": len(pairs),
                "common_window": [iso(lo), iso(hi)],
                "days_only_vci": s_only_a,
                "days_only_vndirect": s_only_b,
                "close_rel_diff_median": quantile(s_close, 0.5),
                "return_diff_gt_1pp_days": s_ret_gt,
                "volume_exact_share": share(s_vol_exact, s_vol_n),
                "volume_within_1pct_share": share(s_vol_within, s_vol_n),
            }
        )
    runs = close_runs.find_runs(pairs_by_symbol, min_sessions=run_min_sessions)
    by_run: dict[str, list[close_runs.CloseRun]] = {}
    for run in runs:
        by_run.setdefault(run.symbol, []).append(run)
    for ps in per_symbol:
        rs = by_run.get(ps["symbol"], [])
        longest = max(rs, key=lambda x: (x.sessions, x.start), default=None)
        ps["constant_ratio_runs"] = len(rs)
        ps["constant_ratio_sessions"] = sum(x.sessions for x in rs)
        ps["longest_run"] = (
            None
            if longest is None
            else {
                "start": iso(longest.start),
                "end": iso(longest.end),
                "sessions": longest.sessions,
                "ratio": round(longest.ratio, 6),
            }
        )
    n_pairs, n_ret, n_vol = len(close_diffs), len(ret_diffs), len(vol_rels)
    totals = {
        SYMBOLS: len(by_symbol),
        PAIRS: n_pairs,
        ONLY_A: only_a,
        ONLY_B: only_b,
        CLOSE_LE_0_1: share(sum(1 for x in close_diffs if x <= CLOSE_LEVELS[0]), n_pairs),
        CLOSE_LE_1: share(sum(1 for x in close_diffs if x <= CLOSE_LEVELS[1]), n_pairs),
        CLOSE_P50: quantile(close_diffs, 0.5),
        CLOSE_P95: quantile(close_diffs, 0.95),
        CLOSE_MAX: max(close_diffs, default=None),
        RET_LE_0_1: share(sum(1 for x in ret_diffs if x <= RETURN_LEVEL_MATCH), n_ret),
        RET_P95: quantile(ret_diffs, 0.95),
        RET_GT_1: sum(1 for x in ret_diffs if x > RETURN_LEVEL_DIFF),
        VOL_EXACT: share(vol_exact, n_vol),
        VOL_WITHIN_1: share(sum(1 for x in vol_rels if x <= VOLUME_LEVEL), n_vol),
        VOL_P95: quantile(vol_rels, 0.95),
        SYMBOLS_RUN: len(by_run),
    }
    top.sort(key=lambda x: (-x["return_diff"], x["symbol"], x["trade_date"]))
    return {
        "totals": totals,
        "returns_compared": n_ret,
        "volumes_compared": n_vol,
        "days_one_source_outside_common_window": outside,
        "per_symbol": per_symbol,
        "top_return_diffs": top[:TOP_RETURN_DIFFS],
        "runs": runs,
    }


def summarize_cross_source(
    cmp: Mapping[str, Any], run_id: str, run_ts: datetime
) -> tuple[list[CheckResult], dict[str, Any]]:
    """CheckResult (theo CHECK_NAMES) và khối JSON từ `compare_sources`."""
    totals = cmp["totals"]
    out = [measure(run_id, TABLE_NAME, n, totals[n], run_ts) for n in CHECK_NAMES]
    runs = sorted(cmp["runs"], key=lambda r: (-r.sessions, r.symbol, r.start))
    js = {
        "sources": [SOURCE_A, SOURCE_B],
        "start": iso(START),
        "unit_factors": UNIT_FACTORS,
        **totals,
        "returns_compared": cmp["returns_compared"],
        "volumes_compared": cmp["volumes_compared"],
        "days_one_source_outside_common_window": cmp["days_one_source_outside_common_window"],
        "per_symbol": cmp["per_symbol"],
        "top_return_diffs": cmp["top_return_diffs"],
        "constant_ratio_run_min_sessions": RUN_MIN_SESSIONS,
        "constant_ratio_runs_total": len(runs),
        "constant_ratio_runs": [
            {
                "symbol": r.symbol,
                "start": iso(r.start),
                "end": iso(r.end),
                "sessions": r.sessions,
                "ratio_vci_over_vndirect": round(r.ratio, 6),
            }
            for r in runs[:MAX_RUNS_IN_REPORT]
        ],
    }
    return out, js
