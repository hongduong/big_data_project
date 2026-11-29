"""Nhóm PRICE_JUMP của DQ các bảng batch (chỉ đo): bước giá bất thường trên clean daily_ohlcv.

Lợi suất của một (mã, phiên) r = close / close phiên trước của CHÍNH mã đó − 1 (theo thứ tự ngày;
phiên đầu của mỗi mã không có r). Biên độ HOSE ±7% (phiên đầu sau niêm yết ±20%) và giá đã điều
chỉnh, nên |r| vượt khoảng 7% hiếm khi là thật. Đếm cổ phiếu (bỏ VNINDEX) với |r| > 7,5% / 10% /
20%; VNINDEX báo riêng với |r| > 5%.

Ghi chú đã biết (`known_price_basis_diffs` trong conf/app/dq_notes.yaml): mục có `ratio` < 1 nghĩa
là nến ngày của nguồn CHƯA áp sự kiện quyền nên tới hết `end` cao hơn giá đúng; phiên đầu tiên
SAU `end` vì thế có một bước giảm giả khoảng (ratio − 1) cộng biến động thật của thị trường. Quy
tắc (đơn giản, chắc chắn): phiên đầu tiên sau `end` của mã trong mục được gắn `label`/`note` của
mục BẤT KỂ độ lớn và liệt kê ở `known_price_steps` (r quan sát, bước kỳ vọng = ratio − 1), kể cả
khi |r| < 7,5% (4 mục hiện có chỉ khoảng 2,5–4%). Bước > 10% không có ghi chú là "unexplained".

Phần Spark (`jump_candidates`): một lượt cửa sổ theo mã, chỉ thu về các phiên |r| > 5% và các
phiên của mã trong ghi chú nằm trong KNOWN_WINDOW_DAYS ngày sau `end`. Phần còn lại là Python
thuần. pyspark chỉ import trong hàm.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Any

from stocklake.dq.checks import CheckGroup, CheckResult
from stocklake.dq.checks.tables_common import INDEX_SYMBOL, Suggested, iso, measure

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from stocklake.dq.notes import KnownPriceBasisDiff

GROUP = CheckGroup.PRICE_JUMP
TABLE_NAME = "daily_ohlcv"

STOCK_LEVELS = (0.075, 0.10, 0.20)  # |r| > mức (cổ phiếu)
INDEX_LEVEL = 0.05  # |r| > mức (VNINDEX)
UNEXPLAINED_LEVEL = 0.10
MIN_COLLECT_ABS = min(INDEX_LEVEL, *STOCK_LEVELS)  # chỉ thu về driver các phiên vượt mức này
KNOWN_WINDOW_DAYS = 92  # tìm phiên đầu sau `end` trong chừng này ngày lịch
KNOWN_MATCH_PP = 0.005  # r quan sát cách bước kỳ vọng <= 0,5 điểm % thì `within_tolerance`
TOP_JUMPS = 50

RETURNS_COMPARED = "daily_price_returns_compared"
SYMBOLS_GT_10 = "daily_price_symbols_jump_gt_10pct"
VNINDEX_GT_5 = "daily_price_vnindex_jumps_gt_5pct"
UNEXPLAINED_GT_10 = "daily_price_jumps_gt_10pct_unexplained"
KNOWN_FOUND = "daily_price_known_steps_found"


def jump_name(level: float) -> str:
    """0.075 -> daily_price_jumps_gt_7_5pct; 0.1 -> daily_price_jumps_gt_10pct."""
    return f"daily_price_jumps_gt_{round(level * 100, 4):g}pct".replace(".", "_")


CHECK_NAMES: tuple[str, ...] = (
    RETURNS_COMPARED,
    *(jump_name(lv) for lv in STOCK_LEVELS),
    SYMBOLS_GT_10,
    VNINDEX_GT_5,
    UNEXPLAINED_GT_10,
    KNOWN_FOUND,
)

# Ngưỡng ĐỀ XUẤT (chưa áp dụng): giá đã điều chỉnh + biên độ ±7% -> mọi bước > 10% phải có
# giải thích (chuyển sàn, ngừng giao dịch dài, lỗi điều chỉnh) ghi vào dq_notes trước khi bật.
SUGGESTED_MAX_UNEXPLAINED_GT_10 = 0
SUGGESTED: tuple[Suggested, ...] = (
    Suggested(
        UNEXPLAINED_GT_10,
        TABLE_NAME,
        "==",
        SUGGESTED_MAX_UNEXPLAINED_GT_10,
        "biên độ HOSE ±7% trên giá đã điều chỉnh: bước > 10% chỉ hợp lệ khi đã ghi chú",
    ),
)


@dataclass(frozen=True)
class Step:
    """Một phiên có phiên trước của cùng mã."""

    symbol: str
    trade_date: date
    prev_date: date | None
    prev_close: float
    close: float
    volume: int | None = None

    @property
    def ret(self) -> float:
        return self.close / self.prev_close - 1.0


# --------------------------------------------------------------------------- phần Spark


def jump_candidates(
    daily_df: DataFrame,
    diffs: Sequence[KnownPriceBasisDiff] = (),
    min_abs: float = MIN_COLLECT_ABS,
    known_window_days: int = KNOWN_WINDOW_DAYS,
) -> list[Step]:
    """Các phiên |r| > `min_abs` và mọi phiên của mã trong `diffs` thuộc (end, end +
    known_window_days]; thu về driver. `daily_df` cần symbol, trade_date, close, volume.

    Phiên đầu của mỗi mã (không có phiên trước) và phiên có close/close trước null, NaN hoặc
    close trước <= 0 không có r nên bị bỏ.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("symbol").orderBy("trade_date")
    d = daily_df.select(
        "symbol",
        F.col("trade_date").cast("date").alias("trade_date"),
        F.col("close").cast("double").alias("close"),
        F.col("volume").cast("long").alias("volume"),
    )
    d = d.withColumn("prev_close", F.lag("close").over(w)).withColumn(
        "prev_date", F.lag("trade_date").over(w)
    )
    ok = (
        (F.col("prev_close") > 0)
        & F.col("close").isNotNull()
        & ~F.isnan("close")
        & ~F.isnan("prev_close")
    )
    d = d.withColumn("ret", F.when(ok, F.col("close") / F.col("prev_close") - 1.0))
    d = d.filter(F.col("ret").isNotNull())
    cond = F.abs(F.col("ret")) > F.lit(min_abs)
    for k in diffs:
        cond = cond | (
            (F.col("symbol") == k.symbol)
            & (F.col("trade_date") > F.lit(k.end))
            & (F.col("trade_date") <= F.lit(k.end + timedelta(days=known_window_days)))
        )
    rows = d.filter(cond).select(
        "symbol", "trade_date", "prev_date", "prev_close", "close", "volume"
    )
    return [
        Step(
            r["symbol"],
            r["trade_date"],
            r["prev_date"],
            float(r["prev_close"]),
            float(r["close"]),
            None if r["volume"] is None else int(r["volume"]),
        )
        for r in rows.collect()
    ]


# --------------------------------------------------------------------- phần Python thuần


def known_steps(
    steps: Iterable[Step], diffs: Sequence[KnownPriceBasisDiff]
) -> dict[tuple[str, date], KnownPriceBasisDiff]:
    """{(mã, ngày): mục} — với mỗi mục, phiên SỚM NHẤT trong `steps` của mã đó có ngày > `end`.

    `steps` phải chứa mọi phiên của mã sau `end` (ít nhất phiên đầu tiên; `jump_candidates` bảo
    đảm trong KNOWN_WINDOW_DAYS ngày); mục không có phiên nào sau `end` thì bỏ qua.
    """
    by_symbol: dict[str, list[Step]] = {}
    for s in steps:
        by_symbol.setdefault(s.symbol, []).append(s)
    out: dict[tuple[str, date], KnownPriceBasisDiff] = {}
    for k in diffs:
        after = [s for s in by_symbol.get(k.symbol, ()) if s.trade_date > k.end]
        if after:
            first = min(after, key=lambda s: s.trade_date)
            out[(first.symbol, first.trade_date)] = k
    return out


def known_steps_json(
    steps: Iterable[Step], diffs: Sequence[KnownPriceBasisDiff]
) -> list[dict[str, Any]]:
    """Một dòng mỗi mục `known_price_basis_diffs`: phiên đầu sau `end` (None nếu chưa có), r quan
    sát, bước kỳ vọng = ratio − 1, chênh lệch (điểm %, dạng phân số) và `within_tolerance`."""
    steps = list(steps)
    found = {k: key for key, k in known_steps(steps, diffs).items()}
    index = {(s.symbol, s.trade_date): s for s in steps}
    out = []
    for k in diffs:
        expected = k.ratio - 1.0
        key = found.get(k)
        s = index.get(key) if key else None
        item: dict[str, Any] = {
            "symbol": k.symbol,
            "end": iso(k.end),
            "ratio": k.ratio,
            "expected_step": round(expected, 6),
            "trade_date": None,
            "prev_close": None,
            "close": None,
            "observed_return": None,
            "diff_vs_expected": None,
            "within_tolerance": None,
            "label": k.label,
            "note": k.note,
        }
        if s is not None:
            item.update(
                trade_date=iso(s.trade_date),
                prev_close=s.prev_close,
                close=s.close,
                observed_return=round(s.ret, 6),
                diff_vs_expected=round(s.ret - expected, 6),
                within_tolerance=abs(s.ret - expected) <= KNOWN_MATCH_PP,
            )
        out.append(item)
    return out


def _step_json(s: Step, known: Mapping[tuple[str, date], KnownPriceBasisDiff]) -> dict[str, Any]:
    k = known.get((s.symbol, s.trade_date))
    return {
        "symbol": s.symbol,
        "trade_date": iso(s.trade_date),
        "prev_date": iso(s.prev_date),
        "gap_days": (s.trade_date - s.prev_date).days if s.prev_date else None,
        "prev_close": s.prev_close,
        "close": s.close,
        "r": round(s.ret, 6),
        "volume": s.volume,
        "label": k.label if k else None,
        "note": k.note if k else None,
    }


def summarize_jumps(
    steps: Sequence[Step],
    diffs: Sequence[KnownPriceBasisDiff],
    returns_compared: int | None,
    run_id: str,
    run_ts: datetime,
    index_symbol: str = INDEX_SYMBOL,
    top_n: int = TOP_JUMPS,
) -> tuple[list[CheckResult], dict[str, Any]]:
    """Metric PRICE_JUMP và khối JSON (top_jumps, vnindex_jumps, known_price_steps, ...).

    `returns_compared`: số phiên cổ phiếu có r (tính ngoài, từ số dòng theo mã).
    """
    known = known_steps(steps, diffs)
    stock = [s for s in steps if s.symbol != index_symbol]
    index = [s for s in steps if s.symbol == index_symbol]

    def res(name: str, value: float | int | None) -> CheckResult:
        return measure(run_id, TABLE_NAME, name, value, run_ts)

    out = [res(RETURNS_COMPARED, returns_compared)]
    counts = {}
    for lv in STOCK_LEVELS:
        counts[jump_name(lv)] = sum(1 for s in stock if abs(s.ret) > lv)
        out.append(res(jump_name(lv), counts[jump_name(lv)]))
    big = [s for s in stock if abs(s.ret) > UNEXPLAINED_LEVEL]
    symbols_big = sorted({s.symbol for s in big})
    unexplained = [s for s in big if (s.symbol, s.trade_date) not in known]
    index_big = [s for s in index if abs(s.ret) > INDEX_LEVEL]
    out += [
        res(SYMBOLS_GT_10, len(symbols_big)),
        res(VNINDEX_GT_5, len(index_big)),
        res(UNEXPLAINED_GT_10, len(unexplained)),
        res(KNOWN_FOUND, len(known)),
    ]

    def by_size(items: Iterable[Step]) -> list[Step]:
        return sorted(items, key=lambda s: (-abs(s.ret), s.symbol, s.trade_date))

    top_pool = [s for s in stock if abs(s.ret) > STOCK_LEVELS[0]]
    js = {
        "definition": "r = close / close phiên trước của cùng mã − 1; bỏ phiên đầu của mỗi mã",
        "stock_levels": list(STOCK_LEVELS),
        "index_symbol": index_symbol,
        "index_level": INDEX_LEVEL,
        "returns_compared": returns_compared,
        **counts,
        "symbols_jump_gt_10pct": symbols_big,
        "unexplained_gt_10pct": len(unexplained),
        "top_jumps": [_step_json(s, known) for s in by_size(top_pool)[:top_n]],
        "unexplained_gt_10pct_list": [_step_json(s, known) for s in by_size(unexplained)[:top_n]],
        "vnindex_jumps": [_step_json(s, known) for s in by_size(index_big)],
        "known_price_steps": known_steps_json(steps, diffs),
        "known_rule": (
            "phiên đầu tiên sau `end` của mã trong known_price_basis_diffs được gắn label/note "
            "bất kể độ lớn; bước kỳ vọng = ratio − 1"
        ),
    }
    return out, js
