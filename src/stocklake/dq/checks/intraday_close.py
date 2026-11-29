"""Đối chiếu giá đóng cửa nến phút cuối ngày với giá đóng cửa nến ngày (chỉ đo, không ảnh hưởng
kết luận).

Nhóm báo cáo: CROSS_SOURCE (như đối chiếu volume). Nếu hai bảng của một nguồn nằm trên hai hệ số
điều chỉnh giá khác nhau (ví dụ nến phút đã áp sự kiện không hưởng quyền còn nến ngày chưa), tỉ lệ
giá đóng cửa nến phút cuối ngày / giá đóng cửa nến ngày của mã đó đứng yên ở một giá trị khác 1
suốt nhiều phiên LIÊN TIẾP. Mỗi chuỗi như vậy là một "run".

Định nghĩa (hằng số bên dưới):
- tỉ lệ của một (mã, ngày) = close nến phút cuối ngày (bar_ts lớn nhất) / close nến ngày; chỉ
  tính khi cả hai close > 0;
- ngày "lệch" khi |tỉ lệ - 1| > OFF_TOLERANCE (0,1%);
- run = dãy cực đại các phiên LIÊN TIẾP (theo các ngày có đủ nến phút và nến ngày của mã) mà mọi
  ngày đều lệch VÀ tỉ lệ của ngày đó nằm trong ±RUN_TOLERANCE (tương đối, 0,1%) quanh MEDIAN của
  các ngày đã nhận vào run. Thuật toán tham lam theo thứ tự ngày: ngày lệch tiếp theo được nhận
  nếu |tỉ lệ / median hiện tại - 1| <= RUN_TOLERANCE, ngược lại run đóng và ngày đó mở run mới;
  ngày không lệch (hoặc không có cặp close hợp lệ) đóng run. Kết quả xác định (chỉ phụ thuộc
  thứ tự ngày);
- chỉ báo cáo run có >= MIN_RUN_SESSIONS phiên.

Hai phần: (a) Spark (`close_pairs`, `collect_close_pairs`) dùng cột `last_close` của khung theo
(mã, ngày) `intraday_completeness.intraday_per_day` (không quét lại bảng nến phút) và join trong
với nến ngày; (b) Python thuần (`find_runs`, `summarize_close`, ...) chạy trên danh sách đã thu
về driver (~300 nghìn (mã, ngày)). pyspark chỉ import bên trong hàm.
"""

from __future__ import annotations

import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any

from stocklake.dq.checks import CheckGroup, CheckResult

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from stocklake.dq.notes import DqNotes, KnownPriceBasisDiff

TABLE_NAME = "intraday_1m"
GROUP = CheckGroup.CROSS_SOURCE

OFF_TOLERANCE = 0.001  # ngày lệch khi |tỉ lệ - 1| > 0,1%
RUN_TOLERANCE = 0.001  # tỉ lệ cùng run khi cách median của run <= 0,1% (tương đối)
MIN_RUN_SESSIONS = 5  # run ngắn hơn không báo cáo
RUN_LENGTH_LEVELS = (10, 20, 60)  # thêm các mức số mã có run >= n phiên (để đề xuất ngưỡng)
MAX_RUNS_IN_REPORT = 200  # số run tối đa trong JSON
MATCH_RATIO_TOLERANCE = 0.002  # run khớp mục known_price_basis_diffs: |tỉ lệ run / tỉ lệ mục - 1|
# Ngưỡng (duyệt 29/11/2026): số mã có run >= MIN_RUN_SESSIONS chưa được ghi chú phải <= giá trị này
DEFAULT_MAX_UNEXPLAINED_RUN_SYMBOLS = 0

DAYS_COMPARED = "intraday_close_days_compared"
DAYS_OFF = "intraday_close_days_off"
SYMBOLS_RUN = "intraday_close_symbols_fixed_ratio_run"  # >= MIN_RUN_SESSIONS phiên
SYMBOLS_RUN_UNEXPLAINED = "intraday_close_symbols_fixed_ratio_run_unexplained"


def symbols_run_name(min_sessions: int) -> str:
    """Tên metric số mã có run >= `min_sessions` phiên (mức MIN_RUN_SESSIONS không có hậu tố)."""
    if min_sessions == MIN_RUN_SESSIONS:
        return SYMBOLS_RUN
    return f"{SYMBOLS_RUN}_{min_sessions}"


# --------------------------------------------------------------------------- phần Spark


def close_pairs(
    per_day_df: DataFrame,
    daily_df: DataFrame,
    symbols: Sequence[str] | None = None,
    start: date | str | None = None,
    end: date | str | None = None,
) -> DataFrame:
    """Mỗi (symbol, trade_date) có cả nến phút lẫn nến ngày: symbol, trade_date, minute_close,
    daily_close.

    `per_day_df`: kết quả `intraday_completeness.intraday_per_day` chạy trên bảng nến phút CÓ cột
    `close` (có thêm cột `last_close` = close của nến có bar_ts lớn nhất trong ngày). `daily_df`
    cần symbol, trade_date, close. Chỉ giữ cặp có hai close khác null và > 0.
    """
    from pyspark.sql import functions as F

    def restrict(df: DataFrame) -> DataFrame:
        df = df.withColumn("trade_date", F.col("trade_date").cast("date"))
        if symbols:
            df = df.filter(F.col("symbol").isin(list(symbols)))
        if start is not None:
            df = df.filter(F.col("trade_date") >= F.lit(str(start)).cast("date"))
        if end is not None:
            df = df.filter(F.col("trade_date") <= F.lit(str(end)).cast("date"))
        return df

    minute = restrict(per_day_df.select("symbol", "trade_date", "last_close")).select(
        "symbol", "trade_date", F.col("last_close").cast("double").alias("minute_close")
    )
    day = restrict(daily_df.select("symbol", "trade_date", "close")).select(
        "symbol", "trade_date", F.col("close").cast("double").alias("daily_close")
    )
    both = minute.join(day, ["symbol", "trade_date"], "inner")
    # NaN > 0 là true trong Spark, nên loại NaN riêng
    ok = (
        F.col("minute_close").isNotNull()
        & F.col("daily_close").isNotNull()
        & ~F.isnan("minute_close")
        & ~F.isnan("daily_close")
        & (F.col("minute_close") > 0)
        & (F.col("daily_close") > 0)
    )
    return both.filter(ok)


def collect_close_pairs(pairs_df: DataFrame) -> dict[str, list[tuple[date, float, float]]]:
    """Thu `close_pairs` về driver: {mã: [(ngày, minute_close, daily_close), ...]} theo ngày."""
    rows = pairs_df.orderBy("symbol", "trade_date").collect()
    out: dict[str, list[tuple[date, float, float]]] = {}
    for r in rows:
        out.setdefault(r["symbol"], []).append(
            (r["trade_date"], float(r["minute_close"]), float(r["daily_close"]))
        )
    return out


# --------------------------------------------------------------------- phần Python thuần


@dataclass(frozen=True)
class CloseRun:
    """Một run: `sessions` phiên liên tiếp [start, end] của `symbol`, `ratio` = median tỉ lệ."""

    symbol: str
    start: date
    end: date
    sessions: int
    ratio: float


def _ratio(minute_close: float, daily_close: float) -> float | None:
    if not (minute_close > 0 and daily_close > 0):  # cũng loại NaN/None-ish bằng so sánh sai
        return None
    return minute_close / daily_close


def _is_off(ratio: float, off_tolerance: float) -> bool:
    return abs(ratio - 1.0) > off_tolerance


def count_days(
    by_symbol: Mapping[str, Sequence[tuple[date, float, float]]],
    off_tolerance: float = OFF_TOLERANCE,
) -> tuple[int, int]:
    """(số ngày so sánh được, số ngày lệch |tỉ lệ - 1| > off_tolerance)."""
    compared = off = 0
    for rows in by_symbol.values():
        for _, mc, dc in rows:
            r = _ratio(mc, dc)
            if r is None:
                continue
            compared += 1
            off += _is_off(r, off_tolerance)
    return compared, off


def find_runs(
    by_symbol: Mapping[str, Sequence[tuple[date, float, float]]],
    min_sessions: int = MIN_RUN_SESSIONS,
    off_tolerance: float = OFF_TOLERANCE,
    run_tolerance: float = RUN_TOLERANCE,
) -> list[CloseRun]:
    """Các run >= `min_sessions` phiên của từng mã (định nghĩa ở đầu module).

    `by_symbol`: {mã: [(ngày, minute_close, daily_close), ...]} đã sắp theo ngày tăng dần; mỗi
    phần tử là một phiên liên tiếp. Dòng có close <= 0 đóng run như một ngày không lệch. Trả về
    sắp theo (mã, ngày bắt đầu).
    """
    runs: list[CloseRun] = []
    for symbol in sorted(by_symbol):
        ratios: list[float] = []
        days: list[date] = []

        def close_run(symbol: str = symbol, ratios: list[float] = ratios, days: list[date] = days):
            if len(ratios) >= min_sessions:
                runs.append(
                    CloseRun(symbol, days[0], days[-1], len(ratios), statistics.median(ratios))
                )
            ratios.clear()
            days.clear()

        for day, mc, dc in by_symbol[symbol]:
            r = _ratio(mc, dc)
            if r is None or not _is_off(r, off_tolerance):
                close_run()
                continue
            if ratios and abs(r / statistics.median(ratios) - 1.0) > run_tolerance:
                close_run()
            ratios.append(r)
            days.append(day)
        close_run()
    return runs


def match_known(notes: DqNotes, run: CloseRun) -> KnownPriceBasisDiff | None:
    """Mục `known_price_basis_diffs` khớp run (cùng mã, run nằm trong [start, end], tỉ lệ cách
    tỉ lệ của mục <= MATCH_RATIO_TOLERANCE); None nếu không có."""
    return notes.price_basis_match(run.symbol, run.start, run.end, run.ratio, MATCH_RATIO_TOLERANCE)


def runs_json(
    runs: Sequence[CloseRun], notes: DqNotes, limit: int = MAX_RUNS_IN_REPORT
) -> dict[str, Any]:
    """{close_ratio_runs: [...], close_ratio_runs_total: n}; sắp theo số phiên giảm dần (rồi
    mã, ngày bắt đầu), cắt `limit`. `label`/`note` là None khi run không khớp mục đã biết."""
    ordered = sorted(runs, key=lambda r: (-r.sessions, r.symbol, r.start))
    items = []
    for r in ordered[:limit]:
        known = match_known(notes, r)
        items.append(
            {
                "symbol": r.symbol,
                "start": r.start.isoformat(),
                "end": r.end.isoformat(),
                "sessions": r.sessions,
                "ratio": round(r.ratio, 4),
                "label": known.label if known else None,
                "note": known.note if known else None,
            }
        )
    return {"close_ratio_runs": items, "close_ratio_runs_total": len(runs)}


def summarize_close(
    by_symbol: Mapping[str, Sequence[tuple[date, float, float]]],
    notes: DqNotes,
    run_id: str = "adhoc",
    run_ts: datetime | None = None,
    runs: Sequence[CloseRun] | None = None,
    max_unexplained_symbols: int = DEFAULT_MAX_UNEXPLAINED_RUN_SYMBOLS,
) -> list[CheckResult]:
    """Các metric của phép so giá đóng cửa (table_name = intraday_1m). Chỉ đo (threshold None,
    luôn đạt) trừ `intraday_close_symbols_fixed_ratio_run_unexplained`, có ngưỡng và tính vào
    kết luận: đạt khi <= `max_unexplained_symbols` (mặc định 0):

    - intraday_close_days_compared: số (mã, ngày) có cả hai close hợp lệ;
    - intraday_close_days_off: số ngày |tỉ lệ - 1| > OFF_TOLERANCE;
    - intraday_close_symbols_fixed_ratio_run: số mã có >= 1 run >= MIN_RUN_SESSIONS phiên, kèm
      `..._run_10`, `..._run_20`, `..._run_60` cho các mức dài hơn;
    - intraday_close_symbols_fixed_ratio_run_unexplained: số mã có >= 1 run (>= MIN_RUN_SESSIONS)
      không khớp mục nào của known_price_basis_diffs; CÓ NGƯỠNG, tính vào kết luận.

    `runs` đã tính sẵn (`find_runs` với mặc định) thì khỏi tính lại.
    """
    ts = run_ts or datetime.now(timezone.utc)
    found = find_runs(by_symbol) if runs is None else list(runs)
    compared, off = count_days(by_symbol)

    def res(name: str, value: int) -> CheckResult:
        return CheckResult(run_id, TABLE_NAME, name, float(value), None, True, ts)

    out = [res(DAYS_COMPARED, compared), res(DAYS_OFF, off)]
    for n in (MIN_RUN_SESSIONS, *RUN_LENGTH_LEVELS):
        out.append(res(symbols_run_name(n), len({r.symbol for r in found if r.sessions >= n})))
    unexplained = {r.symbol for r in found if match_known(notes, r) is None}
    out.append(
        CheckResult(
            run_id,
            TABLE_NAME,
            SYMBOLS_RUN_UNEXPLAINED,
            float(len(unexplained)),
            float(max_unexplained_symbols),
            len(unexplained) <= max_unexplained_symbols,
            ts,
        )
    )
    return out
