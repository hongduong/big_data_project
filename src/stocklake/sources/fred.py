"""FRED `fredgraph.csv` (không cần khoá API): DGS10, DCOILBRENTEU, SP500, VIXCLS.
Lần thử đầu từng timeout 30 giây, nên dùng timeout 60 giây và retry của `HttpClient`.
Planning mục 0.2.

CSV: tiêu đề `observation_date,<SERIES>` (bản xuất cũ: `DATE`), dòng `2026-11-10,4.98`; ngày
nghỉ để trống (`2026-11-11,`) hoặc `.` (bản cũ) -> MacroObs với value None.
"""

from __future__ import annotations

import csv
import io
from datetime import date

from stocklake.common.http import HttpClient
from stocklake.common.logging import get_logger
from stocklake.sources.base import MacroObs, SourceClient, SourceParseError

log = get_logger(__name__)

SOURCE_NAME = "fred"
GRAPH_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
TIMEOUT = 60.0
DATE_HEADERS = ("observation_date", "DATE")
MISSING = ("", ".")


def parse_fredgraph_csv(text: str, series_id: str) -> list[MacroObs]:
    """Phân tích CSV fredgraph (một chuỗi) thành MacroObs, giữ thứ tự file."""
    reader = csv.reader(io.StringIO(text.lstrip("﻿")))
    header = next(reader, None)
    if not header or header[0].strip() not in DATE_HEADERS or len(header) < 2:
        raise SourceParseError(f"FRED {series_id}: tiêu đề CSV lạ: {header!r}")
    out: list[MacroObs] = []
    for line in reader:
        if not line or not "".join(line).strip():
            continue
        if len(line) < 2:
            raise SourceParseError(f"FRED {series_id}: dòng thiếu cột: {line!r}")
        try:
            d = date.fromisoformat(line[0].strip())
        except ValueError as exc:
            raise SourceParseError(f"FRED {series_id}: ngày lạ {line[0]!r}") from exc
        raw = line[1].strip()
        if raw in MISSING:
            value = None
        else:
            try:
                value = float(raw)
            except ValueError as exc:
                raise SourceParseError(f"FRED {series_id}: giá trị lạ {raw!r} ({d})") from exc
        out.append(MacroObs(series_id, d, value, SOURCE_NAME))
    return out


class FredClient(SourceClient):
    name = SOURCE_NAME

    def __init__(self, http: HttpClient | None = None, max_per_second: float = 1.0):
        self.http = http or HttpClient(SOURCE_NAME, max_per_second=max_per_second, timeout=TIMEOUT)

    def macro_series(self, series_id: str, start: date, end: date) -> list[MacroObs]:
        """Chuỗi FRED trong [start, end] (gồm hai đầu), tăng dần; ngày thiếu có value None."""
        if end < start:
            raise ValueError("end < start")
        params = {"id": series_id, "cosd": start.isoformat(), "coed": end.isoformat()}
        text = self.http.get_text(GRAPH_URL, params=params)
        obs = [o for o in parse_fredgraph_csv(text, series_id) if start <= o.obs_date <= end]
        obs.sort(key=lambda o: o.obs_date)
        return obs
