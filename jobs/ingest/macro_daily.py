"""Điểm vào: nạp chuỗi vĩ mô (Yahoo, FRED) vào raw.macro_daily. Chỉ đọc tham số rồi gọi một hàm.

Mỗi lượt lấy lại toàn bộ chuỗi từ --start và ghi đè file của từng chuỗi.
"""

import argparse
import json
import sys
from datetime import date

from stocklake.ingestion.collectors.macro_daily import run_macro_daily_summary


def _split(arg: str | None) -> list[str] | None:
    return [s.strip() for s in arg.split(",") if s.strip()] if arg else None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--start", type=date.fromisoformat, help="YYYY-MM-DD (mặc định 2015-01-01)")
    ap.add_argument("--end", type=date.fromisoformat, help="YYYY-MM-DD (mặc định hôm nay VN)")
    ap.add_argument("--sources", default="yahoo,fred", help="yahoo,fred (mặc định cả hai)")
    ap.add_argument("--series", help="Chỉ lấy các chuỗi này, vd ^TNX,DGS10 (mặc định: tất cả)")
    a = ap.parse_args()
    out = run_macro_daily_summary(_split(a.sources), _split(a.series), a.start, a.end)
    print(json.dumps(out, ensure_ascii=False))
    return 1 if out["failed"] or out["stopped_blocked"] else 0


if __name__ == "__main__":
    sys.exit(main())
