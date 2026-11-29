"""Job DQ các bảng batch: 5 nhóm check (đầy đủ, duy nhất, hợp lệ, bước giá, VCI ↔ VNDirect).

10 check có ngưỡng áp dụng từ 29/11/2026 (JSON `thresholds`, tính vào `passed`); còn lại chỉ đo,
ngưỡng đề xuất ở `suggested_thresholds`. Job thoát mã 0 mỗi khi chạy xong, kể cả `passed` false
(đạt/không đạt nằm trong JSON, như DQ nến phút); chỉ lỗi khoá/đọc mới thoát khác 0.

Chạy: spark-submit jobs/dq/tables_dq.py [--tables daily_ohlcv,foreign_flow] [--symbols FPT VNM]
      [--no-write]
Bảng: daily_ohlcv, foreign_flow, macro_daily, company_profile, trading_calendar, raw_daily_ohlcv.
"""

import argparse
import json
import sys

from stocklake.common.locks import LockTimeout
from stocklake.common.spark import get_spark
from stocklake.dq.tables import TABLES, parse_tables, run_tables_dq

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument(
    "--tables", help=f"Danh sách bảng, phân tách bằng dấu phẩy (mặc định: {','.join(TABLES)})"
)
parser.add_argument(
    "--symbols", nargs="*", help="Chỉ xét các mã này (cách nhau bằng dấu cách hoặc dấu phẩy)"
)
parser.add_argument("--no-write", action="store_true", help="Không ghi curated/dq_report")
args = parser.parse_args()

try:
    tables = parse_tables(args.tables)
except ValueError as exc:
    parser.error(str(exc))
symbols = [s.strip().upper() for a in args.symbols or () for s in a.split(",") if s.strip()]

try:
    report = run_tables_dq(
        get_spark("tables_dq"),
        tables=tables,
        symbols=symbols or None,
        write=not args.no_write,
    )
except LockTimeout as exc:
    sys.exit(f"DQ không lấy được khoá đọc bảng clean (job clean đang ghi quá lâu?): {exc}")
print(json.dumps(report, default=str))
