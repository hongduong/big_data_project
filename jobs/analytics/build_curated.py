"""Job clean -> curated: market_daily rồi symbol_daily_features.

Thoát mã 1 (vẫn in một dòng JSON) khi chặn rò rỉ phát hiện dòng feature_available_at > t 15:30
giờ VN; lúc đó symbol_daily_features KHÔNG được ghi.

Chạy: spark-submit jobs/analytics/build_curated.py [--tables market_daily,symbol_daily_features]
"""

import argparse
import json
import sys

from stocklake.analytics.curated import TABLES, parse_tables, run_curated
from stocklake.common.spark import get_spark

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument(
    "--tables", help=f"Bảng, phân tách bằng dấu phẩy (mặc định: {','.join(TABLES)})"
)
args = parser.parse_args()
try:
    tables = parse_tables(args.tables)
except ValueError as exc:
    parser.error(str(exc))

result = run_curated(get_spark("build_curated"), tables)
print(json.dumps(result, default=str, ensure_ascii=False))
sys.exit(0 if result["ok"] else 1)
