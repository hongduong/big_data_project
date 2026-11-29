"""Job Spark SQL phân tích thị trường: toàn sàn, độ rộng, thanh khoản, khối ngoại.

Cần curated/market_daily (chạy build_curated trước); thiếu thì in JSON `ok: false` kèm lỗi và
thoát mã 1.

Chạy: spark-submit jobs/analytics/market_sql.py
"""

import argparse
import json
import sys

from stocklake.analytics.sql import run_market_sql
from stocklake.common.spark import get_spark

parser = argparse.ArgumentParser(description=__doc__)
parser.parse_args()

result = run_market_sql(get_spark("market_sql"))
print(json.dumps(result, default=str, ensure_ascii=False))
sys.exit(0 if result["ok"] else 1)
