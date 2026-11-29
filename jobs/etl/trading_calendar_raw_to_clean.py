"""Job raw -> clean cho lịch giao dịch (suy ra từ VNINDEX trong clean daily_ohlcv).

Chạy: spark-submit jobs/etl/trading_calendar_raw_to_clean.py
"""

import argparse
import json

from stocklake.common.spark import get_spark
from stocklake.etl.raw_to_clean.trading_calendar import run_trading_calendar_raw_to_clean

parser = argparse.ArgumentParser(description=__doc__)
parser.parse_args()

print(json.dumps(run_trading_calendar_raw_to_clean(get_spark("trading_calendar_raw_to_clean"))))
