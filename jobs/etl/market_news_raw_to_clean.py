"""Job raw -> clean cho tin tức thị trường.

Chạy: spark-submit jobs/etl/market_news_raw_to_clean.py
"""

import argparse
import json

from stocklake.common.spark import get_spark
from stocklake.etl.raw_to_clean.market_news import run_market_news_raw_to_clean

parser = argparse.ArgumentParser(description=__doc__)
parser.parse_args()

print(json.dumps(run_market_news_raw_to_clean(get_spark("market_news_raw_to_clean"))))
