"""Job raw -> clean cho giao dịch khối ngoại.

Chạy: spark-submit jobs/etl/foreign_flow_raw_to_clean.py
"""

import argparse
import json

from stocklake.common.spark import get_spark
from stocklake.etl.raw_to_clean.foreign_flow import run_foreign_flow_raw_to_clean

parser = argparse.ArgumentParser(description=__doc__)
parser.parse_args()

print(json.dumps(run_foreign_flow_raw_to_clean(get_spark("foreign_flow_raw_to_clean"))))
