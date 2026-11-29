"""Job raw -> clean cho chuỗi vĩ mô hằng ngày.

Chạy: spark-submit jobs/etl/macro_raw_to_clean.py
"""

import argparse
import json

from stocklake.common.spark import get_spark
from stocklake.etl.raw_to_clean.macro import run_macro_raw_to_clean

parser = argparse.ArgumentParser(description=__doc__)
parser.parse_args()

print(json.dumps(run_macro_raw_to_clean(get_spark("macro_raw_to_clean"))))
