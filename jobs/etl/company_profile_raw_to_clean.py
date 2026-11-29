"""Job raw -> clean cho hồ sơ doanh nghiệp.

Chạy: spark-submit jobs/etl/company_profile_raw_to_clean.py
"""

import argparse
import json

from stocklake.common.spark import get_spark
from stocklake.etl.raw_to_clean.company_profile import run_company_profile_raw_to_clean

parser = argparse.ArgumentParser(description=__doc__)
parser.parse_args()

print(json.dumps(run_company_profile_raw_to_clean(get_spark("company_profile_raw_to_clean"))))
