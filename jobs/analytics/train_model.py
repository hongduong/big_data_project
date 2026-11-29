"""Job curated -> curated/ml_results: Logistic Regression T+5, baseline ngây thơ, leakage test.

In MỘT dòng JSON. Thoát mã 1 khi chặn rò rỉ của kịch bản clean có vi phạm (không train, không
ghi ml_results).

Chạy: spark-submit jobs/analytics/train_model.py [--scenarios clean,leak_random_split,...]
      [--no-write] [--seed 42]
"""

import argparse
import json
import sys

from stocklake.analytics.ml import DEFAULT_SEED, SCENARIOS, parse_scenarios, run_train_model
from stocklake.common.spark import get_spark

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument(
    "--scenarios", help=f"Kịch bản, phân tách bằng dấu phẩy (mặc định: {','.join(SCENARIOS)})"
)
parser.add_argument("--no-write", action="store_true", help="Không ghi curated/ml_results")
parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="Seed chia ngẫu nhiên")
args = parser.parse_args()
try:
    scenarios = parse_scenarios(args.scenarios)
except ValueError as exc:
    parser.error(str(exc))

result = run_train_model(
    get_spark("train_model"), scenarios, write=not args.no_write, seed=args.seed
)
print(json.dumps(result, default=str, ensure_ascii=False))
sys.exit(0 if result["ok"] else 1)
