"""Job chỉ đọc: thống kê và phân bố dữ liệu lớp clean/curated (V10), in MỘT dòng JSON.

Chạy: spark-submit jobs/dq/data_profile.py [--tables clean.daily_ohlcv curated.market_daily ...]
Thường gọi qua `make profile` (benchmarks/profile/run.py ghi file kết quả và biểu đồ).
Chi tiết số liệu ở `stocklake.dq.profile`.
"""

import argparse
import json
import sys
from datetime import datetime, timezone

from stocklake.common.locks import LockTimeout


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tables", nargs="*", help="Chỉ các bảng này, dạng layer.name (mặc định: hết)")
    a = p.parse_args()
    from stocklake.analytics.icb import industry_name
    from stocklake.common.spark import get_spark
    from stocklake.dq.profile import run_profile

    spark = get_spark("data_profile")
    t0 = datetime.now(timezone.utc)
    try:
        out = run_profile(spark, a.tables or None, industry_name)
    except LockTimeout as exc:
        print(f"không lấy được khoá đọc bảng clean: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    out = {
        "kind": "data_profile",
        "ts": t0.isoformat(timespec="seconds"),
        "seconds": round((datetime.now(timezone.utc) - t0).total_seconds(), 1),
        **out,
    }
    print(json.dumps(out, ensure_ascii=False, default=str), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
