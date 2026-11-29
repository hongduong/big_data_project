"""Điểm vào: chụp hồ sơ doanh nghiệp VNDirect vào raw.company_profile (2 request)."""

import argparse
import json
import sys

from stocklake.ingestion.collectors.company_profile import run_company_profile_summary


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--board", default="HOSE", help="Sàn (mặc định HOSE)")
    a = ap.parse_args()
    out = run_company_profile_summary(a.board)
    print(json.dumps(out, ensure_ascii=False))
    return 1 if out["failed"] or out["stopped_blocked"] else 0


if __name__ == "__main__":
    sys.exit(main())
