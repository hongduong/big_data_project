"""Thống kê và phân bố dữ liệu clean/curated (V10): chạy job Spark chỉ đọc, ghi file kết quả.

Chạy trên PC (thường qua `make profile`, sau đó `plots.py` vẽ PNG):

    python3 benchmarks/profile/run.py [--tables clean.daily_ohlcv ...] [--results-dir DIR]

- Gọi `spark-submit jobs/dq/data_profile.py` trong spark-driver (chỉ đọc HDFS, khoá đọc bảng clean).
- Ghi `data_profile_<ts>.json` (đủ chi tiết, kèm commit và môi trường) và `data_profile_<ts>.csv`
  (dạng dài: table, section, key, metric, value) vào `benchmarks/results/`.
- Không phải bộ benchmark: file không có khoá `suite`, trang Benchmark của dashboard bỏ qua.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from common import RESULTS_DIR, env_info, log, spark_submit, utc_now  # noqa: E402

from stocklake.dq.profile import long_rows  # noqa: E402

JOB = "/opt/stocklake/jobs/dq/data_profile.py"
CSV_FIELDS = ("table", "section", "key", "metric", "value")


def pick_profile(lines: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Dòng JSON cuối cùng có kind = data_profile (job in đúng một dòng như vậy)."""
    found = [x for x in lines if x.get("kind") == "data_profile"]
    return found[-1] if found else None


def write_profile(doc: dict[str, Any], out_dir: Path, stamp: str) -> tuple[Path, Path]:
    """Ghi `data_profile_<stamp>.json` và `.csv` (dạng dài); trả hai đường dẫn."""
    out_dir.mkdir(parents=True, exist_ok=True)
    jpath = out_dir / f"data_profile_{stamp}.json"
    cpath = out_dir / f"data_profile_{stamp}.csv"
    jpath.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    with cpath.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        w.writerows(long_rows(doc))
    return jpath, cpath


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--tables", nargs="*", help="Chỉ các bảng này, dạng layer.name")
    p.add_argument("--results-dir", type=Path, default=RESULTS_DIR)
    a = p.parse_args(argv)
    args = ["--tables", *a.tables] if a.tables else []
    log(f"spark-submit {JOB} {' '.join(args)}".rstrip())
    lines, secs, proc = spark_submit(JOB, args, check=False)
    doc = pick_profile(lines)
    if proc.returncode != 0 or doc is None:
        print(proc.stderr[-3000:], file=sys.stderr)
        log(f"LỖI: job data_profile thoát {proc.returncode}, không có dòng kết quả")
        return 1
    stamp = utc_now().strftime("%Y%m%dT%H%M%SZ")
    doc = {**doc, "wall_seconds": round(secs, 1), "env": env_info()}
    jpath, cpath = write_profile(doc, a.results_dir, stamp)
    log(f"{len(doc['tables'])} bảng, thiếu {len(doc['missing'])}, lỗi {len(doc['errors'])}")
    for t in doc["tables"]:
        log(f"  {t['table']}: {t['rows']:,} dòng, {t['bytes'] / 1e6:,.1f} MB")
    log(f"đã ghi {jpath} và {cpath}")
    return 2 if doc["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
