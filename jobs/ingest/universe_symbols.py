"""Điểm vào mỏng: in danh sách mã cổ phiếu HOSE (universe) từ clean company_profile, một dòng.

Đọc `/data/clean/company_profile` qua WebHDFS (chỉ đọc, không gọi nguồn), bỏ mã chỉ số, sắp xếp,
in dạng `AAA,AAM,...` cho `--symbols` của các job ingest (`scripts/daily_pipeline.sh`). Cùng tập
mã với `stocklake.analytics._common.universe_symbols`. Bảng không có hoặc rỗng: thoát mã 1.
"""

import sys

INDEX_SYMBOLS = ("VNINDEX", "VN30")  # = stocklake.analytics._common.INDEX_SYMBOLS


def universe_from_rows(rows) -> list[str]:
    """Mã duy nhất, viết hoa, bỏ trống và mã chỉ số, sắp xếp."""
    out = set()
    for r in rows:
        s = str(r.get("symbol") or "").strip().upper()
        if s and s not in INDEX_SYMBOLS:
            out.add(s)
    return sorted(out)


def main() -> int:
    from stocklake.common.hdfs import read_parquet_dir
    from stocklake.contracts import table_path

    path = table_path("clean", "company_profile")
    try:
        table = read_parquet_dir(path, columns=["symbol"])
    except FileNotFoundError:
        print(f"không có bảng {path}", file=sys.stderr)
        return 1
    symbols = universe_from_rows(table.to_pylist()) if table.num_columns else []
    if not symbols:
        print(f"{path} không có mã nào", file=sys.stderr)
        return 1
    print(",".join(symbols), flush=True)
    print(f"{len(symbols)} mã từ {path}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
