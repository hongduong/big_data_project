"""Orchestrator benchmark lưu trữ, chạy TRÊN HOST (`make bench-storage`), chỉ dùng stdlib.

Đo ba thứ (chi tiết ở README.md cùng thư mục):
1. Phân vùng `year` so với `year/symbol` cho nến phút: dựng hai bản sao từ `clean/intraday_1m`
   vào `/bench/storage/<run_id>/` (không ghi `/data`), đo thời gian ghi, số file, dung lượng và
   thời gian đọc của 3 truy vấn đại diện.
2. Đọc nguội / nóng: mỗi (bộ dữ liệu, truy vấn) = xoá page cache (`common.drop_caches`) rồi MỘT
   spark-submit mới chạy truy vấn 1 lần (cold) + `--repeats` lần (warm) trong cùng session.
3. Raw nhiều file nhỏ so với clean đã gộp: `daily_ohlcv`, `foreign_flow`.
4. Định dạng (section `format`): CSV, Parquet không phân vùng, Parquet `year/month`.
5. Codec Parquet (section `codec`): snappy với zstd, cùng phân vùng `year/month`.
Bốn và năm dựng bản sao từ `clean/intraday_1m` dưới `/bench/storage/<run_id>/` như (1), đo cùng 3
truy vấn, số dòng khớp so chéo với mọi bản sao khác.

Mặc định không xoá gì trên HDFS: `/bench/storage/<run_id>/` để nguyên, đường dẫn + dung lượng
ghi trong kết quả. Thêm `--cleanup` để xoá đúng thư mục đó sau khi đã ghi kết quả (chỉ khi lần
chạy thành công, trừ khi có `--cleanup-on-failure`).
Phần tính toán (thống kê, chọn tháng/năm, dựng rows) là hàm thuần, test trên Mac.
"""

from __future__ import annotations

import argparse
import re
import statistics
import sys
import time
from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import common  # noqa: E402

SUITE = "storage"
JOB = f"{common.BENCH_DIR_IN_CONTAINER}/storage/job_storage.py"
SOURCE_PATH = "/data/clean/intraday_1m"  # = stocklake.contracts.table_path("clean", "intraday_1m")
LAYOUTS = ("by_year", "by_year_symbol")
# Tên thư mục bản sao -> nhãn trong `case` (partition=year, partition=year_symbol).
LAYOUT_LABEL = {"by_year": "year", "by_year_symbol": "year_symbol"}
QUERIES = ("one_symbol_year", "one_month", "full_scan_by_year")
PAIR_TABLES = ("daily_ohlcv", "foreign_flow")
PAIR_QUERY = "count_avg_by_year"
SECTIONS = ("partition", "rawclean", "format", "codec")
DEFAULT_SECTIONS = ("partition", "rawclean")
FORMATS = ("csv", "parquet", "parquet_year_month")
CODECS = ("snappy", "zstd")
DEFAULT_SYMBOL = "FPT"
_PART_RE = re.compile(r"year=(\d{4})/month=(\d{1,2})(?:/|$)")


# ---------------------------------------------------------------- hàm thuần (test được)


def summarize(values: Iterable[float]) -> dict[str, Any]:
    """n, median, stdev (mẫu, None nếu n < 2), min, max, mean."""
    v = [float(x) for x in values]
    if not v:
        return {"n": 0, "median": None, "stdev": None, "min": None, "max": None, "mean": None}
    return {
        "n": len(v),
        "median": statistics.median(v),
        "stdev": statistics.stdev(v) if len(v) >= 2 else None,
        "min": min(v),
        "max": max(v),
        "mean": statistics.fmean(v),
    }


def parse_partitions(text: str) -> list[tuple[int, int]]:
    """Các (year, month) xuất hiện trong output `hdfs dfs -ls -C .../year=*`, đã sắp xếp."""
    out = set()
    for line in text.splitlines():
        m = _PART_RE.search(line.strip())
        if m:
            out.add((int(m.group(1)), int(m.group(2))))
    return sorted(out)


def pick_period(
    partitions: list[tuple[int, int]],
    years: list[int] | None = None,
    year: int | None = None,
) -> tuple[int, int]:
    """(năm, tháng) mặc định cho truy vấn.

    Năm: `year` nếu đã cho, không thì năm gần nhất có đủ 12 tháng (không có thì năm nhiều tháng
    nhất, hoà thì năm gần hơn), chỉ xét các năm trong `years` (nếu có). Tháng: tháng cuối có dữ
    liệu của năm đó.
    """
    months: dict[int, set[int]] = defaultdict(set)
    for y, m in partitions:
        if not years or y in years:
            months[y].add(m)
    if year is not None:
        if year not in months:
            raise ValueError(f"năm {year} không có trong clean/intraday_1m (hoặc ngoài --years)")
        return year, max(months[year])
    if not months:
        raise ValueError("không có phân vùng year/month nào của clean/intraday_1m khớp --years")
    full = [y for y, ms in months.items() if len(ms) >= 12]
    best = max(full) if full else max(months, key=lambda y: (len(months[y]), y))
    return best, max(months[best])


def pick_symbol(symbols: list[str] | None, default: str = DEFAULT_SYMBOL) -> str:
    if not symbols or default in symbols:
        return default
    return symbols[0]


def cold_label(dropped: Iterable[bool]) -> str:
    """`cold` nếu MỌI lần đo cold đều xoá được page cache, ngược lại `cold_nodrop`."""
    d = list(dropped)
    return "cold" if d and all(d) else "cold_nodrop"


def parse_query_lines(lines: list[dict[str, Any]]) -> dict[str, Any]:
    """Tách output job `query`: các lần đo (theo iter), stats, spark."""
    iters = sorted((x for x in lines if x.get("kind") == "iter"), key=lambda x: x["iter"])
    stats = next((x for x in lines if x.get("kind") == "stats"), {})
    spark = next((x for x in lines if x.get("kind") == "spark"), {})
    return {"iters": iters, "stats": stats, "spark": spark}


def sample_from_run(
    group: str, round_no: int, dropped: bool, submit_seconds: float, parsed: dict[str, Any]
) -> list[dict[str, Any]]:
    """Mỗi lần đo một dict phẳng; iter 0 là cold, còn lại warm."""
    out = []
    for it in parsed["iters"]:
        out.append({
            "group": group,
            "round": round_no,
            "iter": int(it["iter"]),
            "cache": "cold" if int(it["iter"]) == 0 else "warm",
            "dropped": bool(dropped),
            "read_seconds": float(it["read_seconds"]),
            "plan_seconds": float(it["plan_seconds"]),
            "action_seconds": float(it["action_seconds"]),
            "matched_rows": it.get("matched_rows"),
            "submit_seconds": float(submit_seconds),
        })  # fmt: skip
    return out


def query_rows(samples: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rows cho các lần đọc: mỗi group -> cache=cold|cold_nodrop và cache=warm (trung vị)."""
    rows: list[dict[str, Any]] = []
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in samples:
        groups[s["group"]].append(s)
    for group, ss in groups.items():
        cold = [s for s in ss if s["cache"] == "cold"]
        warm = [s for s in ss if s["cache"] == "warm"]
        for label, part in ((cold_label(s["dropped"] for s in cold), cold), ("warm", warm)):
            if not part:
                continue
            case = f"{group}/cache={label}"
            st = summarize(s["read_seconds"] for s in part)
            rows.append(common.row(case, "read_seconds", st["median"], "s"))
            if st["stdev"] is not None:
                rows.append(common.row(case, "stdev_seconds", st["stdev"], "s"))
            rows.append(common.row(case, "n", st["n"], "count"))
            for metric in ("plan_seconds", "action_seconds"):
                med = summarize(s[metric] for s in part)["median"]
                rows.append(common.row(case, metric, med, "s"))
        if cold:
            submit = summarize(s["submit_seconds"] for s in cold)["median"]
            rows.append(common.row(group, "submit_seconds", submit, "s"))
    return rows


def stats_rows(case: str, stats: dict[str, Any], rows_count: int | None = None) -> list[dict]:
    """Số file / dung lượng của một thư mục (từ `path_stats` của job)."""
    out = []
    if not stats or "files" not in stats:
        return out
    files, size = int(stats["files"]), int(stats["bytes"])
    out.append(common.row(case, "files", files, "count"))
    out.append(common.row(case, "bytes", size, "bytes"))
    out.append(common.row(case, "avg_file_bytes", size / files if files else None, "bytes"))
    if stats.get("space_consumed_bytes") is not None:
        out.append(common.row(case, "space_consumed_bytes", stats["space_consumed_bytes"], "bytes"))
    if rows_count is not None:
        out.append(common.row(case, "rows", rows_count, "count"))
    return out


def variant_name(section: str, value: str) -> str:
    """Tên thư mục bản sao (= `job_storage.VARIANTS`): csv -> fmt_csv, zstd -> codec_zstd."""
    return f"fmt_{value}" if section == "format" else f"codec_{value}"


def variant_case(variant: str) -> str:
    """fmt_parquet_year_month -> format=parquet_year_month; codec_zstd -> codec=zstd."""
    if variant.startswith("fmt_"):
        return f"format={variant[4:]}"
    if variant.startswith("codec_"):
        return f"codec={variant[6:]}"
    raise ValueError(f"bản sao lạ: {variant}")


def variant_format(variant: str) -> str:
    return "csv" if variant == "fmt_csv" else "parquet"


def selected_variants(sections: list[str], formats: list[str], codecs: list[str]) -> list[str]:
    out = []
    if "format" in sections:
        out += [variant_name("format", f) for f in formats]
    if "codec" in sections:
        out += [variant_name("codec", c) for c in codecs]
    return out


def build_rows(build_lines: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rows của bước dựng bản sao: nguồn (partition=year_month) + từng bản sao."""
    rows = []
    for x in build_lines:
        if x.get("kind") == "source":
            rows += stats_rows("partition=year_month/table=clean.intraday_1m", x.get("stats", {}))
            rows.append(
                common.row(
                    "partition=year_month/table=clean.intraday_1m", "rows", x["rows"], "count"
                )
            )
        elif x.get("kind") == "build":
            case = f"partition={LAYOUT_LABEL[x['layout']]}"
            rows.append(common.row(case, "write_seconds", x["write_seconds"], "s"))
            rows += stats_rows(case, x.get("stats", {}), x.get("rows"))
            if x.get("stats", {}).get("dirs") is not None:
                rows.append(common.row(case, "dirs", x["stats"]["dirs"], "count"))
        elif x.get("kind") == "variant":
            case = variant_case(x["variant"])
            rows.append(common.row(case, "write_seconds", x["write_seconds"], "s"))
            rows += stats_rows(case, x.get("stats", {}), x.get("rows"))
            if x.get("stats", {}).get("dirs") is not None:
                rows.append(common.row(case, "dirs", x["stats"]["dirs"], "count"))
    return rows


def result_mismatches(samples: list[dict[str, Any]]) -> list[str]:
    """Kiểm tra chéo: cùng truy vấn trên mọi bản sao nến phút (phân vùng, định dạng, codec) phải
    khớp số dòng đầu vào. Nhóm raw/clean (`table=...`) là bảng khác nên không so."""
    by_query: dict[str, set[Any]] = defaultdict(set)
    for s in samples:
        if not s["group"].startswith("table=") and s.get("matched_rows") is not None:
            query = s["group"].split("/query=", 1)[-1]
            by_query[query].add(s["matched_rows"])
    return [
        f"{q}: số dòng khớp khác nhau giữa các bản sao {sorted(v)}"
        for q, v in sorted(by_query.items())
        if len(v) > 1
    ]


# ---------------------------------------------------------------- phần chạy trên cụm


def list_partitions() -> list[tuple[int, int]]:
    p = common.sh(
        ["docker", "exec", "namenode", "hdfs", "dfs", "-ls", "-C", f"{SOURCE_PATH}/year=*"],
        timeout=120,
    )
    return parse_partitions(p.stdout)


def run_query(
    a: argparse.Namespace,
    conf: dict[str, str],
    group: str,
    dataset: str,
    query: str,
    round_no: int,
    *,
    path: str | None = None,
    stats: bool = False,
    fmt: str = "parquet",
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Xoá cache + một spark-submit mới cho đúng một truy vấn. Trả (samples, parsed)."""
    dropped = common.drop_caches()
    if not dropped:
        common.log("  CẢNH BÁO: không xoá được page cache (sudo -n drop-caches lỗi)")
    args = ["query", "--dataset", dataset, "--query", query, "--repeats", str(a.repeats)]
    args += ["--symbol", a.symbol, "--year", str(a.year), "--month", str(a.month)]
    if path:
        args += ["--path", path, "--format", fmt]
    if stats:
        args.append("--stats")
    lines, secs, _ = common.spark_submit(JOB, args, conf=conf, timeout=a.timeout)
    parsed = parse_query_lines(lines)
    if not parsed["iters"]:
        raise RuntimeError(f"job query không in kết quả đo ({group})")
    samples = sample_from_run(group, round_no, dropped, secs, parsed)
    cold = samples[0]["read_seconds"]
    warm = summarize(s["read_seconds"] for s in samples[1:])["median"]
    common.log(
        f"  {group}: cold {cold:.2f}s, warm {warm if warm is None else round(warm, 2)}s, "
        f"submit {secs:.1f}s"
    )
    return samples, parsed


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Benchmark lưu trữ (phân vùng, cold/warm, raw/clean)")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument(
        "--trial",
        dest="trial",
        action="store_true",
        default=True,
        help="chạy thử (mặc định): kết quả đánh dấu trial",
    )
    mode.add_argument("--official", dest="trial", action="store_false", help="số đo chính thức")
    p.add_argument(
        "--sections",
        nargs="+",
        choices=SECTIONS,
        default=list(DEFAULT_SECTIONS),
        help="partition: year vs year/symbol; rawclean: raw vs clean; format: CSV / Parquet / "
        "Parquet year/month; codec: snappy vs zstd (mặc định: partition rawclean)",
    )
    p.add_argument("--layouts", nargs="+", choices=LAYOUTS, default=list(LAYOUTS))
    p.add_argument("--formats", nargs="+", choices=FORMATS, default=list(FORMATS))
    p.add_argument("--codecs", nargs="+", choices=CODECS, default=list(CODECS))
    p.add_argument("--queries", nargs="+", choices=QUERIES, default=list(QUERIES))
    p.add_argument(
        "--symbols", nargs="*", help="chỉ chép các mã này vào bản sao (mặc định: tất cả)"
    )
    p.add_argument("--years", nargs="*", type=int, help="chỉ chép các năm này (mặc định: tất cả)")
    p.add_argument("--symbol", help=f"mã cho truy vấn one_symbol_year (mặc định {DEFAULT_SYMBOL})")
    p.add_argument("--year", type=int, help="năm cho truy vấn (mặc định: năm gần nhất đủ 12 tháng)")
    p.add_argument("--month", type=int, help="tháng cho one_month (mặc định: tháng cuối của năm)")
    p.add_argument("--repeats", type=int, default=2, help="số lần warm sau mỗi lần cold")
    p.add_argument(
        "--rounds",
        type=int,
        default=1,
        help="số lần lặp cả vòng cold+warm (mỗi lần xoá cache + JVM mới)",
    )
    p.add_argument(
        "--shuffle-partitions",
        type=int,
        help="spark.sql.shuffle.partitions (mặc định: theo spark-defaults)",
    )
    p.add_argument("--bench-root", default="/bench/storage", help="gốc thư mục bản sao trên HDFS")
    p.add_argument("--timeout", type=float, default=3600, help="giới hạn giây cho mỗi spark-submit")
    common.add_cleanup_args(p)
    a = p.parse_args(argv)
    if not a.bench_root.startswith("/bench/"):
        p.error("--bench-root phải nằm dưới /bench/")
    if a.cleanup and common.hdfs_cleanup_refusal(f"{a.bench_root.rstrip('/')}/x", "x"):
        p.error("--cleanup chỉ dùng được khi --bench-root có dạng /bench/<suite>")
    if a.repeats < 1 or a.rounds < 1:
        p.error("--repeats và --rounds phải >= 1")
    return a


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    run_id = common.new_run_id(SUITE)
    out_root = f"{a.bench_root.rstrip('/')}/{run_id}"
    conf = {}
    if a.shuffle_partitions:
        conf["spark.sql.shuffle.partitions"] = str(a.shuffle_partitions)
    rows: list[dict[str, Any]] = []
    samples: list[dict[str, Any]] = []
    notes: list[str] = []
    details: dict[str, Any] = {"bench_dirs": {}, "samples": samples, "spark": None}
    config: dict[str, Any] = {
        "sections": a.sections, "layouts": a.layouts, "queries": a.queries,
        "variants": selected_variants(a.sections, a.formats, a.codecs),
        "copy_symbols": a.symbols or "all", "copy_years": a.years or "all",
        "repeats_warm": a.repeats, "rounds": a.rounds, "spark_submit_conf": conf,
        "bench_root": out_root, "source": SOURCE_PATH,
    }  # fmt: skip
    failed = False
    jpath = None
    t_start = time.monotonic()
    try:
        common.log(f"run_id {run_id}")
        if not common.health_ok():
            raise RuntimeError("make health chưa OK; dừng benchmark")
        if a.year is None or a.month is None:
            parts = list_partitions()
            details["source_partitions"] = [f"{y}-{m:02d}" for y, m in parts]
            a.year, month = pick_period(parts, a.years, a.year)
            a.month = a.month or month
        a.symbol = a.symbol or pick_symbol(a.symbols)
        config.update({"query_symbol": a.symbol, "query_year": a.year, "query_month": a.month})
        common.log(f"truy vấn: mã {a.symbol}, năm {a.year}, tháng {a.month}")

        layouts = a.layouts if "partition" in a.sections else []
        variants = config["variants"]
        if layouts or variants:
            common.log(f"dựng bản sao {layouts + variants} vào {out_root}")
            args = ["build", "--out", out_root, "--layouts", *layouts, "--variants", *variants]
            if a.symbols:
                args += ["--symbols", *a.symbols]
            if a.years:
                args += ["--years", *map(str, a.years)]
            lines, secs, _ = common.spark_submit(JOB, args, conf=conf, timeout=a.timeout)
            if not any(x.get("kind") in ("build", "variant") for x in lines):
                raise RuntimeError("job build không in kết quả")
            details["build"] = lines
            details["spark"] = next((x for x in lines if x.get("kind") == "spark"), None)
            rows += build_rows(lines)
            rows.append(common.row("build", "submit_seconds", secs, "s"))
            for x in lines:
                if x.get("kind") in ("build", "variant"):
                    name = x.get("layout") or x["variant"]
                    details["bench_dirs"][name] = x["stats"]
                    common.log(
                        f"  {name}: ghi {x['write_seconds']:.1f}s, "
                        f"{x['stats']['files']} file, {x['stats']['bytes'] / 1e6:.1f} MB"
                    )
            notes.append(
                f"bản sao trên HDFS tại {out_root} "
                + ("(sẽ xoá vì --cleanup)" if a.cleanup else "(không tự xoá)")
            )

        for r in range(a.rounds):
            common.log(f"vòng đo {r + 1}/{a.rounds}")
            if "partition" in a.sections:
                for layout in a.layouts:
                    for query in a.queries:
                        group = f"partition={LAYOUT_LABEL[layout]}/query={query}"
                        ss, _ = run_query(
                            a, conf, group, "copy", query, r, path=f"{out_root}/{layout}"
                        )
                        samples += ss
            for variant in variants:
                for query in a.queries:
                    group = f"{variant_case(variant)}/query={query}"
                    ss, _ = run_query(
                        a, conf, group, "copy", query, r,
                        path=f"{out_root}/{variant}", fmt=variant_format(variant),
                    )  # fmt: skip
                    samples += ss
            if "rawclean" in a.sections:
                for table in PAIR_TABLES:
                    for layer in ("raw", "clean"):
                        group = f"table={table}/layer={layer}/query={PAIR_QUERY}"
                        ss, parsed = run_query(
                            a, conf, group, f"{layer}_{table}", PAIR_QUERY, r, stats=(r == 0)
                        )
                        samples += ss
                        details["spark"] = details["spark"] or parsed["spark"]
                        if r == 0:
                            st = parsed["stats"]
                            rows += stats_rows(f"table={table}/layer={layer}", st)
                            details.setdefault("table_stats", {})[f"{layer}.{table}"] = st
    except Exception as exc:  # noqa: BLE001
        failed = True
        notes.append(f"LỖI: {type(exc).__name__}: {exc}")
        common.log(f"LỖI: {exc}")
    finally:
        rows += query_rows(samples)
        notes += result_mismatches(samples)
        if samples and not all(s["dropped"] for s in samples if s["cache"] == "cold"):
            notes.append(
                "không xoá được page cache ở ít nhất một lần đo: case ghi cache=cold_nodrop"
            )
        spark = details.get("spark") or {}
        config["spark_conf"] = spark.get("conf")
        config["spark_executors"] = spark.get("executors")
        config["elapsed_seconds"] = round(time.monotonic() - t_start, 1)
        jpath, _ = common.write_results(
            SUITE, run_id, rows, config, trial=a.trial, notes=notes, details=details
        )
    common.cleanup_run(a, run_id, jpath, ok=not failed, hdfs=[out_root])
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
