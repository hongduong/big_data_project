"""Vẽ PNG từ file `data_profile_<ts>.json` mới nhất (V10). Chạy trong image dashboard (matplotlib):

    python benchmarks/profile/plots.py --results-dir benchmarks/results [--input FILE]

Ghi vào cùng thư mục:
- `summary_data_by_year.png`: số dòng theo năm của nến ngày, nến phút, khối ngoại, tin tức;
- `summary_data_per_symbol.png`: phân bố số dòng mỗi mã (nến ngày, nến phút);
- `summary_data_industry.png`: số mã theo ngành ICB cấp 2.
Bảng nào thiếu trong file thì bỏ hình đó và in lý do.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "summary"))

import summary_data as sd  # noqa: E402
import summary_plots as sp  # noqa: E402

YEAR_TABLES = (
    ("clean.daily_ohlcv", "Nến ngày"),
    ("clean.intraday_1m", "Nến 1 phút"),
    ("clean.foreign_flow", "Khối ngoại"),
    ("clean.market_news", "Tin tức RSS"),
)
SYMBOL_TABLES = (("clean.daily_ohlcv", "Nến ngày"), ("clean.intraday_1m", "Nến 1 phút"))


def latest_profile(results_dir: Path) -> Path | None:
    """File `data_profile_*.json` mới nhất theo tên (tên chứa thời điểm UTC)."""
    files = sorted(results_dir.glob("data_profile_*.json"))
    return files[-1] if files else None


def tables_by_name(doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {t["table"]: t for t in doc.get("tables", [])}


def year_series(doc: dict[str, Any]) -> tuple[list[str], list[tuple[str, list[int]]]]:
    """(các năm tăng dần, [(nhãn bảng, số dòng mỗi năm)]) cho các bảng có `by_year`."""
    t = tables_by_name(doc)
    present = [(name, label) for name, label in YEAR_TABLES if t.get(name, {}).get("by_year")]
    years = sorted({y for name, _ in present for y in t[name]["by_year"] if y != "None"})
    return years, [
        (label, [int(t[name]["by_year"].get(y, 0)) for y in years]) for name, label in present
    ]


def plot_by_year(doc: dict[str, Any], out: Path) -> Path | None:
    years, series = year_series(doc)
    if not series:
        return None
    plt = sp._plt()
    fig, axes = plt.subplots(len(series), 1, figsize=(10, 1.9 * len(series) + 0.8), sharex=True)
    axes = axes if len(series) > 1 else [axes]
    for i, (ax, (label, vals)) in enumerate(zip(axes, series, strict=True)):
        ax.bar(years, vals, color=sp.SERIES[i % len(sp.SERIES)], width=0.7)
        ax.set_ylabel(label)
        sp._thousands(ax)
        top = max(vals) or 1
        for x, v in zip(years, vals, strict=True):
            if v:
                ax.text(x, v + top * 0.02, sd.fmt_num(v), ha="center", va="bottom", fontsize=7)
        ax.set_ylim(0, top * 1.18)
    total = sum(sum(v) for _, v in series)
    return sp._save(
        fig, out, "Số dòng lớp clean theo năm",
        f"Tổng {sd.fmt_num(total)} dòng ở {len(series)} bảng; mỗi bảng một trục riêng vì quy mô "
        f"khác nhau. Năm hiện tại chưa đủ năm. Nguồn: data_profile {doc.get('ts', '')}.",
    )  # fmt: skip


def plot_per_symbol(doc: dict[str, Any], out: Path) -> Path | None:
    t = tables_by_name(doc)
    present = [(n, lb) for n, lb in SYMBOL_TABLES if t.get(n, {}).get("per_symbol_counts")]
    if not present:
        return None
    plt = sp._plt()
    from matplotlib.ticker import MaxNLocator

    fig, axes = plt.subplots(1, len(present), figsize=(5.2 * len(present), 4.2))
    axes = axes if len(present) > 1 else [axes]
    for i, (ax, (name, label)) in enumerate(zip(axes, present, strict=True)):
        vals = list(t[name]["per_symbol_counts"].values())
        st = t[name]["per_symbol"]
        ax.hist(vals, bins=30, color=sp.SERIES[i], edgecolor="white", linewidth=0.5)
        ax.axvline(st["median"], color=sp.INK2, linestyle="--", linewidth=1)
        ax.set_title(
            f"{label}: {st['n']} mã\ntrung vị {sd.fmt_num(st['median'])} "
            f"(min {sd.fmt_num(st['min'])}, max {sd.fmt_num(st['max'])})",
            loc="left", fontsize=10,
        )  # fmt: skip
        ax.set_xlabel("Số dòng mỗi mã")
        ax.set_ylabel("Số mã")
        ax.xaxis.set_major_locator(MaxNLocator(5))
        sp._thousands(ax, "x")
    return sp._save(
        fig, out, "Phân bố số dòng mỗi mã",
        "Nét đứt: trung vị. Mã niêm yết muộn hoặc ít giao dịch nằm ở đuôi trái; "
        "gồm cả VNINDEX (và VN30 nếu có).",
    )  # fmt: skip


def plot_industry(doc: dict[str, Any], out: Path) -> Path | None:
    rows = doc.get("by_industry") or []
    if not rows:
        return None
    rows = list(reversed(rows))  # barh vẽ từ dưới lên: ngành nhiều mã nhất ở trên
    plt = sp._plt()
    fig, ax = plt.subplots(figsize=(9, 0.32 * len(rows) + 1.4))
    names = [r["industry"] for r in rows]
    vals = [r["symbols"] for r in rows]
    colors = [sp.MUTED if r["industry"] == "Không rõ" else sp.SERIES[0] for r in rows]
    ax.barh(names, vals, color=colors)
    for y, v in enumerate(vals):
        ax.text(v + max(vals) * 0.01, y, str(v), va="center", fontsize=8)
    ax.set_xlabel("Số mã")
    ax.grid(axis="y", visible=False)
    return sp._save(
        fig, out, "Số mã theo ngành ICB cấp 2",
        f"{sum(vals)} mã trong clean company_profile (bỏ mã chỉ số); "
        "Không rõ: mã thiếu icb_code.",
    )  # fmt: skip


PLOTS = (
    ("summary_data_by_year.png", plot_by_year),
    ("summary_data_per_symbol.png", plot_per_symbol),
    ("summary_data_industry.png", plot_industry),
)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--results-dir", type=Path, default=Path("benchmarks/results"))
    p.add_argument("--input", type=Path, help="File data_profile_*.json (mặc định: mới nhất)")
    p.add_argument("--out-dir", type=Path, help="Thư mục ghi PNG (mặc định: --results-dir)")
    a = p.parse_args(argv)
    src = a.input or latest_profile(a.results_dir)
    if src is None:
        print(f"không có data_profile_*.json trong {a.results_dir}; chạy make profile trước")
        return 1
    doc = json.loads(src.read_text(encoding="utf-8"))
    out_dir = a.out_dir or a.results_dir
    print(f"đọc {src}")
    for name, fn in PLOTS:
        path = fn(doc, out_dir / name)
        print(f"  {name}: {'đã ghi' if path else 'bỏ qua (thiếu bảng trong profile)'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
