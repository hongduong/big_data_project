"""Vẽ biểu đồ PNG từ dữ liệu đã dựng bởi `summary_data` (matplotlib, backend Agg).

Mỗi hàm `plot_<topic>(…, out_path)` nhận dữ liệu thuần, ghi một PNG và trả đường dẫn.
matplotlib chỉ import bên trong hàm (quy ước dự án).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import summary_data as sd

DPI = 150
# Bảng màu phân loại theo thứ tự cố định (không xoay vòng) + màu trạng thái
SERIES = ("#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#6250d6")
GOOD = "#0ca30c"
CRITICAL = "#d03b3b"
WARNING = "#fab219"
MUTED = "#898781"
INK = "#0b0b0b"
INK2 = "#52514e"
GRID = "#e1e0d9"
AXIS = "#c3c2b7"
SURFACE = "#fcfcfb"


def _plt():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",  # có đủ dấu tiếng Việt
            "font.size": 10,
            "axes.titlesize": 11,
            "axes.titleweight": "bold",
            "axes.labelcolor": INK2,
            "axes.edgecolor": AXIS,
            "axes.facecolor": SURFACE,
            "figure.facecolor": "white",
            "axes.grid": True,
            "grid.color": GRID,
            "grid.linewidth": 0.8,
            "axes.axisbelow": True,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "xtick.color": INK2,
            "ytick.color": INK2,
            "legend.frameon": False,
            "legend.fontsize": 9,
        }
    )
    return plt


def _header(fig, title: str, subtitle: str = "") -> float:
    """Tiêu đề + phụ đề (tự xuống dòng) ở đầu hình; trả phần chiều cao (0..1) còn cho trục."""
    import textwrap

    w_in, h_in = fig.get_size_inches()
    fig.suptitle(
        title,
        fontsize=13,
        fontweight="bold",
        color=INK,
        x=0.01,
        ha="left",
        y=1 - 0.12 / h_in,
        va="top",
    )
    lines = textwrap.wrap(subtitle, width=int(w_in * 12.5)) if subtitle else []
    if lines:
        fig.text(
            0.01,
            1 - 0.48 / h_in,
            "\n".join(lines),
            fontsize=9,
            color=INK2,
            ha="left",
            va="top",
            linespacing=1.35,
        )
    return 1 - (0.5 + 0.19 * len(lines)) / h_in


def _save(fig, out_path: Path, title: str, subtitle: str = "") -> Path:
    top = _header(fig, title, subtitle)
    fig.tight_layout(rect=(0, 0, 1, top))
    return _finish(fig, out_path)


def _thousands(ax, axis: str = "y") -> None:
    from matplotlib.ticker import FuncFormatter

    fmt = FuncFormatter(lambda v, _pos: sd.fmt_num(v, 0))
    (ax.yaxis if axis == "y" else ax.xaxis).set_major_formatter(fmt)


def _bar_labels(ax, bars, values, fmt=lambda v: sd.fmt_num(v, 1), fontsize=8, rotation=0):
    for b, v in zip(bars, values, strict=False):
        if v is None:
            continue
        ax.annotate(
            fmt(v),
            (b.get_x() + b.get_width() / 2, b.get_height()),
            xytext=(0, 2),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=fontsize,
            color=INK2,
            rotation=rotation,
        )


def _source_line(doc: dict[str, Any]) -> str:
    return f"Nguồn: {Path(doc['_path']).name} · run_ts {doc.get('run_ts', '')}"


def _missing_note(ax, text: str = "không có dữ liệu") -> None:
    ax.text(0.5, 0.5, text, ha="center", va="center", color=MUTED, transform=ax.transAxes)
    ax.set_xticks([])
    ax.set_yticks([])


# ---------------------------------------------------------------- storage


def plot_storage(doc: dict[str, Any], out_path: Path) -> Path:
    plt = _plt()
    rows = doc["rows"]
    sizes = sd.storage_sizes(rows)
    reads = sd.storage_reads(rows)
    fig, axes = plt.subplots(2, 2, figsize=(13, 9))

    # (1)(2) số file và dung lượng mỗi tập dữ liệu
    labels = [s["label"] for s in sizes]
    colors = [SERIES[0] if s["section"] == "partition" else SERIES[2] for s in sizes]
    for ax, key, ylabel, title in (
        (axes[0][0], "files", "Số file (thang log)", "Số file mỗi tập dữ liệu"),
        (axes[0][1], "mb", "MB (dữ liệu, chưa nhân bản)", "Dung lượng mỗi tập dữ liệu"),
    ):
        if not sizes:
            _missing_note(ax)
            continue
        vals = [s[key] or 0 for s in sizes]
        bars = ax.bar(range(len(sizes)), vals, color=colors, width=0.7)
        _bar_labels(ax, bars, vals, fmt=lambda v: sd.fmt_num(v, 0))
        if key == "files":
            ax.set_yscale("log")
        ax.set_xticks(range(len(sizes)), labels, rotation=25, ha="right", fontsize=9)
        ax.set_ylabel(ylabel)
        ax.set_title(title, loc="left")
        ax.margins(y=0.15)
    if sizes:
        from matplotlib.patches import Patch

        axes[0][0].legend(
            handles=[
                Patch(color=SERIES[0], label="so sánh cách phân vùng"),
                Patch(color=SERIES[2], label="raw (nhiều file nhỏ) vs clean"),
            ],
            loc="upper left",
        )

    # (3)(4) đọc nguội/nóng
    for ax, sec, title in (
        (axes[1][0], "partition", "Đọc theo cách phân vùng: nguội vs nóng"),
        (axes[1][1], "rawclean", "Đọc raw vs clean: nguội vs nóng"),
    ):
        part = reads.get(sec)
        ax.set_title(title, loc="left")
        if not part:
            _missing_note(ax)
            continue
        groups, series = part["groups"], part["series"]
        combos = [(s, c) for s in series for c in ("cold", "warm")]
        width = 0.8 / len(combos)
        for i, (s, c) in enumerate(combos):
            vals = [part["values"].get((s, c), {}).get(g) for g in groups]
            errs = [part["stdev"].get((s, c), {}).get(g) or 0 for g in groups]
            xs = [j + (i - (len(combos) - 1) / 2) * width for j in range(len(groups))]
            color = SERIES[series.index(s) % len(SERIES)]
            bars = ax.bar(
                xs,
                [v or 0 for v in vals],
                width=width * 0.92,
                color=color,
                alpha=1.0 if c == "cold" else 0.45,
                hatch=None if c == "cold" else "//",
                edgecolor="white" if c == "cold" else color,
                linewidth=0,
                yerr=errs if any(errs) else None,
                ecolor=INK2,
                capsize=2,
                label=f"{s} · {'nguội' if c == 'cold' else 'nóng'}",
            )
            _bar_labels(ax, bars, vals, fontsize=7)
        ax.set_xticks(range(len(groups)), groups, fontsize=9)
        ax.set_ylabel("Giây đọc (trung vị)")
        top_v = max(
            (v or 0) + (e or 0)
            for k in combos
            for v, e in zip(
                part["values"].get(k, {}).values(), part["stdev"].get(k, {}).values(), strict=False
            )
        )
        ax.set_ylim(0, top_v * 1.3 if top_v else 1)
        ax.legend(
            loc="upper left", ncol=len(combos), fontsize=8, handlelength=1.5, columnspacing=1.0
        )
        if part["nodrop"]:
            ax.text(
                0.99,
                0.98,
                "có lần 'nguội' không xoá được page cache",
                ha="right",
                va="top",
                fontsize=8,
                color=CRITICAL,
                transform=ax.transAxes,
            )

    cfg = doc.get("config") or {}
    sub = (
        f"{_source_line(doc)} · truy vấn mã {cfg.get('query_symbol', '?')} năm "
        f"{cfg.get('query_year', '?')} · nguội = sau khi xoá page cache, nóng = trung vị các lần "
        "lặp; thanh lỗi = độ lệch chuẩn"
    )
    title = "Benchmark lưu trữ: phân vùng và file nhỏ" + sd.trial_suffix(not sd.is_official(doc))
    return _save(fig, out_path, title, sub)


# ---------------------------------------------------------------- storage: định dạng, codec


def _variant_read_bars(ax, part: dict[str, Any], names: dict[str, str]) -> None:
    """Cột đọc nguội (đặc) / nóng (gạch chéo) theo truy vấn, mỗi bản sao một màu."""
    groups, series = part["groups"], part["series"]
    combos = [(s, c) for s in series for c in ("cold", "warm")]
    width = 0.8 / len(combos)
    for i, (s, c) in enumerate(combos):
        vals = [part["values"].get((s, c), {}).get(g) for g in groups]
        errs = [part["stdev"].get((s, c), {}).get(g) or 0 for g in groups]
        xs = [j + (i - (len(combos) - 1) / 2) * width for j in range(len(groups))]
        color = SERIES[series.index(s) % len(SERIES)]
        bars = ax.bar(
            xs,
            [v or 0 for v in vals],
            width=width * 0.92,
            color=color,
            alpha=1.0 if c == "cold" else 0.45,
            hatch=None if c == "cold" else "//",
            edgecolor="white" if c == "cold" else color,
            linewidth=0,
            yerr=errs if any(errs) else None,
            ecolor=INK2,
            capsize=2,
            label=f"{names.get(s, s)} · {'nguội' if c == 'cold' else 'nóng'}",
        )
        _bar_labels(ax, bars, vals, fontsize=7)
    ax.set_xticks(range(len(groups)), groups, fontsize=9)
    ax.set_ylabel("Giây đọc (trung vị)")
    tops = [
        (v or 0) + (part["stdev"].get(k, {}).get(g) or 0)
        for k in combos
        for g, v in part["values"].get(k, {}).items()
    ]
    top_v = max(tops) if tops else 0
    ax.set_ylim(0, top_v * 1.35 if top_v else 1)
    ax.legend(loc="upper left", ncol=min(len(combos), 4), fontsize=7, handlelength=1.5)
    if part["nodrop"]:
        ax.text(
            0.99, 0.98, "có lần 'nguội' không xoá được page cache", ha="right", va="top",
            fontsize=8, color=CRITICAL, transform=ax.transAxes,
        )  # fmt: skip


def plot_storage_variant(doc: dict[str, Any], out_path: Path, key: str) -> Path:
    """Biểu đồ section `format` (CSV / Parquet / Parquet year/month) hoặc `codec` (snappy/zstd)."""
    plt = _plt()
    data = sd.storage_variant(doc["rows"], key)
    labels, sizes, reads = data["labels"], data["sizes"], data["reads"]
    names = {lb: sd.VARIANT_LABELS.get(lb, lb) for lb in labels}
    fig, axes = plt.subplots(2, 2, figsize=(13, 9))
    panels = (
        (axes[0][0], "files", "Số file (thang log)", "Số file mỗi bản sao", 0),
        (axes[0][1], "mb", "MB (dữ liệu, chưa nhân bản)", "Dung lượng mỗi bản sao", 0),
        (axes[1][0], "write_seconds", "Giây", "Thời gian ghi bản sao", 1),
    )
    sized = [lb for lb in labels if lb in sizes]
    for ax, metric, ylabel, title, digits in panels:
        ax.set_title(title, loc="left")
        if not sized:
            _missing_note(ax)
            continue
        vals = [sizes[lb].get(metric) or 0 for lb in sized]
        colors = [SERIES[labels.index(lb) % len(SERIES)] for lb in sized]
        bars = ax.bar(range(len(sized)), vals, color=colors, width=0.6)
        _bar_labels(ax, bars, vals, fmt=lambda v, d=digits: sd.fmt_num(v, d))
        if metric == "files":
            ax.set_yscale("log")
        ax.set_xticks(range(len(sized)), [names[lb] for lb in sized], fontsize=9)
        ax.set_ylabel(ylabel)
        ax.margins(y=0.15)
    ax = axes[1][1]
    ax.set_title("Đọc 3 truy vấn: nguội vs nóng", loc="left")
    if reads:
        _variant_read_bars(ax, reads, names)
    else:
        _missing_note(ax)
    cfg = doc.get("config") or {}
    years = cfg.get("copy_years", "all")
    sub = (
        f"{_source_line(doc)} · năm chép {years if years != 'all' else 'tất cả'} · truy vấn mã "
        f"{cfg.get('query_symbol', '?')} năm {cfg.get('query_year', '?')} · nguội = sau khi xoá "
        "page cache, nóng = trung vị các lần lặp"
    )
    head = (
        "Benchmark lưu trữ: CSV / Parquet / Parquet phân vùng year/month"
        if key == "format"
        else "Benchmark lưu trữ: codec Parquet snappy vs zstd (phân vùng year/month)"
    )
    return _save(fig, out_path, head + sd.trial_suffix(not sd.is_official(doc)), sub)


def plot_storage_format(doc: dict[str, Any], out_path: Path) -> Path:
    return plot_storage_variant(doc, out_path, "format")


def plot_storage_codec(doc: dict[str, Any], out_path: Path) -> Path:
    return plot_storage_variant(doc, out_path, "codec")


# ---------------------------------------------------------------- scaleout


def plot_scaleout(doc: dict[str, Any], out_path: Path) -> Path:
    plt = _plt()
    series = sd.scaleout_series(doc["rows"])
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.5))
    max_w = 1
    for i, (rep, pts) in enumerate(sorted(series.items())):
        color = SERIES[i % len(SERIES)]
        ws = [p["workers"] for p in pts]
        max_w = max(max_w, *ws)
        lab = f"replicate={rep:g}"
        ax1.errorbar(
            ws,
            [p["median"] for p in pts],
            yerr=[p["stdev"] or 0 for p in pts],
            marker="o",
            markersize=7,
            linewidth=2,
            capsize=4,
            color=color,
            label=lab,
        )
        for p in pts:
            ax1.annotate(
                sd.fmt_num(p["median"], 2) + " s",
                (p["workers"], p["median"]),
                xytext=(8, 4),
                textcoords="offset points",
                fontsize=8,
                color=INK2,
            )
        sp = [p["speedup"] for p in pts]
        ax2.plot(ws, sp, marker="o", markersize=7, linewidth=2, color=color, label=f"đo ({lab})")
        for p in pts:
            if p["speedup"] is not None:
                eff = p.get("efficiency")
                txt = f"{sd.fmt_num(p['speedup'], 2)}×"
                if eff is not None:
                    txt += f" (hiệu suất {sd.fmt_num(eff * 100, 0)}%)"
                ax2.annotate(
                    txt,
                    (p["workers"], p["speedup"]),
                    xytext=(6, -12),
                    textcoords="offset points",
                    fontsize=8,
                    color=INK2,
                )
    ideal = list(range(1, max_w + 1))
    ax2.plot(
        ideal, ideal, linestyle="--", color=MUTED, linewidth=1.5, label="lý tưởng (tuyến tính)"
    )
    for ax in (ax1, ax2):
        ax.set_xlabel("Số Spark worker")
        ax.set_xticks(ideal)
        ax.legend(loc="upper left")
    ax1.set_ylabel("Giây (trung vị, thanh lỗi = độ lệch chuẩn)")
    ax1.set_title("Thời gian job theo số worker", loc="left")
    ax1.set_ylim(bottom=0)
    ax2.set_ylabel("Speedup so với 1 worker")
    ax2.set_title("Speedup", loc="left")
    ax2.set_ylim(bottom=0)
    if not series:
        _missing_note(ax1)

    cfg = doc.get("config") or {}
    reps = sorted(series) or [cfg.get("replicate", 1)]
    rep_txt = ", ".join(f"{float(r):g}" for r in reps)
    title = f"Benchmark mở rộng (scale-out), dữ liệu nhân {rep_txt} lần" + sd.trial_suffix(
        not sd.is_official(doc)
    )
    sub = (
        f"{_source_line(doc)} · {cfg.get('runs', '?')} lần đo + {cfg.get('warmup', '?')} làm nóng "
        f"mỗi mức · {cfg.get('job', '')}"
    )
    return _save(fig, out_path, title, sub)


# ---------------------------------------------------------------- streaming


def plot_streaming(doc: dict[str, Any], out_path: Path) -> Path:
    plt = _plt()
    pts = sd.streaming_points(doc["rows"])
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.5))
    xs = [p["target"] for p in pts]
    for i, (key, lab) in enumerate((("p50", "p50"), ("p95", "p95"), ("p99", "p99"))):
        ys = [p[key] for p in pts]
        if all(y is None for y in ys):
            continue
        ax1.plot(xs, ys, marker="o", markersize=7, linewidth=2, color=SERIES[i], label=lab)
        if key != "p99":
            for x, y in zip(xs, ys, strict=False):
                if y is not None:
                    ax1.annotate(
                        sd.fmt_num(y, 1),
                        (x, y),
                        xytext=(0, 6) if key == "p50" else (0, -13),
                        textcoords="offset points",
                        ha="center",
                        fontsize=8,
                        color=INK2,
                    )
    cfg = doc.get("config") or {}
    trig = cfg.get("trigger_seconds")
    if trig:
        ax1.axhline(trig, color=MUTED, linestyle=":", linewidth=1.2)
        ax1.annotate(
            f"chu kỳ trigger {sd.fmt_num(trig, 0)} s",
            (xs[0] if xs else 1, trig),
            xytext=(0, 4),
            textcoords="offset points",
            fontsize=8,
            color=MUTED,
        )
    ax1.set_ylabel("Độ trễ đầu-cuối (giây)")
    ax1.set_title("Độ trễ theo tốc độ gửi", loc="left")
    ax1.set_ylim(bottom=0)

    ach = [p["achieved"] for p in pts]
    ax2.plot(xs, xs, linestyle="--", color=MUTED, linewidth=1.5, label="lý tưởng (đạt = mục tiêu)")
    ax2.plot(xs, ach, marker="o", markersize=7, linewidth=2, color=SERIES[0], label="đạt được")
    for x, a in zip(xs, ach, strict=False):
        if a is not None:
            ax2.annotate(
                f"{sd.fmt_num(a, 0)} ({sd.fmt_num(a / x * 100, 1)}%)",
                (x, a),
                xytext=(-6, 8),
                textcoords="offset points",
                ha="right",
                fontsize=8,
                color=INK2,
            )
    ax2.set_ylabel("Thông lượng (bản ghi/giây)")
    ax2.set_title("Thông lượng đạt được so với mục tiêu", loc="left")
    for ax in (ax1, ax2):
        ax.set_xscale("log")
        ax.set_xticks(xs, [sd.fmt_num(x, 0) for x in xs]) if xs else None
        ax.minorticks_off()
        ax.set_xlabel("Tốc độ gửi mục tiêu (bản ghi/giây, thang log)")
        ax.legend(loc="lower right")
    if xs:
        ax2.set_yscale("log")
        ax2.set_yticks(xs, [sd.fmt_num(x, 0) for x in xs])
        ax2.minorticks_off()
    else:
        _missing_note(ax1)

    title = "Benchmark streaming: Kafka → Spark Structured Streaming → HDFS" + sd.trial_suffix(
        not sd.is_official(doc)
    )
    if len(doc.get("_sources") or []) > 1:  # gộp nhiều lượt (sd.merge_by_rate)
        src = "Nguồn (gộp theo tốc độ): " + ", ".join(doc["_sources"])
        dur = "thời lượng mỗi mức theo từng lượt"
    else:
        src = _source_line(doc)
        dur = f"mỗi mức gửi {sd.fmt_num(cfg.get('seconds'), 0)} s"
    sub = (
        f"{src} · {dur}, trigger {cfg.get('trigger', '?')} · "
        "độ trễ = lúc commit micro-batch − produced_ts"
    )
    return _save(fig, out_path, title, sub)


# ---------------------------------------------------------------- fault tolerance


def _yes_no(v: Any) -> str:
    return "—" if v is None else ("có" if v else "KHÔNG")


def plot_fault_tolerance(doc: dict[str, Any], out_path: Path) -> Path:
    plt = _plt()
    scs = sd.fault_scenarios(doc["rows"])
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.8), gridspec_kw={"width_ratios": [1.15, 1]})
    n = len(scs)
    w = 0.36
    base = [s.get("baseline_seconds") for s in scs]
    kill = [s.get("kill_seconds") for s in scs]
    b1 = ax1.bar(
        [i - w / 2 for i in range(n)],
        [v or 0 for v in base],
        width=w * 0.95,
        color=SERIES[0],
        label="baseline (không lỗi)",
    )
    b2 = ax1.bar(
        [i + w / 2 for i in range(n)],
        [v or 0 for v in kill],
        width=w * 0.95,
        color=SERIES[1],
        label="có dừng tiến trình giữa job",
    )
    _bar_labels(ax1, b1, base, fmt=lambda v: sd.fmt_num(v, 1) + " s")
    _bar_labels(ax1, b2, kill, fmt=lambda v: sd.fmt_num(v, 1) + " s")
    for i, s in enumerate(scs):
        rec = s.get("recovery_seconds")
        if rec is not None and s.get("kill_seconds") is not None:
            ax1.annotate(
                f"phục hồi {sd.fmt_num(rec, 1)} s",
                (i + w / 2, s["kill_seconds"]),
                xytext=(0, 18),
                textcoords="offset points",
                ha="center",
                fontsize=8.5,
                color=CRITICAL,
                fontweight="bold",
            )
    ax1.set_xticks(range(n), [s["label"] for s in scs])
    ax1.set_ylabel("Thời gian job (giây)")
    ax1.set_title("Thời gian job: baseline vs khi dừng tiến trình", loc="left")
    ax1.margins(y=0.25)
    ax1.legend(loc="upper right")
    if not scs:
        _missing_note(ax1)

    # bảng chỉ số phục hồi
    ax2.axis("off")
    ax2.grid(False)
    ax2.set_title("Chỉ số phục hồi (pha có lỗi)", loc="left")
    metrics = (
        ("kill_after_seconds", "Dừng sau (s, từ lúc job chính bắt đầu)", 1),
        ("dead_detect_seconds", "NameNode phát hiện DataNode chết (s)", 1),
        ("worker_lost_detect_seconds", "Master phát hiện mất worker (s)", 2),
        ("recovery_seconds", "Phục hồi (s)", 1),
        ("job_seconds_delta", "Job chậm thêm (s)", 1),
        ("failed_tasks", "Task lỗi", 0),
        ("executors_lost", "Executor mất", 0),
        ("under_replicated_blocks_peak", "Block thiếu bản sao (đỉnh)", 0),
        ("missing_blocks_peak", "Block mất (đỉnh)", 0),
        ("fsck_after_healthy", "fsck sau HEALTHY", None),
        ("result_matches_baseline", "Kết quả khớp baseline", None),
        ("kill_succeeded", "Job vẫn thành công", None),
    )
    cell, labels = [], []
    for key, lab, digits in metrics:
        vals = [s.get(key) for s in scs]
        if all(v is None for v in vals):
            continue
        labels.append(lab)
        cell.append([_yes_no(v) if digits is None else sd.fmt_num(v, digits) for v in vals])
    if cell:
        tbl = ax2.table(
            cellText=cell,
            rowLabels=labels,
            colLabels=[s["label"] for s in scs],
            loc="center",
            cellLoc="center",
        )
        _style_table(tbl, len(labels), len(scs), font=9)
        for (r, c), cl in tbl.get_celld().items():
            if r > 0 and c >= 0 and cl.get_text().get_text() == "KHÔNG":
                cl.get_text().set_color(CRITICAL)
                cl.get_text().set_fontweight("bold")

    cfg = doc.get("config") or {}
    title = "Chịu lỗi: dừng DataNode / Spark worker giữa job" + sd.trial_suffix(
        not sd.is_official(doc)
    )
    sub = (
        f"{_source_line(doc)} · dừng lúc {sd.fmt_num((cfg.get('kill_fraction') or 0) * 100, 0)}% "
        f"thời gian job chính · dfs.replication={cfg.get('dfs.replication', '?')} · "
        "một máy vật lý (Docker Compose), minh hoạ cơ chế"
    )
    return _save(fig, out_path, title, sub)


def _style_table(tbl, nrows: int, ncols: int, font: float = 9) -> None:
    tbl.auto_set_font_size(False)
    tbl.set_fontsize(font)
    tbl.scale(1, 1.45)
    for (r, c), cl in tbl.get_celld().items():
        cl.set_edgecolor(GRID)
        if r == 0:
            cl.set_facecolor("#f0efec")
            cl.get_text().set_fontweight("bold")
        if c == -1:
            cl.get_text().set_ha("left")
            cl._loc = "left"
            cl.PAD = 0.03


def plot_fault_consumer(doc: dict[str, Any], out_path: Path) -> Path:
    plt = _plt()
    m = sd.fault_consumer(doc["rows"]) or {}
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5.5))

    rec_keys = (
        ("sent", "Đã gửi", SERIES[0]),
        ("records_distinct", "Ghi ra (không trùng)", SERIES[2]),
        ("lost_records", "Mất", CRITICAL),
        ("duplicate_records", "Trùng", WARNING),
    )
    present = [(k, lab, c) for k, lab, c in rec_keys if m.get(k) is not None]
    vals = [m[k] for k, _, _ in present]
    bars = ax1.bar(range(len(present)), vals, color=[c for _, _, c in present], width=0.6)
    _bar_labels(ax1, bars, vals, fmt=lambda v: sd.fmt_num(v, 0), fontsize=9)
    ax1.set_xticks(range(len(present)), [lab for _, lab, _ in present])
    ax1.set_ylabel("Số bản ghi")
    _thousands(ax1)
    ax1.set_title("Bản ghi: mất / trùng sau khi dừng driver", loc="left")
    ax1.margins(y=0.15)
    if not present:
        _missing_note(ax1)

    t_keys = (
        ("downtime_seconds", "Thời gian dừng (kill → chạy lại)"),
        ("restart_to_resume_seconds", "Chạy lại → batch đầu bắt đầu"),
        ("restart_to_catch_up_seconds", "Chạy lại → bắt kịp"),
        ("kill_to_catch_up_seconds", "Kill → bắt kịp (tổng)"),
    )
    tp = [(k, lab) for k, lab in t_keys if m.get(k) is not None]
    tv = [m[k] for k, _ in tp]
    hb = ax2.barh(range(len(tp)), tv, color=SERIES[1], height=0.55)
    for b, v in zip(hb, tv, strict=False):
        ax2.annotate(
            f"{sd.fmt_num(v, 1)} s",
            (b.get_width(), b.get_y() + b.get_height() / 2),
            xytext=(4, 0),
            textcoords="offset points",
            va="center",
            fontsize=9,
            color=INK2,
        )
    ax2.set_yticks(range(len(tp)), [lab for _, lab in tp])
    ax2.invert_yaxis()
    ax2.set_xlabel("Giây")
    ax2.set_title("Thời gian phục hồi", loc="left")
    ax2.margins(x=0.2)
    if not tp:
        _missing_note(ax2)
    cfg = doc.get("config") or {}
    title = "Chịu lỗi consumer: kill -9 driver streaming, chạy lại cùng checkpoint" + (
        sd.trial_suffix(not sd.is_official(doc))
    )
    sub = (
        f"{_source_line(doc)} · gửi {sd.fmt_num(cfg.get('rate'), 0)} bản ghi/s trong "
        f"{sd.fmt_num(cfg.get('seconds'), 0)} s, dừng {sd.fmt_num(cfg.get('downtime_seconds'), 0)}"
        f" s · trigger {cfg.get('trigger', '?')} · độ trễ p50/p95 toàn bộ "
        f"{sd.fmt_num(m.get('latency_p50_seconds'), 1)} / "
        f"{sd.fmt_num(m.get('latency_p95_seconds'), 1)} s; bản ghi gửi trong lúc dừng "
        f"({sd.fmt_num(m.get('down_records'), 0)}): "
        f"{sd.fmt_num(m.get('latency_down_p50_seconds'), 1)} / "
        f"{sd.fmt_num(m.get('latency_down_p95_seconds'), 1)} s"
    )
    return _save(fig, out_path, title, sub)


# ---------------------------------------------------------------- DQ


def _dq_cell_rows(rows: list[dict[str, Any]]) -> list[list[str]]:
    out = []
    for r in rows:
        if r["role"] == "có ngưỡng":
            res = "ĐẠT" if r.get("passed") else "KHÔNG ĐẠT"
        else:
            res = r["role"]
        out.append(
            [
                str(r.get("table_name") or ""),
                str(r.get("check_name") or ""),
                sd.fmt_num(r.get("metric_value"), 4),
                sd.fmt_num(r.get("threshold"), 4),
                res,
            ]
        )
    return out


def plot_dq(latest: dict[str, list[dict[str, Any]]], out_path: Path) -> Path:
    """Bảng kiểm tra của run mới nhất mỗi loại: nhóm có ngưỡng (xanh đạt / đỏ không đạt) tách
    khỏi nhóm chỉ đo / tham khảo (xám)."""
    plt = _plt()
    kinds = list(latest)
    blocks = []  # (tiêu đề, rows)
    for k in kinds:
        rid = latest[k][0]["run_id"] if latest[k] else ""
        thr = [r for r in latest[k] if r["role"] == "có ngưỡng"]
        oth = [r for r in latest[k] if r["role"] != "có ngưỡng"]
        nfail = sum(1 for r in thr if not r.get("passed"))
        blocks.append(
            (f"DQ {k} · {rid} · kiểm tra có ngưỡng: {len(thr) - nfail} đạt, {nfail} không đạt", thr)
        )
        if oth:
            blocks.append((f"DQ {k} · chỉ đo / tham khảo (không tính vào kết luận)", oth))
    heights = [max(len(b[1]), 1) + 2.2 for b in blocks]
    fig_h = min(max(0.24 * sum(heights) + 1.2, 4), 60)
    fig, axes = plt.subplots(
        len(blocks), 1, figsize=(12, fig_h), gridspec_kw={"height_ratios": heights}
    )
    if len(blocks) == 1:
        axes = [axes]
    cols = ["Bảng", "Kiểm tra", "Giá trị", "Ngưỡng", "Kết quả"]
    widths = [0.17, 0.47, 0.12, 0.10, 0.14]
    for ax, (title, rows) in zip(axes, blocks, strict=False):
        ax.axis("off")
        ax.grid(False)
        ax.set_title(title, loc="left", fontsize=10.5)
        if not rows:
            _missing_note(ax, "không có kiểm tra nào")
            continue
        tbl = ax.table(
            cellText=_dq_cell_rows(rows),
            colLabels=cols,
            colWidths=widths,
            loc="upper center",
            cellLoc="left",
        )
        tbl.auto_set_font_size(False)
        tbl.set_fontsize(8)
        tbl.scale(1, 1.25)
        for (ri, ci), cl in tbl.get_celld().items():
            cl.set_edgecolor(GRID)
            cl.PAD = 0.02
            if ri == 0:
                cl.set_facecolor("#f0efec")
                cl.get_text().set_fontweight("bold")
                continue
            r = rows[ri - 1]
            if ci == 4:
                if r["role"] == "có ngưỡng":
                    ok = bool(r.get("passed"))
                    cl.set_facecolor(GOOD if ok else CRITICAL)
                    cl.get_text().set_color("white")
                    cl.get_text().set_fontweight("bold")
                else:
                    cl.get_text().set_color(MUTED)
            elif r["role"] != "có ngưỡng":
                cl.get_text().set_color(INK2)
    sub = (
        "Nguồn: curated/dq_report · run mới nhất mỗi loại (nến phút: dq-intraday-…, bảng batch: "
        "dq-tables-…) · kết luận chỉ tính kiểm tra có ngưỡng"
    )
    top = _header(fig, "Chất lượng dữ liệu: kết quả lần kiểm tra mới nhất", sub)
    fig.tight_layout(rect=(0, 0, 1, top))
    return _finish(fig, out_path)


def _finish(fig, out_path: Path) -> Path:
    import matplotlib.pyplot as plt

    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=DPI)
    plt.close(fig)
    return out_path


def plot_dq_history(runs: list[dict[str, Any]], out_path: Path, last: int = 30) -> Path:
    """Số kiểm tra có ngưỡng đạt / không đạt mỗi lần chạy DQ (tối đa `last` lần gần nhất)."""
    plt = _plt()
    runs = runs[-last:]
    fig, ax = plt.subplots(figsize=(12, 5.5))
    xs = range(len(runs))
    passed = [r["passed"] for r in runs]
    failed = [r["failed"] for r in runs]
    ax.bar(xs, passed, color=GOOD, width=0.7, label="có ngưỡng: đạt")
    bf = ax.bar(xs, failed, bottom=passed, color=CRITICAL, width=0.7, label="có ngưỡng: KHÔNG đạt")
    for b, p, f in zip(bf, passed, failed, strict=False):
        ax.annotate(
            f"{f} lỗi" if f else "0 lỗi",
            (b.get_x() + b.get_width() / 2, p + f),
            xytext=(0, 2),
            textcoords="offset points",
            ha="center",
            fontsize=8,
            color=CRITICAL if f else INK2,
            fontweight="bold" if f else "normal",
        )
    labels = [f"{str(r['run_ts'])[:16]}\n{r['kind']}" for r in runs]
    ax.set_xticks(list(xs), labels, rotation=45, ha="right", fontsize=7.5)
    ax.set_ylabel("Số kiểm tra có ngưỡng")
    top_v = max((p + f for p, f in zip(passed, failed, strict=False)), default=0)
    ax.set_ylim(0, max(top_v, 1) * 1.35)
    ax.legend(loc="upper left", ncol=2)
    if not runs:
        _missing_note(ax)
    title = "Chất lượng dữ liệu: số kiểm tra không đạt qua các lần chạy"
    sub = (
        f"Nguồn: curated/dq_report · {len(runs)} lần chạy gần nhất · không tính kiểm tra chỉ đo "
        "và bộ số tham khảo (__all_data)"
    )
    return _save(fig, out_path, title, sub)


# ---------------------------------------------------------------- ML


def plot_ml(grid: dict[str, Any], run_id: str, out_path: Path) -> Path:
    plt = _plt()
    splits = grid["splits"] or ["?"]
    scenarios, models = grid["scenarios"], grid["models"]
    fig, axes = plt.subplots(
        len(splits), len(sd.ML_METRICS), figsize=(15, 4.2 * len(splits) + 1), squeeze=False
    )
    n = max(len(models), 1)
    w = 0.8 / n
    split_lab = {"validation": "validation", "test": "test"}
    for i, split in enumerate(splits):
        for j, metric in enumerate(sd.ML_METRICS):
            ax = axes[i][j]
            vals_map = grid["values"].get((split, metric), {})
            allv = [v for v in vals_map.values() if v is not None]
            for k, model in enumerate(models):
                vals = [vals_map.get((sc, model)) for sc in scenarios]
                xs = [x + (k - (n - 1) / 2) * w for x in range(len(scenarios))]
                bars = ax.bar(
                    xs,
                    [v or 0 for v in vals],
                    width=w * 0.92,
                    color=SERIES[k % len(SERIES)],
                    label=model,
                )
                _bar_labels(ax, bars, vals, fmt=lambda v: f"{v:.3f}", fontsize=6.5, rotation=90)
            if allv:
                lo, hi = min(allv), max(allv)
                ax.set_ylim(max(0.0, lo - 0.08), min(1.0, hi + 0.1) if hi <= 1 else hi * 1.1)
            if metric in ("accuracy", "auc"):
                ax.axhline(0.5, color=MUTED, linestyle=":", linewidth=1)
            ax.set_xticks(
                range(len(scenarios)),
                [s.replace("leak_", "leak_\n") for s in scenarios],
                fontsize=8,
            )
            ax.set_title(
                f"{sd.ML_METRIC_LABELS[metric]} · tập {split_lab.get(split, split)}", loc="left"
            )
            if not allv:
                _missing_note(ax)
    axes[0][0].legend(loc="upper left", ncol=n, fontsize=8)
    title = "Mô hình dự đoán chiều giá 5 phiên: baseline và kịch bản rò rỉ dữ liệu"
    sub = (
        f"Nguồn: curated/ml_results · run_id {run_id} · trục y đã thu hẹp quanh dữ liệu; "
        "đường chấm = 0,5 (đoán ngẫu nhiên)"
    )
    return _save(fig, out_path, title, sub)


def plot_ml_guard(rows: list[dict[str, Any]], run_id: str, out_path: Path) -> Path:
    plt = _plt()
    fig, ax = plt.subplots(figsize=(11, 5.5))
    viol = [int(r.get("violations") or 0) for r in rows]
    unav = [r.get("rows_using_unavailable") for r in rows]
    w = 0.38
    colors = [
        (WARNING if r.get("expected_violations") else GOOD)
        if r["status"] == "đúng kỳ vọng"
        else CRITICAL
        for r in rows
    ]
    b1 = ax.bar(
        [i - w / 2 for i in range(len(rows))],
        viol,
        width=w * 0.95,
        color=colors,
        label="vi phạm luật thời điểm (violations)",
    )
    _bar_labels(ax, b1, viol, fmt=lambda v: sd.fmt_num(v, 0), fontsize=8.5)
    if any(u is not None for u in unav):
        b2 = ax.bar(
            [i + w / 2 for i in range(len(rows))],
            [u or 0 for u in unav],
            width=w * 0.95,
            color="white",
            edgecolor=SERIES[5],
            hatch="///",
            linewidth=1,
            label="dòng dùng vĩ mô/S&P 500 chưa có lúc dự đoán",
        )
        _bar_labels(ax, b2, unav, fmt=lambda v: sd.fmt_num(v, 0), fontsize=8.5)
    labels = []
    for r in rows:
        exp = "kỳ vọng CÓ vi phạm" if r.get("expected_violations") else "kỳ vọng 0 vi phạm"
        labels.append(
            f"{r.get('scenario')}\n{exp}\n{sd.fmt_num(r.get('rows_checked'), 0)} dòng "
            f"kiểm · {r['status']}"
        )
    ax.set_xticks(range(len(rows)), labels, fontsize=8)
    for t, r in zip(ax.get_xticklabels(), rows, strict=False):
        if r["status"] != "đúng kỳ vọng":
            t.set_color(CRITICAL)
    ax.set_ylabel("Số dòng")
    _thousands(ax)
    top_v = max([*viol, *[u or 0 for u in unav]], default=0)
    ax.set_ylim(0, max(top_v, 1) * 1.45)
    from matplotlib.patches import Patch

    handles, _ = ax.get_legend_handles_labels()
    handles = [
        Patch(color=GOOD, label="0 vi phạm, đúng kỳ vọng (sạch)"),
        Patch(color=WARNING, label="có vi phạm, đúng kỳ vọng (kịch bản rò rỉ)"),
        Patch(color=CRITICAL, label="bất thường (khác kỳ vọng)"),
        *handles[1:],
    ]
    ax.legend(handles=handles, loc="upper left", fontsize=8.5)
    if not rows:
        _missing_note(ax)
    title = "Bộ kiểm rò rỉ dữ liệu (leakage guard) theo kịch bản"
    sub = f"Nguồn: curated/ml_leakage_guard · run_id {run_id} (cùng run với ml_results)"
    return _save(fig, out_path, title, sub)
