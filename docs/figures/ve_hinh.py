"""Sinh docs/figures/kien_truc.svg và trien_khai.svg (V11).

Chạy: python3 docs/figures/ve_hinh.py docs/figures   (chỉ dùng thư viện chuẩn)
Số liệu tài nguyên theo docs/Planning.md mục 2.2, 2.3 và docker-compose.yml.
"""

# ruff: noqa: E501  (script vẽ hình: chuỗi SVG và nhãn dài)
import sys
from html import escape
from pathlib import Path

OUT = Path(sys.argv[1])
FONT = "font-family=\"'Segoe UI', 'Helvetica Neue', Arial, sans-serif\""
C = {
    "src": "#eef4fb",
    "srcS": "#2a78d6",
    "col": "#eefaf3",
    "colS": "#1baf7a",
    "kaf": "#fff6e5",
    "kafS": "#eda100",
    "spk": "#fdeee6",
    "spkS": "#eb6834",
    "hdf": "#efedfb",
    "hdfS": "#6250d6",
    "ui": "#fbeef4",
    "uiS": "#c2447a",
    "ink": "#1f1f1f",
    "mut": "#6b6a64",
    "grp": "#fafaf8",
    "grpS": "#b9b8ae",
}


def head(w, h, title):
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" {FONT}>',
        f"<title>{escape(title)}</title>",
        '<defs><marker id="a" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        '<path d="M0,0 L10,5 L0,10 z" fill="#4a4a46"/></marker>'
        '<marker id="ad" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        '<path d="M0,0 L10,5 L0,10 z" fill="#8a8982"/></marker></defs>',
        f'<rect width="{w}" height="{h}" fill="#ffffff"/>',
    ]


def box(x, y, w, h, lines, fill, stroke, size=13, bold_first=True, dash=False, r=6):
    out = [
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" fill="{fill}" stroke="{stroke}" stroke-width="1.5"'
        + (' stroke-dasharray="5 4"' if dash else "")
        + "/>"
    ]
    n = len(lines)
    lh = size + 4
    y0 = y + h / 2 - (n - 1) * lh / 2 + size * 0.35
    for i, t in enumerate(lines):
        wt = "600" if (i == 0 and bold_first) else "400"
        fs = size if i == 0 else size - 1
        col = C["ink"] if i == 0 else C["mut"]
        out.append(
            f'<text x="{x + w / 2}" y="{y0 + i * lh:.1f}" text-anchor="middle" font-size="{fs}" font-weight="{wt}" fill="{col}">{escape(t)}</text>'
        )
    return out


def group(x, y, w, h, label, stroke):
    return [
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="10" fill="{C["grp"]}" stroke="{stroke}" stroke-width="1.5"/>',
        f'<text x="{x + 12}" y="{y + 22}" font-size="14" font-weight="700" fill="{stroke}">{escape(label)}</text>',
    ]


def arrow(points, dashed=False, label=None, lx=None, ly=None, anchor="middle"):
    d = "M" + " L".join(f"{px},{py}" for px, py in points)
    out = [
        f'<path d="{d}" fill="none" stroke="{"#8a8982" if dashed else "#4a4a46"}" stroke-width="1.6"'
        + (' stroke-dasharray="6 4"' if dashed else "")
        + f' marker-end="url(#{"ad" if dashed else "a"})"/>'
    ]
    if label:
        out.append(
            f'<text x="{lx}" y="{ly}" text-anchor="{anchor}" font-size="12" fill="{C["mut"]}">{escape(label)}</text>'
        )
    return out


def text(x, y, t, size=12, col=None, anchor="start", weight="400"):
    return [
        f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-size="{size}" font-weight="{weight}" fill="{col or C["mut"]}">{escape(t)}</text>'
    ]


# ============================================================ kiến trúc
W, H = 1490, 600
s = head(W, H, "Kiến trúc stocklake: nguồn → collector → Kafka → Spark → HDFS → dashboard")
s += text(
    20,
    24,
    "Kiến trúc stocklake (Nhóm 17): luồng dữ liệu và công nghệ ở từng tầng",
    17,
    C["ink"],
    weight="700",
)
# Nguồn
s += group(20, 50, 200, 330, "Nguồn (HTTP, 1 req/giây)", C["srcS"])
s += box(35, 85, 170, 46, ["VCI", "nến ngày, nến phút"], C["src"], C["srcS"])
s += box(35, 145, 170, 46, ["VNDirect", "khối ngoại, hồ sơ, dự phòng"], C["src"], C["srcS"])
s += box(
    35, 205, 170, 46, ["Yahoo Finance, FRED", "vĩ mô (S&P 500, lãi suất)"], C["src"], C["srcS"]
)
s += box(35, 265, 170, 46, ["RSS ×3", "VnExpress, CafeF, Vietstock"], C["src"], C["srcS"])
s += box(35, 322, 170, 46, ["Chưa làm", "bảng HTML CafeF, KBS"], "#ffffff", C["grpS"], dash=True)
# Collector
s += group(255, 50, 230, 330, "Collector (Python 3.11)", C["colS"])
s += box(
    270,
    85,
    200,
    56,
    ["Batch collectors", "nến ngày, khối ngoại, hồ sơ,", "vĩ mô, lịch sử nến phút"],
    C["col"],
    C["colS"],
    size=13,
)
s += box(270, 155, 200, 46, ["Intraday producer", "VCI realtime, VN30"], C["col"], C["colS"])
s += box(270, 215, 200, 46, ["RSS producer", "tin tức"], C["col"], C["colS"])
s += box(270, 275, 200, 46, ["Replay simulator", "phát lại nến phút lịch sử"], C["col"], C["colS"])
s += box(
    195,
    405,
    245,
    82,
    [
        "cron thứ 2–6 (giờ VN)",
        "8:55: bật producer realtime",
        "15:05: dừng producer, Kafka → raw",
        "18:00: make daily: tải → clean → DQ",
    ],
    "#ffffff",
    C["colS"],
    dash=True,
)
s += arrow([(370, 405), (370, 383)], dashed=True)
# Kafka
s += box(
    525,
    175,
    170,
    100,
    ["Kafka 3.9 (KRaft)", "1 broker kiêm controller", "intraday_prices", "market_news"],
    C["kaf"],
    C["kafS"],
)
# Spark
s += group(735, 50, 245, 330, "Spark 3.5: 1 master, 3 worker", C["spkS"])
s += box(750, 82, 215, 50, ["Structured Streaming", "Kafka → raw, checkpoint"], C["spk"], C["spkS"])
s += box(
    750, 150, 215, 50, ["Batch ETL raw → clean", "khử trùng, gộp file nhỏ"], C["spk"], C["spkS"]
)
s += box(750, 218, 215, 50, ["DQ engine", "5 nhóm kiểm, dq_report"], C["spk"], C["spkS"])
s += box(
    750,
    286,
    215,
    66,
    ["Spark SQL + MLlib", "market_daily, features,", "LogReg T+5, kiểm rò rỉ"],
    C["spk"],
    C["spkS"],
)
# HDFS
s += group(1080, 50, 215, 330, "HDFS 3.3: 1 NN, 3 DN", C["hdfS"])
s += box(1095, 82, 185, 50, ["/data/raw", "Parquet, nhiều file nhỏ"], C["hdf"], C["hdfS"])
s += box(1095, 150, 185, 50, ["/data/clean", "year hoặc year/month"], C["hdf"], C["hdfS"])
s += box(1095, 218, 185, 50, ["/data/curated", "bảng tổng hợp, DQ, ML"], C["hdf"], C["hdfS"])
s += box(1095, 286, 185, 50, ["/checkpoints", "offset của streaming"], C["hdf"], C["hdfS"])
s += text(1095, 365, "replication 2, Parquet snappy", 12)
# UI
s += box(
    1335, 190, 140, 66, ["Streamlit", "trang chủ + 7 trang", "đọc qua WebHDFS"], C["ui"], C["uiS"]
)
s += box(1335, 300, 140, 66, ["benchmarks/", "results", "JSON, CSV, PNG"], C["ui"], C["uiS"])
# Mũi tên: nguồn -> collector
s += arrow([(205, 108), (270, 108)])
s += arrow([(205, 168), (270, 120)])
s += arrow([(205, 228), (270, 132)])
s += arrow([(205, 102), (238, 102), (238, 178), (270, 178)])
s += arrow([(205, 288), (238, 288), (238, 238), (270, 238)])
# collector -> HDFS raw (WebHDFS) đi phía trên
s += arrow(
    [(420, 85), (420, 42), (1240, 42), (1240, 82)],
    label="Parquet qua WebHDFS (gồm raw/intraday_history)",
    lx=830,
    ly=37,
)
# raw -> replay (đọc lịch sử) đi phía dưới
s += arrow(
    [(1280, 112), (1310, 112), (1310, 520), (455, 520), (455, 321)],
    dashed=True,
    label="WebHDFS: replay đọc raw/intraday_history",
    lx=880,
    ly=513,
)
# producers -> Kafka
s += arrow([(470, 178), (525, 200)])
s += arrow([(470, 238), (525, 240)])
s += arrow([(470, 298), (525, 262)])
# Kafka -> streaming -> raw; checkpoint
s += arrow([(695, 205), (720, 205), (720, 107), (750, 107)])
s += arrow([(965, 107), (1095, 107)])
s += arrow([(965, 92), (1072, 92), (1072, 318), (1095, 318)], dashed=True)
# raw -> ETL -> clean
s += arrow([(1095, 124), (1040, 124), (1040, 165), (965, 165)])
s += arrow([(965, 185), (1095, 185)])
# clean -> DQ và SQL (chung một nhánh), DQ -> curated, SQL -> curated
s += arrow([(1095, 194), (1025, 194), (1025, 236), (965, 236)])
s += arrow([(1025, 236), (1025, 312), (965, 312)])
s += arrow([(965, 252), (1095, 252)])
s += arrow([(965, 296), (1058, 296), (1058, 262), (1095, 262)])
# curated -> UI; results -> UI
s += arrow([(1280, 236), (1335, 228)])
s += text(1290, 218, "WebHDFS", 11)
s += arrow([(1405, 300), (1405, 256)])
s += text(
    20,
    560,
    "Nét liền: luồng dữ liệu chính. Nét đứt: đọc lại lịch sử, checkpoint, lịch chạy. Kafka chỉ mang nến phút realtime, bản phát lại và tin RSS; nến phút lịch sử nạp thẳng vào HDFS.",
    12,
)
s += text(
    20,
    580,
    "Benchmark (storage, scale-out, streaming, chịu lỗi) chạy trên cùng cụm, chỉ ghi /bench và topic bench-*.",
    12,
)
s.append("</svg>")
(OUT / "kien_truc.svg").write_text("\n".join(s) + "\n", encoding="utf-8")

# ============================================================ triển khai
W, H = 1240, 720
s = head(W, H, "Triển khai stocklake: 1 PC, 12 container Docker Compose")
s += text(
    20,
    30,
    "Triển khai: 1 PC chung, Docker Compose, 12 container (giới hạn RAM / CPU)",
    17,
    C["ink"],
    weight="700",
)
s += group(
    20,
    50,
    1200,
    560,
    "PC chung: Ubuntu 26.04, 16 luồng CPU, 31GB RAM, 1 ổ NVMe; Docker Compose project stocklake, mạng bridge riêng",
    "#4a4a46",
)


def cont(x, y, name, res, note, fill, stroke, w=180, h=74):
    return box(x, y, w, h, [name, res, note], fill, stroke, size=13)


# hàng 1: HDFS
s += group(40, 85, 790, 125, "HDFS 3.3.6 (Java 8), replication 2", C["hdfS"])
s += cont(55, 120, "namenode", "1,5GB · 1 CPU", "9870 UI/WebHDFS, 8020", C["hdf"], C["hdfS"])
s += cont(250, 120, "datanode1", "1GB · 0,5 CPU", "vol dn1_data, 9864", C["hdf"], C["hdfS"])
s += cont(445, 120, "datanode2", "1GB · 0,5 CPU", "vol dn2_data, 9865", C["hdf"], C["hdfS"])
s += cont(640, 120, "datanode3", "1GB · 0,5 CPU", "vol dn3_data, 9866", C["hdf"], C["hdfS"])
s += box(
    850, 120, 170, 74, ["kafka", "2GB · 2 CPU", "KRaft, 9094, vol kafka_data"], C["kaf"], C["kafS"]
)
# hàng 2: Spark
s += group(
    40,
    230,
    985,
    125,
    "Spark 3.5.9 standalone (Java 17, Python 3.10), image stocklake/spark",
    C["spkS"],
)
s += cont(55, 265, "spark-master", "1GB · 0,5 CPU", "7077, UI 8080", C["spk"], C["spkS"])
s += cont(250, 265, "spark-worker1", "4GB · 2 CPU", "executor 3g, profile w1", C["spk"], C["spkS"])
s += cont(445, 265, "spark-worker2", "4GB · 2 CPU", "executor 3g, profile w2", C["spk"], C["spkS"])
s += cont(640, 265, "spark-worker3", "4GB · 2 CPU", "executor 3g, profile w3", C["spk"], C["spkS"])
s += cont(835, 265, "spark-driver", "3GB · 2 CPU", "spark-submit, UI 4040", C["spk"], C["spkS"])
# hàng 3: Python
s += group(40, 375, 400, 125, "Python 3.11 (python:3.11-slim)", C["colS"])
s += cont(55, 410, "collector", "1GB · 0,5 CPU", "producer, replay, ingest", C["col"], C["colS"])
s += cont(250, 410, "dashboard", "1GB · 0,5 CPU", "Streamlit, 8501", C["ui"], C["uiS"])
# tổng
s += box(
    460,
    395,
    560,
    105,
    [
        "Tổng giới hạn: 24,5GB RAM · 14 CPU (ngân sách ≤ 26GB, ≤ 14 CPU)",
        "Đo thật lúc rỗi ~3GB; job thử 30 triệu dòng ~9GB; host còn trống thấp nhất 14,8GB",
        "Volume có tên: nn_data, dn1-3_data, kafka_data, collector_state",
        "Mọi cổng bind 127.0.0.1 (HOST_BIND), xem docs/bao_mat.md",
    ],
    "#ffffff",
    C["grpS"],
    size=13,
)
s += text(
    40,
    530,
    "make up W=1|2|3 bật 1–3 worker (Compose profiles); make health kiểm 3 DataNode sống, 3 worker ALIVE, Kafka trả lời.",
    12,
)
s += text(
    40,
    570,
    "Cùng một máy vật lý: 3 DataNode chung một ổ và page cache; chịu lỗi đo bằng dừng container, không phải mất máy.",
    12,
)
# truy cập
s += box(
    20,
    640,
    300,
    66,
    ["Máy thành viên (Mac)", "SSH qua Tailscale, user dave", "code, test nhẹ, rsync"],
    C["src"],
    C["srcS"],
)
s += arrow([(170, 640), (170, 612)])
s += text(180, 628, "SSH / Tailscale", 12)
s += box(
    560,
    640,
    300,
    66,
    ["Nguồn Internet", "VCI, VNDirect, Yahoo, FRED, RSS", "1 request/giây mỗi nguồn"],
    C["src"],
    C["srcS"],
)
s += arrow([(710, 612), (710, 640)], dashed=True)
s += text(720, 628, "HTTPS từ collector ra ngoài", 12)
s.append("</svg>")
(OUT / "trien_khai.svg").write_text("\n".join(s) + "\n", encoding="utf-8")
print("ok")
