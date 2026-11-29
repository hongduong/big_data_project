"""Trang chính: danh sách trang, trạng thái dữ liệu clean/curated và benchmark, kiểm tra HDFS,
schema curated. Không import Spark."""

import bench
import streamlit as st
from data import CURATED_TABLES, curated_status, summary_line, table_status, to_vn_time

from stocklake.common import hdfs
from stocklake.common.config import get_settings
from stocklake.contracts import ALL_SCHEMAS, layer_root

st.set_page_config(page_title="Stocklake", layout="wide")
st.title("Stocklake - Dữ liệu chứng khoán Việt Nam")
st.caption("Đồ án Công nghệ dữ liệu lớn: Kafka + Spark + HDFS")

settings = get_settings()

st.header("Các trang")
st.markdown(
    """
- **Biểu đồ giá**: đường đóng cửa nhiều mã, nến + khối lượng (MA20), nến phút trong ngày (clean).
- **Thị trường**: VN-Index, tổng khối lượng, tổng giá trị (XẤP XỈ) theo ngày (curated/market_daily).
- **Độ rộng thị trường**: số mã tăng/giảm/đứng giá, tỷ lệ tăng/giảm, đường A/D tích luỹ.
- **Khối ngoại**: mua/bán ròng toàn sàn + luỹ kế; top mã mua/bán ròng 5 phiên
  (curated/symbol_daily_features).
- **Chất lượng dữ liệu**: kết quả DQ theo lần chạy và lịch sử một kiểm tra (curated/dq_report).
- **Mô hình**: Accuracy / F1-macro / AUC theo kịch bản rò rỉ, chênh lệch so với bản sạch
  (curated/ml_results).
- **Benchmark**: lưu trữ, mở rộng theo worker, độ trễ streaming, chịu lỗi (benchmarks/results).
"""
)

st.header("Cấu hình kết nối")
st.json(
    {
        "kafka_bootstrap": settings.kafka_bootstrap,
        "hdfs_uri": settings.hdfs_uri,
        "webhdfs": f"{settings.webhdfs_host}:{settings.webhdfs_port}",
        "hdfs_user": settings.hdfs_user,
    }
)

st.header("Trạng thái dữ liệu (lớp clean)")
for _kind, _label in (("daily", "Nến ngày clean"), ("intraday", "Nến phút clean")):
    try:
        _s = table_status(_kind)
    except Exception as exc:  # HDFS chưa sẵn sàng hoặc thiếu thư viện
        st.error(f"{_label}: không đọc được ({exc})")
        continue
    if not _s["rows"]:
        st.info(f"{_label}: chưa có dữ liệu.")
        continue
    _first, _last = _s["first"], _s["last"]
    if _kind == "intraday":  # bar_ts là UTC -> giờ Việt Nam
        _first, _last = to_vn_time(_first), to_vn_time(_last)
    st.write(
        f"**{_label}**: "
        + summary_line(_s["rows"], _s["symbols"], _first, _last, _s.get("symbols_label", "mã"))
    )

st.header("Trạng thái dữ liệu (lớp curated)")
_status_rows = []
for _name in CURATED_TABLES:
    try:
        _c = curated_status(_name)
    except Exception as exc:  # HDFS chưa sẵn sàng hoặc thiếu thư viện
        _status_rows.append({"bảng": _name, "trạng thái": f"không đọc được ({exc})"})
        continue
    if not _c["exists"]:
        _state = "chưa có thư mục"
    elif not _c["rows"]:
        _state = "chưa có dữ liệu"
    else:
        _state = "có dữ liệu"
    _status_rows.append(
        {
            "bảng": _name,
            "trạng thái": _state,
            "số file": _c["files"],
            "số dòng": _c["rows"],
            "từ": None if _c["first"] is None else str(_c["first"]),
            "đến": None if _c["last"] is None else str(_c["last"]),
            "số run_id": _c["runs"],
        }
    )
st.dataframe(_status_rows, hide_index=True, width="stretch")
st.caption(
    "Số dòng và khoảng thời gian lấy từ footer Parquet (không đọc dữ liệu): market_daily và "
    "symbol_daily_features theo trade_date, ml_results theo test_end, dq_report theo run_ts (UTC)."
)

st.header("Kết quả benchmark")
_bdir = bench.results_dir()
if _bdir is None:
    st.info(
        f"Không thấy thư mục kết quả benchmark (`{bench.ENV_VAR}`, mặc định `{bench.DEFAULT_DIR}`)."
    )
else:
    try:
        _heads = bench.list_bench_results()
    except Exception as exc:
        st.error(f"Không đọc được {_bdir}: {exc}")
        _heads = None
    if _heads is not None:
        _by_suite: dict[str, int] = {}
        for _h in _heads:
            _by_suite[_h["suite"] or "(lỗi đọc)"] = _by_suite.get(_h["suite"] or "(lỗi đọc)", 0) + 1
        _detail = ", ".join(f"{k}: {v}" for k, v in sorted(_by_suite.items()))
        st.write(f"`{_bdir}`: {len(_heads)} file JSON" + (f" ({_detail})" if _detail else "") + ".")

st.header("Kiểm tra HDFS")
if st.button("Kiểm tra HDFS"):
    for layer in ("curated", "clean", "raw"):
        path = layer_root(layer)
        st.subheader(path)
        try:
            if not hdfs.exists(path):
                st.warning(f"Đường dẫn chưa tồn tại: {path}")
                continue
            entries = hdfs.ls(path)
            if entries:
                st.write(entries)
            else:
                st.info("Thư mục rỗng.")
        except Exception as exc:  # NameNode không kết nối được, thiếu fsspec, ...
            st.error(f"Không đọc được {path}: {exc}")

st.header("Schema curated")
st.dataframe(
    [
        {
            "bảng": s.name,
            "cột": ", ".join(f"{c.name}:{c.type}" for c in s.columns),
            "khoá chính": ", ".join(s.primary_key),
            "mô tả": s.description,
        }
        for s in ALL_SCHEMAS
        if s.layer == "curated"
    ],
    width="stretch",
)
