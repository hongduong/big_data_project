"""Thị trường: VN-Index, tổng khối lượng, tổng giá trị (XẤP XỈ) theo ngày (curated/market_daily)."""

import altair as alt
import data
import pandas as pd
import streamlit as st
import ui
import views

st.set_page_config(page_title="Thị trường", layout="wide")
st.title("Thị trường")
st.caption(
    "Nguồn: curated/market_daily (một dòng mỗi phiên). Tổng khối lượng / giá trị tính trên các "
    "cổ phiếu của universe có nến phiên đó và phiên trước."
)

df = ui.safe_load(data.load_market_daily, what="curated/market_daily")
if df is None:
    st.stop()
if df.empty:
    st.info(
        "Chưa có dữ liệu curated/market_daily (/data/curated/market_daily). "
        "Hãy chạy `make curated` rồi tải lại trang."
    )
    st.stop()

lo, hi = ui.to_date(df["trade_date"].min()), ui.to_date(df["trade_date"].max())
rng = ui.pick_range(lo, hi, default_days=365 * 3, key="market_range")
if rng is None:
    st.stop()
d = df[(df["trade_date"] >= pd.Timestamp(rng[0])) & (df["trade_date"] <= pd.Timestamp(rng[1]))]
d = d.copy()
ui.source_line("curated/market_daily", len(df), lo, hi, f"đang xem {len(d):,} phiên")
if d.empty:
    st.warning("Không có phiên nào trong khoảng đã chọn.")
    st.stop()

d["total_value_ty"] = d["total_value"] / views.BILLION
d["total_volume_tr"] = d["total_volume"] / 1e6

# ---------------------------------------------------------------- chỉ số nhanh
last = d.iloc[-1]
idx = d.dropna(subset=["vnindex_close"])
m1, m2, m3 = st.columns(3)
if not idx.empty:
    li = idx.iloc[-1]
    delta = None
    if len(idx) >= 2 and idx.iloc[-2]["vnindex_close"]:
        delta = f"{(li['vnindex_close'] / idx.iloc[-2]['vnindex_close'] - 1) * 100:.2f}%"
    m1.metric(
        f"VN-Index ({ui.to_date(li['trade_date'])})", views.fmt_num(li["vnindex_close"], 2), delta
    )
m2.metric("Tổng khối lượng phiên cuối (triệu CP)", views.fmt_num(last["total_volume_tr"], 1))
m3.metric("Tổng giá trị phiên cuối (tỷ đồng, XẤP XỈ)", views.fmt_num(last["total_value_ty"], 0))

# ---------------------------------------------------------------- VN-Index
st.subheader("VN-Index (đóng cửa, không điều chỉnh)")
if idx.empty:
    st.info("Khoảng đã chọn không có giá VN-Index (vnindex_close null).")
else:
    st.altair_chart(
        alt.Chart(d)
        .mark_line()
        .encode(
            x=alt.X("trade_date:T", title="Ngày"),
            y=alt.Y("vnindex_close:Q", title="VN-Index", scale=alt.Scale(zero=False)),
            tooltip=[
                alt.Tooltip("trade_date:T", title="Ngày"),
                alt.Tooltip("vnindex_close:Q", title="VN-Index", format=",.2f"),
            ],
        )
        .properties(height=320),
        width="stretch",
    )

# ---------------------------------------------------------------- khối lượng
st.subheader("Tổng khối lượng (triệu cổ phiếu)")
st.altair_chart(
    alt.Chart(d)
    .mark_bar()
    .encode(
        x=alt.X("trade_date:T", title="Ngày"),
        y=alt.Y("total_volume_tr:Q", title="Triệu cổ phiếu"),
        tooltip=[
            alt.Tooltip("trade_date:T", title="Ngày"),
            alt.Tooltip("total_volume_tr:Q", title="Triệu CP", format=",.2f"),
        ],
    )
    .properties(height=200),
    width="stretch",
)

# ---------------------------------------------------------------- giá trị
st.subheader("Tổng giá trị (tỷ đồng) — XẤP XỈ")
st.warning(
    "Tổng giá trị là XẤP XỈ: tổng (giá đóng cửa ĐÃ ĐIỀU CHỈNH × khối lượng) của các mã, vì lớp "
    "clean không có giá trị khớp lệnh. Giá trị xa trong quá khứ bị kéo thấp theo các lần điều "
    "chỉnh giá; không dùng như giá trị giao dịch chính thức."
)
st.altair_chart(
    alt.Chart(d)
    .mark_bar(color="#7c3aed")
    .encode(
        x=alt.X("trade_date:T", title="Ngày"),
        y=alt.Y("total_value_ty:Q", title="Tỷ đồng (xấp xỉ)"),
        tooltip=[
            alt.Tooltip("trade_date:T", title="Ngày"),
            alt.Tooltip("total_value_ty:Q", title="Tỷ đồng (xấp xỉ)", format=",.0f"),
        ],
    )
    .properties(height=200),
    width="stretch",
)

with st.expander("10 phiên mới nhất trong khoảng"):
    st.dataframe(
        d.sort_values("trade_date", ascending=False).head(10)[data.MARKET_COLUMNS],
        hide_index=True,
        width="stretch",
    )
