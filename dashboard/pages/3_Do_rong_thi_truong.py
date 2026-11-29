"""Độ rộng thị trường: số mã tăng / giảm / đứng giá, tỷ lệ tăng/giảm, đường A/D tích luỹ."""

import altair as alt
import data
import pandas as pd
import streamlit as st
import ui
import views

st.set_page_config(page_title="Độ rộng thị trường", layout="wide")
st.title("Độ rộng thị trường")
st.caption(
    "Nguồn: curated/market_daily. Một mã thuộc phiên D nếu có nến D và có giá đóng cửa phiên "
    "trước của chính mã đó; tăng/giảm/đứng giá so close D với close phiên trước (giá đã điều "
    "chỉnh)."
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
rng = ui.pick_range(lo, hi, default_days=365, key="breadth_range")
if rng is None:
    st.stop()
d = df[(df["trade_date"] >= pd.Timestamp(rng[0])) & (df["trade_date"] <= pd.Timestamp(rng[1]))]
d = d.copy().reset_index(drop=True)
ui.source_line("curated/market_daily", len(df), lo, hi, f"đang xem {len(d):,} phiên")
if d.empty:
    st.warning("Không có phiên nào trong khoảng đã chọn.")
    st.stop()

adv = [None if pd.isna(v) else int(v) for v in d["advancers"]]
dec = [None if pd.isna(v) else int(v) for v in d["decliners"]]
d["ad_line"] = pd.Series(views.ad_line(adv, dec), dtype="float64")
d["ad_ratio"] = pd.Series(views.ad_ratio(adv, dec), dtype="float64")

last = d.iloc[-1]
m1, m2, m3, m4 = st.columns(4)
m1.metric(f"Tăng ({ui.to_date(last['trade_date'])})", f"{int(last['advancers'])}")
m2.metric("Giảm", f"{int(last['decliners'])}")
m3.metric("Đứng giá", f"{int(last['unchanged'])}")
m4.metric("Tỷ lệ tăng/giảm", views.fmt_num(last["ad_ratio"], 2))

# ---------------------------------------------------------------- số mã theo ngày
st.subheader("Số mã tăng / giảm / đứng giá theo ngày")
long = d.melt(
    id_vars=["trade_date"],
    value_vars=["advancers", "decliners", "unchanged"],
    var_name="nhom",
    value_name="so_ma",
)
long["nhom"] = long["nhom"].map({"advancers": "Tăng", "decliners": "Giảm", "unchanged": "Đứng giá"})
st.altair_chart(
    alt.Chart(long)
    .mark_bar()
    .encode(
        x=alt.X("trade_date:T", title="Ngày"),
        y=alt.Y("so_ma:Q", title="Số mã", stack="zero"),
        color=alt.Color(
            "nhom:N",
            title="Nhóm",
            scale=alt.Scale(
                domain=["Tăng", "Đứng giá", "Giảm"], range=["#16a34a", "#eab308", "#dc2626"]
            ),
        ),
        order=alt.Order("nhom:N"),
        tooltip=[
            alt.Tooltip("trade_date:T", title="Ngày"),
            alt.Tooltip("nhom:N", title="Nhóm"),
            alt.Tooltip("so_ma:Q", title="Số mã"),
        ],
    )
    .properties(height=300),
    width="stretch",
)

# ---------------------------------------------------------------- tỷ lệ
st.subheader("Tỷ lệ tăng/giảm (số mã tăng / số mã giảm)")
st.caption(
    "Trục log; đường ngang = 1 (số mã tăng bằng số mã giảm). Phiên không có mã giảm hoặc không "
    "có mã tăng bị bỏ."
)
ratio = (
    alt.Chart(d[d["ad_ratio"] > 0])
    .mark_line()
    .encode(
        x=alt.X("trade_date:T", title="Ngày"),
        y=alt.Y("ad_ratio:Q", title="Tăng / giảm", scale=alt.Scale(type="log")),
        tooltip=[
            alt.Tooltip("trade_date:T", title="Ngày"),
            alt.Tooltip("ad_ratio:Q", title="Tỷ lệ", format=".2f"),
        ],
    )
)
one = (
    alt.Chart(pd.DataFrame({"y": [1.0]})).mark_rule(strokeDash=[4, 4], color="gray").encode(y="y:Q")
)
st.altair_chart((ratio + one).properties(height=220), width="stretch")

# ---------------------------------------------------------------- A/D
st.subheader("Đường A/D tích luỹ")
st.caption(
    f"Tổng luỹ kế của (số mã tăng − số mã giảm), tính từ phiên đầu của khoảng đã chọn "
    f"({rng[0]}); đổi khoảng ngày thì điểm gốc đổi theo."
)
st.altair_chart(
    alt.Chart(d)
    .mark_line(color="#2563eb")
    .encode(
        x=alt.X("trade_date:T", title="Ngày"),
        y=alt.Y("ad_line:Q", title="A/D luỹ kế"),
        tooltip=[
            alt.Tooltip("trade_date:T", title="Ngày"),
            alt.Tooltip("ad_line:Q", title="A/D luỹ kế", format=",.0f"),
        ],
    )
    .properties(height=260),
    width="stretch",
)

with st.expander("10 phiên mới nhất trong khoảng"):
    st.dataframe(
        d.sort_values("trade_date", ascending=False).head(10)[
            ["trade_date", "advancers", "decliners", "unchanged", "ad_ratio", "ad_line"]
        ],
        hide_index=True,
        width="stretch",
    )
