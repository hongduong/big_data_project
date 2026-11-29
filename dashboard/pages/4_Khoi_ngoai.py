"""Khối ngoại: mua/bán ròng toàn sàn theo ngày + luỹ kế; top mã mua/bán ròng 5 phiên gần nhất."""

import altair as alt
import data
import pandas as pd
import streamlit as st
import ui
import views

st.set_page_config(page_title="Khối ngoại", layout="wide")
st.title("Khối ngoại")
st.caption(
    "Giá trị khối ngoại tính bằng đồng ở nguồn (VNDirect `netVal`), hiển thị theo TỶ ĐỒNG. "
    "Ròng = mua − bán; dương là mua ròng. Dữ liệu khối ngoại chỉ có từ 30/08/2018."
)

# ================================================================ toàn sàn
st.header("Mua/bán ròng toàn sàn")
df = ui.safe_load(data.load_market_daily, what="curated/market_daily")
if df is None:
    st.stop()
if df.empty:
    st.info(
        "Chưa có dữ liệu curated/market_daily (/data/curated/market_daily). "
        "Hãy chạy `make curated` rồi tải lại trang."
    )
    st.stop()

span = views.non_null_range(list(df["trade_date"]), list(df["foreign_net_val"]))
if span is None:
    st.info("curated/market_daily chưa có giá trị foreign_net_val nào (cột null toàn bộ).")
else:
    lo, hi = ui.to_date(span[0]), ui.to_date(span[1])
    n_null = int(df["foreign_net_val"].isna().sum())
    st.info(
        f"Khối ngoại toàn sàn có dữ liệu từ {lo} đến {hi} (nguồn chỉ có từ 30/08/2018). "
        f"{n_null:,} phiên của market_daily không có giá trị (trước lịch sử khối ngoại hoặc "
        "thiếu dòng VNINDEX ngày đó)."
    )
    rng = ui.pick_range(lo, hi, default_days=365, key="foreign_range")
    if rng is not None:
        d = df[
            (df["trade_date"] >= pd.Timestamp(rng[0])) & (df["trade_date"] <= pd.Timestamp(rng[1]))
        ]
        d = d[["trade_date", "foreign_net_val"]].copy().reset_index(drop=True)
        d["net_ty"] = d["foreign_net_val"] / views.BILLION
        vals = [None if pd.isna(v) else float(v) for v in d["net_ty"]]
        d["cum_ty"] = pd.Series(views.cumulative_sum(vals), dtype="float64")
        ui.source_line(
            "curated/market_daily.foreign_net_val",
            int(df["foreign_net_val"].notna().sum()),
            lo,
            hi,
            f"đang xem {int(d['foreign_net_val'].notna().sum()):,} phiên có giá trị",
        )
        if d["foreign_net_val"].notna().any():
            m1, m2 = st.columns(2)
            m1.metric("Tổng ròng trong khoảng (tỷ đồng)", views.fmt_num(d["net_ty"].sum(), 0))
            lastv = d.dropna(subset=["net_ty"]).iloc[-1]
            m2.metric(
                f"Phiên cuối ({ui.to_date(lastv['trade_date'])}, tỷ đồng)",
                views.fmt_num(lastv["net_ty"], 1),
            )
            d["chieu"] = d["net_ty"].map(lambda v: "Mua ròng" if v >= 0 else "Bán ròng")
            bars = (
                alt.Chart(d.dropna(subset=["net_ty"]))
                .mark_bar()
                .encode(
                    x=alt.X("trade_date:T", title="Ngày"),
                    y=alt.Y("net_ty:Q", title="Tỷ đồng / phiên"),
                    color=alt.Color(
                        "chieu:N",
                        title="",
                        scale=alt.Scale(
                            domain=["Mua ròng", "Bán ròng"], range=["#16a34a", "#dc2626"]
                        ),
                    ),
                    tooltip=[
                        alt.Tooltip("trade_date:T", title="Ngày"),
                        alt.Tooltip("net_ty:Q", title="Tỷ đồng", format=",.1f"),
                    ],
                )
                .properties(height=240)
            )
            st.altair_chart(bars, width="stretch")
            st.caption(f"Luỹ kế tính từ phiên đầu của khoảng đã chọn ({rng[0]}).")
            st.altair_chart(
                alt.Chart(d.dropna(subset=["cum_ty"]))
                .mark_line(color="#2563eb")
                .encode(
                    x=alt.X("trade_date:T", title="Ngày"),
                    y=alt.Y("cum_ty:Q", title="Luỹ kế (tỷ đồng)"),
                    tooltip=[
                        alt.Tooltip("trade_date:T", title="Ngày"),
                        alt.Tooltip("cum_ty:Q", title="Luỹ kế (tỷ đồng)", format=",.0f"),
                    ],
                )
                .properties(height=240),
                width="stretch",
            )
        else:
            st.warning("Khoảng đã chọn không có phiên nào có giá trị khối ngoại.")

# ================================================================ theo mã
st.header("Top mã mua/bán ròng 5 phiên gần nhất")
st.caption(
    "Nguồn: curated/symbol_daily_features.foreign_net_5d tại ngày mới nhất có giá trị. Định nghĩa: "
    "tổng net_val (đồng) của 5 dòng khối ngoại gần nhất của mã có trade_date < ngày t (khối "
    "ngoại ngày t chỉ có lúc 18:00, sau thời điểm dự đoán 15:30), nên KHÔNG gồm phiên t; null nếu "
    "chưa đủ 5 dòng. Hiển thị theo tỷ đồng."
)
latest = ui.safe_load(
    data.latest_feature_date, "foreign_net_5d", what="ngày mới nhất của symbol_daily_features"
)
if latest is None:
    st.info(
        "Chưa có dữ liệu curated/symbol_daily_features có foreign_net_5d "
        "(/data/curated/symbol_daily_features)."
    )
    st.stop()

feat = ui.safe_load(
    data.load_features, ("foreign_net_5d",), latest, latest, what="symbol_daily_features"
)
if feat is None:
    st.stop()
if feat.empty:
    st.info(f"Không có dòng feature nào ngày {latest}.")
    st.stop()

prof = ui.safe_load(data.load_company_profile, what="clean/company_profile")
if prof is not None and not prof.empty:
    feat = feat.merge(prof, on="symbol", how="left")
feat["net5_ty"] = feat["foreign_net_5d"] / views.BILLION
n_valid = int(feat["foreign_net_5d"].notna().sum())
ui.source_line(
    "curated/symbol_daily_features",
    len(feat),
    latest,
    latest,
    f"{n_valid:,} mã có foreign_net_5d (chỉ đọc 3 cột của một ngày)",
)
n = st.slider("Số mã mỗi nhóm", 5, 30, 10)
records = feat.to_dict("records")
top, bottom = views.top_bottom(records, "foreign_net_5d", n)
cols = [c for c in ("symbol", "company_name", "icb_code", "net5_ty") if c in feat.columns]
labels = {
    "symbol": "Mã",
    "company_name": "Tên",
    "icb_code": "Mã ngành ICB",
    "net5_ty": "Ròng 5 phiên (tỷ đồng)",
}
c1, c2 = st.columns(2)
for col, rows, title, color in (
    (c1, top, "Mua ròng nhiều nhất", "#16a34a"),
    (c2, bottom, "Bán ròng nhiều nhất", "#dc2626"),
):
    with col:
        st.subheader(title)
        if not rows:
            st.info("Không có mã nào.")
            continue
        t = pd.DataFrame(rows)[cols]
        st.altair_chart(
            alt.Chart(t)
            .mark_bar(color=color)
            .encode(
                x=alt.X("net5_ty:Q", title="Tỷ đồng"),
                y=alt.Y("symbol:N", sort=None, title="Mã"),
                tooltip=[alt.Tooltip(c, title=labels[c]) for c in cols],
            )
            .properties(height=max(160, 22 * len(t))),
            width="stretch",
        )
        st.dataframe(t.rename(columns=labels), hide_index=True, width="stretch")
