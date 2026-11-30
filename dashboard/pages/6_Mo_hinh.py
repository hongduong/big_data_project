"""Mô hình: kết quả Logistic Regression T+5, baseline và các kịch bản rò rỉ (curated/ml_results)."""

import altair as alt
import data
import pandas as pd
import streamlit as st
import ui
import views

st.set_page_config(page_title="Mô hình", layout="wide")
st.title("Mô hình dự đoán T+5 và kiểm tra rò rỉ")
st.caption(
    "Nguồn: curated/ml_results. Nhãn label_up_t5 = 1 nếu giá sau 5 phiên tăng. Chia theo thời "
    "gian: train ≤ 31/12/2023, validation = 2024, test ≥ 01/01/2025. Cột `model` mã hoá "
    "`<mô hình>@<tập đánh giá>`; mô hình: logreg (Logistic Regression), majority (lớp đa số của "
    "train), persistence (dự đoán tăng nếu ret_5d > 0)."
)

SCENARIO_DOC = {
    "clean": "sạch: chia theo thời gian, thống kê điền/chuẩn hoá trên train",
    "leak_random_split": "rò rỉ 1: chia ngẫu nhiên theo (symbol, trade_date), cùng tỷ lệ",
    "leak_same_day_macro": "rò rỉ 2: macro_vol_20d và sp500_ret_1d lấy cả phiên Mỹ cùng ngày",
    "leak_global_scaling": "rò rỉ 3: trung vị và scaler fit trên train+validation+test",
}

df = ui.safe_load(data.load_ml_results, what="curated/ml_results")
if df is None:
    st.stop()
if df.empty:
    st.info(
        "Chưa có dữ liệu curated/ml_results (/data/curated/ml_results). "
        "Hãy chạy `make ml` rồi tải lại trang."
    )
    st.stop()

records = df.to_dict("records")
for r in records:
    for m in views.ML_METRICS:
        if r[m] is not None and pd.isna(r[m]):
            r[m] = None
runs = views.runs_overview(records)  # ml_results không có run_ts: xếp theo run_id (có thời gian)
run_id = st.selectbox(
    "Lần chạy (mới nhất trước)",
    [r["run_id"] for r in runs],
    format_func=lambda rid: f"{rid} · {next(x['rows'] for x in runs if x['run_id'] == rid)} dòng",
    key="ml_run",
)
rows = views.ml_long(views.rows_of_run(records, run_id))
t = pd.DataFrame(rows)
first = t.iloc[0]
ui.source_line(
    "curated/ml_results",
    len(df),
    extra=(
        f"{len(runs)} lần chạy · đang xem {run_id} ({len(t)} dòng) · train "
        f"{ui.to_date(first['train_start'])} → {ui.to_date(first['train_end'])}"
    ),
)

with st.expander("Các kịch bản"):
    for sc in t["scenario"].unique():
        st.markdown(f"- `{sc}`: {SCENARIO_DOC.get(sc, '')}")

# ---------------------------------------------------------------- bảng chỉ số
st.subheader("Accuracy / F1-macro / AUC theo kịch bản × mô hình × tập")
wide = t.pivot_table(
    index=["scenario", "model_name"],
    columns="split",
    values=list(views.ML_METRICS),
    aggfunc="first",
    sort=False,
)
wide.columns = [f"{views.ML_METRIC_LABELS[m]} ({s})" for m, s in wide.columns]
order = [
    f"{views.ML_METRIC_LABELS[m]} ({s})"
    for s in views.SPLIT_ORDER
    for m in views.ML_METRICS
    if f"{views.ML_METRIC_LABELS[m]} ({s})" in wide.columns
]
wide = wide[order + [c for c in wide.columns if c not in order]].reset_index()
st.dataframe(
    wide.rename(columns={"scenario": "Kịch bản", "model_name": "Mô hình"}).style.format(
        precision=4
    ),
    hide_index=True,
    width="stretch",
)
dates = t.groupby("split")[["test_start", "test_end"]].first()
st.caption(
    "Khoảng ngày của tập đánh giá: "
    + "; ".join(
        f"{s}: {ui.to_date(r['test_start'])} → {ui.to_date(r['test_end'])}"
        for s, r in dates.iterrows()
    )
    + " (kịch bản leak_random_split chia ngẫu nhiên nên khoảng ngày trải cả giai đoạn)."
)

# ---------------------------------------------------------------- biểu đồ
st.subheader("So sánh")
c1, c2 = st.columns(2)
metric = c1.selectbox("Chỉ số", list(views.ML_METRICS), format_func=views.ML_METRIC_LABELS.get)
models = sorted(t["model_name"].unique())
picked = c2.multiselect("Mô hình", models, default=[m for m in models if m == "logreg"] or models)
sub = t[t["model_name"].isin(picked)].dropna(subset=[metric])
if sub.empty:
    st.info("Không có giá trị để vẽ.")
else:
    st.altair_chart(
        alt.Chart(sub)
        .mark_bar()
        .encode(
            x=alt.X("scenario:N", title=None, sort=list(views.SCENARIO_ORDER)),
            xOffset="model_name:N",
            y=alt.Y(
                f"{metric}:Q", title=views.ML_METRIC_LABELS[metric], scale=alt.Scale(zero=False)
            ),
            color=alt.Color("model_name:N", title="Mô hình"),
            column=alt.Column("split:N", title="Tập", sort=list(views.SPLIT_ORDER)),
            tooltip=["scenario", "model_name", "split", alt.Tooltip(f"{metric}:Q", format=".4f")],
        )
        .properties(height=280, width=320),
    )

# ---------------------------------------------------------------- chênh lệch
st.subheader("Chênh lệch so với bản sạch (rò rỉ − sạch)")
delta = pd.DataFrame(views.ml_deltas(rows))
if delta.empty:
    st.info("Lần chạy này không có kịch bản sạch hoặc không có kịch bản rò rỉ để so.")
else:
    delta = delta.rename(
        columns={
            "scenario": "Kịch bản",
            "model_name": "Mô hình",
            "split": "Tập",
            **{f"delta_{m}": f"Δ {views.ML_METRIC_LABELS[m]}" for m in views.ML_METRICS},
        }
    )
    st.dataframe(
        delta.style.format(precision=4, na_rep="—"),
        hide_index=True,
        width="stretch",
    )
    st.caption("Dương = kịch bản rò rỉ có chỉ số cao hơn bản sạch cùng mô hình, cùng tập.")

# ---------------------------------------------------------------- bộ kiểm rò rỉ
st.subheader("Bộ kiểm rò rỉ theo thời điểm")
guard = ui.safe_load(data.load_ml_guard, run_id, what="curated/ml_leakage_guard")
if guard is not None and guard.empty:
    st.info(
        "Lần chạy này chưa có dòng trong curated/ml_leakage_guard (bảng có từ sau quyết định 20; "
        "run cũ hơn không lưu số dòng bộ kiểm). Chọn lần chạy mới nhất hoặc chạy lại `make ml`."
    )
elif guard is not None:
    g = guard.copy()
    g["scenario"] = pd.Categorical(g["scenario"], list(views.SCENARIO_ORDER), ordered=True)
    g = g.sort_values("scenario")
    g["scenario"] = g["scenario"].astype(str)
    st.dataframe(
        g[
            [
                "scenario",
                "rows_checked",
                "violations",
                "rows_using_unavailable",
                "rows_using_unavailable_macro_vol",
                "rows_using_unavailable_sp500",
                "expected_violations",
                "rule",
            ]
        ]
        .rename(
            columns={
                "scenario": "Kịch bản",
                "rows_checked": "Dòng được kiểm",
                "violations": "Dòng vi phạm",
                "rows_using_unavailable": "Dùng quan sát chưa có",
                "rows_using_unavailable_macro_vol": "… macro_vol_20d",
                "rows_using_unavailable_sp500": "… sp500_ret_1d",
                "expected_violations": "Cố ý rò rỉ thời điểm",
                "rule": "Luật",
            }
        )
        .style.format(thousands=".", na_rep=""),
        hide_index=True,
        width="stretch",
    )
    caught = {r["scenario"]: int(r["violations"]) for r in g.to_dict("records")}
    sd = caught.get("leak_same_day_macro")
    others = [v for k, v in caught.items() if k != "leak_same_day_macro"]
    if sd is not None:
        st.markdown(
            f"Bộ kiểm bắt được **{sd:,}** dòng vi phạm ở kịch bản vĩ mô cùng ngày".replace(",", ".")
            + (
                f"; tổng ở {len(others)} kịch bản còn lại: **{sum(others):,}**".replace(",", ".")
                if others
                else ""
            )
            + "."
        )
    st.caption(
        "Nguồn: curated/ml_leakage_guard, cùng run_id với bảng chỉ số ở trên. Luật: feature "
        "phải có (available_at) trước thời điểm dự đoán t 15:30 giờ VN."
    )
