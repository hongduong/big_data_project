"""Chất lượng dữ liệu: kiểm tra theo lần chạy (curated/dq_report) và lịch sử một kiểm tra."""

import altair as alt
import data
import pandas as pd
import streamlit as st
import ui
import views

st.set_page_config(page_title="Chất lượng dữ liệu", layout="wide")
st.title("Chất lượng dữ liệu (DQ)")
st.caption(
    "Nguồn: curated/dq_report, mỗi lần chạy DQ nối thêm một run_id. Hai loại lần chạy: nến phút "
    "(`dq-intraday-…`, jobs/dq/intraday_dq.py) và các bảng batch (`dq-tables-…`, "
    "jobs/dq/tables_dq.py)."
)

df = ui.safe_load(data.load_dq_report, what="curated/dq_report")
if df is None:
    st.stop()
if df.empty:
    st.info(
        "Chưa có dữ liệu curated/dq_report (/data/curated/dq_report). "
        "Hãy chạy `make dq` (dq-tables + dq-intraday) rồi tải lại trang."
    )
    st.stop()

records = df.to_dict("records")
for r in records:  # NaN của pandas -> None cho hàm thuần
    for k in ("metric_value", "threshold"):
        if r[k] is not None and pd.isna(r[k]):
            r[k] = None
runs = views.runs_overview(records)
for r in runs:
    r["kind"] = views.dq_run_kind(r["run_id"])

# ---------------------------------------------------------------- chọn lần chạy
c1, c2 = st.columns([1, 3])
kinds = ["tất cả", *sorted({r["kind"] for r in runs})]
kind = c1.selectbox("Loại lần chạy", kinds, key="dq_kind")
shown = [r for r in runs if kind == "tất cả" or r["kind"] == kind]


def _label(r):
    return f"{r['run_id']} · {r['run_ts']} · {r['kind']} · {r['rows']} dòng"


run = c2.selectbox("Lần chạy (mới nhất trước)", shown, format_func=_label, key="dq_run")
ui.source_line(
    "curated/dq_report",
    len(df),
    df["run_ts"].min(),
    df["run_ts"].max(),
    f"{len(runs)} lần chạy · đang xem {run['run_id']}",
)

rows = views.rows_of_run(records, run["run_id"])
for r in rows:
    r["role"] = views.dq_check_role(r["check_name"], r["threshold"])
summ = views.dq_summary(rows)

m1, m2, m3, m4 = st.columns(4)
m1.metric("Có ngưỡng: đạt", summ["có ngưỡng đạt"])
m2.metric("Có ngưỡng: KHÔNG đạt", summ["có ngưỡng không đạt"])
m3.metric("Chỉ đo (threshold null)", summ["chỉ đo"])
m4.metric("Tham khảo (`__all_data`)", summ["tham khảo"])
if summ["có ngưỡng không đạt"]:
    st.error(f"Lần chạy này có {summ['có ngưỡng không đạt']} kiểm tra có ngưỡng KHÔNG đạt.")
elif summ["có ngưỡng đạt"]:
    st.success("Mọi kiểm tra có ngưỡng của lần chạy này đều đạt.")
else:
    st.info("Lần chạy này không có kiểm tra nào có ngưỡng (chỉ đo).")
st.caption(
    "Kết luận chỉ tính các kiểm tra CÓ NGƯỠNG. Dòng `<check>__all_data` là bộ số toàn bộ dữ liệu "
    "để tham khảo (kết luận dùng bộ đã loại giai đoạn/ngày bất thường đã biết); dòng "
    "`__excl_known_periods` là tên kiểu cũ trước 24/11/2026. Kiểm tra chỉ đo có threshold null "
    "và luôn đạt."
)

# ---------------------------------------------------------------- bảng kiểm tra
t = pd.DataFrame(rows)
roles = st.multiselect(
    "Hiện vai trò",
    ["có ngưỡng", "chỉ đo", "tham khảo"],
    default=["có ngưỡng", "chỉ đo"],
    key="dq_roles",
)
only_fail = st.checkbox("Chỉ hiện kiểm tra không đạt", value=False)
view = t[t["role"].isin(roles)]
if only_fail:
    view = view[~view["passed"].astype(bool)]
view = view.sort_values(["passed", "table_name", "check_name"])
st.dataframe(
    view[["table_name", "check_name", "metric_value", "threshold", "passed", "role"]].rename(
        columns={
            "table_name": "Bảng",
            "check_name": "Kiểm tra",
            "metric_value": "Giá trị",
            "threshold": "Ngưỡng",
            "passed": "Đạt",
            "role": "Vai trò",
        }
    ),
    hide_index=True,
    width="stretch",
)

# ---------------------------------------------------------------- lịch sử
st.subheader("Lịch sử một kiểm tra qua các lần chạy")
pairs = sorted({(r["table_name"], r["check_name"]) for r in rows})
pair = st.selectbox(
    "Kiểm tra (của lần chạy đang xem)",
    pairs,
    format_func=lambda p: f"{p[0]} · {p[1]}",
    key="dq_hist",
)
hist = pd.DataFrame(views.check_history(records, pair[0], pair[1]))
if hist.empty or hist["metric_value"].isna().all():
    st.info("Kiểm tra này chưa có giá trị nào qua các lần chạy.")
else:
    hist["Đạt"] = hist["passed"].map({True: "đạt", False: "không đạt"})
    pts = (
        alt.Chart(hist)
        .mark_line(point=True)
        .encode(
            x=alt.X("run_ts:T", title="Thời điểm chạy (UTC)"),
            y=alt.Y("metric_value:Q", title="Giá trị", scale=alt.Scale(zero=False)),
            color=alt.Color(
                "Đạt:N", scale=alt.Scale(domain=["đạt", "không đạt"], range=["#16a34a", "#dc2626"])
            ),
            tooltip=["run_id", "run_ts:T", "metric_value:Q", "threshold:Q", "Đạt"],
        )
    )
    chart = pts
    if hist["threshold"].notna().any():
        thr = (
            alt.Chart(hist.dropna(subset=["threshold"]))
            .mark_line(strokeDash=[4, 4], color="gray")
            .encode(x="run_ts:T", y="threshold:Q")
        )
        chart = pts + thr
    st.altair_chart(chart.properties(height=260), width="stretch")
    st.caption(
        f"{len(hist)} lần chạy có kiểm tra này. Đường nét đứt: ngưỡng. Lưu ý: định nghĩa một số "
        "kiểm tra nến phút đổi ngày 28/11/2026 (xem jobs/dq/README.md) nên so xu hướng qua mốc "
        "đó phải cẩn thận."
    )
    st.dataframe(
        hist[["run_id", "run_ts", "metric_value", "threshold", "passed"]].iloc[::-1],
        hide_index=True,
        width="stretch",
    )
