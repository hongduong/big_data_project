"""Benchmark: lưu trữ, mở rộng theo worker, streaming, chịu lỗi (benchmarks/results/*.json)."""

import json

import altair as alt
import bench
import pandas as pd
import streamlit as st
import ui
import views

st.set_page_config(page_title="Benchmark", layout="wide")
st.title("Benchmark")

results_dir = bench.results_dir()
if results_dir is None:
    st.info(
        f"Không thấy thư mục kết quả benchmark (biến môi trường `{bench.ENV_VAR}`, mặc định "
        f"`{bench.DEFAULT_DIR}`, hoặc `benchmarks/results` cạnh dashboard)."
    )
    st.stop()
headers = ui.safe_load(bench.list_bench_results, what=f"danh sách file trong {results_dir}")
if headers is None:
    st.stop()
headers = [h for h in headers if "error" not in h]
st.caption(f"Thư mục kết quả: `{results_dir}` · {len(headers)} file JSON.")
if not headers:
    st.info("Thư mục kết quả chưa có file `<suite>_<run_id>.json` nào. Chạy `make bench-…` trước.")
    st.stop()

suites = [s for s in bench.SUITES if any(h["suite"] == s for h in headers)]
suites += sorted({h["suite"] for h in headers} - set(suites))
c1, c2 = st.columns([1, 2])
suite = c1.selectbox("Bộ đo", suites, format_func=lambda s: bench.SUITE_LABELS.get(s, s))
runs = [h for h in headers if h["suite"] == suite]
head = c2.selectbox(
    "Lần chạy (mới nhất trước)",
    runs,
    format_func=lambda h: f"{h['run_id']} · {h['run_ts']} · {h['label']}",
)
doc = ui.safe_load(bench.load_bench_result, head["path"], what=head["path"])
if doc is None:
    st.stop()
flat = bench.flatten_rows(doc)
st.caption(
    f"Nguồn: `{head['path'].rsplit('/', 1)[-1]}` · run_id {doc.get('run_id')} · "
    f"{doc.get('run_ts')} · {len(flat)} số đo · {bench.run_label(doc.get('trial', True))}"
)
if doc.get("trial", True) is not False:
    st.warning("Lần chạy THỬ (trial = true): chưa phải số đo chính thức.")
if not flat:
    st.info("File kết quả không có dòng nào (rows rỗng).")
    st.stop()


def _mb(v):
    return None if v is None else v / 1e6


# ================================================================ storage
def show_storage():
    sizes = bench.storage_sizes(flat)
    if sizes:
        st.subheader("Số file và dung lượng")
        t = pd.DataFrame(sizes)
        for c in ("bytes", "avg_file_bytes", "space_consumed_bytes"):
            if c not in t:
                t[c] = None
        t["MB"] = t["bytes"].map(_mb)
        t["Trung bình/file (KB)"] = t["avg_file_bytes"].map(
            lambda v: None if v is None else v / 1e3
        )
        t["Chiếm đĩa (MB, gồm bản sao)"] = t["space_consumed_bytes"].map(_mb)
        cols = ["dataset", "files", "MB", "Trung bình/file (KB)", "Chiếm đĩa (MB, gồm bản sao)"]
        cols += bench.present_columns(sizes, ("rows", "dirs", "write_seconds"))
        st.dataframe(
            t[cols].rename(
                columns={
                    "dataset": "Bộ dữ liệu",
                    "files": "Số file",
                    "rows": "Số dòng",
                    "dirs": "Số thư mục",
                    "write_seconds": "Ghi (s)",
                }
            ),
            hide_index=True,
            width="stretch",
        )
    reads = bench.storage_reads(flat)
    if not reads:
        st.info("Không có số đo đọc (case có `cache=`).")
        return
    r = pd.DataFrame(reads)
    for section, title in (
        ("partition", "Đọc nguội / nóng theo cách phân vùng (trung vị read_seconds)"),
        ("rawclean", "Raw nhiều file nhỏ vs clean đã gộp (trung vị read_seconds)"),
        ("format", "CSV / Parquet / Parquet year/month (trung vị read_seconds)"),
        ("codec", "Codec Parquet snappy vs zstd (trung vị read_seconds)"),
    ):
        s = r[r["section"] == section]
        if s.empty:
            continue
        st.subheader(title)
        png = bench.storage_png(results_dir, section)
        if png is not None:
            st.image(str(png), caption=f"{png.name} (make bench-summary, lượt chính thức mới nhất)")
        st.altair_chart(
            alt.Chart(s)
            .mark_bar()
            .encode(
                x=alt.X("dataset:N", title=None),
                xOffset="cache:N",
                y=alt.Y("read_seconds:Q", title="Giây"),
                color=alt.Color(
                    "cache:N",
                    title="Cache",
                    scale=alt.Scale(
                        domain=["cold", "cold_nodrop", "warm"],
                        range=["#2563eb", "#93c5fd", "#f97316"],
                    ),
                ),
                column=alt.Column("query:N", title="Truy vấn"),
                tooltip=[
                    "dataset",
                    "query",
                    "cache",
                    alt.Tooltip("read_seconds:Q", format=".3f"),
                    alt.Tooltip("plan_seconds:Q", format=".3f"),
                    alt.Tooltip("action_seconds:Q", format=".3f"),
                    "n",
                ],
            )
            .properties(height=260, width=220),
        )
        st.dataframe(
            s[
                [
                    "dataset",
                    "query",
                    "cache",
                    *bench.present_columns(
                        s.to_dict("records"),
                        ("read_seconds", "stdev_seconds", "n", "plan_seconds", "action_seconds"),
                    ),
                ]
            ],
            hide_index=True,
            width="stretch",
        )
    st.caption(
        "cold = xoá page cache + JVM mới; warm = lặp lại trong cùng session (gồm cả JIT nóng). "
        "read_seconds = plan (liệt kê file + suy schema) + action (collect)."
    )


# ================================================================ scale-out
def show_scaleout():
    rows = bench.scaleout_table(flat)
    if not rows:
        st.info("Không có case `W=<n>`.")
        return
    t = pd.DataFrame(rows)
    t["W"] = t["workers"]
    st.subheader("Thời gian chạy theo số worker (trung vị ± độ lệch chuẩn)")
    base = alt.Chart(t).encode(x=alt.X("W:O", title="Số worker"))
    bars = base.mark_bar(color="#2563eb").encode(
        y=alt.Y("median_seconds:Q", title="Giây (trung vị)"),
        tooltip=[
            "W",
            alt.Tooltip("median_seconds:Q", format=".3f"),
            alt.Tooltip("stdev_seconds:Q", format=".3f"),
            "runs",
        ],
    )
    err = base.mark_rule(color="black").encode(y="lo_seconds:Q", y2="hi_seconds:Q")
    st.altair_chart((bars + err).properties(height=260), width="stretch")
    if "speedup" in t:
        st.subheader("Speedup (so với W nhỏ nhất)")
        ideal = pd.DataFrame({"W": t["W"], "ly_tuong": t["W"] / t["W"].min()})
        sp = (
            alt.Chart(t)
            .mark_line(point=True)
            .encode(
                x=alt.X("W:O", title="Số worker"),
                y=alt.Y("speedup:Q", title="Speedup (x)"),
                tooltip=[
                    "W",
                    alt.Tooltip("speedup:Q", format=".2f"),
                    alt.Tooltip("efficiency:Q", format=".2f"),
                ],
            )
        )
        idl = (
            alt.Chart(ideal)
            .mark_line(strokeDash=[4, 4], color="gray")
            .encode(x="W:O", y="ly_tuong:Q")
        )
        st.altair_chart((sp + idl).properties(height=240), width="stretch")
        st.caption("Nét đứt: tăng tốc tuyến tính lý tưởng.")
    cols = bench.present_columns(
        rows,
        (
            "W",
            "replicate",
            "median_seconds",
            "stdev_seconds",
            "min_seconds",
            "max_seconds",
            "runs",
            "speedup",
            "efficiency",
            "executors",
            "app_cores",
            "input_rows",
        ),
    )
    st.dataframe(t[cols], hide_index=True, width="stretch")


# ================================================================ streaming
def show_streaming():
    rows = bench.streaming_table(flat)
    if not rows:
        st.info("Không có case `rate=<r>`.")
        return
    t = pd.DataFrame(rows)
    st.subheader("Độ trễ đầu-cuối p50 / p95 theo tốc độ gửi")
    lat_cols = [c for c in ("latency_p50_seconds", "latency_p95_seconds") if c in t]
    long = t.melt(
        id_vars=["target_rate"], value_vars=lat_cols, var_name="phan_vi", value_name="giay"
    )
    long["phan_vi"] = long["phan_vi"].map(
        {"latency_p50_seconds": "p50", "latency_p95_seconds": "p95"}
    )
    st.altair_chart(
        alt.Chart(long)
        .mark_line(point=True)
        .encode(
            x=alt.X("target_rate:O", title="Tốc độ mục tiêu (msg/giây)"),
            y=alt.Y("giay:Q", title="Giây"),
            color=alt.Color("phan_vi:N", title="Phân vị"),
            tooltip=["target_rate", "phan_vi", alt.Tooltip("giay:Q", format=".3f")],
        )
        .properties(height=260),
        width="stretch",
    )
    st.subheader("Tốc độ đạt được")
    st.altair_chart(
        alt.Chart(t)
        .mark_bar(color="#16a34a")
        .encode(
            x=alt.X("target_rate:O", title="Tốc độ mục tiêu (msg/giây)"),
            y=alt.Y("achieved_rate:Q", title="Đạt được (msg/giây)"),
            tooltip=[
                "target_rate",
                alt.Tooltip("achieved_rate:Q", format=",.1f"),
                alt.Tooltip("achieved_share:Q", format=".1%"),
            ],
        )
        .properties(height=220),
        width="stretch",
    )
    low = t[t["achieved_share"].notna() & (t["achieved_share"] < 0.95)]
    if not low.empty:
        st.warning(
            "Tốc độ đạt < 95% mục tiêu ở: "
            + ", ".join(f"{int(r)} msg/s" for r in low["target_rate"])
            + " — đọc số theo tốc độ đạt được."
        )
    cols = bench.present_columns(
        rows,
        (
            "target_rate",
            "achieved_rate",
            "achieved_share",
            "latency_p50_seconds",
            "latency_p95_seconds",
            "latency_p99_seconds",
            "latency_max_seconds",
            "records",
            "unmatched_records",
            "micro_batches",
            "batch_duration_median_seconds",
        ),
    )
    st.dataframe(t[cols], hide_index=True, width="stretch")
    st.caption(
        "Độ trễ một bản ghi = thời điểm commit micro-batch chứa nó − produced_ts; gồm thời gian "
        "chờ trigger (xem config.latency_definition)."
    )


# ================================================================ fault tolerance
FAULT_LABELS = {
    "scenario": "Kịch bản",
    "phase": "Lần chạy",
    "job_succeeded": "Job thành công",
    "job_seconds": "Thời gian job (s)",
    "job_seconds_delta": "Chậm hơn baseline (s)",
    "result_matches_baseline": "Khớp kết quả baseline",
    "recovery_seconds": "Hồi phục (s)",
    "dead_detect_seconds": "Phát hiện DN chết (s)",
    "worker_lost_detect_seconds": "Phát hiện worker mất (s)",
    "failed_tasks": "Task lỗi",
    "stage_attempts_retried": "Stage chạy lại",
    "executors_lost": "Executor mất",
    "missing_blocks_peak": "Block mất (đỉnh)",
    "under_replicated_blocks_peak": "Block thiếu bản sao (đỉnh)",
    "fsck_after_healthy": "fsck HEALTHY sau",
    "lost_records": "Bản ghi mất",
    "duplicate_records": "Bản ghi trùng",
    "downtime_seconds": "Thời gian dừng (s)",
    "restart_to_catch_up_seconds": "Chạy lại → bắt kịp (s)",
    "kill_to_catch_up_seconds": "Kill → bắt kịp (s)",
}


def show_fault():
    rows = bench.fault_table(flat)
    st.subheader("Bảng kịch bản")
    cols = ["scenario", "phase", *bench.present_columns(rows, bench.FAULT_COLUMNS)]
    # Ô không áp dụng hiện trống thay cho chữ "None" (st.dataframe bỏ qua na_rep của Styler).
    t = pd.DataFrame(views.display_rows(rows, cols), columns=cols)
    st.dataframe(t.rename(columns=FAULT_LABELS), hide_index=True, width="stretch")
    st.caption(
        "Ô trống = số đo không áp dụng cho kịch bản đó. Khớp kết quả: số dòng, tổng n_bars, tổng "
        "volume, checksum giống baseline. Bản ghi mất/trùng: đếm trên đầu ra streaming sau khi "
        "kill driver và chạy lại cùng checkpoint."
    )


SHOW = {
    "storage": show_storage,
    "scaleout": show_scaleout,
    "streaming": show_streaming,
    "fault_tolerance": show_fault,
}
if suite in SHOW:
    SHOW[suite]()
else:
    st.info(f"Chưa có cách hiển thị riêng cho bộ `{suite}`; xem bảng số đo bên dưới.")

# ---------------------------------------------------------------- ghi chú, cấu hình, số đo
notes = doc.get("notes") or []
st.subheader("Ghi chú (notes)")
if notes:
    for n in notes:
        st.markdown(f"- {n}")
else:
    st.caption("Không có ghi chú.")
with st.expander("Cấu hình (config)"):
    st.json(doc.get("config") or {}, expanded=False)
with st.expander("Môi trường (env)"):
    st.json(doc.get("env") or {}, expanded=False)
with st.expander(f"Toàn bộ số đo ({len(flat)} dòng)"):
    st.dataframe(
        pd.DataFrame(flat)[["case", "metric", "value", "unit"]], hide_index=True, width="stretch"
    )
with st.expander("details (JSON thô, có thể dài)"):
    st.code(
        json.dumps(doc.get("details") or {}, ensure_ascii=False, indent=1)[:200_000],
        language="json",
    )
