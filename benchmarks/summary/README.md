# benchmarks/summary

Chủ: Thanh.

Dựng biểu đồ PNG cho báo cáo từ kết quả benchmark (`benchmarks/results/*.json`) và các bảng
curated DQ/ML. Không gọi Spark, chỉ đọc file JSON và Parquet.

## Chạy

Trên PC, trong container một lần của image dashboard (`PYTHONPATH=/opt/stocklake/src`, có
matplotlib, pyarrow):

```bash
python benchmarks/summary/run.py --results-dir benchmarks/results \
    [--out-dir DIR] [--official-only] [--skip-curated] [--curated-dir DIR]
```

- `--out-dir`: nơi ghi PNG, mặc định bằng `--results-dir`.
- Bộ storage chia 3 biểu đồ theo case trong file: `summary_storage.png` (phân vùng, raw/clean), `summary_storage_format.png`, `summary_storage_codec.png`; mỗi biểu đồ lấy file mới nhất CÓ section đó, nên lượt đo chỉ có format/codec không thay biểu đồ phân vùng.
- `--official-only`: chỉ dùng file `trial: false`. Mặc định lấy file mới nhất của mỗi bộ, ưu
  tiên file chính thức hơn file chạy thử. Biểu đồ dựng từ file chạy thử có chữ "(CHẠY THỬ)" trong
  tiêu đề.
- `--skip-curated`: bỏ qua biểu đồ DQ/ML (không đọc HDFS).
- `--curated-dir`: đọc `<DIR>/dq_report`, `<DIR>/ml_results`, `<DIR>/ml_leakage_guard` từ
  Parquet cục bộ thay cho WebHDFS (dùng khi test).

## Đầu ra

| File | Nội dung |
|---|---|
| `summary_storage.png` | số file và MB mỗi cách phân vùng / tầng raw-clean; giây đọc nguội và nóng |
| `summary_storage_format.png` | section `format` (V1): số file, MB, giây ghi của CSV / Parquet / Parquet year/month; giây đọc nguội và nóng theo truy vấn |
| `summary_storage_codec.png` | section `codec` (V2): như trên cho Parquet year/month snappy và zstd |
| `summary_scaleout.png` | trung vị giây theo số worker (thanh lỗi là độ lệch chuẩn); speedup so với đường lý tưởng |
| `summary_streaming.png` | độ trễ p50/p95/p99 theo tốc độ gửi; thông lượng đạt được so với mục tiêu |
| `summary_fault_tolerance.png` | giây job baseline và khi dừng DataNode/worker, kèm thời gian phục hồi; bảng chỉ số phục hồi |
| `summary_fault_consumer.png` | số bản ghi gửi/ghi/mất/trùng; thời gian dừng và bắt kịp |
| `summary_dq.png` | run DQ mới nhất mỗi loại: kiểm tra có ngưỡng (đạt/không đạt) tách khỏi kiểm tra chỉ đo/tham khảo |
| `summary_dq_history.png` | số kiểm tra có ngưỡng đạt/không đạt qua 30 lần chạy gần nhất |
| `summary_dq_history_20261129.png` | bản cũ (17 lượt DQ tới 29/11/2026, trước `make clean-all` ngày 30/11); giữ lại vì HDFS chỉ còn 1 lượt, không vẽ lại được |
| `summary_ml.png` | accuracy, F1-macro, AUC của logreg/majority/persistence theo kịch bản, tập validation và test (run ML mới nhất) |
| `summary_ml_guard.png` | số vi phạm của bộ kiểm rò rỉ theo kịch bản (cùng run_id với ML) |
| `summary_<run_ts>.json` | manifest: mỗi PNG lấy từ file/run_id nào, có phải chạy thử không; mục bị bỏ qua và lý do |

Thiếu bộ benchmark hoặc bảng curated thì không lỗi: mục đó được ghi vào `skipped` của manifest.

## Mã

- `summary_data.py`: hàm thuần (chọn file, tách case, dựng bảng), chỉ dùng thư viện chuẩn.
- `summary_plots.py`: vẽ bằng matplotlib (backend Agg).
- `run.py`: CLI, đọc dữ liệu, ghi manifest.
- Test: `tests/unit/test_bench_summary.py`.

## Xuất số DQ/ML gốc ra CSV (`export_curated.py`)

Chỉ đọc. Ghi `dq_report_<YYYYMMDD>`, `ml_results_<run_id>`, `ml_leakage_guard_<run_id>` (`.csv` và
`.json`, cùng thứ tự dòng) vào `benchmarks/results/`, để số trong báo cáo có file nguồn trong repo.

```bash
make bench-export-curated                                  # đọc /data/curated qua WebHDFS
make bench-export-curated EXPORT_ARGS="--run-id ml-20261130T163149-116db1"
python benchmarks/summary/export_curated.py --curated-dir ~/backups/stocklake-<ngày>/curated
```

- Tên file DQ theo ngày UTC của `run_ts` mới nhất; ML theo `run_id` khi bảng chỉ có một lượt
  (nhiều lượt thì theo ngày, hoặc lọc bằng `--run-id`).
- Thiếu bảng hay bảng rỗng: bỏ qua, ghi trong `skipped` của dòng JSON in ra; thoát mã 1 khi không
  ghi được file nào.
- Chạy TRƯỚC `make bench-summary` nếu muốn cùng lượt DQ/ML; `bench-summary` vẽ lại
  `summary_dq_history.png` chỉ với các lượt còn trên HDFS.
