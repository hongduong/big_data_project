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
| `summary_scaleout.png` | trung vị giây theo số worker (thanh lỗi là độ lệch chuẩn); speedup so với đường lý tưởng |
| `summary_streaming.png` | độ trễ p50/p95/p99 theo tốc độ gửi; thông lượng đạt được so với mục tiêu |
| `summary_fault_tolerance.png` | giây job baseline và khi dừng DataNode/worker, kèm thời gian phục hồi; bảng chỉ số phục hồi |
| `summary_fault_consumer.png` | số bản ghi gửi/ghi/mất/trùng; thời gian dừng và bắt kịp |
| `summary_dq.png` | run DQ mới nhất mỗi loại: kiểm tra có ngưỡng (đạt/không đạt) tách khỏi kiểm tra chỉ đo/tham khảo |
| `summary_dq_history.png` | số kiểm tra có ngưỡng đạt/không đạt qua 30 lần chạy gần nhất |
| `summary_ml.png` | accuracy, F1-macro, AUC của logreg/majority/persistence theo kịch bản, tập validation và test (run ML mới nhất) |
| `summary_ml_guard.png` | số vi phạm của bộ kiểm rò rỉ theo kịch bản (cùng run_id với ML) |
| `summary_<run_ts>.json` | manifest: mỗi PNG lấy từ file/run_id nào, có phải chạy thử không; mục bị bỏ qua và lý do |

Thiếu bộ benchmark hoặc bảng curated thì không lỗi: mục đó được ghi vào `skipped` của manifest.

## Mã

- `summary_data.py`: hàm thuần (chọn file, tách case, dựng bảng), chỉ dùng thư viện chuẩn.
- `summary_plots.py`: vẽ bằng matplotlib (backend Agg).
- `run.py`: CLI, đọc dữ liệu, ghi manifest.
- Test: `tests/unit/test_bench_summary.py`.
