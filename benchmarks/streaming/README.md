# benchmarks/streaming

Chủ: Tuyền.

Đo: end-to-end latency p50/p95 (commit của micro-batch trừ produced_ts) ở tốc độ phát lại 500, 2.000, 5.000, 10.000 msg/giây, ghi rõ trigger interval.

## Cách chạy (trên PC, từ thư mục repo)

```
make bench-streaming                                   # = python3 benchmarks/streaming/run.py
python3 benchmarks/streaming/run.py --rates 500,2000 --seconds 30        # chạy thử ngắn
python3 benchmarks/streaming/run.py --official --seconds 300             # số đo chính thức
```

Trước khi chạy: cụm đã `make up`, `make health` OK, đã có `raw/intraday_history` VN30 (replay đọc
từ đó) và **không có ứng dụng Spark nào khác** (kể cả job streaming thật `intraday_to_raw`):
orchestrator hỏi REST của master (`http://localhost:8080/json/`) và thoát mã 2 nếu có.

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--rates` | `500,2000,5000,10000` | Tốc độ phát lại (msg/giây), đo lần lượt |
| `--seconds` | 60 | Thời lượng phát lại mỗi tốc độ: gửi đúng rate × seconds bản tin |
| `--trigger` | `10 seconds` | processingTime của job (mặc định của `intraday_to_raw.py`) |
| `--group` / `--symbols` | `vn30` | Rổ mã phát lại |
| `--bars-per-day` | 200 | Ước lượng nến/mã/ngày để chọn số ngày (VN30 đo được ~217) |
| `--days-extra` | 1 | Ngày dư khi chọn số ngày |
| `--warmup` | 5 | Giây chờ thêm sau batch đầu tiên, trước khi phát lại |
| `--ready-timeout`, `--drain-timeout` | 300, 300 | Hạn chờ job sẵn sàng / xử lý hết |
| `--cooldown` | 10 | Giây nghỉ giữa hai tốc độ |
| `--trial` / `--official` | trial | Ghi `trial` vào config kết quả |

Mã thoát: 0 mọi tốc độ đo xong; 1 có tốc độ lỗi (vẫn ghi kết quả các tốc độ còn lại); 2 có
ứng dụng Spark khác đang chạy.

## Mỗi tốc độ làm gì

1. Tạo topic riêng `bench-<run_id>-r<rate>` (6 partition như `intraday_prices`).
2. Chạy nền `jobs/streaming/intraday_to_raw.py` (liên tục, không availableNow) với `--topic` riêng,
   `--output /bench/streaming/<run_id>/rate=<r>/out`, `--checkpoint .../chk`,
   `--starting-offsets earliest`, `--metrics-file /tmp/stocklake-bench/<run_id>/rate=<r>/metrics_1.jsonl`
   (trên đĩa container spark-driver). Chờ listener ghi batch đầu tiên (query và executor đã sẵn
   sàng) rồi chờ thêm `--warmup` giây, để thời gian khởi động JVM không tính vào latency.
3. Phát lại trong collector: `replay.py --group vn30 --days D --rate R --max-messages N --topic ...
   --run-id <run_id>-r<rate>`, N = R × seconds, D = ceil(N / (30 × 200)) + 1 ngày gần nhất
   (10.000 msg/giây × 60 giây = 600.000 bản tin = 101 ngày VN30; lịch sử có từ 09/2023).
4. Chờ job đọc và commit tới offset cuối = số bản tin đã giao (`end_offset_total` trong file
   metrics), hoặc hết `--drain-timeout`.
5. Dừng job sạch bằng SIGTERM cho tiến trình Python của job (job gọi `query.stop()`); không bao
   giờ dừng container. Lỗi giữa chừng thì `finally` dừng job và replay còn chạy.
6. `spark-submit benchmarks/streaming/latency_job.py` tính latency theo `replay_run_id`, ghi dung
   lượng `hdfs dfs -du -s` của thư mục đầu ra.

Không xoá gì: topic, `/bench/streaming/<run_id>/` (đầu ra + checkpoint) và file metrics trên
driver để nguyên. Dọn tay khi cần.

**`--cleanup`** (mặc định TẮT, không dọn): sau khi đã ghi kết quả, xoá `/bench/streaming/<run_id>`, các topic `bench-<run_id>-r<rate>` và `/tmp/stocklake-bench/<run_id>` trong spark-driver. Mỗi mục qua kiểm tra chặt (topic phải bắt đầu `bench-` và chứa run_id; không bao giờ đụng `intraday_prices`, `market_news`...). Chỉ dọn khi mọi tốc độ thành công; `--cleanup-on-failure` để dọn cả khi lỗi (mặc định giữ lại và in đường dẫn). Lỗi khi dọn chỉ cảnh báo; kết quả ghi ở `details.cleanup` trong JSON. Ví dụ: `make bench-streaming BENCH_ARGS=--cleanup`.

## Định nghĩa latency

Theo Planning 5b: latency một bản ghi = thời điểm commit của micro-batch chứa nó − `produced_ts`
(lúc replay gửi). Commit = `trigger_start + durationMs.triggerExecution` do
`StreamingQueryListener` của job ghi (`MetricsRecorder`). Gán bản ghi vào batch: `spark_batch_ts`
của bản ghi = `batchTimestampMs` ghi trong `chk/offsets/<batch_id>` (khớp đúng batch, kể cả batch
chạy lại sau khi driver chết); thiếu offset log thì gán theo thời gian (trigger_start ≤ t ≤
commit); listener không kịp ghi thì commit = mtime `chk/commits/<id>` (đếm trong
`rows_by_commit_source`). Phân vị nearest-rank chính xác trên toàn bộ bản ghi (histogram theo
mili giây). Producer, Kafka và Spark cùng một máy nên không lệch đồng hồ. Latency gồm thời gian
chờ trigger (tới 10 giây), nên p50 khoảng nửa trigger + thời lượng batch khi hệ thống theo kịp.

## Kết quả

`benchmarks/results/streaming_<run_id>.json` + `.csv`, `case` = `rate=<r>`:
`latency_p50_seconds`, `latency_p95_seconds`, `latency_p99_seconds`, `latency_max_seconds`,
`latency_mean_seconds`, `target_rate`, `achieved_rate` (msg/giây thực tế của replay), `sent`,
`records` (bản ghi phân biệt ở đầu ra), `records_total`, `unmatched_records`, `micro_batches`
(batch có dữ liệu), `batch_duration_median_seconds`, `batch_duration_max_seconds`,
`trigger_interval_seconds`, `drain_seconds`, `output_bytes`. Phần `details` của JSON có metrics
từng batch, ReplayResult, đường dẫn log tạm trên host.

## Giới hạn

- Collector chỉ có 0,5 CPU: replay đã đạt 4.999,7 msg/giây ở mục tiêu 5.000 nhưng có thể không
  đạt 10.000. Luôn đọc `achieved_rate` (có ghi chú khi < 95% mục tiêu); số 10.000 là tải thực đạt.
- Kafka 1 broker, không nhân bản; job streaming dùng `spark.cores.max=2`,
  `spark.sql.shuffle.partitions=2` (STREAM_CONF), 1 driver trong container spark-driver.
- Mỗi tốc độ một lần đo (chưa lặp); `--seconds 60` chỉ có ~6 batch, đuôi p95/p99 nhạy với batch
  đầu. Số chính thức nên dùng `--official --seconds 300`.
- Thời gian chạy ước lượng với mặc định: ~2,5–3 phút mỗi tốc độ (khởi động job ~20–40 giây, phát
  lại 60 giây + đọc lịch sử, chờ xử lý, dừng, job latency ~30–60 giây), ~12 phút cho 4 tốc độ.
