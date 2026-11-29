# jobs/streaming

Chủ: Tuyền.

Điểm vào mỏng cho producer, replay và job Kafka -> raw.

| File | Chạy ở | Việc |
|---|---|---|
| `send_sample.py` | collector | Gửi vài bản tin mẫu |
| `replay.py` | collector | Phát lại nến phút từ HDFS `raw/intraday_history` (đọc theo chunk tháng; `--days 5` hoặc `--start/--end`, `--group sample\|vn30`, `--symbols`, `--rate`, `--run-id`; benchmark: `--topic`, `--max-messages`); in ReplayResult JSON |
| `intraday_producer.py` | collector | Producer nến phút realtime VCI (`--once` hoặc vòng lặp trong giờ giao dịch) |
| `intraday_to_raw.py` | spark-driver (spark-submit) | Kafka `intraday_prices` -> `/data/raw/intraday_prices` (`--available-now`, `--trigger`, `--metrics-file`; benchmark: `--topic`, `--output`, `--checkpoint`) |
| `rss_producer.py` | collector | Producer tin tức RSS (vnexpress, cafef, vietstock) -> Kafka `market_news` (`--poll-seconds`, `--max-polls`, `--feeds`) |
| `news_to_raw.py` | spark-driver (spark-submit) | Kafka `market_news` -> `/data/raw/market_news` (`--available-now`, `--trigger`, `--starting-offsets`) |
| `verify_replay.py` | spark-driver (spark-submit) | So số bản ghi phân biệt ở raw với số đã gửi của một `replay_run_id` |

## Replay

Replay không gọi nguồn dữ liệu: đọc nến từ HDFS `/data/raw/intraday_history`, nên cần chạy
`jobs/ingest/intraday_history.py` trước. Thiếu bảng hoặc không có nến cho lựa chọn thì job in lỗi
ra stderr và thoát mã 1. `--days N` = N ngày giao dịch gần nhất có trong lịch sử của các mã đã
chọn; `--start/--end` là ngày giờ VN, gồm cả hai đầu. Một lần chạy dùng một `replay_run_id` và một
tốc độ `--rate` cố định (liên tục qua các ngày và tháng).

Cách đọc (để đạt tốc độ cao với container collector 0,5 CPU / 1 GB):

- Đọc theo **chunk tháng giờ VN**: mỗi tháng một lần đọc các file tường minh
  `source=<src>/year=<Y>/<MÃ>.parquet` của các mã đã chọn (không liệt kê thư mục; danh sách nguồn
  lấy một lần bằng một `ls`), lọc `bar_ts` theo khoảng tháng nên row group theo tháng được chọn
  bằng statistics. Chunk giữ dạng cột pyarrow, chỉ đổi sang đối tượng Python từng ngày; cùng
  `(mã, bar_ts)` ở nhiều nguồn thì ưu tiên `vci`.
- Một **luồng đọc nền** nạp sẵn chunk tháng kế tiếp (hàng đợi cỡ 1) trong lúc gửi tháng hiện
  tại; tháng đầu đọc xong trước khi nhịp gửi bắt đầu nên thời gian khởi động không tính vào tốc độ.
  Lỗi đọc được ném lại ở luồng chính, luồng đọc luôn được dừng khi kết thúc hoặc lỗi.
- `--days N` dò lùi từng tháng (chỉ đọc cột `bar_ts`) và dừng ngay khi đủ N ngày.
- Bộ nhớ: tối đa 3 chunk cùng sống; VN30 khoảng 40-60 MB, 412 mã HOSE khoảng 300-450 MB.

```
python jobs/streaming/replay.py --days 5 --rate 2000
python jobs/streaming/replay.py --group vn30 --start 2026-11-16 --end 2026-11-20 --rate 5000
```

Dòng JSON kết quả: `run_id, sent, delivered, failed, seconds, first_bar_ts, last_bar_ts, days,
symbols, target_rate, achieved_rate, read_seconds, months`. `achieved_rate` = `sent` / thời gian
giữa lần gửi đầu và cuối (msg/giây thực tế); `read_seconds` = tổng thời gian đọc + giải mã lịch
sử (nằm trong luồng nền, không cộng vào `seconds`); `months` = số chunk tháng đã đọc. Nếu
`achieved_rate` < 95% `target_rate` (và chạy từ 1 giây trở lên) job ghi cảnh báo WARNING.

Tham số cho benchmark (`benchmarks/streaming`, `benchmarks/fault_tolerance/consumer.py`), mặc định
giữ nguyên hành vi cũ: `replay.py --topic <t>` gửi vào topic khác `intraday_prices` (cùng schema),
`--max-messages N` dừng sau đúng N bản tin; `intraday_to_raw.py --topic <t> --output <dir>
--checkpoint <dir>` đọc topic đó và ghi ra thư mục riêng, không đụng bảng thật và checkpoint thật.
Mỗi dòng metrics có thêm `end_offset_total` (tổng endOffset mọi partition của batch).

Dừng sạch job `intraday_to_raw.py` chạy liên tục: gửi SIGTERM cho tiến trình Python (không phải
JVM spark-submit), job gọi `query.stop()` rồi thoát mã 0; checkpoint giữ nguyên.

```
docker exec spark-driver pkill -TERM -f '^/usr/bin/python3 /opt/stocklake/jobs/streaming/intraday_to_raw.py'
```

Không dùng Ctrl-C/SIGINT: handler SIGINT của PySpark gọi py4j trong lúc luồng chính đang chờ
`awaitTermination` và thoát với lỗi `reentrant call` (dữ liệu vẫn đúng nhờ checkpoint).

## Tin tức RSS

Producer `rss_producer.py` lấy mỗi feed đúng một lần mỗi lần poll (một GET, giới hạn 1 request/giây),
tạo bản tin `news_id = SHA-1(link)`, `published_ts` = pubDate, `available_at` = pubDate,
`produced_ts` = lúc poll, rồi gửi vào `market_news` (key = `news_id`). URL feed nằm ở
`stocklake.sources.rss.FEEDS` (cần kiểm lại bằng chạy thử thật). Tin đã giao thành công được nhớ
trong bộ nhớ của tiến trình nên các lần poll sau không gửi lại; giữa các lần chạy không có state,
tin trùng được khử ở job clean.

```
python jobs/streaming/rss_producer.py --max-polls 1                 # chạy thử một lần
python jobs/streaming/rss_producer.py --poll-seconds 300            # chạy liên tục
python jobs/streaming/rss_producer.py --max-polls 1 --feeds cafef,vnexpress
```

In một dòng JSON: `polls, requests, requests_per_feed, fetched, sent, duplicates_skipped,
items_skipped_invalid, delivery_failed, failed_feeds, blocked, first_published_ts,
last_published_ts`. Một feed lỗi không làm dừng feed khác (lần poll sau thử lại); feed bị chặn
(429/403) thì dừng poll feed đó đến hết lần chạy và ghi `status`/`retry_after` trong `blocked`.
Thoát mã 1 nếu không feed nào lấy được hoặc có feed bị chặn.

Job `news_to_raw.py` đọc `market_news`, loại bản tin hỏng (JSON lỗi, thiếu trường bắt buộc), khử
trùng theo `news_id` trong watermark 10 phút trên `kafka_ts`, ghi Parquet vào
`/data/raw/market_news` phân vùng `ingest_date` = ngày VN (UTC+7) của `kafka_ts`, checkpoint
`/checkpoints/news_to_raw`. Cột raw: `news_id, feed, title, link, summary, published_ts,
produced_ts, ingest_date, source (= feed), ingest_ts, available_at, kafka_partition, kafka_offset,
kafka_ts, spark_batch_ts`. Trigger mặc định 30 giây; dừng sạch bằng SIGTERM như
`intraday_to_raw.py`.

```
spark-submit jobs/streaming/news_to_raw.py --available-now
```
