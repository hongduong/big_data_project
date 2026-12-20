# jobs/streaming

Chủ: Tuyền.

Điểm vào mỏng cho producer, replay và job Kafka -> raw.

| File | Chạy ở | Việc |
|---|---|---|
| `send_sample.py` | collector | Gửi vài bản tin mẫu |
| `replay.py` | collector | Phát lại nến phút từ HDFS `raw/intraday_history` (đọc theo chunk tháng; `--days 5` hoặc `--start/--end`, `--group sample\|vn30`, `--symbols`, `--rate`, `--run-id`; benchmark: `--topic`, `--max-messages`); in ReplayResult JSON |
| `intraday_producer.py` | collector | Producer nến phút realtime VCI (`--group sample\|vn30`, `--symbols`, `--interval`; `--once` hoặc vòng lặp trong giờ giao dịch). Chạy nền: `make produce-intraday` |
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

## Producer nến phút realtime (V4)

`intraday_producer.py` poll VCI mỗi `--interval` giây (mặc định 60) trong giờ giao dịch (thứ 2–6,
09:00–11:30 và 13:00–15:00 giờ VN, cộng 2 phút sau mỗi phiên); ngoài giờ chỉ ngủ. Mỗi lần poll gọi
một request mỗi mã (30 nến gần nhất), giới hạn 1 request/giây, nên rổ VN30 mất khoảng 30 giây. Chỉ
gửi nến đã đóng và mới hơn nến cuối đã giao (state `intraday_producer_state.json` trên volume
`collector_state`); bản tin có `source = vci`, `replay_run_id = null`, cùng topic `intraday_prices`
với replay. Chưa có lịch nghỉ lễ: ngày lễ producer vẫn poll nhưng không có nến mới.

- Lỗi nguồn ở một mã (5xx, dữ liệu hỏng): bỏ qua mã đó ở lần poll này, log WARNING.
- Nguồn chặn (429/403): producer dừng, log ERROR `nguồn chặn`, thoát mã 2. Không chạy lại trong
  ngày; báo nhóm.
- SIGTERM: dừng vòng lặp, thoát mã 0. Nến đã gửi nhưng chưa xác nhận giao sẽ gửi lại ở lần chạy
  sau (state chưa tiến); job clean khử trùng theo (`symbol`, `bar_ts`).

Chạy nền trên PC (process sống trong container collector, pid ở `/tmp/intraday_producer.pid` của
container; log nối vào file trên host):

```
make produce-intraday                          # mặc định PRODUCE_GROUP=vn30 (30 mã)
make produce-intraday PRODUCE_GROUP=sample     # 10 mã mẫu
make produce-intraday PRODUCE_ARGS="--symbols FPT,VNM"
make produce-intraday-stop                     # SIGTERM, chờ tối đa 30 giây
```

- Log: `~/logs/realtime/<ngày VN>.log` (`REALTIME_LOG_DIR` để đổi). Mỗi lần poll một dòng
  `Intraday poll: gửi N, giao N, lỗi N`.
- `make produce-intraday` từ chối chạy khi đã có producer; nếu process thoát ngay (vd thiếu
  Kafka) thì in 20 dòng log cuối và trả mã 1.
- Dừng bằng `make produce-intraday-stop`, không kill lệnh `docker exec` trên host (process trong
  container vẫn chạy).

### Một phiên giao dịch

| Giờ VN | Việc | Lệnh |
|---|---|---|
| trước 8:45 | Bật cụm, kiểm sức khoẻ | `make up && make health` |
| 8:45–8:55 | Bật producer (ngoài giờ chỉ ngủ, chưa gọi VCI) | `make produce-intraday` |
| 9:20 | Kiểm log có dòng `Intraday poll: gửi N` với N > 0 (HOSE khớp định kỳ mở cửa tới 9:15, nến có thể bắt đầu từ đó), không có `nguồn chặn` | `tail -n 20 ~/logs/realtime/$(date +%F).log` |
| 11:35, 13:05 | Kiểm log nghỉ trưa không có lỗi, phiên chiều chạy lại | như trên |
| sau 15:05 | Dừng producer | `make produce-intraday-stop` |
| sau 15:05 | Kafka -> raw (checkpoint thật, không xoá) | `make stream-intraday-once` |
| sau đó | Đếm: `raw.intraday_prices` có `by_date` ngày hôm nay, `source = vci` | `make counts` |

- Tự động (từ 20/12/2026): `conf/cron/stocklake.cron` chạy `make produce-intraday` lúc 8:55 và
  `make produce-intraday-stop` + `make stream-intraday-once` lúc 15:05, thứ 2–6; kết quả lệnh ghi
  thêm vào `~/logs/realtime/cron.log`. Cài và gỡ như ở `docs/huong_dan_chay.md` (mục cron).
- Dự kiến: 30 mã × ~270 nến ≈ 8.000 dòng `vci` mỗi phiên (mã thanh khoản thấp có thể thiếu phút).
- `make stream-intraday-once` báo `SinkCheckpointMismatch`: dừng, báo nhóm (quyết định 21); không
  xoá hay tạo mới `/checkpoints/intraday_to_raw`.
- Không chạy `make e2e-sample` trong ngày chạy producer (phát lại thêm vào raw thật).
- Sau phiên chính thức: `make etl-clean` rồi `make dq-intraday` (rủi ro R8: nến realtime vào
  `clean/intraday_1m`).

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
