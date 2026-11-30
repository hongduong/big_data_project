# Từ điển dữ liệu

Sinh tự động từ `src/stocklake/contracts/schemas.py` bằng `make docs`. Không sửa tay.

## topic.intraday_prices

Nến 1 phút realtime; key = symbol, 6 partition

- Khoá chính: `symbol`, `bar_ts`, `source`
- Kafka: topic `intraday_prices`, 6 partition
- Khoá bản tin (key): `symbol`

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán |
| `bar_ts` | long | không | Epoch ms, thời điểm mở nến |
| `open` | double | không | Giá mở cửa (đồng) |
| `high` | double | không | Giá cao nhất (đồng) |
| `low` | double | không | Giá thấp nhất (đồng) |
| `close` | double | không | Giá đóng cửa (đồng) |
| `volume` | long | không | Khối lượng khớp trong phút (cổ phiếu) |
| `source` | string | không | vci, vndirect, kbs, replay |
| `produced_ts` | long | không | Epoch ms, lúc producer gửi |
| `available_at` | long | không | Epoch ms |
| `replay_run_id` | string | có | Chỉ có khi phát lại |

## topic.market_news

Tin tức RSS; key = news_id, 1 partition

- Khoá chính: `news_id`
- Kafka: topic `market_news`, 1 partition
- Khoá bản tin (key): `news_id`

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `news_id` | string | không | SHA-1 của link |
| `feed` | string | không | cafef, vietstock, vnexpress |
| `title` | string | không | Tiêu đề tin |
| `link` | string | không | Đường dẫn bài viết gốc |
| `summary` | string | có | Tóm tắt (description của RSS, đã bỏ thẻ HTML, tối đa 1000 ký tự) |
| `published_ts` | long | không | Epoch ms |
| `produced_ts` | long | không | Epoch ms |
| `available_at` | long | không | Epoch ms |

## raw.daily_ohlcv

Nến ngày theo đơn vị gốc của nguồn

- Khoá chính: `symbol`, `trade_date`, `source`
- Đường dẫn HDFS: `/data/raw/daily_ohlcv`
- Phân vùng: `source`, `year` (suy ra)

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán (VNINDEX là chỉ số toàn thị trường) |
| `trade_date` | date | không | Ngày giao dịch (giờ VN) |
| `open` | double | không | Giá mở cửa (giá điều chỉnh, đơn vị theo price_unit; VNINDEX, VN30 tính bằng điểm) |
| `high` | double | không | Giá cao nhất (giá điều chỉnh, đơn vị theo price_unit; VNINDEX, VN30 tính bằng điểm) |
| `low` | double | không | Giá thấp nhất (giá điều chỉnh, đơn vị theo price_unit; VNINDEX, VN30 tính bằng điểm) |
| `close` | double | không | Giá đóng cửa (giá điều chỉnh, đơn vị theo price_unit; VNINDEX, VN30 tính bằng điểm) |
| `volume` | long | không | Khối lượng khớp trong ngày (cổ phiếu) |
| `raw_close` | double | có | Null nếu nguồn không có |
| `price_unit` | string | không | Đơn vị giá gốc của nguồn |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |

## raw.foreign_flow

Giao dịch khối ngoại theo ngày

- Khoá chính: `symbol`, `trade_date`, `source`
- Đường dẫn HDFS: `/data/raw/foreign_flow`
- Phân vùng: `source`, `year` (suy ra)

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán (VNINDEX là chỉ số toàn thị trường) |
| `trade_date` | date | không | Ngày giao dịch (giờ VN) |
| `buy_vol` | long | không | Khối lượng khối ngoại mua (cổ phiếu) |
| `sell_vol` | long | không | Khối lượng khối ngoại bán (cổ phiếu) |
| `net_vol` | long | không | Khối lượng khối ngoại ròng = mua - bán (cổ phiếu) |
| `buy_val` | double | không | Giá trị khối ngoại mua (đồng) |
| `sell_val` | double | không | Giá trị khối ngoại bán (đồng) |
| `net_val` | double | không | Giá trị khối ngoại ròng = mua - bán (đồng) |
| `room_left` | double | có | Room còn lại của khối ngoại theo nguồn; null với chỉ số VNINDEX |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |

## raw.company_profile

Ảnh chụp hồ sơ doanh nghiệp, không dùng làm feature lịch sử

- Khoá chính: `symbol`, `snapshot_date`
- Đường dẫn HDFS: `/data/raw/company_profile`
- Phân vùng: `snapshot_date`

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán |
| `snapshot_date` | date | không | Ngày chụp hồ sơ (giờ VN) |
| `exchange` | string | có | Sàn niêm yết (HOSE, HNX, UPCOM, DELISTED) |
| `company_name` | string | có | Tên công ty |
| `icb_code` | string | có | Mã ngành ICB cấp 2 |
| `listed_date` | date | có | Ngày niêm yết |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |

## raw.macro_daily

Chuỗi vĩ mô hằng ngày (yfinance, FRED)

- Khoá chính: `series_id`, `obs_date`, `source`
- Đường dẫn HDFS: `/data/raw/macro_daily`
- Phân vùng: `source`

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `series_id` | string | không | Mã chuỗi vĩ mô (vd ^GSPC, DGS10) |
| `obs_date` | date | không | Ngày quan sát theo lịch của thị trường phát hành chuỗi |
| `value` | double | có | Giá trị quan sát, đơn vị theo từng chuỗi; null nếu nguồn không có số |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |

## raw.intraday_history

Lịch sử nến 1 phút tải batch bởi collector (không qua Kafka); year theo giờ VN

- Khoá chính: `symbol`, `bar_ts`, `source`
- Đường dẫn HDFS: `/data/raw/intraday_history`
- Phân vùng: `source`, `year` (suy ra)

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán |
| `bar_ts` | timestamp | không | Giờ mở nến (UTC) |
| `open` | double | không | Giá mở cửa (đồng) |
| `high` | double | không | Giá cao nhất (đồng) |
| `low` | double | không | Giá thấp nhất (đồng) |
| `close` | double | không | Giá đóng cửa (đồng) |
| `volume` | long | không | Khối lượng khớp trong phút (cổ phiếu) |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |
| `ingest_run_id` | string | không | Id lượt chạy collector đã ghi dòng này |

## raw.intraday_prices

Nến 1 phút từ Kafka; cột thời gian đã đổi sang timestamp

- Khoá chính: `symbol`, `bar_ts`, `source`
- Đường dẫn HDFS: `/data/raw/intraday_prices`
- Ghi bằng sink file của Spark Structured Streaming (`_spark_metadata`). Dữ liệu khôi phục từ bản sao lưu nằm ở `/data/raw/intraday_prices/_restored/<restore_id>`, đọc gộp với gốc bảng (quyết định 21)
- Phân vùng: `trade_date`

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán |
| `bar_ts` | timestamp | không | Giờ mở nến (UTC) |
| `open` | double | không | Giá mở cửa (đồng) |
| `high` | double | không | Giá cao nhất (đồng) |
| `low` | double | không | Giá thấp nhất (đồng) |
| `close` | double | không | Giá đóng cửa (đồng) |
| `volume` | long | không | Khối lượng khớp trong phút (cổ phiếu) |
| `produced_ts` | timestamp | không | Lúc producer gửi (UTC) |
| `replay_run_id` | string | có | Id lượt phát lại; null với dữ liệu thật |
| `trade_date` | date | không | Ngày theo giờ VN |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |
| `kafka_partition` | int | không | Partition Kafka của bản tin |
| `kafka_offset` | long | không | Offset của bản tin trong partition Kafka |
| `kafka_ts` | timestamp | không | Thời điểm Kafka ghi bản tin (UTC) |
| `spark_batch_ts` | timestamp | không | Thời điểm Spark xử lý micro-batch (UTC) |

## raw.market_news

Tin tức từ Kafka; source = feed

- Khoá chính: `news_id`
- Đường dẫn HDFS: `/data/raw/market_news`
- Ghi bằng sink file của Spark Structured Streaming (`_spark_metadata`). Dữ liệu khôi phục từ bản sao lưu nằm ở `/data/raw/market_news/_restored/<restore_id>`, đọc gộp với gốc bảng (quyết định 21)
- Phân vùng: `ingest_date`

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `news_id` | string | không | SHA-1 của link |
| `feed` | string | không | Nguồn RSS: cafef, vietstock, vnexpress |
| `title` | string | không | Tiêu đề tin |
| `link` | string | không | Đường dẫn bài viết gốc |
| `summary` | string | có | Tóm tắt (description của RSS, đã bỏ thẻ HTML, tối đa 1000 ký tự) |
| `published_ts` | timestamp | không | Thời điểm đăng tin (UTC) |
| `produced_ts` | timestamp | không | Lúc producer gửi (UTC) |
| `ingest_date` | date | không | Ngày VN (UTC+7) của kafka_ts; cột phân vùng |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |
| `kafka_partition` | int | không | Partition Kafka của bản tin |
| `kafka_offset` | long | không | Offset của bản tin trong partition Kafka |
| `kafka_ts` | timestamp | không | Thời điểm Kafka ghi bản tin (UTC) |
| `spark_batch_ts` | timestamp | không | Thời điểm Spark xử lý micro-batch (UTC) |

## clean.daily_ohlcv

Giá đã điều chỉnh (cổ phiếu tính bằng đồng, VNINDEX và VN30 bằng điểm); sắp xếp theo symbol

- Khoá chính: `symbol`, `trade_date`
- Đường dẫn HDFS: `/data/clean/daily_ohlcv`
- Phân vùng: `year` (suy ra)

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán (VNINDEX là chỉ số toàn thị trường) |
| `trade_date` | date | không | Ngày giao dịch (giờ VN) |
| `open` | double | không | Giá mở cửa (giá điều chỉnh; cổ phiếu tính bằng đồng, VNINDEX và VN30 bằng điểm) |
| `high` | double | không | Giá cao nhất (giá điều chỉnh; cổ phiếu tính bằng đồng, VNINDEX và VN30 bằng điểm) |
| `low` | double | không | Giá thấp nhất (giá điều chỉnh; cổ phiếu tính bằng đồng, VNINDEX và VN30 bằng điểm) |
| `close` | double | không | Giá đóng cửa (giá điều chỉnh; cổ phiếu tính bằng đồng, VNINDEX và VN30 bằng điểm) |
| `raw_close` | double | có | Giá đóng cửa chưa điều chỉnh (cổ phiếu: đồng, chỉ số: điểm); null nếu nguồn không có |
| `volume` | long | không | Khối lượng khớp trong ngày (cổ phiếu) |
| `source` | string | không | Nguồn được chọn |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC; ngày D 15:30 giờ VN) |
| `dq_flags` | array<string> | không | Cờ chất lượng của dòng (vd low_gt_open_close); mảng rỗng nếu không có |

## clean.foreign_flow

Như raw, đã chuẩn hoá kiểu

- Khoá chính: `symbol`, `trade_date`
- Đường dẫn HDFS: `/data/clean/foreign_flow`
- Phân vùng: `year` (suy ra)

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán (VNINDEX là chỉ số toàn thị trường) |
| `trade_date` | date | không | Ngày giao dịch (giờ VN) |
| `buy_vol` | long | không | Khối lượng khối ngoại mua (cổ phiếu) |
| `sell_vol` | long | không | Khối lượng khối ngoại bán (cổ phiếu) |
| `net_vol` | long | không | Khối lượng khối ngoại ròng = mua - bán (cổ phiếu) |
| `buy_val` | double | không | Giá trị khối ngoại mua (đồng) |
| `sell_val` | double | không | Giá trị khối ngoại bán (đồng) |
| `net_val` | double | không | Giá trị khối ngoại ròng = mua - bán (đồng) |
| `room_left` | double | có | Room còn lại của khối ngoại theo nguồn; null với chỉ số VNINDEX |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |

## clean.company_profile

Bản mới nhất của từng mã

- Khoá chính: `symbol`
- Đường dẫn HDFS: `/data/clean/company_profile`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán |
| `snapshot_date` | date | không | Ngày chụp hồ sơ (giờ VN) |
| `exchange` | string | có | Sàn niêm yết (HOSE, HNX, UPCOM, DELISTED) |
| `company_name` | string | có | Tên công ty |
| `icb_code` | string | có | Mã ngành ICB cấp 2 |
| `listed_date` | date | có | Ngày niêm yết |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |

## clean.macro_daily

Chuỗi vĩ mô đã khử trùng

- Khoá chính: `series_id`, `obs_date`
- Đường dẫn HDFS: `/data/clean/macro_daily`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `series_id` | string | không | Mã chuỗi vĩ mô (vd ^GSPC, DGS10) |
| `obs_date` | date | không | Ngày quan sát theo lịch của thị trường phát hành chuỗi |
| `value` | double | có | Giá trị quan sát, đơn vị theo từng chuỗi; null nếu nguồn không có số |
| `available_at` | timestamp | không | Lúc quan sát được coi là đã biết (UTC; yahoo D+1, FRED D+2, 08:00 VN) |

## clean.intraday_1m

Nến 1 phút đã khử trùng; sắp xếp theo symbol

- Khoá chính: `symbol`, `bar_ts`
- Đường dẫn HDFS: `/data/clean/intraday_1m`
- Phân vùng: `year` (suy ra), `month` (suy ra)

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán |
| `bar_ts` | timestamp | không | Giờ mở nến (UTC) |
| `open` | double | không | Giá mở cửa (đồng) |
| `high` | double | không | Giá cao nhất (đồng) |
| `low` | double | không | Giá thấp nhất (đồng) |
| `close` | double | không | Giá đóng cửa (đồng) |
| `volume` | long | không | Khối lượng khớp trong phút (cổ phiếu) |
| `source` | string | không | Nguồn của dòng được chọn (history: nguồn của file, vd vci; streaming: tên nguồn thật; replay có run id: replay) |
| `trade_date` | date | không | Ngày giao dịch theo giờ VN, tính lại từ bar_ts |
| `available_at` | timestamp | không | Lúc nến được coi là đã biết (UTC; bar_ts + 1 phút) |

## clean.market_news

Tin tức đã khử trùng

- Khoá chính: `news_id`
- Đường dẫn HDFS: `/data/clean/market_news`
- Phân vùng: `year` (suy ra), `month` (suy ra)

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `news_id` | string | không | SHA-1 của link |
| `feed` | string | không | Nguồn RSS: cafef, vietstock, vnexpress |
| `title` | string | không | Tiêu đề tin |
| `link` | string | không | Đường dẫn bài viết gốc |
| `summary` | string | có | Tóm tắt (description của RSS, đã bỏ thẻ HTML, tối đa 1000 ký tự) |
| `published_ts` | timestamp | không | Thời điểm đăng tin (UTC) |
| `produced_ts` | timestamp | không | Lúc producer gửi (UTC) |
| `source` | string | không | Nguồn dữ liệu |
| `ingest_ts` | timestamp | không | Lúc ghi vào hệ thống (UTC) |
| `available_at` | timestamp | không | Lúc dữ liệu được coi là đã biết (UTC) |

## clean.trading_calendar

Lịch giao dịch suy ra từ VNINDEX

- Khoá chính: `trade_date`
- Đường dẫn HDFS: `/data/clean/trading_calendar`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `trade_date` | date | không | Ngày lịch |
| `is_trading_day` | boolean | không | True nếu VNINDEX có nến ngày đó (không phải cuối tuần/ngày lễ) |

## curated.market_daily

Tổng hợp thị trường theo ngày

- Khoá chính: `trade_date`
- Đường dẫn HDFS: `/data/curated/market_daily`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `trade_date` | date | không | Ngày phiên giao dịch |
| `advancers` | int | không | Số mã tăng |
| `decliners` | int | không | Số mã giảm |
| `unchanged` | int | không | Số mã đứng giá |
| `total_volume` | long | không | Tổng khối lượng của tập mã tính trong phiên (cổ phiếu) |
| `total_value` | double | không | Xấp xỉ tổng giá trị = Σ close điều chỉnh × volume (đồng) |
| `foreign_net_val` | double | có | Khối ngoại ròng toàn sàn |
| `vnindex_close` | double | có | Điểm đóng cửa VNINDEX (điểm); null nếu thiếu nến |

## curated.symbol_daily_features

Bảng feature cho mô hình

- Khoá chính: `symbol`, `trade_date`
- Đường dẫn HDFS: `/data/curated/symbol_daily_features`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `symbol` | string | không | Mã chứng khoán |
| `trade_date` | date | không | Ngày phiên t của mẫu (dự đoán lúc 15:30 giờ VN) |
| `ret_1d` | double | có | Lợi suất 1 phiên = close_t / close_{t-1} - 1 (tỉ lệ) |
| `ret_5d` | double | có | Lợi suất 5 phiên = close_t / close_{t-5} - 1 (tỉ lệ) |
| `ret_20d` | double | có | Lợi suất 20 phiên = close_t / close_{t-20} - 1 (tỉ lệ) |
| `vol_20d` | double | có | Độ biến động 20 ngày |
| `volume_ratio_20d` | double | có | KL / TB 20 ngày |
| `foreign_net_5d` | double | có | Khối ngoại ròng 5 ngày |
| `macro_vol_20d` | double | có | Biến động vĩ mô |
| `sp500_ret_1d` | double | có | Lợi suất 1 phiên S&P 500 (as-of available_at) |
| `feature_available_at` | timestamp | không | Max available_at của đầu vào |
| `label_up_t5` | int | có | 1 nếu giá sau 5 phiên tăng |

## curated.dq_report

Kết quả kiểm tra chất lượng dữ liệu

- Khoá chính: `run_id`, `table_name`, `check_name`
- Đường dẫn HDFS: `/data/curated/dq_report`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `run_id` | string | không | Id lượt chạy kiểm tra |
| `table_name` | string | không | Bảng được kiểm tra |
| `check_name` | string | không | Tên phép kiểm tra |
| `metric_value` | double | có | Giá trị đo được của phép kiểm tra |
| `threshold` | double | có | Ngưỡng so sánh với metric_value |
| `passed` | boolean | không | Phép kiểm tra đạt hay không |
| `run_ts` | timestamp | không | Lúc chạy kiểm tra (UTC) |

## curated.ml_results

Kết quả mô hình baseline và leakage test

- Khoá chính: `run_id`, `scenario`, `model`
- Đường dẫn HDFS: `/data/curated/ml_results`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `run_id` | string | không | Id lượt chạy huấn luyện |
| `scenario` | string | không | Kịch bản: clean hoặc một kịch bản leak_* |
| `model` | string | không | Mô hình và tập đánh giá, dạng <model>@<split>, vd logreg@test |
| `accuracy` | double | có | Độ chính xác trên tập đánh giá (0-1) |
| `f1_macro` | double | có | F1-macro: trung bình F1 của hai lớp (0-1) |
| `auc` | double | có | Diện tích dưới đường ROC (0-1) |
| `train_start` | date | không | Ngày đầu của tập train |
| `train_end` | date | không | Ngày cuối của tập train |
| `test_start` | date | không | Ngày đầu của tập được đánh giá (validation hoặc test) |
| `test_end` | date | không | Ngày cuối của tập được đánh giá (validation hoặc test) |

## curated.ml_leakage_guard

Số dòng bộ kiểm chặn rò rỉ bắt được theo từng kịch bản của một lần chạy ML

- Khoá chính: `run_id`, `scenario`
- Đường dẫn HDFS: `/data/curated/ml_leakage_guard`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `run_id` | string | không | Khớp run_id của ml_results |
| `scenario` | string | không | clean hoặc một kịch bản leak_* |
| `rule` | string | không | Luật thời điểm bộ kiểm áp cho kịch bản |
| `rows_checked` | long | không | Số dòng có nhãn được kiểm |
| `violations` | long | không | Số dòng vi phạm luật (feature có sau thời điểm dự đoán t 15:30 VN) |
| `rows_using_unavailable` | long | có | Số dòng dùng quan sát vĩ mô/S&P 500 chưa có lúc dự đoán (chỉ rò rỉ 2) |
| `rows_using_unavailable_macro_vol` | long | có | Như trên, riêng macro_vol_20d |
| `rows_using_unavailable_sp500` | long | có | Như trên, riêng sp500_ret_1d |
| `expected_violations` | boolean | không | Kịch bản cố ý rò rỉ theo thời điểm |
| `run_ts` | timestamp | không | Lúc chạy (UTC) |

## curated.benchmark_results

Số đo benchmark

- Khoá chính: `suite`, `run_id`, `case`, `metric`
- Đường dẫn HDFS: `/data/curated/benchmark_results`
- Phân vùng: không

| Cột | Kiểu | Null | Mô tả |
|---|---|---|---|
| `suite` | string | không | Bộ benchmark: storage, scaleout, streaming, fault_tolerance |
| `run_id` | string | không | Id lượt chạy benchmark |
| `case` | string | không | Tình huống đo (cấu hình/kịch bản con của bộ) |
| `metric` | string | không | Tên chỉ số đo (vd read_seconds, bytes) |
| `value` | double | không | Giá trị đo, đơn vị ở cột unit |
| `unit` | string | có | Đơn vị của value (s, bytes, count, ...) |
| `config` | string | có | Cấu hình đo, dạng JSON |
| `run_ts` | timestamp | không | Lúc chạy (UTC) |

