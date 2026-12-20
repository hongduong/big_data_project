# jobs/etl

Chủ: Hùng Dương.

Điểm vào mỏng cho job raw -> clean. Compaction chính là các job này: đọc raw nhiều file nhỏ, ghi
clean thành ít file lớn (Planning mục 5(a)); không có job compaction riêng.

## intraday_raw_to_clean

- Mặc định tăng dần: chỉ dựng lại tháng (giờ VN) có đầu vào raw thay đổi. Trạng thái ở
  `/data/clean/intraday_1m/_build_state.json`; thiếu/hỏng/khác phiên bản thì tự chạy full.
- `--full`: dựng lại mọi tháng, viết lại trạng thái. `--dates D ...`: ép dựng lại các tháng chứa D.
- Tháng hết đầu vào chỉ báo trong `orphan_months`, không xoá.
- Dựng lại theo LÔ tối đa `MONTHS_PER_BATCH` = 12 tháng liên tiếp (cả full, --dates và tăng dần):
  mỗi lô chỉ đọc raw của tháng mình, chiếu + union, chia theo (symbol, bar_ts), persist
  (MEMORY_AND_DISK), khử trùng, ghi phân vùng rồi nhả cache trước lô sau. Không persist cả bảng
  nên bộ nhớ executor theo kích thước lô (39 tháng một lần: ~3,6 GiB RSS mỗi executor).
- `--full`/`--dates` (và lần đầu chưa có trạng thái): lô theo các tháng có thể có đầu vào (tên thư
  mục raw: `year=Y` -> 12 tháng của Y) hoặc tháng ép; raw của lô đọc MỘT lần, fingerprint ghi vào
  trạng thái và clean cùng lấy từ lần quét đó. Chạy tăng dần quét tháng ứng viên (không persist)
  để so fingerprint, rồi chỉ đọc lại tháng đổi để dựng theo lô.
- Trạng thái ghi một lần sau khi mọi lô xong; lô lỗi giữa chừng để trạng thái cũ, lượt sau tự dựng
  lại phần còn lệch. Khoá ghi giữ liên tục từ lệnh ghi của lô đầu tới khi ghi xong trạng thái, nên
  reader không bao giờ thấy nửa mới nửa cũ giữa các lô.
- JSON kết quả: số đếm cộng qua các lô, `shuffle_partitions` lớn nhất qua các lô, `batches` (số
  lô), `batch_months` (tháng của từng lô). Thời gian: `detect_seconds` tới khi có kế hoạch
  (full/dates: gồm đọc + quét + fingerprint của mọi lô), `fingerprint_seconds` riêng bước
  fingerprint, `build_seconds` khử trùng + đếm (tăng dần: gồm đọc tháng đổi), `write_seconds`
  phần dựng + ghi sau kế hoạch tới khi ghi xong trạng thái.

## daily_raw_to_clean

`raw/daily_ohlcv` -> `clean/daily_ohlcv` (phân vùng `year`), luôn dựng lại các năm được chọn.
Giá đổi sang đồng theo `price_unit` trước khi kiểm tra.

- Loại dòng (`rejected`) TRƯỚC khi chọn nguồn vci > vndirect, nên dòng vci bị loại thì dòng
  vndirect hợp lệ cùng (symbol, trade_date) vẫn được chọn. `rejected_by_reason` theo thứ tự cố
  định (dòng khớp nhiều lý do tính vào lý do đầu, tổng bằng `rejected`): `unknown_price_unit`,
  `missing_required` (thiếu khoá/giá/khối lượng/available_at), `non_positive_price` (open/
  high/low/close <= 0), `high_lt_low`.
- Giữ dòng nhưng gắn cờ trong `dq_flags`: `close_out_of_range`, `open_out_of_range`,
  `negative_volume`, rồi `low_gt_open_close` (low > min(open, close)) và `high_lt_open_close`
  (high < max(open, close)), so sánh chính xác (dung sai 0). Kết quả có `flagged_rows` (số dòng
  có >= 1 trong hai cờ mới) và `flags` = {cờ: số dòng}.
- Đếm không thêm lượt quét: `rejected_by_reason` là một aggregation trên raw đã cache,
  `clean_rows`/`flagged_rows`/`flags` là một aggregation trên clean đã cache.

## foreign_flow_raw_to_clean, company_profile_raw_to_clean, macro_raw_to_clean

Ba bảng nhỏ, luôn dựng lại toàn bộ (không có tham số). Raw đọc theo bố cục hive (`basePath`), cột
phân vùng lấy từ đường dẫn. Thiếu thư mục raw: in kết quả 0 dòng kèm `"skipped": "no_raw"`, thoát
mã 0 (cụm chưa có bảng này vẫn chạy được `make e2e-sample`).

- `foreign_flow_raw_to_clean.py`: `raw/foreign_flow/source=<s>/year=<Y>/<SYMBOL>.parquet` ->
  `clean/foreign_flow` (phân vùng `year`). Loại dòng thiếu khoá hoặc buy/sell vol/val null hoặc âm
  (`rejected`); trùng (symbol, trade_date) lấy `ingest_ts` mới nhất (`duplicates_dropped`);
  `net_mismatch` chỉ đo số dòng `net_vol != buy_vol - sell_vol`, không loại. Giữ mã `VNINDEX`.
- `company_profile_raw_to_clean.py`: `raw/company_profile/snapshot_date=<D>/vndirect.parquet` ->
  `clean/company_profile` (không phân vùng): mỗi mã lấy dòng của snapshot mới nhất. Kết quả có
  `snapshots`, `latest_snapshot`, `null_exchange`, `null_icb_code`, `null_listed_date`.
- `macro_raw_to_clean.py`: `raw/macro_daily/source=<yahoo|fred>/<SERIES>.parquet` ->
  `clean/macro_daily` (không phân vùng, cột series_id, obs_date, value, available_at). Trùng
  (series_id, obs_date) lấy `ingest_ts` mới nhất rồi bỏ `value` null (`null_values_dropped`) hoặc
  NaN/Inf (`non_finite_dropped`); `series` là {rows, first, last} theo từng chuỗi.

Cả ba giữ khoá ghi `clean.<bảng>` quanh lệnh ghi như trên.

## trading_calendar_raw_to_clean, market_news_raw_to_clean

Hai bảng nhỏ, luôn dựng lại toàn bộ (không có tham số), thoát mã 0 khi thiếu đầu vào.

- `trading_calendar_raw_to_clean.py`: đọc CLEAN `clean/daily_ohlcv` (chạy `daily_raw_to_clean`
  trước), mã `VNINDEX` -> `clean/trading_calendar` (không phân vùng; trade_date, is_trading_day).
  Mỗi ngày lịch từ nến VNINDEX đầu tới cuối một dòng, `is_trading_day` = có nến VNINDEX. Giữ khoá
  ĐỌC `clean.daily_ohlcv` trong lúc đọc, khoá ghi `clean.trading_calendar` quanh lệnh ghi. Kết
  quả: `first_date`, `last_date`, `days`, `trading_days`, `non_trading_weekdays` (ngày Thứ 2-Thứ 6
  không giao dịch = ngày lễ), `recent_non_trading_weekdays` (danh sách ISO trong 366 ngày gần
  nhất). Thiếu daily hoặc VNINDEX: `"skipped": "no_vnindex"`.
- `market_news_raw_to_clean.py`: `raw/market_news/ingest_date=<D>/` (do streaming ghi, có
  `_spark_metadata`) -> `clean/market_news` (phân vùng `year`, `month`). Loại dòng thiếu
  news_id/feed/title/link/published_ts (`rejected`); trùng `news_id` giữ dòng `produced_ts` sớm
  nhất, hoà thì `kafka_offset` nhỏ nhất (`duplicates_dropped`). `year`/`month` tính từ
  `published_ts` theo giờ VN (UTC+7). Kết quả có thêm `feeds` (số dòng theo feed),
  `first_published`, `last_published`, `partitions`. Thiếu/rỗng raw: `"skipped": "no_raw"`.

## Khoá

Lệnh ghi clean giữ khoá ghi `clean.intraday_1m` / `clean.daily_ohlcv` (`stocklake.common.locks`,
mặc định của module: TTL 5 phút, chờ tối đa 900 s). Trong lúc giữ, luồng heartbeat gia hạn khoá
mỗi TTL/3 nên lệnh ghi dài vẫn giữ khoá; job chết thì khoá hết hạn sau tối đa 5 phút. Hết giờ chờ,
hoặc khoá bị chiếm khi đang chờ reader: job lỗi, chưa ghi gì. Lượt intraday không có gì đổi không
lấy khoá.

`"lock_lost": true` trong JSON kết quả (kèm log ERROR): heartbeat không gia hạn được và khoá đã
mất/bị chiếm trong lúc ghi. Dữ liệu và trạng thái đã ghi xong, job không lỗi, nhưng một job đọc
(DQ) hoặc ghi khác có thể đã chạy chồng: kiểm tra lại kết quả của job đó.
