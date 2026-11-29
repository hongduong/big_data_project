# jobs/etl

Chủ: Hùng Dương.

Điểm vào mỏng cho job raw -> clean và compaction.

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

## Khoá

Lệnh ghi clean giữ khoá ghi `clean.intraday_1m` / `clean.daily_ohlcv` (`stocklake.common.locks`,
mặc định của module: TTL 5 phút, chờ tối đa 900 s). Trong lúc giữ, luồng heartbeat gia hạn khoá
mỗi TTL/3 nên lệnh ghi dài vẫn giữ khoá; job chết thì khoá hết hạn sau tối đa 5 phút. Hết giờ chờ,
hoặc khoá bị chiếm khi đang chờ reader: job lỗi, chưa ghi gì. Lượt intraday không có gì đổi không
lấy khoá.

`"lock_lost": true` trong JSON kết quả (kèm log ERROR): heartbeat không gia hạn được và khoá đã
mất/bị chiếm trong lúc ghi. Dữ liệu và trạng thái đã ghi xong, job không lỗi, nhưng một job đọc
(DQ) hoặc ghi khác có thể đã chạy chồng: kiểm tra lại kết quả của job đó.
