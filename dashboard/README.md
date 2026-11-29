# dashboard/

Chủ: Thanh. Ứng dụng Streamlit (cổng 8501), đọc Parquet trên HDFS qua WebHDFS (`fsspec` + `pyarrow`).

- Chỉ import `stocklake.contracts` và `stocklake.common`; không import Spark.
- `app.py`: trang chính (danh sách trang, cấu hình kết nối, trạng thái dữ liệu clean, trạng thái 4 bảng curated — số file, số dòng, khoảng thời gian từ footer Parquet, số run_id —, số file benchmark theo bộ, nút "Kiểm tra HDFS", schema curated). Thiếu bảng/thư mục thì hiện "chưa có", không lỗi.
- `data.py`: loader có cache 60 giây — clean: `load_daily`, `load_intraday`, `list_symbols`, `table_status`; curated: `load_market_daily`, `latest_feature_date`, `load_features(columns, start, end, symbols)`, `load_company_profile`, `load_ml_results`, `load_dq_report`, `curated_status` (cache 300 giây) — và các hàm thuần (bộ lọc pyarrow, giờ Việt Nam, lợi suất, MA20, `features_filters`, `is_data_file`). Các trang import bằng `import data` (Streamlit thêm thư mục của `app.py` vào `sys.path`).
- `views.py`: hàm thuần chỉ dùng thư viện chuẩn (A/D luỹ kế, tỷ lệ tăng/giảm, luỹ kế bỏ giá trị thiếu, top mua/bán ròng, chọn run mới nhất, vai trò/tóm tắt kiểm tra DQ, lịch sử một kiểm tra, tách cột `model` → mô hình + tập, bảng chênh lệch rò rỉ − sạch).
- `bench.py`: đọc `benchmarks/results/<suite>_<run_id>.json` (`list_bench_results`, `load_bench_result`, cache 60 giây) và hàm thuần phẳng hoá `rows`, tách `case` (`partition=year/query=…/cache=cold` → khoá/giá trị; `datanode/kill` → `part0`/`part1`), dựng bảng cho từng bộ.
- `ui.py`: tiện ích Streamlit chung (đọc an toàn → `st.error`, chọn khoảng ngày, dòng tóm tắt nguồn).

## Các trang

| Trang | Nguồn | Nội dung |
|---|---|---|
| `1_Bieu_do_gia.py` | clean `daily_ohlcv`, `intraday_1m` | ba tab: đường đóng cửa nhiều mã; nến + khối lượng (+ MA20) một mã; nến phút 1 ngày, kèm dòng tóm tắt và 10 dòng cuối |
| `2_Thi_truong.py` | curated `market_daily` (cả bảng, ~3 nghìn dòng) | VN-Index (`vnindex_close`, không điều chỉnh), tổng khối lượng, tổng giá trị — ghi rõ XẤP XỈ (giá đã điều chỉnh × khối lượng); chọn khoảng ngày |
| `3_Do_rong_thi_truong.py` | curated `market_daily` | số mã tăng/giảm/đứng giá theo ngày, tỷ lệ tăng/giảm (trục log), đường A/D tích luỹ tính từ đầu khoảng chọn |
| `4_Khoi_ngoai.py` | curated `market_daily.foreign_net_val`; `symbol_daily_features` (chỉ `symbol, trade_date, foreign_net_5d` của MỘT ngày); clean `company_profile` (`symbol, company_name, icb_code`) | ròng toàn sàn theo ngày + luỹ kế (tỷ đồng), báo khoảng có dữ liệu (từ 30/08/2018); top N mã mua/bán ròng theo `foreign_net_5d` tại ngày mới nhất có giá trị. Đơn vị nguồn là đồng (VNDirect `netVal`), hiển thị tỷ đồng. `foreign_net_5d` của ngày t = tổng 5 dòng khối ngoại gần nhất có trade_date < t (không gồm t). Ngành chỉ hiện mã ICB, không tra tên |
| `5_Chat_luong_du_lieu.py` | curated `dq_report` (mọi run) | chọn loại (`dq-intraday-…` nến phút / `dq-tables-…` bảng batch) và run_id (mặc định mới nhất theo `run_ts`); đếm kiểm tra có ngưỡng đạt / không đạt, chỉ đo (threshold null), tham khảo (`__all_data`, `__excl_known_periods` kiểu cũ — không tính vào kết luận); bảng kiểm tra; lịch sử giá trị + ngưỡng của một kiểm tra qua các run |
| `6_Mo_hinh.py` | curated `ml_results` (mọi run) | chọn run_id (mặc định mới nhất; bảng không có run_ts nên xếp theo run_id, vốn chứa thời điểm chạy); bảng Accuracy / F1-macro / AUC theo kịch bản × mô hình × tập (tách từ `model` = `<mô hình>@<tập>`); biểu đồ cột; chênh lệch rò rỉ − sạch; câu kết luận đã chốt (Planning quyết định 18) |
| `7_Benchmark.py` | `benchmarks/results/*.json` | chọn bộ và lần chạy (nhãn "chạy thử"/"chính thức" theo `trial`); storage: số file/dung lượng, đọc nguội/nóng theo phân vùng và raw/clean; scaleout: trung vị ± độ lệch theo W, speedup so với đường lý tưởng; streaming: p50/p95 theo tốc độ, tốc độ đạt được; fault_tolerance: bảng kịch bản. Kèm `notes`, `config`/`env`/`details` trong expander |

Mỗi trang có dòng tóm tắt nguồn (bảng, số dòng, khoảng ngày, run_id) và hiện thông báo khi bảng/thư mục chưa có dữ liệu.

Số dòng bộ kiểm rò rỉ bắt được (`guard` trong JSON của job train) KHÔNG nằm trong `curated/ml_results`, nên trang Mô hình hiện câu kết luận chép nguyên văn kèm ghi chú nguồn, không tính lại từ dữ liệu.

## Kết quả benchmark: `BENCH_RESULTS_DIR`

Thư mục đọc từ biến môi trường `BENCH_RESULTS_DIR`, mặc định `/opt/stocklake/benchmarks/results` (mount chỉ đọc trong container dashboard). Không tồn tại thì dùng `benchmarks/results` của repo (tương đối với thư mục `dashboard/`, để chạy cục bộ). Chỉ đọc file `.json` (cấu trúc của `benchmarks/common.py::write_results`); file hỏng được bỏ qua.

## Nguồn dữ liệu

Biểu đồ giá đọc lớp `clean` (`/data/clean/daily_ohlcv`, `/data/clean/intraday_1m`) bằng `stocklake.common.hdfs.read_parquet_dir`; các trang còn lại đọc `curated` (`/data/curated/{market_daily, symbol_daily_features, ml_results, dq_report}`, không phân vùng) cùng cách đó. `symbol_daily_features` (~945 nghìn dòng) không bao giờ được nạp cả bảng: chỉ đọc vài cột, lọc ngày bằng filter pyarrow khi đọc (container dashboard 1GB RAM / 0,5 CPU). Giá là giá đã điều chỉnh; `bar_ts` lưu UTC và được đổi sang giờ Việt Nam (UTC+7) khi hiển thị. Thiếu dữ liệu thì trang hiện thông báo, không báo lỗi.

Đọc không có khoá: nếu job clean đang thay file phân vùng đúng lúc dashboard đọc, lần đọc có thể lỗi (`FileNotFoundError`, `OSError`, lỗi pyarrow về file thiếu/dở dang). `data._read` bọc lần đọc HDFS bằng `retry_once` (nghỉ 1,5 giây rồi thử lại đúng một lần); lần hai vẫn lỗi thì lỗi được ném ra như trước và trang hiện `st.error`. `st.cache_data` không lưu kết quả khi hàm ném lỗi nên lỗi không bị nhớ 60 giây (chỉ kết quả rỗng bị cache).

Biểu đồ nến dùng `altair` (đi kèm streamlit); nếu không import được thì dùng `st.line_chart` OHLC.

## Chạy

- Trong compose: mở `http://<IP Tailscale của PC>:8501` (cổng bind theo `HOST_BIND`).
- Cục bộ: `streamlit run dashboard/app.py`
