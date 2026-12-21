# StockLake — đồ án Công nghệ dữ liệu lớn

Hệ thống thu thập, vận chuyển, lưu trữ và phân tích sơ bộ xu hướng giá chứng khoán Việt Nam trên
Kafka (KRaft) + Spark 3.5 + HDFS, chạy bằng Docker Compose trên một PC. Package Python: `stocklake`.

```
nguồn (VCI, VNDirect, Yahoo, FRED, RSS)
   ├─ batch: collector ───────────────────────────────► HDFS /data/raw
   └─ stream: collector ─► Kafka ─► Spark Structured Streaming ─► HDFS /data/raw
HDFS /data/raw ─► Spark ETL ─► /data/clean ─► Spark (SQL, DQ, MLlib) ─► /data/curated ─► Streamlit
```

- **Dữ liệu:** 412 mã HOSE và VNINDEX. Nến ngày từ 2015 (1,05 triệu dòng clean). Nến 1 phút từ 09/2023 (26,9 triệu dòng). Thêm khối ngoại, hồ sơ công ty, 10 chuỗi vĩ mô và tin tức RSS.
- **Lớp dữ liệu:** `raw` giữ nguyên nguồn, `clean` đã chuẩn hoá và khử trùng, `curated` gồm bảng phân tích, báo cáo DQ và kết quả mô hình. Cột, kiểu, khoá và phân vùng nằm trong [docs/data_dictionary.md](docs/data_dictionary.md), sinh từ `src/stocklake/contracts/`.
- **Phân tích:**
  - Spark SQL tính thị trường, độ rộng, thanh khoản và khối ngoại.
  - Logistic Regression dự đoán tăng/giảm sau 5 phiên, so với hai baseline và ba kịch bản rò rỉ dữ liệu.
  - Bộ kiểm tự động đếm số dòng dùng thông tin chưa có tại thời điểm dự đoán.
- **Benchmark:** 5 bộ: lưu trữ, mở rộng theo số worker, độ trễ streaming, tắt DataNode/worker, kill consumer.

## Bắt đầu

| Việc | Tài liệu |
|---|---|
| Chạy từ đầu trên máy sạch (yêu cầu máy, lệnh `make` theo thứ tự, thời gian ước tính) | [docs/huong_dan_chay.md](docs/huong_dan_chay.md) |
| Số liệu và danh sách biểu đồ cho báo cáo | [docs/ket_qua_bao_cao.md](docs/ket_qua_bao_cao.md) |
| Kiến trúc, contracts, quyết định đã chốt, việc còn mở | [docs/Planning.md](docs/Planning.md) |
| Bảo mật: hiện trạng, rủi ro, cách bật, giới hạn 1 PC | [docs/bao_mat.md](docs/bao_mat.md) |
| Hình kiến trúc và hình triển khai (1 PC, 12 container) | [docs/figures/kien_truc.svg](docs/figures/kien_truc.svg), [docs/figures/trien_khai.svg](docs/figures/trien_khai.svg) |
| Từ điển dữ liệu 3 lớp | [docs/data_dictionary.md](docs/data_dictionary.md) |
| Mẫu dữ liệu thô (3.6MB) kèm nguồn và đường dẫn HDFS gốc | [data_sample/README.md](data_sample/README.md) |
| Cách chạy từng bộ benchmark | `benchmarks/<bộ>/README.md` |

Lệnh ngắn nhất để kiểm cụm trên PC (cần `.env`, xem hướng dẫn):

```bash
make build && make up && make health && make e2e-sample
```

`make help` liệt kê mọi target.

## Cấu trúc repo

| Thư mục | Nội dung |
|---|---|
| `src/stocklake/` | `contracts` (schema, topic, đường dẫn), `common`, `sources`, `ingestion`, `streaming`, `etl`, `dq`, `analytics` |
| `jobs/` | Entry point của từng job (collector hoặc `spark-submit`) |
| `dashboard/` | Streamlit, 7 trang; chỉ đọc curated và kết quả benchmark, không dùng Spark |
| `benchmarks/` | Orchestrator chạy trên host, kết quả và biểu đồ trong `benchmarks/results/` |
| `conf/`, `docker/` | Cấu hình Hadoop, Spark, Kafka, ứng dụng; Dockerfile của 3 image |
| `tests/unit/` | Test đơn vị (gồm test đánh dấu `spark`) |
| `data_sample/` | Vài file raw lấy từ HDFS để xem dữ liệu không cần cụm |

## Unit test trên máy bất kỳ

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/pytest tests/unit -m "not spark"
.venv/bin/ruff check . && .venv/bin/ruff format --check .
```

- Test đánh dấu `spark` cần Java và `pyspark`. Trên PC, `make test` chạy toàn bộ trong image Spark.
- Test biểu đồ benchmark cần matplotlib và pandas (nhóm `dashboard`), nên trong image Spark chúng được bỏ qua.

## Nhóm

| Thành viên | Vùng |
|---|---|
| Hồng Dương (nhóm trưởng) | nguồn, ingestion, DQ, tài liệu |
| Hùng Dương | hạ tầng (compose, Makefile, cấu hình), ETL, benchmark storage / scale-out / chịu lỗi |
| Tuyền | streaming, benchmark streaming, kill consumer |
| Thanh | analytics, ML, dashboard, biểu đồ tổng hợp |
