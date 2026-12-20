# Kịch bản buổi bàn giao StockLake

Người dẫn: Hồng Dương. Người nghe: Hùng Dương, Tuyền, Thanh. Thời lượng khoảng 2 giờ, trên PC chung; có thể tách làm 2 buổi: mục 0–1 buổi đầu, mục 2–7 buổi sau.

Sau buổi này, mỗi người phải tự làm được 3 việc:

1. Bật cụm và chạy demo trên PC mà không cần hỏi ai.
2. Giải thích được phần mình phụ trách khi bị hỏi vấn đáp: làm gì, vì sao chọn cách đó, số đo ra sao.
3. Biết mình viết phần nào của báo cáo và slide, và lấy số liệu ở đâu.

Số liệu trong file này lấy từ `docs/ket_qua_bao_cao.md` và Planning (tới quyết định 21, ngày
01/12/2026). Nếu chạy lại mà số khác, tin vào file kết quả mới nhất.

---

## 0. Chuẩn bị trước buổi (người dẫn, khoảng 15 phút)

- [ ] Trên PC: `cd ~/big_data_project && git fetch && git reset --hard origin/develop`
- [ ] `make up` (nếu cụm đang tắt), rồi `make health` phải ra `HEALTH: OK`, đủ 3 DataNode và 3 worker.
- [ ] Mở sẵn các tab trình duyệt (đổi `<HOST_BIND>` thành IP trong `.env` của PC):
  - Dashboard: `http://<HOST_BIND>:8501`
  - HDFS NameNode: `http://<HOST_BIND>:9870`
  - Spark Master: `http://<HOST_BIND>:8080`
- [ ] Mở sẵn trong editor: `README.md`, `docs/Planning.md` (mục 8, các quyết định),
  `docs/ket_qua_bao_cao.md`, thư mục `benchmarks/results/`.
- [ ] Không chạy benchmark hay job Spark nào khác trong lúc họp.
- [ ] Nếu định chạy `make e2e-sample` lúc demo: kiểm tra đang **ngoài giờ giao dịch**. Lệnh này gọi
  VCI khoảng 90 request.
- [ ] Mỗi thành viên mang máy, đã clone repo, checkout `develop`, đọc trước `README.md` và mục 1.1–1.3 của file này.

---

## 1. Bức tranh chung (10 phút, cộng 25 phút cho mục 1.2 và 1.3)

**Nói:**

> Đề tài thu thập, vận chuyển, lưu trữ và phân tích sơ bộ giá chứng khoán Việt Nam. Cụm gồm
> Kafka, Spark 3.5 và HDFS, chạy bằng Docker Compose trên một PC. Phần kỹ thuật đã xong và đạt tiêu
> chí đóng gói. Việc còn lại là báo cáo, slide và luyện demo. Hạn nộp 22/12; từ 21/12 không thêm
> tính năng.

**Chỉ vào sơ đồ trong `README.md`:**

```
nguồn (VCI, VNDirect, Yahoo, FRED, RSS)
   ├─ batch: collector ─────────────────────────► HDFS /data/raw
   └─ stream: collector ─► Kafka ─► Spark Structured Streaming ─► HDFS /data/raw
HDFS /data/raw ─► Spark ETL ─► /data/clean ─► Spark (SQL, DQ, MLlib) ─► /data/curated ─► Streamlit
```

**Bốn con số nên nhớ:**

- **412 mã HOSE và VNINDEX.** Nến ngày từ 2015 (1,05 triệu dòng clean). Nến 1 phút từ 09/2023
  (26,9 triệu dòng).
- **3 lớp dữ liệu.**
  - `raw`: giữ nguyên như nguồn trả về.
  - `clean`: đã chuẩn hoá và khử trùng.
  - `curated`: bảng phân tích, báo cáo DQ, kết quả mô hình.
- **5 bộ benchmark** đã đo chính thức: lưu trữ, mở rộng theo số worker, độ trễ streaming, tắt
  DataNode hoặc worker, kill consumer.
- **21 quyết định đã chốt** trong Planning mục 8. Khi bị hỏi "vì sao làm vậy", câu trả lời gần như
  luôn nằm ở đó.

**Hỏi lại cả nhóm:** dữ liệu streaming đi qua Kafka là dữ liệu gì? Đáp: nến phút lịch sử được
**phát lại** (replay) qua Kafka để giả lập luồng thời gian thực, mỗi lượt có `replay_run_id` riêng.


### 1.1 Hai phần của đề tài: lưu trữ và phân tích

Đề tài có hai phần. Hiện chỉ nhóm trưởng nắm phần lưu trữ, và phần phân tích chủ yếu do Thanh làm,
nên mỗi phần dành riêng một khoảng thời gian: mục 1.2 cho lưu trữ, mục 1.3 cho phân tích. Mỗi mục
có tóm tắt, câu trả lời mẫu và danh sách đọc thêm để tự học sau buổi.

| | Lưu trữ | Phân tích |
|---|---|---|
| Làm gì | Đưa dữ liệu từ nguồn vào HDFS (batch và Kafka), làm sạch thành lớp `clean` | Spark đọc lớp `clean`, tính bảng `curated`, dashboard hiển thị |
| Lệnh | `ingest-*`, `replay`, `stream-*`, `etl-clean*` | `curated`, `market-sql`, `ml` (và `dq`, nằm giữa hai phần) |
| Ai | Hồng Dương (nguồn), Tuyền (Kafka, streaming), Hùng Dương (hạ tầng, HDFS, ETL) | Thanh (DQ: Hồng Dương) |

Chỗ nối hai phần: mỗi bản ghi mang cột **`available_at`**, là thời điểm thông tin đó thật sự có
được. Phần lưu trữ ghi cột này; phần phân tích dựa vào nó để không dùng thông tin "tương lai"
(Planning mục 4.1).

### 1.2 Phần lưu trữ (15 phút)

Dữ liệu đi qua 4 chặng. Vẽ lại sơ đồ ở mục 1 lên bảng rồi đi lần lượt:

1. **Nguồn → collector.**
   - 5 nguồn:
     - VCI: nến ngày, nến 1 phút;
     - VNDirect: dự phòng nến ngày, khối ngoại, hồ sơ công ty;
     - Yahoo và FRED: 10 chuỗi vĩ mô;
     - RSS: tin tức.
   - Collector gọi tối đa 1 request/giây và lưu state, nên bị ngắt thì chạy lại làm tiếp. Gặp
     429/403 thì thoát mã 2, không cố gọi tiếp.
2. **Đường batch: collector ghi thẳng vào HDFS `/data/raw`** (Parquet), giữ nguyên dữ liệu nguồn trả
   về.
   - Tên file theo (nguồn, mã hoặc chuỗi, khoảng ngày). Chạy lại thì ghi đè đúng file đó, nên không
     sinh dòng trùng.
   - Nến phút lịch sử (`intraday_history`) là một file cho mỗi (mã, năm), mỗi tháng một row group,
     để đọc một tháng không phải quét cả năm.
3. **Đường streaming: Kafka → Spark Structured Streaming → `/data/raw`.**
   - Không có nguồn thời gian thực miễn phí, nên nhóm **phát lại** (replay) nến phút lịch sử lên topic
     `intraday_prices` (6 partition, key là mã). Mỗi lượt có `replay_run_id` riêng. Tin RSS đi topic
     `market_news`.
   - Spark đọc Kafka và ghi Parquet vào raw, phân vùng theo ngày.
   - Exactly-once nhờ 3 thứ: checkpoint lưu offset đã đọc, nhật ký `_spark_metadata` của sink, và
     khử trùng theo khoá (`symbol`, `bar_ts`, `source`).
4. **ETL: `/data/raw` → `/data/clean`** (Spark).
   - Chuẩn hoá kiểu và khử trùng.
   - Nến ngày: mỗi (mã, ngày) chọn một nguồn; loại giá không dương và `high < low`; gắn cờ dòng sai
     quan hệ OHLC.
   - Nến phút `intraday_1m`: gộp đường batch và đường streaming; khi trùng ưu tiên history, rồi
     streaming thật, rồi replay. Job chạy tăng dần, chỉ dựng lại tháng có đầu vào thay đổi.
   - Lịch giao dịch suy ra từ VNINDEX.

**HDFS và độ tin cậy:**
- 1 NameNode, 3 DataNode, mỗi khối nhân bản 2 bản (Planning mục 2.4).
- Benchmark tắt một DataNode: kết quả vẫn đúng, chỉ chậm thêm khoảng 60 giây.
- **Phân vùng và small files** là đánh đổi chính của phần lưu trữ (Planning mục 5(a)). Benchmark lưu
  trữ cho thấy phân vùng `year` đọc nhanh hơn `year/symbol` vì cách sau sinh quá nhiều file nhỏ.
- Có bản sao lưu raw và quy trình khôi phục đã kiểm (quyết định 20, 21).

**Câu trả lời mẫu khi bị hỏi "phần lưu trữ làm gì":**

> Collector lấy dữ liệu từ 5 nguồn với 1 request/giây. Dữ liệu batch ghi thẳng vào HDFS; dữ liệu
> streaming đi qua Kafka rồi Spark Structured Streaming ghi vào HDFS với exactly-once. Dữ liệu chia 3
> lớp raw, clean, curated; ETL Spark làm sạch từ raw sang clean. HDFS có 3 DataNode, nhân bản 2,
> và nhóm đã đo cách phân vùng, độ trễ streaming, khả năng chịu lỗi.

**Đọc ở đâu để nắm nhanh** (theo thứ tự, tổng khoảng 45 phút):

| Thứ tự | Đọc | Được gì |
|---|---|---|
| 1 | Mục 1.2 này | Bức tranh chung |
| 2 | `docs/Planning.md`, mục 2.1 (luồng dữ liệu), 2.2 (container, tài nguyên), 2.4 (cấu hình HDFS) | Kiến trúc cụm |
| 3 | `docs/Planning.md`, mục 4.1–4.4 | Quy tắc `available_at`, schema topic Kafka, lớp raw, lớp clean |
| 4 | `docs/Planning.md`, mục 5(a), 5(b) | Phân vùng và small files; cách đo độ trễ end-to-end |
| 5 | `docs/huong_dan_chay.md`, mục 3–5 | Các lệnh theo đúng thứ tự dữ liệu chảy |
| 6 | `jobs/ingest/README.md`, `jobs/streaming/README.md`, `jobs/etl/README.md` | Từng job làm gì, tham số |
| 7 | NameNode UI (`:9870`) → Utilities → Browse `/data/raw`, `/data/clean` | Thấy thư mục, phân vùng, file thật |
| 8 | `docs/ket_qua_bao_cao.md`, mục 1 và 2 | Số dòng từng bảng, kết quả benchmark |
| 9 | Code: `src/stocklake/sources/`, `ingestion/`, `streaming/`, `etl/` | Khi cần trả lời câu hỏi sâu |

### 1.3 Phần phân tích (10 phút)

**Phần phân tích gồm 3 mảng.** Tên đề tài ghi "phân tích **sơ bộ** xu hướng giá", nên phần này cố ý
giữ đơn giản.

1. **Mô tả thị trường bằng Spark SQL.**
   - `make curated` dựng `market_daily`, mỗi phiên một dòng: số mã tăng/giảm/đứng giá, tổng khối
     lượng, tổng giá trị (xấp xỉ), khối ngoại ròng toàn sàn, VNINDEX.
   - `make market-sql` chạy truy vấn theo 4 chủ đề:
     - toàn sàn theo năm;
     - độ rộng (phiên tăng hay giảm áp đảo, phiên "một chiều");
     - thanh khoản theo mã và theo ngành;
     - khối ngoại theo năm và theo mã.
   - Dashboard thể hiện ở 4 trang: Biểu đồ giá, Thị trường, Độ rộng thị trường, Khối ngoại.
2. **Dự đoán xu hướng bằng Spark MLlib.**
   - **Bài toán:** cuối phiên ngày t (15:30), đoán giá sau 5 phiên có cao hơn hôm nay không.
   - **Feature** (`symbol_daily_features`, 945 nghìn dòng): lợi suất 1, 5 và 20 phiên; biến động 20
     ngày; khối lượng so với trung bình 20 ngày; khối ngoại ròng 5 ngày; biến động vĩ mô; lợi suất
     S&P 500.
   - **Mô hình:** Logistic Regression, chia tập theo thời gian (train tới 2023, validation 2024,
     test 2025–2026). So với 2 baseline: luôn đoán lớp đa số, và "giống 5 phiên trước".
   - **Thí nghiệm rò rỉ dữ liệu:** cố ý làm sai theo 3 cách: chia ngẫu nhiên; dùng vĩ mô cùng ngày
     (lúc 15:30 giờ VN số đó chưa có); chuẩn hoá trên cả ba tập.
   - **Bộ kiểm tự động** `ml_leakage_guard` đếm dòng dùng thông tin chưa có lúc dự đoán: kịch bản
     vĩ mô cùng ngày có 942.371 dòng vi phạm, bản sạch có 0.
3. **Chất lượng dữ liệu (DQ).** 5 nhóm kiểm ghi vào `dq_report`. Phần này phân tích trên dữ liệu
   nhưng mục đích là chứng minh phần lưu trữ đúng.

**Kết quả phải nói thật:**
- Mô hình sạch chỉ nhỉnh hơn baseline (AUC 0,54). Dự đoán giá ngắn hạn gần như ngẫu nhiên.
- Giá trị của phần này là **cách làm đúng trên dữ liệu chuỗi thời gian**, không phải độ chính xác:
  không rò rỉ, và rò rỉ được phát hiện tự động.

**Câu trả lời mẫu khi bị hỏi "phần phân tích làm gì":**

> Spark đọc lớp clean để (1) mô tả thị trường bằng Spark SQL: toàn sàn, độ rộng, thanh khoản, khối
> ngoại; (2) thử dự đoán xu hướng 5 phiên bằng MLlib, kèm thí nghiệm rò rỉ dữ liệu và bộ kiểm tự
> động. Kết quả ghi vào bảng curated và hiển thị trên dashboard.

**Đọc ở đâu để nắm nhanh** (theo thứ tự, tổng khoảng 30 phút):

| Thứ tự | Đọc | Được gì |
|---|---|---|
| 1 | Mục 1.3 này | Bức tranh chung |
| 2 | `docs/Planning.md`, mục 4.5 (lớp curated) và mục 5(d) (leakage test) | Có những bảng nào; thiết kế thí nghiệm rò rỉ và lý do |
| 3 | `docs/ket_qua_bao_cao.md`, mục 3 | Bảng kết quả ML, cách đọc kết quả, số của bộ kiểm rò rỉ |
| 4 | `docs/data_dictionary.md`, các bảng `curated.*` | Ý nghĩa từng cột, từng feature |
| 5 | `jobs/analytics/README.md` | Các quyết định chi tiết: chỉ dùng mã có hồ sơ, cắt theo ngày niêm yết HOSE, giá trị giao dịch là xấp xỉ, xử lý bước giá đã biết |
| 6 | Dashboard, trang Thị trường, Độ rộng, Khối ngoại, Mô hình | Nhìn kết quả bằng hình |
| 7 | Code: `src/stocklake/analytics/curated/`, `sql/market.py`, `ml/` | Khi cần trả lời câu hỏi sâu |


---

## 2. Dạo repo (15 phút)

Mở `README.md`, mục "Cấu trúc repo", rồi đi lần lượt:

| Thư mục | Nói gì | Của ai |
|---|---|---|
| `src/stocklake/contracts/` | **Nguồn sự thật** về schema, topic, đường dẫn. Từ điển dữ liệu (`docs/data_dictionary.md`) sinh từ đây bằng `make docs`. Đổi contract phải commit riêng. | chung |
| `src/stocklake/sources/`, `ingestion/` | Gọi nguồn với 1 request/giây, lưu state để chạy tiếp khi bị ngắt | Hồng Dương |
| `src/stocklake/streaming/` | Phát lại vào Kafka, Spark Structured Streaming ghi vào raw | Tuyền |
| `src/stocklake/etl/` | raw → clean | Hùng Dương |
| `src/stocklake/dq/` | Kiểm chất lượng dữ liệu → `curated/dq_report` | Hồng Dương |
| `src/stocklake/analytics/` | Bảng curated, Spark SQL, mô hình | Thanh |
| `jobs/` | Điểm vào của từng job (`spark-submit` hoặc collector) | theo vùng |
| `dashboard/` | Streamlit 7 trang; chỉ đọc curated và kết quả benchmark, không dùng Spark | Thanh |
| `benchmarks/` | Orchestrator chạy trên host; kết quả trong `benchmarks/results/` | Hùng Dương, Tuyền, Thanh |
| `conf/`, `docker/`, `Makefile`, `docker-compose.yml` | Hạ tầng | Hùng Dương |
| `conf/app/dq_notes.yaml` | Các ngoại lệ dữ liệu đã biết, kèm lý do (DQ dùng) | Hồng Dương |
| `tests/unit/` | 978 test; `make test` chạy trong image Spark (khoảng 4–5 phút) | theo vùng |

**Quy ước git** (Planning mục 3.2). Nhắc kỹ vì từ giờ ai cũng sẽ tự commit:

- Làm trên nhánh tách từ `develop`. Xong thì merge `--ff-only` vào `develop`.
- **Không đụng `main`.** Nhóm trưởng tự merge khi nộp.
- Commit message dạng `[Tên] vùng: nội dung`. Mỗi commit chỉ chạm vùng của một người.
- Thay đổi contracts và `pyproject.toml` commit riêng.
- Trước khi push: `make test` và `make e2e-sample` phải qua.
- Planning có ghi: "Sau khi dự án ổn, từng thành viên tự pick commit của mình và sửa thông tin tác
  giả". **Chốt trong buổi này** ai làm, làm lúc nào. Phải làm trước khi merge vào `main`.

**Quy tắc dùng PC chung:**

- Mỗi lúc chỉ chạy một job Spark hoặc một bộ benchmark. Chạy `make health` sau mỗi bộ.
- **Không dừng hay xoá container `portainer`** (cổng 8000, 9443): nó không thuộc dự án.
- Không đổi `HOST_BIND`. Cụm không có xác thực, không được mở ra mạng chung.
- Gọi nguồn ngoài giờ giao dịch, 1 request/giây. Gặp 429/403 (job thoát mã 2) thì **dừng và báo**,
  không chạy lại liên tục.
- `make clean-all CONFIRM=yes` xoá MỌI dữ liệu. Chỉ chạy khi cả nhóm đồng ý; khôi phục theo
  `docs/huong_dan_chay.md`, mục 4, cách A. Bản sao lưu nằm ở `~/backups/stocklake-20261130/` trên PC.

---

## 3. Demo trực tiếp trên PC (20 phút)

Làm đúng thứ tự này. Cũng nên dùng thứ tự này khi demo trước giảng viên.

### 3.1 Cụm đang sống (3 phút)

```bash
make health
```

- Chỉ 12 container, 3 DataNode sống, HDFS không ở safe mode, 3 worker `ALIVE`.
- Mở tab NameNode (9870): mục Datanodes có 3 node. Vào Utilities → Browse `/data`: có 3 lớp
  `raw`, `clean`, `curated`.
- Mở tab Spark Master (8080): có 3 worker. Bộ nhớ và CPU mỗi worker bị giới hạn (Planning mục 2.2).

### 3.2 Đường ống chạy thật (5 phút chạy, nói trong lúc chờ)

```bash
make e2e-sample
```

Lệnh này chạy cả đường ống trên 10 mã mẫu:

1. Tạo topic Kafka.
2. Tải nến ngày và nến phút từ VCI.
3. Phát lại khoảng 11.276 bản tin qua Kafka.
4. Spark Structured Streaming ghi vào raw.
5. Kiểm số bản tin đã gửi bằng số trong raw (`verify-replay ... ok: true`).
6. Dựng clean và chạy DQ nến phút.

Trong lúc chờ (khoảng 5 phút), giải thích:

- **Exactly-once:** Kafka offset + checkpoint + nhật ký `_spark_metadata` của sink + khử trùng theo
  khoá trong watermark. Bằng chứng: benchmark kill consumer ra 0 mất, 0 trùng.
- **Quyết định 21 (mới nhất):** khi khôi phục từ bản sao lưu, đầu ra streaming cũ nằm ở
  `<bảng>/_restored/<id>`. Job streaming tự dừng với lỗi `SinkCheckpointMismatch` nếu checkpoint
  không khớp sink, để tránh trường hợp "chạy được mà không ghi dòng nào".

> Mỗi lần chạy e2e, raw `intraday_prices` tăng thêm 11.276 dòng replay. Điều này bình thường: dòng
> replay không vào clean nến phút.

### 3.3 Số dòng các bảng (1 phút)

```bash
make counts
```

Chỉ vào ba bảng lớn: clean `intraday_1m` 26.921.142 dòng, clean `daily_ohlcv` 1.053.391 dòng, curated
`symbol_daily_features` 945.404 dòng.

### 3.4 Dashboard (10 phút)

Mở `http://<HOST_BIND>:8501` và đi lần lượt 7 trang. Mỗi trang giao người phụ trách nói 1 phút:

| Trang | Nói gì | Người nói |
|---|---|---|
| Biểu đồ giá | Đường đóng cửa, nến ngày kèm khối lượng, nến phút trong ngày | Thanh |
| Thị trường | VN-Index, tổng khối lượng, tổng giá trị (xấp xỉ: giá điều chỉnh × khối lượng) theo ngày, từ `market_daily` | Thanh |
| Độ rộng thị trường | Số mã tăng / giảm / đứng giá, đường A/D tích luỹ | Thanh |
| Khối ngoại | Mua/bán ròng toàn sàn theo ngày và luỹ kế; top mã mua/bán ròng 5 phiên gần nhất | Thanh |
| Chất lượng dữ liệu | Kết quả kiểm theo lần chạy và lịch sử một kiểm; giải thích kiểm có ngưỡng và kiểm tham khảo `__all_data` | Hồng Dương |
| Mô hình | Kịch bản sạch so với rò rỉ, bảng `ml_leakage_guard` | Thanh |
| Benchmark | 5 bộ, số đo chính thức | Hùng Dương, Tuyền |

---

## 4. Kết quả để đưa vào báo cáo (15 phút)

Mở `docs/ket_qua_bao_cao.md` và thư mục `benchmarks/results/` (9 file `summary_*.png`). Mỗi người
đọc to kết luận của phần mình:

| Bộ | Kết luận một câu | File |
|---|---|---|
| Lưu trữ | Phân vùng `year` đọc nhanh hơn `year/symbol` ở mọi truy vấn; truy vấn một mã một năm khi nguội: 7,7 so với 14,8 giây | `summary_storage.png` |
| Mở rộng theo số worker | Dữ liệu ×3: tăng tốc 1,54 lần với 2 worker, 1,98 lần với 3 worker | `summary_scaleout.png` |
| Độ trễ streaming | p95 10,2–12,6 giây ở 500–10.000 msg/giây; ở mức 10.000 đạt 9.933 msg/giây | `summary_streaming.png` |
| Tắt DataNode, worker | Tắt DataNode: kết quả đúng, chậm thêm 61,5 giây (timeout đọc mặc định 60 giây, giữ nguyên và báo cáo như một phát hiện). Tắt worker: chậm thêm 1,8 giây | `summary_fault_tolerance.png` |
| Kill consumer | 0 mất, 0 trùng; nghỉ 16,3 giây, đuổi kịp sau 36,8 giây | `summary_fault_consumer.png` |
| DQ | 18 kiểm có ngưỡng đều đạt; 2 kiểm tham khảo không đạt, có giải thích | `summary_dq.png`, `summary_dq_history_20261129.png` |
| Mô hình | Bản sạch chỉ nhỉnh hơn lớp đa số (AUC 0,54). Rò rỉ "vĩ mô cùng ngày" nhỉnh hơn trên validation nhưng không vượt trên test; bộ kiểm tự động vẫn bắt được 942.371 dòng vi phạm | `summary_ml.png`, `summary_ml_guard.png` |

**Nhấn mạnh:** báo cáo phải nói thật. Mô hình không "dự đoán được thị trường". Giá trị của phần ML là
**phương pháp chống rò rỉ** có kiểm tra tự động, không phải độ chính xác.

---

## 5. Bàn giao theo từng người (20 phút, mỗi người khoảng 6 phút)

Vì nhóm chưa nắm code, phần này do **nhóm trưởng giới thiệu** từng vùng, mở file chính cho người phụ
trách xem. Ở buổi này chưa cần trả lời được 3 câu hỏi kiểm tra: đó là mục tiêu tự học tới 05/12.
Nhóm trưởng hỏi lại vào buổi luyện vấn đáp (16–19/12).

### Hùng Dương: hạ tầng, ETL, benchmark lưu trữ, mở rộng, chịu lỗi

- **Nắm:**
  - Compose 12 container; giới hạn tổng 24,5GB RAM, 14 vCPU (Planning mục 2.2); HDFS replication 2.
  - ETL nến ngày: mỗi (mã, ngày) giữ một nguồn; loại giá không dương và `high < low`; gắn cờ dòng sai
    quan hệ OHLC (quyết định 16).
  - ETL nến phút chạy tăng dần, chỉ dựng lại tháng có đầu vào đổi; `--full` dựng lại theo lô 12 tháng
    để đỉnh bộ nhớ còn khoảng 3,1GB trên 4GB (quyết định 13).
  - Đọc gộp `_restored` theo nhật ký sink (quyết định 21).
- **File chính:**
  - `Makefile`, `docker-compose.yml`, `conf/`
  - `src/stocklake/etl/raw_to_clean/`
  - `benchmarks/storage`, `benchmarks/scaleout`, `benchmarks/fault_tolerance`
- **Báo cáo:** chương kiến trúc và triển khai, các bộ benchmark lưu trữ, mở rộng, chịu lỗi.
- **Câu hỏi kiểm tra:**
  1. Vì sao tắt một DataNode thì job chậm khoảng 60 giây, và nhóm quyết định xử lý thế nào?
  2. Vì sao tăng tốc với 3 worker chỉ đạt 1,98 lần chứ không phải 3 lần?
  3. Vì sao nến phút clean không dựng lại toàn bộ mỗi lần chạy?

### Tuyền: streaming, benchmark streaming, kill consumer

- **Nắm:**
  - Topic `intraday_prices` (6 partition) và `market_news`, tạo bằng `make topics` (Kafka không tự
    tạo topic).
  - Replay từ `raw/intraday_history` lên Kafka theo tốc độ cấu hình.
  - Sink ghi Parquet với checkpoint và `_spark_metadata`; khử trùng trong watermark.
  - `verify-replay` so số bản tin gửi với số bản tin phân biệt trong raw.
  - Guard `SinkCheckpointMismatch` (quyết định 21): sink bỏ qua mọi batch có số không lớn hơn batch
    cuối đã ghi, nên checkpoint mới cộng nhật ký cũ thì "chạy mà ghi 0 dòng".
- **File chính:**
  - `src/stocklake/streaming/`
  - `jobs/streaming/`
  - `benchmarks/streaming`
  - phần consumer trong `benchmarks/fault_tolerance`
- **Báo cáo:** chương luồng streaming, độ trễ end-to-end (cách đo ở Planning mục 5(b)), exactly-once
  và kill consumer.
- **Câu hỏi kiểm tra:**
  1. Kill consumer giữa chừng, vì sao không mất và không trùng bản tin nào?
  2. Độ trễ p95 được đo từ mốc nào tới mốc nào?
  3. Sau khi khôi phục từ bản sao lưu, vì sao không khôi phục luôn `/checkpoints`?

### Thanh: phân tích, mô hình, dashboard, biểu đồ

- **Nắm:**
  - `market_daily` và `symbol_daily_features`: feature chỉ dùng thông tin có trước thời điểm dự đoán
    (`available_at`, Planning mục 4.1); chỉ lấy dữ liệu từ ngày niêm yết HOSE (quyết định 17).
  - Logistic Regression dự đoán close T+5 > close T. Train tới 2023, validation 2024, test
    2025–2026. So với 2 baseline và 3 kịch bản rò rỉ.
  - Bảng `ml_leakage_guard` (quyết định 20).
  - Dashboard đọc curated, không chạy Spark.
- **File chính:**
  - `src/stocklake/analytics/`
  - `jobs/analytics/`
  - `dashboard/`
  - `benchmarks/summary`
- **Báo cáo:** chương phân tích (Spark SQL), mô hình và rò rỉ dữ liệu, dashboard; gom 9 biểu đồ vào
  báo cáo.
- **Câu hỏi kiểm tra:**
  1. Vì sao chia train/validation/test theo thời gian chứ không ngẫu nhiên?
  2. Kịch bản "vĩ mô cùng ngày" rò rỉ ở đâu, và bộ kiểm phát hiện nó bằng cách nào?
  3. AUC 0,54 có nghĩa là gì, và nên viết vào báo cáo thế nào cho trung thực?

### Hồng Dương: nguồn, ingestion, DQ, tài liệu (người dẫn giữ)

- **Tóm tắt cho nhóm:**
  - 5 nguồn (VCI, VNDirect, Yahoo, FRED, RSS), 1 request/giây, có state để chạy tiếp.
  - DQ có 5 nhóm kiểm. Ngưỡng không đổi tuỳ tiện; ngoại lệ ghi có lý do trong `dq_notes.yaml`.
  - Dòng kết luận tính trên bộ loại trừ; dòng `__all_data` chỉ để tham khảo.
- **Báo cáo:** mở đầu, nguồn dữ liệu, thu thập, DQ, kết luận; ghép và soát cả bản cuối.

---

## 6. Việc còn lại và mốc thời gian (10 phút)

**Lịch đề xuất (chốt trong buổi):**

| Mốc | Việc | Ai |
|---|---|---|
| 05/12 | Mỗi người tự đọc hết danh sách "đọc ở đâu" của mục 1.2 và 1.3; ghi câu hỏi gửi nhóm trưởng | cả nhóm |
| 08/12 | Dàn ý báo cáo và slide theo chương ở mục 5 | cả nhóm |
| 12/12 | Bản nháp từng chương | mỗi người phần mình |
| 15/12 | Ghép báo cáo, bản nháp slide | Hồng Dương |
| 16–19/12 | Mỗi người tự chạy demo mục 3 trên PC một lần; luyện vấn đáp bằng các câu hỏi ở mục 5 | cả nhóm |
| 20/12 | Sửa thông tin tác giả commit (theo Planning mục 3.2), nhóm trưởng merge `develop` vào `main` | từng người, Hồng Dương |
| 21–22/12 | Dự phòng, nộp. Không thêm tính năng | |

**Việc nhỏ còn mở** (Planning, "Việc còn mở và rủi ro"). Không việc nào chặn kết quả; ai rảnh thì
nhận:

- Từ điển dữ liệu chưa ghi đơn vị từng chuỗi vĩ mô (`macro_daily.value`). Hồng Dương.
- Test biểu đồ benchmark bị bỏ qua trong `make test` trên PC vì image Spark không có matplotlib. Thanh.
- 3 file ẩn thừa trong `raw/macro_daily/source=yahoo/` (181KB). Xoá cần cả nhóm duyệt.
- Chưa đo thời gian `make build` trên máy sạch; `make market-sql` chưa chạy trong lượt tái lập.
  Hùng Dương, Thanh.
- Nến ngày của VBB, VFG, VNL, SFI chờ nguồn VCI sửa hệ số điều chỉnh (quyết định 13). Chỉ cần nêu
  trong báo cáo.

---

## 7. Phụ lục: tra nhanh khi tự làm

| Tình huống | Làm gì |
|---|---|
| Cần lệnh nào đó | `make help` |
| Cụm tắt hoặc PC khởi động lại | `make up`, rồi `make health` |
| `make health` thiếu worker (vd sau benchmark scale-out) | `make up W=3` |
| Job thoát mã 2 kèm 429/403 | Dừng gọi nguồn đó, báo nhóm, chờ; không chạy lại liên tục |
| Job streaming dừng với `SinkCheckpointMismatch` | Đọc thông báo lỗi; `docs/huong_dan_chay.md` mục 4, Planning quyết định 21. Không tự xoá dữ liệu raw |
| Muốn biết vì sao một thiết kế như vậy | Planning mục 8, tìm theo từ khoá |
| Số liệu cho báo cáo | `docs/ket_qua_bao_cao.md`, `benchmarks/results/` |
| Chạy lại toàn bộ từ đầu | `docs/huong_dan_chay.md` |
| Đổi schema bảng | Sửa `src/stocklake/contracts/`, chạy `make docs`, commit riêng, báo cả nhóm |

**Checklist sau buổi (mỗi người tự đánh dấu):**

- [ ] Tự chạy được `make health` và `make counts` trên PC.
- [ ] Mở được dashboard và nói được trang của mình.
- [ ] Nói lại được câu trả lời mẫu của phần lưu trữ (mục 1.2) và phần phân tích (mục 1.3) bằng lời của mình.
- [ ] Trả lời được 3 câu hỏi kiểm tra của mình.
- [ ] Biết chương báo cáo của mình và hạn 12/12.
- [ ] Biết quy ước commit và quy tắc dùng PC chung.
