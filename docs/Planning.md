# Implementation Plan — Đồ án môn học Công nghệ dữ liệu lớn

**Đề tài:** Hệ thống dữ liệu lớn Kafka–Spark–HDFS thu thập, truyền tải và lưu trữ dữ liệu thị trường chứng khoán Việt Nam, ứng dụng phân tích sơ bộ xu hướng giá.

- **Nhóm:** Hồng Dương (nhóm trưởng), Hùng Dương (quản lý PC), Tuyền, Thanh
- **Thời gian:** 22/11/2026 → hạn nộp dự kiến 22/12/2026
- **Repo:** `git@github.com:hongduong/big_data_project.git`
- **Nơi chạy:** 1 PC chung Ubuntu native (Ryzen 7 3800X, 32GB RAM), truy cập qua SSH
- **Trạng thái:** kế hoạch đã duyệt 24/11/2026. Bắt đầu Lát 0 từ 24/11. Prompt gốc (do Hùng Dương soạn) lưu ở `Planning_prompt_goc.md`.

Thay đổi so với prompt gốc: bỏ thư viện vnstock (mục 0), 3 DataNode thay vì 2, bảng tài nguyên mới có chỗ cho Spark driver, quy ước git đơn giản hơn (nhánh `develop`, không PR), phạm vi chia bắt buộc / mở rộng.

---

## 0. Kết quả thử nguồn dữ liệu (22/11/2026)

Thử trên máy Mac, không có tài khoản nào, với các mã FPT, VNM, VCB và VNINDEX.

### 0.1 vnstock không dùng được

- Gói `vnstock`, `vnstock3` và `vnai` đều không còn cài được từ PyPI (trang chỉ mục trả 404 hoặc không có bản nào).
- Bản 3.5.0 cài từ GitHub chính thức thì import lỗi vì bắt buộc cần gói `vnai`, mà `vnai` không còn trên PyPI.
- Bản 6 yêu cầu tự đăng ký tài khoản với từng nguồn (SSI, DNSE, TCBS, FHSC). Chưa thử vì bước dưới đã đủ.

**Quyết định:** collector gọi thẳng các endpoint JSON công khai mà vnstock 3.x từng dùng, chỉ cần thư viện `requests`. Không phụ thuộc vnstock.

### 0.2 Các nguồn đã gọi được (không cần tài khoản)

| Dữ liệu | Nguồn | Kết quả đo được |
|---|---|---|
| Nến ngày | VCI (`trading.vietcap.com.vn`) | Lùi tới ngày niêm yết: FPT 12/2006, VNM 01/2006, VCB 06/2009, VNINDEX 01/2004. Giá **đã điều chỉnh**, đơn vị đồng. 0,3–1 giây/request |
| Nến ngày | VNDirect finfo (`api-finfo.vndirect.com.vn`) | Từ 02/01/2013. Có **cả giá gốc lẫn giá điều chỉnh** (`close`, `adClose`), đơn vị nghìn đồng |
| Nến ngày | KBS (`kbbuddywts.kbsec.com.vn`) | Chỉ khoảng 10 năm gần nhất (FPT từ 09/2016), giá điều chỉnh |
| Nến 1 phút | VCI | Lùi tới **11/09/2023**, khoảng 178.000 dòng/mã, 30.000 dòng mỗi request (6–7 request/mã) |
| Nến 1 phút | VNDirect dchart | FPT từ 11/2021 nhưng chỉ 35.000 dòng, thưa hơn VCI |
| Nến 1 phút | KBS | Khoảng 3 tháng gần nhất (14.460 dòng) |
| Khối ngoại theo mã, theo ngày | VNDirect finfo `foreigns` | Từ **30/08/2018**, có cả mã `VNINDEX` (toàn sàn). Trả về mua/bán/ròng theo khối lượng và giá trị |
| Khối ngoại theo mã, theo ngày | CafeF (endpoint JSON) | Có dữ liệu 2007, 2010, 2015. Mỗi request tối đa 30 dòng và cửa sổ khoảng 1 năm, nên chậm khi lấy nhiều mã |
| Danh sách mã | VCI `getAll`, VNDirect `stocks` | HOSE 412 mã, HNX 299, UPCOM 808 |
| Sự kiện doanh nghiệp | VNDirect finfo `events` | FPT có 148 sự kiện, có `disclosureDate` |
| Tin tức RSS | CafeF, Vietstock, VnExpress | Cả 3 trả về 20–60 tin, có `pubDate` |
| Vĩ mô thế giới | yfinance | `^TNX`, `DX-Y.NYB`, `BZ=F`, `^GSPC`, `^VIX`, `VND=X` đều có từ 01/2015 (~2.990 dòng mỗi chuỗi) |
| Vĩ mô thế giới | FRED `fredgraph.csv` | Lấy được DGS10 không cần khoá API. Lần thử đầu bị timeout 30 giây, lần hai được |

### 0.3 Giá điều chỉnh

Ngày 05/01/2015, FPT: VCI trả 6.489,7 đồng; VNDirect trả `adClose` 6,49 (nghìn đồng) và `close` gốc 47,8. Hai nguồn khớp nhau về giá điều chỉnh. CafeF cho giá điều chỉnh 7,86 ngày 30/12/2015, tức cách điều chỉnh của CafeF khác hai nguồn kia; đây là dữ liệu thật cho kiểm tra đối chiếu chéo. Giá điều chỉnh của VCI được nguồn nhân lại toàn bộ lịch sử khi mã có sự kiện (xử lý ở quyết định 13, mục 8).

### 0.4 Tốc độ và giới hạn

- 40 request liên tiếp tới VCI (1,9 giây) và VNDirect (0,5 giây) đều trả 200, không bị chặn.
- **Chưa thử ở quy mô đầy đủ khi viết mục này** (số đo thật với 412 mã ở cuối mục). Collector tự giới hạn tốc độ gọi mỗi nguồn và có retry + backoff: job tải nến phút và job tải nến ngày mặc định 1 request/giây (từ 28/11/2026; trước đó job nến ngày là 2); client dùng lẻ ngoài hai job này mặc định 2 request/giây.
- Ước tính tải đầy đủ: nến ngày 412 mã ≈ 412 request; nến phút 412 mã ≈ 2.900 request (khoảng 30–60 phút); khối ngoại VNDirect ≈ 1.000 request.
- **Số đo thật với 412 mã HOSE (24–28/11/2026):**
  - Nến phút, đợt 2 (382 mã ngoài VN30): 22.004.598 dòng, 1.491 file, 482,2MB (chưa nhân bản), 956 request ở 1 request/giây, khoảng 18 phút, không lỗi, không 429/403. Trung bình mã ngoài VN30 khoảng 57.600 dòng, 2,5 request; mã ở giữa khoảng 38.000 dòng.
  - Bảng `raw/intraday_history` sau đợt 2: 412 mã, 26.833.717 dòng, 1.607 file, 585,3MB (1,17GB sau nhân bản).
  - Nến ngày: tải thêm 382 mã từ VCI, 1.528 request (một request mỗi mã mỗi năm), 350.577 dòng; `clean/daily_ohlcv` 379.762 dòng, 414 mã (gồm VNINDEX).
  - Đợt A ngày 29/11/2026 (mục 8, quyết định 14): nến ngày VCI từ 2015 3.717 request, nến ngày VNDirect cho VN30 360, vĩ mô 13, hồ sơ 2, khối ngoại 1.152; tổng 5.244 request, không lần nào bị 429/403.

### 0.5 Rủi ro còn lại của nguồn

- Đây là endpoint nội bộ của web các công ty chứng khoán, không phải API có cam kết. Có thể đổi hoặc chặn bất cứ lúc nào. Giảm rủi ro bằng chuỗi nguồn dự phòng và tải toàn bộ lịch sử sớm (lát cắt 2), lưu ở lớp `raw`.
- Dữ liệu chỉ dùng cho học tập, không phân phối lại.

---

## 1. Phạm vi

### 1.1 Bắt buộc

| Nhóm | Nội dung | Quy mô ước tính |
|---|---|---|
| Batch — giá ngày | 412 mã HOSE + VNINDEX, VN30 từ 2015. Chính: VCI. Dự phòng và đối chiếu: VNDirect | ~1,1 triệu dòng |
| Batch — khối ngoại | Theo mã và toàn sàn từ 30/08/2018 (VNDirect). Riêng VNINDEX và rổ VN30 lấy thêm 2015–2018 từ CafeF | ~0,9 triệu dòng |
| Batch — hồ sơ | Danh sách mã, sàn, ngành, ngày niêm yết (VCI, VNDirect) | ~1.500 dòng |
| Batch — vĩ mô | US 10Y, DXY, Brent, S&P 500, VIX, USD/VND từ 2015 (yfinance; FRED để đối chiếu) | ~18.000 dòng |
| Streaming — giá phút | Topic `intraday_prices`. Lịch sử 1 phút từ 09/2023 (VCI) tải batch vào `raw/intraday_history`, Replay Simulator đọc bảng này và phát lại từng phần qua Kafka; trong giờ giao dịch có collector lấy nến phút mới | Tải theo 2 đợt: **đợt 1 rổ VN30** (~5 triệu dòng, ~200 request) là mức tối thiểu; **đợt 2 phần còn lại của 412 mã** (tổng ~60–70 triệu dòng) chỉ chạy khi đợt 1 ổn |
| Streaming — tin tức | Topic `market_news` từ 3 RSS. Chỉ thu và lưu, không phân tích nội dung | vài trăm tin/ngày |
| Chất lượng dữ liệu | 5 nhóm: Completeness, Uniqueness, Validity, bước nhảy giá bất thường, đối chiếu chéo VCI ↔ VNDirect | — |
| Phân tích | Spark SQL (toàn sàn, độ rộng, thanh khoản, khối ngoại); Logistic Regression T+5 + leakage test; Streamlit | — |
| Benchmark | Storage, Streaming, Fault tolerance, Scale-out, tổng hợp DQ/ML | — |

Hai thay đổi so với bảng đề xuất trước nhờ kết quả mục 0: đối chiếu chéo lên phần bắt buộc (VNDirect có API JSON, không phải scrape), và scale-out lên phần bắt buộc (dữ liệu phút thật đã đủ lớn).

### 1.2 Mở rộng (chỉ làm khi phần bắt buộc xong)

- HNX và UPCOM (thêm ~1.100 mã).
- Khối ngoại 2015–2018 cho toàn bộ mã qua CafeF.
- Lịch sự kiện: sự kiện doanh nghiệp (VNDirect `events`), đáo hạn phái sinh, cơ cấu ETF, họp Fed.
- CafeF làm nguồn đối chiếu thứ ba.
- Phân tích nội dung tin tức; thêm mô hình ngoài Logistic Regression.

---

## 2. Kiến trúc và phân bổ tài nguyên

### 2.1 Luồng dữ liệu

Hình đã vẽ (20/12/2026, V11): [figures/kien_truc.svg](figures/kien_truc.svg) (luồng dữ liệu, công nghệ ở từng tầng) và [figures/trien_khai.svg](figures/trien_khai.svg) (1 PC, 12 container, tài nguyên). Sơ đồ mermaid dưới đây là bản lập kế hoạch ban đầu: nguồn bảng HTML CafeF và KBS CHƯA làm (hình ghi "chưa làm"); sinh lại hình bằng `python3 docs/figures/ve_hinh.py docs/figures`.

```mermaid
flowchart LR
  subgraph Nguon[Nguồn]
    A1[VCI / VNDirect / KBS]
    A2[CafeF]
    A3[yfinance / FRED]
    A4[RSS x3]
  end
  subgraph Collector[Collector container]
    B1[Batch collectors<br/>gồm lịch sử nến phút]
    B2[Intraday producer]
    B3[Replay simulator]
    B4[RSS producer]
  end
  K[(Kafka KRaft\nintraday_prices\nmarket_news)]
  subgraph Spark[Spark 3.5 standalone]
    S1[Structured Streaming]
    S2[Batch ETL + Compaction]
    S3[DQ engine]
    S4[SQL + MLlib]
  end
  subgraph HDFS[HDFS: 1 NameNode + 3 DataNode]
    H1[/data/raw/]
    H2[/data/clean/]
    H3[/data/curated/]
    H4[/checkpoints/]
  end
  UI[Streamlit]
  A1 & A2 & A3 --> B1
  A1 --> B2
  A4 --> B4
  B1 -->|Parquet qua WebHDFS, gồm raw/intraday_history| H1
  H1 -->|WebHDFS: đọc intraday_history| B3
  B2 & B3 & B4 --> K --> S1 --> H1
  S1 -.-> H4
  H1 --> S2 --> H2 --> S3
  H2 --> S4 --> H3
  S3 --> H3
  H3 -->|WebHDFS| UI
```

### 2.2 Container và tài nguyên

Ngân sách: ≤ 26GB RAM, ≤ 14 vCPU. Tổng dùng: **24,5GB / 14 vCPU** (spark-driver nâng từ 2GB / 1 CPU lên 3GB / 2 CPU ngày 24/11/2026 sau số đo Lát 1).

| Container | Số lượng | `mem_limit` | `cpus` | JVM heap / cấu hình |
|---|---|---|---|---|
| Kafka (KRaft, 1 broker kiêm controller) | 1 | 2GB | 2 | `KAFKA_HEAP_OPTS=-Xms1g -Xmx1g` |
| HDFS NameNode | 1 | 1,5GB | 1 | `HDFS_NAMENODE_OPTS=-Xmx1g` |
| HDFS DataNode | 3 | 1GB | 0,5 | `HDFS_DATANODE_OPTS=-Xmx512m` |
| Spark Master | 1 | 1GB | 0,5 | `SPARK_DAEMON_MEMORY=512m` |
| Spark Worker | 3 | 4GB | 2 | `SPARK_WORKER_CORES=2`, `SPARK_WORKER_MEMORY=3g`, `spark.executor.memory=3g` |
| Spark driver (streaming / batch) | 1 | 3GB | 2 | `spark.driver.memory=1400m` |
| Collector / Scheduler | 1 | 1GB | 0,5 | Python |
| Streamlit | 1 | 1GB | 0,5 | Python |

**Số đo thật bằng `docker stats` trên PC (24/11/2026, 3 worker):**

| Container | Giới hạn | Lúc rỗi | Khi chạy job thử |
|---|---|---|---|
| Kafka | 2GB | 315MB (15%) | 315MB (15%) |
| NameNode | 1,5GB | 433MB (28%) | 435MB (28%) |
| DataNode 1 / 2 / 3 | 1GB mỗi node | 314 / 321 / 316MB (~31%) | 340 / 354 / 340MB (~34%) |
| Spark Master | 1GB | 251MB (25%) | 253MB (25%) |
| Spark Worker 1 / 2 / 3 | 4GB mỗi worker | 229 / 199 / 203MB (~5%) | 2,55 / 2,06 / 1,86GB (64% / 51% / 47%) |
| Spark driver | 2GB | 2MB (chưa có job) | 579MB (28%) |
| Collector | 1GB | 1MB | 1MB |
| Streamlit | 1GB | 54MB (5%) | 53MB (5%) |

- Job thử: PySpark sinh 30 triệu dòng, sắp xếp, ghi Parquet lên HDFS (2,3GB), gom nhóm rồi đọc lại; chạy 68 giây trên cả 3 executor. Không container nào bị OOM kill.
- Host: RAM thực tế 31.013MB. Lúc rỗi còn `available` 23.190MB; thấp nhất khi chạy job là 16.454MB.
- Tổng giới hạn (lúc đo là 23,5GB, nay 24,5GB) chỉ là trần; mức dùng thật lúc rỗi khoảng 3GB, khi chạy job thử khoảng 9GB.
- **Chưa đo:** job có Python UDF hoặc pandas (tiến trình Python nằm ngoài heap 3GB của executor) và collector khi tải dữ liệu thật (Lát 2).

**Số đo Lát 1: streaming chạy song song batch (24/11/2026, dữ liệu mẫu, 3 worker).** Job streaming `intraday_to_raw` (processingTime 10 giây, `spark.cores.max=2`) chạy liên tục; cùng lúc phát lại 11.259 bản tin (5 ngày, 2.000 msg/giây) và gửi hai job `daily_raw_to_clean`, `intraday_raw_to_clean`. `docker stats` lấy mẫu khoảng 6 giây một lần (42 mẫu trong 4 phút, nên có thể lỡ đỉnh ngắn).

| Container | Giới hạn | Trung vị | Đỉnh | CPU đỉnh |
|---|---|---|---|---|
| Spark Worker 1 / 2 / 3 | 4GB mỗi worker | 282 / 285 / 492MB | 911 / 891 / 983MB (~24%) | 205% / 196% / 213% |
| Spark driver (3 driver cùng lúc) | 2GB | 455MB | 1.562MB (76%) | 105% |
| Kafka | 2GB | 745MB | 754MB | 12% |
| NameNode | 1,5GB | 555MB | 556MB | 7% |
| DataNode 1 / 2 / 3 | 1GB mỗi node | 377 / 411 / 402MB | 388 / 415 / 404MB | ≤ 5% |
| Spark Master | 1GB | 271MB | 276MB | 6% |
| Collector (đang replay) | 1GB | 2MB | 34MB | 15% |
| Streamlit | 1GB | 53MB | 64MB | 19% |

- Chia core trên master: streaming 2 core (1 executor, worker3); `daily_raw_to_clean` lấy 4 core còn lại (worker1, worker2); `intraday_raw_to_clean` ở trạng thái WAITING khoảng 35 giây cho tới khi job daily xong rồi mới nhận 4 core. Hai job batch không chạy song song với nhau vì job batch không đặt `spark.cores.max`.
- Host `available` thấp nhất 18.713MB. Không container nào bị OOM kill hay khởi động lại; log worker/master không có executor bị mất.
- Đánh giá: worker còn dư nhiều (đỉnh < 1GB / 4GB với dữ liệu mẫu). Driver là chỗ chật: mỗi spark-submit là một JVM `-Xmx1400m` trong cùng container 2GB và 1 CPU; ba driver cùng lúc đã lên 1,56GB và dùng hết 1 CPU (batch đầu tiên của streaming mất 23 giây cho 11.259 dòng). Không nên chạy quá 3 driver cùng lúc trong `spark-driver`.
- **Sau số đo này** container `spark-driver` được nâng lên 3GB / 2 CPU. Các số ở bảng trên đo với giới hạn cũ 2GB / 1 CPU; số đo lại với giới hạn mới ở bảng Lát 2 ngay dưới.
- Latency đầu-cuối của lần phát lại này (commit của batch − `produced_ts`): p50 28,1 giây, p95 30,7 giây; gồm thời gian chờ trigger 10 giây và batch 23 giây khi tranh CPU với hai job batch.

**Số đo Lát 2: 3 driver cùng lúc với giới hạn mới (24/11/2026, driver 3GB / 2 CPU, dữ liệu VN30 thật, 3 worker).** Job streaming `intraday_to_raw` (processingTime 10 giây, `spark.cores.max=2`) chạy liên tục; cùng lúc phát lại 130.269 bản tin VN30 (20 ngày, 2.000 msg/giây), gửi `intraday_raw_to_clean` (đọc ~5,0 triệu dòng raw, ghi 4,83 triệu dòng clean) rồi `daily_raw_to_clean`. Chạy 2 lần; số dưới là lần 2 (lần 1: driver đỉnh 1.650MiB, worker đỉnh 2.380 / 1.726 / 1.839MiB, host `available` thấp nhất 15.021MB; xem ghi chú cuối). `docker stats` khoảng 7 giây một lần (24 mẫu / 163 giây).

| Container | Giới hạn | Trung vị | Đỉnh | CPU đỉnh |
|---|---|---|---|---|
| Spark Worker 1 / 2 / 3 | 4GB mỗi worker | 319 / 313 / 1.349MiB | 2.121 / 1.938 / 1.464MiB (≤ 53%) | 203% / 206% / 199% |
| Spark driver (3 driver cùng lúc) | 3GB | 697MiB | 1.704MiB (55%) | 209% |
| Kafka | 2GB | 922MiB | 924MiB | 16% |
| NameNode | 1,5GB | 581MiB | 589MiB | 72% |
| DataNode 1 / 2 / 3 | 1GB mỗi node | 446 / 448 / 434MiB | 450 / 454 / 440MiB | ≤ 14% |
| Spark Master | 1GB | 305MiB | 308MiB | 18% |
| Collector (đang replay) | 1GB | 317MiB | 442MiB | 52% |
| Streamlit | 1GB | 227MiB | 237MiB | 19% |

- JSON của master xác nhận 3 app cùng lúc: streaming 2 core (worker3), `intraday_raw_to_clean` 4 core (worker1, 2), `daily_raw_to_clean` WAITING ~35 giây rồi mới nhận 4 core (job batch vẫn không đặt `spark.cores.max`, như Lát 1).
- Host `available` thấp nhất 14.844MB. Không container nào bị OOM kill hay khởi động lại. Driver đạt 2 CPU (đúng trần) nhưng RAM còn dư 45%; worker với job ~5 triệu dòng mới tới ~2,1GB / 4GB, chưa chạm trần.
- Latency đầu-cuối của lần phát lại này: p50 7,2 giây, p95 16,9 giây (lần 1: 7,2 / 17,8 giây); batch đầu 13,8 giây (khởi động executor), các batch sau 0,7–2,2 giây. Replay đạt ~1.450 msg/giây thay vì 2.000 vì collector (0,5 CPU) vừa đọc WebHDFS vừa gửi.
- Lần 1 chạy `intraday_dq` thay `daily_raw_to_clean` và job DQ **lỗi** `FileNotFoundException` vì đọc `clean/intraday_1m` đúng lúc `intraday_raw_to_clean` ghi đè phân vùng: không chạy DQ (hay job đọc `clean`) song song với job ghi lại chính bảng đó. Từ 24/11/2026 hai job phối hợp qua khoá trên HDFS (mục 8, quyết định 6) nên chạy cùng lúc được.
- Job streaming đặt `spark.cores.max=2` để không chiếm hết executor của job batch.
- Khi chạy benchmark scale-out và storage thì dừng job streaming.
- Dùng Compose `profiles` (`w1`, `w2`, `w3`) để bật 1, 2, 3 worker.

**Số đo dashboard Streamlit với bảng nến phút 412 mã (28/11/2026, giới hạn container 1GB).**

| Việc | Trước khi sửa | Sau khi sửa |
|---|---|---|
| Nạp nến phút một mã | 12–18 giây | 0,2–0,6 giây (một mã một ngày) |
| Tải trang biểu đồ giá (lạnh) | 12,7 giây | 2,6 giây |
| Trang chủ | — | 5,3 giây |
| Đổi mã ở tab nến phút | — | 1,1 giây |
| Bộ nhớ container | khoảng 790MB sau một phiên | đỉnh khoảng 390MB |

Cách sửa ở mục 8, quyết định 12.

### 2.3 Image, cổng, volume

| Thành phần | Image (amd64) | Cổng host | Volume |
|---|---|---|---|
| Kafka | `apache/kafka` 3.9.x | 9094 | `kafka_data` |
| NameNode | `apache/hadoop` 3.3.6 | 9870 (UI + WebHDFS), 8020 | `nn_data` |
| DataNode 1–3 | `apache/hadoop` 3.3.6 | 9864–9866 | `dn1_data`, `dn2_data`, `dn3_data` |
| Spark Master | image `spark` tự build (xem dưới) | 8080, 7077 | — |
| Spark Worker 1–3 | image `spark` tự build | 8081–8083 | — |
| Spark driver | image `spark` tự build | 4040 | — |
| Collector | image tự build từ `python:3.11-slim` + `stocklake[collector]` | — | `collector_state` |
| Streamlit | image tự build từ `python:3.11-slim` + `stocklake[dashboard]` | 8501 | — |

Image `spark` build từ `apache/spark` 3.5.x, cài thêm `stocklake[spark]` và chép `jobs/`. Master, worker và driver dùng chung image này để executor thấy cùng một bản code.

**Tag đã chốt (pull và chạy được trên PC 24/11/2026), ghim trong `.env.example` và `docker-compose.yml`:**

| Image | Tag | Ghi chú |
|---|---|---|
| Spark | `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu` | Java 17, Python 3.10.12 cho cả driver và executor |
| Kafka | `apache/kafka:3.9.2` | Java 21 |
| Hadoop | `apache/hadoop:3.3.6` | Java 8 |
| Python | `python:3.11-slim` | Collector và Streamlit chạy Python 3.11 |

Bốn jar của `spark-sql-kafka-0-10_2.12:3.5.9` được tải sẵn vào image `spark` lúc build, nên lúc gửi job không cần Internet. Đổi phiên bản Spark thì phải đổi theo.

Image `spark` dùng Python 3.10 còn collector và Streamlit dùng 3.11; vì vậy `pyproject.toml` đặt `requires-python >= 3.10`.

### 2.4 Cấu hình HDFS đã chỉnh

| Tham số | Giá trị | Mặc định | Lý do |
|---|---|---|---|
| `dfs.replication` | 2 | 3 | Theo đề bài |
| Số DataNode | 3 | — | Khi 1 node chết, NameNode còn node thứ ba để tự nhân bản lại |
| `dfs.namenode.heartbeat.recheck-interval` | 15000 ms | 300000 ms | Rút thời gian phát hiện node chết |
| `dfs.heartbeat.interval` | 1 s | 3 s | Như trên |

Thời gian NameNode coi một DataNode là chết = 2 × recheck + 10 × heartbeat = **40 giây** (mặc định 630 giây). Báo cáo phải ghi rõ đây là giá trị đã chỉnh cho bài đo.

### 2.5 Giới hạn đã biết

- **Kafka 1 broker:** không có chịu lỗi ở tầng broker. Bài đo fault tolerance chỉ kill phía consumer (job Spark Streaming).
- **Một máy vật lý:** mọi container dùng chung CPU, RAM và một ổ NVMe. Kết quả scale-out và chịu lỗi là minh hoạ cơ chế, không đại diện cho cụm nhiều máy.
- **3 DataNode chung một ổ đĩa:** nhân bản không tăng độ bền dữ liệu thật.

---

## 3. Cấu trúc repo và quy ước git

### 3.1 Cây thư mục và vùng sở hữu

Sơ đồ duyệt: `repo_structure.html` (duyệt 24/11/2026). Tên package `stocklake`.

```
big_data_project/
├── docker-compose.yml          # Hùng Dương — profiles w1, w2, w3
├── Makefile                    # Hùng Dương
├── pyproject.toml              # Hùng Dương — 1 package; nhóm phụ thuộc spark, collector, dashboard, dev
├── .env.example                # Hùng Dương
├── docker/                     # Hùng Dương — build context là gốc repo
│   ├── spark/Dockerfile        #   master, worker, driver; cài stocklake[spark]
│   ├── collector/Dockerfile    #   cài stocklake[collector]
│   └── dashboard/Dockerfile    #   cài stocklake[dashboard]
├── conf/                       # Hùng Dương
│   ├── hadoop/                 #   core-site.xml, hdfs-site.xml
│   ├── kafka/                  #   cấu hình KRaft, script tạo topic
│   ├── spark/                  #   spark-defaults.conf
│   └── app/                    #   danh sách mã, nguồn, tốc độ gọi (YAML)
├── src/stocklake/              # toàn bộ logic, cài bằng pip
│   ├── contracts/              # dùng chung — sửa phải báo cả nhóm
│   │   ├── schemas.py          #   schema trung lập, Python thuần, cho mọi bảng và topic
│   │   ├── convert.py          #   to_spark(), to_arrow(); import pyspark/pyarrow bên trong hàm
│   │   ├── topics.py
│   │   ├── paths.py            #   đường dẫn HDFS 3 lớp
│   │   └── available_at.py     #   quy tắc mục 4.1
│   ├── common/                 # Hùng Dương
│   │   └── config.py, spark.py, hdfs.py, logging.py,
│   │       http.py             #   retry, backoff, giới hạn tốc độ dùng chung
│   ├── sources/                # Hồng Dương — client gọi nguồn + phân tích kết quả
│   │   └── vci, vndirect, kbs, cafef, yahoo, fred, rss
│   ├── ingestion/              # Hồng Dương
│   │   ├── framework/          #   base collector, fallback, state idempotent
│   │   └── collectors/         #   collector batch: nến ngày, khối ngoại, hồ sơ, vĩ mô, lịch sử nến phút
│   ├── streaming/              # Tuyền
│   │   ├── producers/          #   intraday, rss (gọi nguồn qua sources), replay (đọc raw/intraday_history)
│   │   └── sinks/              #   Kafka → raw
│   ├── etl/                    # Hùng Dương
│   │   └── raw_to_clean/       #   cũng là bước compaction (mục 5(a))
│   ├── dq/                     # Hồng Dương
│   │   ├── checks/             #   5 nhóm kiểm tra
│   │   └── report.py
│   └── analytics/              # Thanh
│       ├── curated/            #   bảng tổng hợp, bảng feature
│       ├── sql/
│       └── ml/                 #   baseline, leakage test
├── jobs/                       # điểm vào mỏng; chủ theo module tương ứng
│   ├── ingest/                 # Hồng Dương
│   ├── streaming/              # Tuyền
│   ├── etl/                    # Hùng Dương
│   ├── dq/                     # Hồng Dương
│   └── analytics/              # Thanh
├── dashboard/                  # Thanh — app.py, pages/
├── benchmarks/
│   ├── storage/                # Hùng Dương
│   ├── scaleout/               # Hùng Dương
│   ├── fault_tolerance/        # Hùng Dương (DataNode, Worker), Tuyền (consumer)
│   ├── streaming/              # Tuyền
│   ├── summary/                # Thanh
│   └── results/                # CSV/JSON/PNG, có commit
├── tests/
│   ├── unit/                   # không cần cụm; test dùng Spark local đánh dấu `spark`
│   ├── integration/            # cần cụm, chạy trên PC
│   └── fixtures/               # mẫu JSON thật của từng nguồn
├── docs/                       # cả nhóm — Planning.md, runbook.md, adr/ (mức tối thiểu)
│   └── data_dictionary.md      #   sinh từ schema trung lập bằng `make docs`
└── .github/workflows/ci.yml    # tuỳ chọn, mức tối thiểu: ruff + pytest không cần Spark
```

Nguyên tắc:

- **Một package cài được.** Collector, Spark driver, executor, dashboard và test đều import cùng một bản `stocklake`. Wheel được cài sẵn vào cả 3 image.
- **Mỗi image chỉ cài nhóm phụ thuộc của mình.** `pyproject.toml` chia 4 nhóm:
  - `stocklake[spark]`: thư viện job cần trên driver và executor (`pyarrow`, `numpy`). Không kéo `pyspark`, vì image `apache/spark` đã có sẵn.
  - `stocklake[collector]`: `requests`, `yfinance`, `feedparser`, client Kafka, `pyarrow`.
  - `stocklake[dashboard]`: `streamlit`, `fsspec`, `pyarrow`, `pandas`.
  - `dev`: `pytest`, `ruff`, và `pyspark` ghim cùng phiên bản với image.
- **Schema trung lập.** `contracts/schemas.py` khai báo bằng Python thuần: tên cột, kiểu, nullable, khoá chính, mô tả. `contracts/convert.py` chuyển sang `StructType` của Spark và schema của pyarrow; `pyspark` và `pyarrow` chỉ được import bên trong hàm chuyển, không import ở đầu file. Nhờ vậy collector và dashboard import `contracts` mà không cần cài pyspark.
- **Điểm vào mỏng.** File trong `jobs/` chỉ đọc tham số rồi gọi một hàm trong `stocklake`. Logic là hàm nhận và trả DataFrame nên test được bằng Spark local.
- **Quy tắc phụ thuộc.**
  - `ingestion`, `streaming`, `etl`, `dq`, `analytics` không import lẫn nhau; chỉ phụ thuộc `contracts`, `common` và `sources`. Chúng nối với nhau qua Kafka và HDFS.
  - `sources` chỉ chứa client gọi nguồn và phân tích kết quả trả về; chỉ phụ thuộc `contracts` và `common`.
  - `common` chỉ phụ thuộc `contracts`. `contracts` không phụ thuộc module nào.
  - Retry, backoff và giới hạn tốc độ nằm ở `common/http.py`, dùng chung cho mọi client trong `sources`.
- **Cấu hình và dữ liệu ở ngoài code.** Tham số ứng dụng ở `conf/app/`, bí mật ở `.env` (không commit). Dữ liệu chỉ nằm trên HDFS; git chỉ giữ `benchmarks/results/`.
- Mỗi thư mục một chủ, riêng `contracts/` là dùng chung.

Ghi chú khi làm:

- **Mount code khi phát triển.** Để khỏi build lại image, mount `src/` và `jobs/` vào container. Phải mount cho cả 3 Spark worker lẫn driver; nếu chỉ driver thấy code mới thì executor vẫn chạy bản cũ trong wheel.
- **Unit test cần Spark.** Test dùng Spark local cần Java và `pyspark`. Máy cá nhân ít đĩa thì chạy nhóm này trên PC; test không cần Spark (schema, client nguồn với fixtures) chạy được ở bất kỳ đâu.
- **Phần phụ để mức tối thiểu.** `docs/adr/`, `docs/runbook.md` và `.github/workflows/ci.yml` chỉ làm mức tối thiểu cho tới khi phần bắt buộc xong.

| Thành viên | Vai trò | Vùng sở hữu |
|---|---|---|
| Hùng Dương (quản lý PC) | Hạ tầng, HDFS, Spark ETL | `docker-compose.yml`, `Makefile`, `pyproject.toml`, `docker/`, `conf/`, `stocklake/common`, `stocklake/etl`, `jobs/etl`, `benchmarks/storage`, `scaleout`, `fault_tolerance` |
| Hồng Dương (nhóm trưởng) | Thu thập và chất lượng dữ liệu | `stocklake/sources`, `stocklake/ingestion`, `stocklake/dq`, `jobs/ingest`, `jobs/dq` |
| Tuyền | Kafka và streaming | `stocklake/streaming`, `jobs/streaming`, `benchmarks/streaming`, kịch bản kill consumer |
| Thanh | Phân tích và giao diện | `stocklake/analytics`, `jobs/analytics`, `dashboard/`, `benchmarks/summary` |

### 3.2 Quy ước git

- `develop` là nhánh tích hợp. Mỗi phần việc làm trên feature branch tách từ `develop`, đặt tên `feat/<vùng>-<mô-tả>` (ví dụ `feat/ingestion-daily-ohlcv`). Xong thì merge thẳng vào `develop`, không cần PR.
- **Không đụng nhánh `main`:** không commit, không merge, không push. Hồng Dương tự merge tay khi cần.
- Mỗi commit chỉ thuộc phần của một thành viên và chỉ chạm vùng sở hữu của người đó.
- Commit message: `[<Tên thành viên>] <vùng>: <nội dung>`, ví dụ `[Tuyền] streaming: thêm replay simulator`. Không có dòng `Co-Authored-By`.
- Sau khi dự án ổn, từng thành viên tự pick commit của mình và sửa thông tin tác giả.
- Thay đổi `src/stocklake/contracts/` commit riêng, ghi tên người đề xuất.
- Thêm hay đổi thư viện trong `pyproject.toml` cũng commit riêng (vùng của Hùng Dương), không gộp vào commit của module cần thư viện đó.

---

## 4. Data contracts

Quy ước chung: giờ lưu dạng `timestamp` UTC; `trade_date` là ngày theo giờ Việt Nam; giá cổ phiếu đơn vị **đồng** (VNDirect trả nghìn đồng, nhân 1.000 ở lớp `clean`).

Các schema dưới đây được khai báo một lần ở `src/stocklake/contracts/schemas.py` dưới dạng trung lập; Spark và pyarrow lấy schema qua `contracts/convert.py`.

Mọi bảng `raw` có 3 cột metadata: `source` (string, not null), `ingest_ts` (timestamp, not null), `available_at` (timestamp, not null).

### 4.1 Quy tắc `available_at`

| Loại dữ liệu | `available_at` |
|---|---|
| Nến ngày của ngày D | D 15:30 giờ VN (sau phiên ATC 14:45) |
| Khối ngoại của ngày D | D 18:00 giờ VN |
| Nến 1 phút bắt đầu lúc t | t + 1 phút |
| Tin tức | `pubDate` của tin |
| Vĩ mô từ yfinance, phiên D (giờ Mỹ) | D+1 08:00 giờ VN |
| Vĩ mô từ FRED, ngày D | D+2 08:00 giờ VN (FRED công bố trễ một ngày làm việc) |
| Hồ sơ doanh nghiệp | bằng `ingest_ts`. Là ảnh chụp hiện tại, không dùng làm feature lịch sử |
| Sự kiện doanh nghiệp (mở rộng) | `disclosureDate` |

Lưu ý: giá điều chỉnh được tính lùi bằng các sự kiện xảy ra sau này. Feature chỉ dùng tỷ suất sinh lời và tỷ lệ; không dùng mức giá điều chỉnh tuyệt đối.

### 4.2 Kafka topics

**`intraday_prices`** — key = `symbol`, 6 partition, JSON

| Trường | Kiểu | Null | Ghi chú |
|---|---|---|---|
| `symbol` | string | không | |
| `bar_ts` | long (epoch ms) | không | Thời điểm mở nến |
| `open`, `high`, `low`, `close` | double | không | Đồng |
| `volume` | long | không | |
| `source` | string | không | `vci`, `vndirect`, `kbs`, `replay` |
| `produced_ts` | long (epoch ms) | không | Lúc producer gửi, dùng đo latency |
| `available_at` | long (epoch ms) | không | |
| `replay_run_id` | string | có | Chỉ có khi phát lại |

Khoá khử trùng: (`symbol`, `bar_ts`, `source`).

**`market_news`** — key = `news_id`, 1 partition, JSON

| Trường | Kiểu | Null | Ghi chú |
|---|---|---|---|
| `news_id` | string | không | SHA-1 của `link` |
| `feed` | string | không | `cafef`, `vietstock`, `vnexpress` |
| `title`, `link` | string | không | |
| `summary` | string | có | |
| `published_ts` | long (epoch ms) | không | |
| `produced_ts`, `available_at` | long (epoch ms) | không | |

Khoá khử trùng: `news_id`.

### 4.3 Lớp `raw` (`/data/raw/...`)

| Bảng | Khoá | Cột chính | Phân vùng |
|---|---|---|---|
| `daily_ohlcv` | `symbol`, `trade_date`, `source` | `open`, `high`, `low`, `close` (double, đơn vị gốc của nguồn), `volume` (long), `raw_close` (double, null nếu nguồn không có), `price_unit` (string) | `source`, `year` |
| `foreign_flow` | `symbol`, `trade_date`, `source` | `buy_vol`, `sell_vol`, `net_vol` (long), `buy_val`, `sell_val`, `net_val` (double), `room_left` (double, null) | `source`, `year` |
| `company_profile` | `symbol`, `snapshot_date` | `exchange`, `company_name`, `icb_code`, `listed_date` | `snapshot_date` |
| `macro_daily` | `series_id`, `obs_date`, `source` | `value` (double) | `source` |
| `intraday_history` | `symbol`, `bar_ts`, `source` | `open`, `high`, `low`, `close` (double, đồng), `volume` (long), `ingest_run_id` (string, lượt chạy collector); không có cột Kafka và cột replay | `source`, `year` (năm theo giờ VN của `bar_ts`); file `source=<s>/year=<YYYY>/<SYMBOL>.parquet` |
| `intraday_prices` | như topic | như topic + `kafka_partition`, `kafka_offset`, `kafka_ts`, `spark_batch_ts` | `trade_date` |
| `market_news` | như topic | như topic + cột Kafka | `ingest_date` |

Batch collector ghi `raw` theo từng lô, đặt tên file theo (`source`, `symbol` hoặc `series`, khoảng ngày; riêng `intraday_history` theo `symbol`, `year`). Chạy lại thì ghi đè đúng file đó, nên không tạo trùng. File mã-năm của `intraday_history` có **một row group cho mỗi tháng giờ VN** (dòng sắp theo `bar_ts`, có thống kê min/max) để replay và Spark bỏ qua tháng không cần; file năm hiện tại chỉ ghi lại khi nến đổi. File cũ được chia lại bằng `make regroup-intraday-history` (không gọi VCI). `intraday_history` nằm riêng với `intraday_prices`: bảng trước do collector ghi thẳng, bảng sau do Spark Structured Streaming ghi từ Kafka. Khi khôi phục từ bản sao lưu, đầu ra sink cũ của `intraday_prices` và `market_news` nằm ở `<bảng>/_restored/<restore_id>` và được đọc gộp với gốc bảng (quyết định 21).

### 4.4 Lớp `clean` (`/data/clean/...`)

| Bảng | Khoá chính | Cột | Phân vùng |
|---|---|---|---|
| `daily_ohlcv` | `symbol`, `trade_date` | `open`, `high`, `low`, `close` (double, đồng, đã điều chỉnh), `raw_close` (double, null), `volume` (long), `source` (nguồn được chọn), `available_at`, `dq_flags` (array<string>) | `year` (sắp xếp theo `symbol`) |
| `foreign_flow` | `symbol`, `trade_date` | như raw, đã chuẩn hoá kiểu | `year` |
| `company_profile` | `symbol` | bản mới nhất | không |
| `macro_daily` | `series_id`, `obs_date` | `value`, `available_at` | không |
| `intraday_1m` | `symbol`, `bar_ts` | OHLCV, `source` (nguồn của dòng được chọn), `trade_date`, `available_at`. Hợp của `raw/intraday_history` và `raw/intraday_prices`; khi trùng khoá chọn theo ưu tiên: history (vci) > streaming từ nguồn thật > replay có run id; dòng replay không có run id bị loại | `year`, `month` (sắp xếp theo `symbol`) |
| `market_news` | `news_id` | như raw, đã khử trùng | `year`, `month` |
| `trading_calendar` | `trade_date` | `is_trading_day` (suy ra từ VNINDEX) | không |

### 4.5 Lớp `curated` (`/data/curated/...`)

| Bảng | Khoá chính | Nội dung |
|---|---|---|
| `market_daily` | `trade_date` | Số mã tăng/giảm/đứng, tổng khối lượng, tổng giá trị, khối ngoại ròng toàn sàn, VNINDEX |
| `symbol_daily_features` | `symbol`, `trade_date` | Tỷ suất 1/5/20 ngày, biến động 20 ngày, tỷ lệ khối lượng so với trung bình 20 ngày, khối ngoại ròng 5 ngày, biến động vĩ mô, `feature_available_at` (lớn nhất của các `available_at` đầu vào), `label_up_t5` |
| `dq_report` | `run_id`, `table_name`, `check_name` | `metric_value`, `threshold`, `passed`, `run_ts` |
| `ml_results` | `run_id`, `scenario`, `model` | Accuracy, F1-macro, AUC, khoảng thời gian train/test |
| `benchmark_results` | `suite`, `run_id`, `case` | Số đo và cấu hình |

---

## 5. Các đánh đổi thiết kế

### (a) Phân vùng và small files

- `partitionBy("year", "symbol")` với 412 mã × 12 năm tạo khoảng 4.900 thư mục, mỗi file chỉ vài chục KB. NameNode tốn bộ nhớ cho từng file và Spark tốn thời gian liệt kê. Với 1.600 mã con số là ~19.000.
- **Chọn:** nến ngày phân vùng theo `year`, sắp xếp theo `symbol` trong file để tận dụng thống kê row group của Parquet. Nến phút phân vùng theo `year`, `month`.
- Phương án `year`/`symbol` vẫn được dựng trong bài đo storage làm đối chứng.
- **Compaction:** Structured Streaming ghi danh sách file vào `_spark_metadata`, nên không gom file tại thư mục streaming đang ghi. `raw` do streaming ghi (riêng `intraday_history` do collector ghi theo file symbol-năm); job batch đọc `raw`, ghi sang `clean` đã gom file. Bài đo trước/sau compaction so `raw` với `clean`.
  - Không có job compaction riêng (20/12/2026, V8): compaction chính là job raw → clean, ghi lại `raw` nhiều file nhỏ thành `clean` ít file (nến phút một file mỗi tháng, nến ngày theo năm). Module stub `stocklake.etl.compaction` (chỉ `NotImplementedError`) đã xoá. Không gom file tại chỗ ở `clean` vì job clean đã ghi đè theo tháng/năm.
- **Không dựng lại toàn bộ `clean/intraday_1m` mỗi lần:** job lưu trạng thái `_build_state.json` cạnh bảng (fingerprint từng tháng: số dòng, tổng volume, checksum). Tháng ứng viên là tháng có thư mục raw (`source=*/year=*`, `trade_date=*`) có mtime mới hơn mốc lần trước (trừ hao 900 giây); chỉ tháng ứng viên được tính lại fingerprint và chỉ tháng có fingerprint đổi mới được ghi đè. Thiếu/hỏng trạng thái thì chạy full; `--full`, `--dates` để ép.
- **Đọc/ghi `clean` cùng lúc:** job ghi `clean` và job đọc (DQ) phối hợp qua file khoá trên HDFS (`/locks/clean.<bảng>/writer.lock`, `reader-<id>.lock`): ghi độc quyền, đọc chung, bên ghi được ưu tiên, khoá tự hết hạn khi job chết. Dashboard không giữ khoá, chỉ đọc lại một lần khi lỗi.

**Số đo trước/sau (24/11/2026, VN30 4,83 triệu dòng, 3 worker; thời gian = spark-submit từ lúc gọi tới lúc thoát, trung vị 3 lần):**

Ba phiên bản job clean nến phút: "luôn full" (trước 24/11/2026); "tăng dần v1" (sáng 24/11/2026: `--full` đọc raw hai lần, một lần tính fingerprint, một lần dựng lại); "tăng dần v2" (tối 24/11/2026: `--full`/`--dates` đọc raw một lần, persist, fingerprint và clean cùng lấy từ lần quét đó; khoá TTL ngắn + gia hạn).

| Việc | Luôn full | Tăng dần v1 | Tăng dần v2 |
|---|---|---|---|
| `intraday_raw_to_clean`, dựng lại toàn bộ (`--full`, hoặc lần đầu chưa có trạng thái) | 38,8 giây | 50,9 giây (21 giây tính fingerprint + 26 giây dựng lại) | 44,0 giây (43,9 / 44,6 / 44,0; job 40,2 giây: quét chung + thống kê ~20 giây, fingerprint 6,4, khử trùng 7,2, ghi ~6,5) |
| Không có gì đổi, trong 15 phút sau một thay đổi (tháng vẫn là ứng viên, chỉ tính fingerprint) | 38,8 giây | 26,0 giây, không ghi, không khoá | 22,5 giây (1 tháng ứng viên, fingerprint 17,5 giây), không ghi, không khoá |
| Không có gì đổi, đã lắng | 38,8 giây | 4,8 giây (job 1,0 giây), không job Spark, không ghi | 4,7 giây (job 1,1 giây); vẫn cần một lượt "lắng" (22,9 giây, ghi trạng thái) sau khi qua 900 giây |
| Đổi một tháng (replay 1 ngày 2026-11) / `--dates 2026-11-20` | 38,8 giây | 33,6 / 33,3 giây, chỉ ghi lại tháng 2026-11 | 34,3 giây (33,4 / 34,3 / 34,4; 3 replay khác nhau), chỉ ghi lại tháng 2026-11, 38 tháng khác giữ nguyên file |

Replay và chia lại row group (đo sáng 24/11/2026):

| Việc | Trước | Sau |
|---|---|---|
| Replay VN30 20 ngày (130.269 bản tin), mục tiêu 2.000 msg/giây | ~1.450 msg/giây | 2.000 msg/giây (2 lần); mục tiêu 5.000 đạt 4.999,7. Collector CPU trung vị 11%, đỉnh 54% (lúc đọc tháng đầu), RAM đỉnh 282MiB |
| Chia lại 116 file `intraday_history` thành row group theo tháng | 116 row group, 100.729.764 byte | 1.125 row group, 103.078.443 byte (+2,3%), 64 giây, không gọi VCI |

**Số đo với 412 mã (đo 24–28/11/2026, 3 worker, dữ liệu thật; số VN30 ở trên giữ nguyên để so).** Job clean nến phút trên toàn bộ: 27,6 triệu dòng raw (26,83 triệu history + 0,81 triệu streaming) → 26.833.717 dòng clean, 39 tháng, 357MB chưa nhân bản. `--full` dùng 60 phân vùng xáo trộn (quyết định 9).

| Việc (nến phút) | VN30 (4,83 triệu dòng) | 412 mã (26,83 triệu dòng clean) |
|---|---|---|
| `--full` (dựng lại toàn bộ) | 44,0 giây | 92 giây |
| Không đổi nhưng còn tháng bị kiểm lại | 22,5 giây | 25 giây |
| Không đổi, đã ổn định | 4,7 giây | 1,4 giây |
| Job DQ nến phút, cả lệnh (gồm khởi động Spark) | — | khoảng 49 giây |

- Bộ nhớ đỉnh khi `--full` với 412 mã: mỗi worker 3,4–3,6GB trên giới hạn 4GB, driver 0,96GB trên 3GB.
- Bộ nhớ đỉnh khi chạy job DQ nến phút trên 412 mã: worker 1,6–2,3GB, driver 1,1GB.

### (b) Đo end-to-end latency

- Producer ghi `produced_ts` vào từng bản tin.
- Job streaming thêm `spark_batch_ts = current_timestamp()`, giá trị này cố định trong một micro-batch.
- Một `StreamingQueryListener` ghi lại cho mỗi batch: thời điểm bắt đầu và `durationMs.triggerExecution`. Thời điểm commit = bắt đầu + thời lượng.
- Latency của một bản ghi = thời điểm commit của batch chứa nó − `produced_ts`. Tính p50, p95 trên toàn bộ bản ghi.
- Producer và Spark cùng một máy nên không lệch đồng hồ.
- Đo ở nhiều tốc độ phát lại (500, 2.000, 5.000, 10.000 msg/giây) và ghi rõ trigger interval.

### (c) Giữ bài đo công bằng

- **Scale-out:** cố định 2 core + 3GB mỗi executor, cố định `spark.sql.shuffle.partitions`, cùng một bộ dữ liệu, dừng streaming. Mỗi cấu hình chạy 1 lần làm nóng + 5 lần đo, báo trung vị và độ lệch.
- Bộ dữ liệu đo là nến phút thật (mục tiêu 60–70 triệu dòng). Nếu chưa thấy speedup rõ thì nhân bản ×N bằng cách gắn hậu tố vào `symbol`, và ghi rõ hệ số nhân trong báo cáo.
- **Cold / warm read:** trước mỗi lần cold read chạy `sync; echo 3 > /proc/sys/vm/drop_caches` trên host bằng sudo. Page cache là của host nên lệnh này xoá cache cho mọi DataNode container.
- Ghi kèm mỗi kết quả: tag image, cấu hình Spark, số file, dung lượng.

### (d) Leakage test

- Chia tập theo thời gian: train đến hết 2023, validation 2024, test 2025–2026.
- Kịch bản sạch: mọi feature tại ngày t chỉ dùng bản ghi có `available_at ≤ t 15:30`. Có một kiểm tra tự động khẳng định `feature_available_at ≤` thời điểm dự đoán cho mọi dòng.
- Kịch bản cố tình rò rỉ, chạy riêng từng cái: (1) chia ngẫu nhiên thay vì theo thời gian; (2) dùng vĩ mô Mỹ cùng ngày D thay vì D−1; (3) chuẩn hoá feature bằng thống kê của cả tập train lẫn test.
- So sánh Accuracy, F1-macro, AUC của các kịch bản với nhau và với baseline ngây thơ (lớp đa số, persistence). Kỳ vọng mô hình sạch chỉ nhỉnh hơn baseline một chút; kết quả đó vẫn hợp lệ vì trọng tâm là kho dữ liệu.

### (e) Streamlit đọc HDFS

- Đọc qua **WebHDFS** bằng `fsspec` (`webhdfs://namenode:9870`) + `pyarrow`. Không cần cài Java hay libhdfs trong image Streamlit.
- Streamlit chỉ đọc lớp `curated`, các bảng này nhỏ. Container Streamlit nằm cùng mạng Compose để phân giải được tên DataNode khi WebHDFS chuyển hướng.

---

## 6. Lộ trình thực thi

Thực thi theo lát cắt dọc. Mỗi lát kết thúc bằng một trạng thái chạy được trên PC. Cột "Vùng" cho biết commit thuộc về ai.

### Lát 0 — Nền tảng và hạ tầng (24/11 → 27/11)

**Điều kiện:** SSH vào PC đã sẵn sàng từ 24/11 (mục 8, quyết định 2).

| Việc | Vùng |
|---|---|
| Đẩy các file Phase 0 lên `develop` (mục 7) | Hùng Dương, cả nhóm |
| Dựng cụm: Kafka, HDFS 1+3, Spark master + 3 worker | Hùng Dương |
| Chốt tag image, đo `docker stats`, cập nhật bảng 2.2 | Hùng Dương |
| `common/http.py`: retry, backoff, giới hạn tốc độ | Hùng Dương |
| Client VCI đầu tiên trong `sources` | Hồng Dương |
| Khung collector: fallback, state idempotent | Hồng Dương |
| Tạo 2 topic, producer mẫu | Tuyền |
| Khung Streamlit đọc WebHDFS | Thanh |

**Xong khi:**
- `make up && make health` báo mọi container khoẻ.
- `docker exec namenode hdfs dfsadmin -report` thấy 3 DataNode sống.
- `make smoke-kafka` gửi và nhận được 1 bản tin.
- `make smoke-spark` chạy SparkPi trên 3 worker.

### Lát 1 — Chạy thông đầu cuối với dữ liệu mẫu (28/11 → 03/12) — mốc 1/3

Dữ liệu mẫu: 10 mã, 1 năm nến ngày, 5 ngày nến phút.

| Việc | Vùng |
|---|---|
| Client VNDirect trong `sources`; collector nến ngày VCI + dự phòng VNDirect → `raw` | Hồng Dương |
| Replay simulator + intraday producer → Kafka (gọi VCI qua `sources`) | Tuyền |
| Job streaming Kafka → `raw` với checkpoint trên HDFS | Tuyền |
| Job `raw` → `clean` cho nến ngày và nến phút | Hùng Dương |
| Streamlit vẽ biểu đồ giá từ dữ liệu mẫu | Thanh |

**Xong khi:**
- `make e2e-sample` chạy hết không lỗi.
- `hdfs dfs -ls -R /data/raw /data/clean` có file Parquet ở cả hai lớp.
- Số bản ghi replay gửi đi bằng số bản ghi phân biệt ở `raw/intraday_prices`.
- Mở `http://<PC>:8501` thấy biểu đồ.

### Lát 2 — Dữ liệu đầy đủ, làm sạch, chất lượng (04/12 → 10/12)

| Việc | Vùng |
|---|---|
| Client còn lại trong `sources` (KBS, CafeF, yfinance, FRED); tải toàn bộ: nến ngày 412 mã, khối ngoại, hồ sơ, vĩ mô | Hồng Dương |
| Tải lịch sử nến phút từ 09/2023 vào `raw/intraday_history` (2 đợt, VN30 trước) | Hồng Dương |
| Phát lại từ `raw/intraday_history` qua Kafka | Tuyền |
| Client RSS trong `sources` | Hồng Dương |
| RSS producer + job streaming tin tức | Tuyền |
| `raw` → `clean` đầy đủ, job compaction, lịch chạy | Hùng Dương |
| `clean/intraday_1m` = hợp `raw/intraday_history` và `raw/intraday_prices` theo thứ tự ưu tiên mục 4.4 | Hùng Dương |
| DQ engine 5 nhóm, ghi `curated/dq_report`; thêm kiểm tra nến phút: đủ số nến theo (`symbol`, ngày) so với lịch giao dịch suy ra từ VNINDEX, và tổng volume phút so với volume nến ngày | Hồng Dương |
| Bảng `market_daily`, `symbol_daily_features` | Thanh |

**Xong khi:**
- `make counts` in số dòng từng bảng, đạt mức mục 1.1 (hoặc ghi rõ lý do thiếu).
- Chạy lại `make ingest-daily` hai lần, số dòng `clean` không đổi.
- `make dq` xuất báo cáo đủ 5 nhóm.

### Lát 3 — Phân tích, dashboard, dựng benchmark (11/12 → 16/12)

> Lưu ý dữ liệu cho phần phân tích (29/11/2026): nến ngày nguồn VCI của VBB, VFG, VNL, SFI chưa áp sự kiện không hưởng quyền 09/11/2026. Khi tính lợi suất ngày phải loại hoặc xử lý phiên 09/11/2026 của 4 mã này (danh sách và hệ số ở `conf/app/dq_notes.yaml`, mục `known_price_basis_diffs`; chi tiết ở mục 8, quyết định 13).

| Việc | Vùng |
|---|---|
| Spark SQL analytics | Thanh |
| Logistic Regression T+5, baseline ngây thơ, leakage test | Thanh |
| Dashboard hoàn chỉnh: giá, khối ngoại, độ rộng, DQ, ML | Thanh |
| Script benchmark storage, scale-out, kill DataNode, kill worker | Hùng Dương |
| Script benchmark streaming, kill consumer | Tuyền |
| Data dictionary đầy đủ 3 lớp | Hồng Dương |

**Xong khi:**
- `make ml` ghi `curated/ml_results` có đủ kịch bản sạch và rò rỉ.
- Mỗi bộ benchmark chạy thử được một lần bằng `make bench-<tên>` và sinh file trong `benchmarks/results/`.

### Lát 4 — Đo chính thức và đóng gói (17/12 → 20/12), dự phòng 21–22/12

| Việc | Vùng |
|---|---|
| Chạy chính thức 5 bộ benchmark, sinh biểu đồ | Hùng Dương, Tuyền, Thanh |
| Kiểm tra tái lập: xoá sạch volume, dựng lại từ đầu | Hùng Dương |
| README, hướng dẫn chạy, số liệu cho báo cáo | cả nhóm |

**Xong khi:**
- `make clean-all && make up && make e2e-sample` chạy được trên PC sạch.
- `benchmarks/results/` có CSV/JSON và biểu đồ cho cả 5 bộ.
- Từ 21/12 không thêm tính năng. Đã mở lại phạm vi theo quyết định 22 (20/12/2026).

Báo cáo và slide do các thành viên viết; kế hoạch này chỉ cung cấp số liệu và biểu đồ.

---

## 7. Phase 0 — các file đẩy lên `develop`

Theo thứ tự tạo:

1. `.gitignore`, `README.md`, `.env.example`
2. `pyproject.toml` (package `stocklake`; nhóm phụ thuộc `spark`, `collector`, `dashboard`, `dev`; cấu hình ruff + pytest)
3. `docs/Planning.md` (bản này), `docs/Planning_prompt_goc.md`, `docs/repo_structure.html`
4. `src/stocklake/contracts/` (`schemas.py` dạng trung lập, `convert.py`, `topics.py`, `paths.py`, `available_at.py`)
5. `src/stocklake/common/` (`config.py`, `spark.py`, `hdfs.py`, `http.py`, `logging.py`)
6. `src/stocklake/sources/` (khung rỗng có interface chung cho client nguồn)
7. `conf/hadoop/core-site.xml`, `conf/hadoop/hdfs-site.xml`, `conf/kafka/create_topics.sh`, `conf/spark/spark-defaults.conf`, `conf/app/` (khung)
8. `docker/spark/Dockerfile`, `docker/collector/Dockerfile`, `docker/dashboard/Dockerfile` (mỗi file chỉ cài nhóm phụ thuộc của mình)
9. `docker-compose.yml` (có profiles `w1`, `w2`, `w3`)
10. `Makefile` (`up`, `down`, `build`, `health`, `smoke-kafka`, `smoke-spark`, `test`, `lint`, `docs`, `clean-all`)
11. `src/stocklake/{ingestion,streaming,etl,dq,analytics}/` (khung rỗng có interface)
12. `jobs/`, `dashboard/`, `benchmarks/` (mỗi thư mục một `README.md` ghi chủ sở hữu)
13. `tests/unit/test_contracts.py` (không cần Spark), `tests/unit/test_convert_spark.py` (đánh dấu `spark`)

**Xong khi:**
- `pip install -e ".[dev]" && pytest tests/unit -m "not spark"` chạy được ở bất kỳ máy nào.
- `make test` (gồm cả test đánh dấu `spark`) và `make up` chạy được trên PC.
- `import stocklake.contracts` chạy được trong image collector và dashboard, nơi không có pyspark.

Nhánh `main` giữ nguyên, không nhận file nào từ bước này.

---

## 8. Các quyết định đã chốt (24/11/2026)

1. **Phân vùng sở hữu:** giữ nguyên bảng mục 3.1. Đây là phân vai để chia commit và trình bày, không phải phân công việc thật.
2. **Truy cập PC:** SSH qua Tailscale bằng user `dave` đã chạy được. `dave` thuộc nhóm `docker`; riêng `sudo -n /usr/local/sbin/drop-caches` chạy không cần mật khẩu, các lệnh sudo khác vẫn cần.
3. **Nến phút tải theo 2 đợt:**
   - Đợt 1: rổ VN30 từ 09/2023, lưu vào bảng `raw/intraday_history` trước.
   - Đợt 2: phần còn lại của 412 mã, chỉ chạy khi đợt 1 không bị chặn. Giới hạn 1 request/giây, chạy ngoài giờ giao dịch.
   - Collector ghi lại mã đã tải xong để chạy tiếp được khi bị ngắt. Gặp mã lỗi 429 hoặc 403 thì dừng, chờ rồi thử lại sau.
   - Nếu đợt 2 không hoàn tất, bài đo scale-out dùng dữ liệu VN30 nhân bản và báo cáo ghi rõ hệ số nhân.
4. **Cấu trúc repo:** theo sơ đồ `repo_structure.html` — một package `src/stocklake/`, thư mục `jobs/` mỏng, `docker/` và `conf/` tách riêng. Hai điều chỉnh sau khi rà lại:
   - Tách `src/stocklake/sources/` thành module riêng (chủ: Hồng Dương). Lý do: producer giá phút của `streaming` cũng phải gọi VCI, mà `streaming` không được import `ingestion`; `rss` trước đó nằm ở cả hai nơi.
   - Schema trong `contracts` khai báo dạng trung lập bằng Python thuần, có hàm chuyển sang Spark và pyarrow; `pyproject.toml` chia nhóm phụ thuộc `spark`, `collector`, `dashboard`, `dev`. Lý do: collector và dashboard không phải cài pyspark.
5. **Lịch sử nến phút không đi qua Kafka (24/11/2026):** collector trong `ingestion` (chủ: Hồng Dương) tải batch thẳng vào bảng HDFS `raw/intraday_history`. Kafka → Spark Structured Streaming chỉ mang (a) các tập con phát lại do Replay Simulator tạo, nay đọc `raw/intraday_history` qua WebHDFS, và (b) nến phút trực tiếp trong giờ giao dịch.
   - `clean/intraday_1m` là hợp của `raw/intraday_history` và `raw/intraday_prices`, khoá (`symbol`, `bar_ts`). Ưu tiên: history (vci) > streaming từ nguồn thật > replay có run id; dòng replay không có run id bị loại.
   - Lý do 1: cache JSONL trên volume của collector nằm ngoài HDFS, Spark không đọc được.
   - Lý do 2: đẩy ~70 triệu bản tin qua Kafka mất ~10 giờ ở 2.000 msg/giây, và mỗi micro-batch trải ~800 ngày giao dịch, sinh hàng trăm nghìn file nhỏ.
6. **Khoá đọc/ghi trên HDFS cho bảng `clean` (24/11/2026, phương án A):** job ghi `clean` (`daily_raw_to_clean`, `intraday_raw_to_clean`) giữ khoá ghi `clean.<bảng>` quanh lệnh ghi; job đọc (DQ) giữ khoá đọc suốt lúc đọc. Khoá là file nhỏ dưới `/locks/<tên>/` (`stocklake.common.locks`), ghi độc quyền, đọc chung, bên ghi được ưu tiên.
   - Khoá có hạn ngắn, kèm luồng gia hạn (cập nhật 24/11/2026; trước đó ghi 1.800 giây, đọc 3.600 giây): khoá ghi 5 phút, khoá đọc 10 phút. Trong lúc giữ, một luồng nền gia hạn khoá mỗi 1/3 TTL, nên job chạy lâu hơn TTL vẫn giữ khoá.
   - Job chết giữa chừng (kể cả `kill -9`): không còn ai gia hạn, bảng được giải phóng sau tối đa một TTL (5 phút với bên ghi, 10 phút với bên đọc) tính từ lần gia hạn cuối; bên chờ tự xoá file khoá hết hạn, không phải xoá tay. Bên chờ đợi tối đa 15 phút (900 giây), lâu hơn cả hai TTL nên luôn chờ được tới khi khoá của job chết hết hạn. Đo 24/11/2026: writer chết -> bên chờ giành khoá sau 279 giây; DQ bị `kill -9` khi giữ khoá đọc -> job clean `--full` chờ 537 giây rồi chạy xong bình thường.
   - Dashboard không giữ khoá; đọc lỗi thì nghỉ 1,5 giây rồi đọc lại đúng một lần.
   - Lý do: lần đo Lát 2 job DQ lỗi `FileNotFoundException` khi đọc đúng lúc job clean ghi đè phân vùng (mục 2.2).
7. **Clean nến phút tăng dần, row group theo tháng, replay theo chunk tháng (24/11/2026):**
   - `intraday_raw_to_clean` chỉ dựng lại tháng có đầu vào đổi (trạng thái `_build_state.json` + fingerprint từng tháng, mục 5(a)); `--full` và `--dates` vẫn dùng được.
   - File `raw/intraday_history` có một row group mỗi tháng giờ VN (mục 4.3); 116 file VN30 cũ đã được chia lại tại chỗ, không gọi VCI.
   - Replay đọc từng tháng một bằng danh sách file tường minh, có luồng đọc trước tháng kế tiếp.
8. **Quy tắc đạt/không đạt của DQ nến phút (24/11/2026):** check có bộ số loại trừ giai đoạn đã biết (`conf/app/dq_notes.yaml`) thì đạt/không đạt tính trên bộ số loại trừ; bộ số toàn bộ dữ liệu vẫn tính và ghi vào `dq_report` với tên `<check>__all_data`, chỉ để tham khảo. Check không có bộ số loại trừ (volume, ngày ngoài lịch) tính trên toàn bộ dữ liệu. Chi tiết ở `jobs/dq/README.md`.
9. **Số phân vùng xáo trộn của job clean nến phút theo số dòng raw (28/11/2026):** đặt khoảng 500 nghìn dòng raw đọc vào mỗi phân vùng, không thấp hơn cấu hình sẵn (12), làm tròn lên bội số của nó, trần 240.
   - Lý do: dữ liệu tăng từ 5,6 lên 27,6 triệu dòng raw. Số đo `--full` với 412 mã ở mục 5(a): 60 phân vùng xáo trộn.
10. **Quy tắc DQ nến phút mới (28/11/2026), thay cho phần ngưỡng của quyết định 8; ngưỡng số giữ nguyên:**
   - Ngày kỳ vọng có nến = ngày trong lịch, trong khoảng nến đầu–nến cuối của mã, mà nến ngày của mã có khối lượng >= 100 cổ phiếu. Thêm chỉ số chỉ đo số (mã, ngày) có nến ngày >= 100 cổ phiếu sau nến phút cuối.
   - Ngày thưa = dưới 100 nến VÀ khối lượng phút thiếu hơn 1% và từ 1.000 cổ phiếu so với nến ngày. Số ngày dưới 100 nến vẫn ghi làm chỉ số chỉ đo.
   - Khối lượng khớp khi lệch trong 1% hoặc dưới 1.000 cổ phiếu; p95 tính trên độ lệch hiệu dụng (0 nếu lệch dưới 1.000 cổ phiếu).
   - 5 ngày nguồn có nến phút thừa (06/05/2025, 26/05/2025, 20/11/2025, 16/03/2026, 23/11/2026; 47 (mã, ngày), 42 mã, chưa rõ nguyên nhân phía nguồn) ghi trong `conf/app/dq_notes.yaml` và bị loại khỏi kiểm tra cứng "phút không lớn hơn ngày"; raw và clean giữ nguyên.
   - Lý do: với 382 mã ngoài VN30, 19.912 (mã, ngày) thiếu nến gồm 6.342 không có dòng nến ngày, 9.231 khối lượng ngày bằng 0, 3.971 dưới 100 cổ phiếu, chỉ 368 từ 100 cổ phiếu trở lên. Nửa số mã có dưới 41 nến ở ngày điển hình. 98,5% số ngày lệch khối lượng quá 1% có khối lượng ngày không chia hết cho 100 (lô lẻ không có trong nến phút). Chi tiết ở `jobs/dq/README.md`.
11. **Kết quả DQ nến phút ngày 28/11/2026 theo quy tắc mới (kèm quy tắc cũ để so):**

    | Kiểm tra | VN30 mới | VN30 cũ | 382 mã mới | 382 mã cũ | 412 mã mới | 412 mã cũ |
    |---|---|---|---|---|---|---|
    | Độ đủ (>= 99,8%) | 100% | 100% | 99,87% | 93,27% | 99,88% | 93,74% |
    | Mã thấp nhất (>= 98%) | 100% | 100% | 96,5% (DTT) | 17,4% (TTE) | 96,5% (DTT) | 17,4% (TTE) |
    | Tỷ lệ ngày thưa (<= 1%) | 0,02% | 0,81% | 0,07% | 65,08% | 0,06% | 60,31% |
    | Khớp khối lượng (>= 99%) | 99,84% | 99,64% | 99,86% | 94,15% | 99,86% | 94,57% |
    | p95 lệch khối lượng (<= 1%) | 0,31% | 0,35% | 0,09% | 1,22% | 0,12% | 1,10% |
    | Ngày phút > ngày (= 0) | 0 | 0 | 0 (47 trên toàn bộ dữ liệu) | 47 | 0 (47) | 47 |
    | Kết luận | đạt | đạt | không đạt | không đạt | không đạt | không đạt |

    - Theo quy tắc mới chỉ còn một kiểm tra không đạt: độ đủ của mã thấp nhất. 7 mã dưới 98%: DTT 96,5%, COM 97,2%, SBV 97,2%, LGC 97,5%, SC5 97,6%, BTT 97,8%, CLW 97,9%. Đó là các ngày nến ngày có từ 100 cổ phiếu nhưng không có nến phút, phần lớn rơi vào cuối năm 2023; riêng SBV chủ yếu 2024–2025.
    - Sau khi ghi `known_source_gaps` (66 ngày của 7 mã trên: gọi lại VCI ngày 28/11/2026, nguồn không có nến) và 51 giai đoạn mới của `known_periods` (26 mã nghi chuyển sàn), chạy lại cùng ngày: cả ba lượt đều ĐẠT. 412 mã: độ đủ 99,90%, mã thấp nhất PJT 98,09%, tỷ lệ ngày thưa 0,06%, khớp khối lượng 99,86%, p95 lệch hiệu dụng 0,12%. 382 mã: độ đủ 99,89%, mã thấp nhất PJT 98,09%. VN30: không đổi. Bộ toàn bộ dữ liệu (`__all_data`) giữ số cũ: độ đủ 99,88%, mã thấp nhất DTT 96,5%. Ngưỡng không đổi.
12. **Dashboard đọc nến phút không quét bảng (28/11/2026):** trang chủ lấy số dòng và khoảng thời gian nến phút từ footer Parquet (không đọc bảng), số mã đếm trong tháng gần nhất; tab nến phút chỉ đọc thư mục tháng của ngày đang xem, danh sách ngày lấy từ nến ngày.
   - Lý do: giới hạn container 1GB, bảng 26,8 triệu dòng. Số đo trước/sau ở mục 2.2.
13. **Collector xử lý việc nguồn điều chỉnh lại giá lịch sử (28/11/2026):**
   - Vấn đề: nến phút và nến ngày của VCI là giá đã điều chỉnh; khi một mã có sự kiện, VCI nhân lại toàn bộ giá lịch sử với một hệ số. Collector chỉ tải lại năm hiện tại nên file các năm trước giữ hệ số cũ, giá lệch qua ranh giới năm. Phát hiện qua FPT: trong 25–27/11/2026 mọi giá lịch sử bị nhân 0,9775 (226/226 nến ngày 23/11 lệch đúng tỷ lệ, khối lượng không đổi), khiến job clean dựng lại cả 11 tháng của 2026.
   - Cách xử lý (cả hai collector, module dùng chung `src/stocklake/ingestion/price_adjustment.py`): khi tải năm hiện tại, so 4 giá (mở, cao, thấp, đóng) của các nến/phiên trùng với file đang có, dung sai tuyệt đối khoảng 0,02 đồng.
     - (a) Lệch theo một tỷ lệ chung (>= 99% nến trùng khớp cùng hệ số khác 1; tối thiểu 30 nến phút hoặc 5 phiên ngày): đánh dấu mọi năm của mã chưa xong, tải lại hết trong cùng lượt, ghi hệ số + ngày phát hiện vào state (`<collector>/<MÃ>/_adjustment/<run_id>`).
     - (b) Nguồn sửa lẻ (tối đa 3 nến hoặc 0,1%): chỉ ghi vào kết quả job.
     - (c) Lệch không theo một tỷ lệ, hoặc quá ít nến trùng: cảnh báo, ghi state, KHÔNG tự tải lại.
     - Cờ `--refetch-all-years MÃ,...` để ép tải lại (dùng cho mã mà file năm hiện tại đã mang hệ số mới).
   - Job nến ngày mặc định 1 request/giây cho mỗi nguồn (trước là 2), như job nến phút.
   - Kiểm chứng FPT (ép bằng cờ): nến phút 6 request, nến ngày 4 request; ghi lại file 2023, 2024, 2025; số dòng không đổi (nến phút 17.150 / 55.566 / 56.199; nến ngày 249 / 250 / 249); mọi giá đúng bằng 0,9775 lần giá cũ; khối lượng không đổi; file 2026 không bị ghi lại. Giá đóng cửa 31/12/2025: 85.907 → 83.974, so với nến đầu 05/01/2026 là 83.448 (lệch qua ranh giới năm từ 2,9% còn 0,6%). Job clean sau đó dựng lại 28 tháng trong 97 giây.
   - Đợt chạy 402 mã (412 trừ 10 mã mẫu), tối 28/11/2026, 1 request/giây: nến phút 511 request trong 11 phút, 399 file ghi lại, 16 file không đổi; nến ngày 417 request trong 7 phút; không lỗi, không 429/403. Cả hai collector tự phát hiện cùng 5 mã bị điều chỉnh và tải lại mọi năm của chúng: BVH 0,9858; GDA 0,9091; MSH 0,8844; PDN 0,9871; VPX 0,6897. Không mã nào rơi vào "lệch không theo một tỷ lệ" hay "quá ít nến trùng"; không có trường hợp nguồn sửa lẻ.
   - Sau đợt này: clean nến phút 26.918.886 dòng (trước 26.840.478), job clean dựng lại cả 39 tháng trong 116 giây (60 phân vùng xáo trộn, bộ nhớ đỉnh worker 3,6–3,7GB trên 4GB); clean nến ngày 380.898 dòng. DQ đạt ở cả ba lượt (412 mã, VN30, 382 mã): độ đủ 99,90% / 100% / 99,89%; mã thấp nhất PJT 98,09%; tỷ lệ ngày thưa 0,06%; khớp khối lượng 99,86%; mỗi lượt DQ 41–52 giây.
   - Kiểm tiếp ngày 29/11/2026 (4 request VNDirect, 14 request VCI, 1 request/giây, không lỗi, không 429/403):
     - VBB, VFG, VNL, SFI cùng có ngày giao dịch không hưởng quyền 09/11/2026: giá tham chiếu ngày đó thấp hơn giá đóng cửa 06/11 lần lượt 450, 1.000, 700, 1.000 đồng (tỷ lệ 0,963 / 0,9755 / 0,963 / 0,96). Loại sự kiện (cổ tức tiền hay quyền khác) chưa đối chiếu với nguồn công bố.
     - Nến phút VCI của 4 mã đã áp sự kiện này: giá đóng cửa khớp `adClose` của VNDirect ở mọi phiên đối chiếu của VFG (358), VNL (342), SFI (266) và ở 83 phiên từ 26/06/2026 của VBB (trước đó VBB lệch VNDirect 0,4–1% do hai nguồn tính hệ số của các sự kiện cũ khác nhau).
     - Nến ngày VCI của 4 mã CHƯA áp sự kiện 09/11: nhân thêm đúng hệ số trên thì khớp `adClose`; từ sự kiện liền trước tới 06/11 nó bằng giá gốc (`close`) của VNDirect. Không bảng nào là giá gốc trên cả lịch sử. Hệ quả: nến ngày của 4 mã có một bước giảm giả 2,5–4% tại 09/11/2026.
     - Chưa sửa dữ liệu. Khi VCI áp hệ số vào nến ngày, collector nến ngày sẽ tự phát hiện (trường hợp b) và tải lại.
     - PJT: 11 ngày thiếu nến phút (2023-10-03 … 2026-02-27) nguồn không trả nến nào, 3 ngày đối chứng trả đúng; đã ghi vào `known_source_gaps` (nay 77 ngày của 8 mã). DQ chạy lại vẫn đạt ở cả ba lượt; độ đủ 412 mã 99,90%, mã thấp nhất nay là SPM 98,11% (chưa gọi lại nguồn cho SPM).
   - Xử lý tiếp ngày 29/11/2026:
     - Nến ngày của VBB (0,9646), VFG (0,9755), VNL (0,963), SFI (0,96): ghi vào `dq_notes.yaml` mục mới `known_price_basis_diffs` như lệch đã biết của nguồn, chờ VCI sửa; không tải từ VNDirect, không điều chỉnh ở lớp clean. **Khi phân tích lợi suất ngày phải loại hoặc xử lý phiên 09/11/2026 của 4 mã này** (bước giảm giả 2,5–4% so với phiên 06/11); nến phút của 4 mã không bị ảnh hưởng.
     - Phép so giá đóng cửa nến phút cuối ngày với nến ngày thành kiểm tra DQ chỉ đo (không ngưỡng, không ảnh hưởng kết luận): một "run" là dãy phiên liên tiếp của một mã mà tỷ lệ lệch 1 quá 0,1% và đứng yên (±0,1% quanh trung vị của run), dài từ 5 phiên. Kết quả 412 mã: 300.260 cặp (mã, ngày), 4.382 ngày lệch; 15 run, tất cả thuộc đúng 4 mã trên và đều khớp ghi chú; số mã có run từ 5 / 10 / 20 / 60 phiên đều là 4; số mã có run chưa được ghi chú là 0. VN30: 23.106 cặp, 8 ngày lệch, không run nào. Đề xuất ngưỡng (chưa đặt): số mã có run từ 5 phiên chưa được ghi chú phải bằng 0.
     - SPM (10 ngày) và HAS (8 ngày) thiếu nến phút: gọi lại VCI (24 request gồm 6 ngày đối chứng), nguồn không có nến ở cả 18 ngày; đã ghi vào `known_source_gaps` (nay 95 ngày của 10 mã). DQ đạt ở cả ba lượt; độ đủ 412 mã 99,91%, mã thấp nhất nay là L10 98,19%.
     - Job clean nến phút dựng lại theo lô tối đa 12 tháng (`MONTHS_PER_BATCH`): mỗi lô đọc raw của các tháng của nó, quét, khử trùng, ghi rồi nhả bộ nhớ; trạng thái ghi một lần sau lô cuối; khoá ghi giữ suốt các lô. Đo `--full` cả bảng (39 tháng, 4 lô theo năm, 26.918.886 dòng): đỉnh worker 3,08GB (trước 3,57GB) trên 4GB, 110 giây (trước 116 giây), tối đa 24 phân vùng xáo trộn mỗi lô. Số dòng và dấu vân tay của cả 39 tháng trong `_build_state.json` giống hệt trước; lượt chạy ngay sau không dựng lại tháng nào (1,7 giây).
   - Đợt cuối ngày 29/11/2026:
     - Kiểm tra so giá đóng cửa có ngưỡng và tính vào kết luận: số mã có run từ 5 phiên chưa được ghi ở `known_price_basis_diffs` phải bằng 0 (`intraday_close_symbols_fixed_ratio_run_unexplained`; các metric `intraday_close_*` khác vẫn chỉ đo). Ngưỡng là hằng số trong code DQ như mọi ngưỡng DQ khác; dự án chưa có file cấu hình ngưỡng DQ.
     - Rà mọi mã có độ đủ dưới 99% thay vì dò từng mã: 15 mã (L10, TTE, PNC, STG, MDG, DTL, TPC, FDC, LM8, SSC, SMA, HU1, CVT, CMV, PMG), 83 (mã, ngày) thiếu nến. Gọi lại VCI 98 request (83 ngày thiếu và 15 ngày đối chứng), 1 request/giây, không lỗi, không 429/403: nguồn không có nến ở cả 83 ngày, 15 ngày đối chứng trả đúng số nến và khối lượng đang lưu. Đã ghi vào `known_source_gaps` (nay 178 ngày của 25 mã).
     - DQ sau đó đạt ở cả ba lượt: 412 mã độ đủ 99,94%, mã thấp nhất BRC 99,04%, còn 189 (mã, ngày) thiếu nến chưa đối chiếu nguồn (đều ở mã có độ đủ từ 99%); VN30 100%; 382 mã 99,93%.
     - Lượt dò dấu vân tay của chế độ tăng dần khi mọi tháng đều là ứng viên (đo bằng cách gọi thẳng bước đọc + dò trên 39 tháng, chỉ đọc, không gọi nguồn, không ghi): 27.809.351 dòng raw, 60 phân vùng xáo trộn, 49 giây (đếm 20 giây, dò 29 giây), đỉnh worker 2,46GB trên 4GB. Dưới mức 3,2GB nên chưa cần chia lô bước này. Cả lượt tăng dần khi nguồn điều chỉnh giá một mã = bước dò này rồi dựng lại theo lô (đỉnh 3,08GB).

14. **Đợt A của phần còn lại (29/11/2026): tải dữ liệu nền cho curated và phân tích.** Mọi lượt tải chạy Chủ nhật 29/11/2026, 1 request/giây mỗi nguồn, không lần nào bị 429/403.

    | Việc | Request | Dòng raw | Ghi chú |
    |---|---|---|---|
    | Nến ngày VCI từ 2015, 412 mã và VNINDEX | 3.717 (một request mỗi mã mỗi năm, kể cả năm trước ngày niêm yết) | 759.663 dòng mới | 62 phút. VCI trả 502 liên tiếp khoảng 20 giây lúc 09:35: hai đơn vị (HTV, HU1 năm 2026) rơi sang VNDirect, sau đó lấy lại từ VCI bằng 2 request |
    | Nến ngày VNDirect cho VN30 từ 2015 (đối chiếu chéo, có giá gốc) | 360 (30 mã × 12 năm) | 74.125 | 6 phút. Job nến ngày thêm cờ `--only-source`, trạng thái tách file riêng theo nguồn |
    | Vĩ mô: Yahoo 6 chuỗi, FRED 4 chuỗi, từ 2015 | 10 (và 3 request tải lại ba chuỗi) | 29.995 | FRED `SP500` chỉ có từ 28/11/2016; FRED có 383 ngày không có giá trị (ngày nghỉ) |
    | Hồ sơ công ty (VNDirect `stocks` và `industry_classification` cấp 2) | 2 | 412 | 410 mã có ngành, AMY và DVV chưa có; cả 412 mã có ngày niêm yết |
    | Khối ngoại VNDirect từ 30/08/2018, 412 mã và VNINDEX | 1.152 (3 request mỗi mã có đủ lịch sử, 1 request cho mã mới; trang 1.000 dòng) | 791.508 | 19 phút cho 408 mã sau lượt thử 5 mã (13 request) |

    - Lớp clean sau đợt này: `daily_ohlcv` 1.053.414 dòng (trước 380.898; nguồn chọn vẫn là VCI, dòng VNDirect chỉ nằm ở raw); `foreign_flow` 791.508 dòng, 413 mã, không dòng nào bị loại, không dòng nào lệch `net_vol`; `macro_daily` 29.612 dòng, 10 chuỗi (bỏ 383 dòng không có giá trị); `company_profile` 412 dòng. Ba job clean mới chạy bằng `make etl-clean-ref` (57–76 giây cả ba).
    - Lỗi đã gặp và sửa: collector vĩ mô đặt tên file theo mã chuỗi, ba chuỗi `^TNX`, `^GSPC`, `^VIX` thành file bắt đầu bằng `_` nên Spark coi là file ẩn và bỏ qua (clean chỉ có 7 chuỗi). Nay tên bắt đầu bằng `_` hoặc `.` được thêm `s` phía trước (`s_TNX.parquet`); ba chuỗi đã tải lại.
    - Số file raw nhỏ tăng: `raw/daily_ohlcv` 4.680 file (51MB), `raw/foreign_flow` 3.479 file (40MB). Là đầu vào cho bài đo storage (trước/sau gộp), không gộp tại chỗ.
    - Quy tắc trạng thái của collector khối ngoại: khoá theo (mã, ngày bắt đầu, ngày kết thúc), nên chạy lại trong cùng ngày bỏ qua mã đã xong, sang ngày khác thì tải lại cả lịch sử của mã (khoảng 3 request).

15. **Đợt B (29/11/2026): lịch giao dịch, DQ 5 nhóm cho các bảng batch, tin RSS.**
    - `clean/trading_calendar` suy ra từ VNINDEX của `clean/daily_ohlcv`: 4.345 ngày lịch từ 05/01/2015 tới 27/11/2026, 2.971 ngày giao dịch, 134 ngày thường không giao dịch (nghỉ lễ). Job nằm trong `make etl-clean-ref`.
    - Job DQ các bảng batch (`make dq-tables`; `make dq` = bảng batch rồi nến phút; `make counts` in số dòng từng bảng): 88 chỉ số thuộc 5 nhóm, ghi `curated/dq_report`, 63 giây. **Mọi chỉ số mới ở mức chỉ đo** (không ngưỡng, không ảnh hưởng kết luận); ngưỡng đề xuất nằm trong JSON (`suggested_thresholds`) và `jobs/dq/README.md`, chưa áp dụng.
    - Số đo lần đầu (29/11/2026):
      - Completeness: nến ngày có 99,34% số (mã, phiên) kỳ vọng (thiếu 7.014 trên 1.060.428); 60 mã dưới 99%, 14 mã dưới 95%, thấp nhất CRV 65,7%. Khối ngoại 99,92%, thấp nhất 97,6%. 257 mã có nến từ 01/2015. Vĩ mô đủ 10 chuỗi, khoảng trống dài nhất 6 ngày (DCOILBRENTEU), trễ nhất 3 ngày.
      - Uniqueness: không bảng nào có khoá trùng (5 bảng clean và raw nến ngày).
      - Validity nến ngày: **32 dòng có giá không dương** (nguồn VCI trả giá 0 ở một số mã, dồn vào 12/08/2016 và 23/07/2018), 659 dòng `low` cao hơn giá mở/đóng, 695 dòng `high` thấp hơn giá mở/đóng, 3 dòng `high` thấp hơn `low`; các dòng này dồn vào những mã từng giao dịch ở sàn khác (TCI, ABR, ADP, PDV, BMJ, ...). Khối ngoại: 990 dòng `room_left` âm (17 ngày ở nhiều mã), không dòng nào lệch `net_vol`.
      - Bước nhảy giá: 4.973 (mã, phiên) lệch quá 7,5%, 2.648 quá 10% (thuộc 92 mã), 105 quá 20%. Trong 50 bước lớn nhất: 17 do giá 0 của nguồn, 2 do khoảng trống dài giữa hai phiên, 31 còn lại nằm ở 2015–2022 trên các mã từng ở sàn khác (biên độ UPCOM ±15%, HNX ±10%). Phiên 09/11/2026 của VBB, VFG, VNL, SFI được gắn ghi chú `nen_ngay_chua_ap_dieu_chinh_2026_11_09` (lợi suất quan sát −1,2% / −4,0% / −3,7% / −0,8%; bước giả kỳ vọng −3,5% / −2,5% / −3,7% / −4,0%), không tính là lỗi mới.
      - Đối chiếu chéo VCI ↔ VNDirect (raw, 32 mã, 74.420 cặp từ 2015): giá đóng cửa lệch không quá 0,1% ở 93,2% số cặp, không quá 1% ở 99,3%, lớn nhất 6,9%; lợi suất ngày lệch không quá 0,1 điểm phần trăm ở 99,84%, 30 ngày lệch quá 1 điểm (MCH, SHB, VIB, BSR: hai nguồn đặt ngày điều chỉnh khác nhau); khối lượng lệch không quá 1% ở 99,8%. 6 mã có đoạn dài hai nguồn lệch một tỷ lệ cố định 0,1–0,5%.
    - Tin RSS: client (thư viện chuẩn, không cần feedparser), producer vào topic `market_news`, job streaming vào `raw/market_news`, job clean. Ba feed đều dùng được: VnExpress kinh doanh, CafeF thị trường chứng khoán, Vietstock cổ phiếu. Phiên thử: 2 lượt quét cách nhau khoảng 20 phút, 6 request, mỗi lượt 130 tin (60 / 50 / 20), không tin nào bị loại, không lần nào 429/403. Lượt hai gửi lại đúng 130 tin đó; job streaming bỏ hết vì trùng `news_id`, `raw/market_news` và `clean/market_news` vẫn 130 dòng.

16. **Quy tắc clean nến ngày, ngưỡng DQ bảng batch, đợt D (29/11/2026).**
    - Clean nến ngày loại hẳn dòng có giá không dương và dòng `high < low` (đếm vào `rejected`, chi tiết ở `rejected_by_reason`); dòng sai quan hệ OHLC còn lại giữ nguyên và gắn cờ `low_gt_open_close` / `high_lt_open_close` vào `dq_flags`. Chạy lại: loại 35 dòng (32 giá không dương, 3 `high < low`), gắn cờ 1.319 dòng (643 và 676); `clean/daily_ohlcv` còn 1.053.379 dòng. Bước nhảy giá trên 7,5% / 10% / 20%: 4.973 → 4.955, 2.648 → 2.630, 105 → 88.
    - Mã chỉ số `VN30` giữ trong clean. Curated và phân tích chỉ dùng mã có trong `company_profile`, cộng `VNINDEX` khi cần giá trị chỉ số.
    - Ngưỡng DQ bảng batch tính vào kết luận (hằng số trong code DQ): khoá trùng = 0 ở 5 bảng clean và raw nến ngày; giá không dương = 0; độ đủ nến ngày và khối ngoại ≥ 99%; lợi suất VCI và VNDirect lệch không quá 0,1 điểm phần trăm ở ≥ 99% số cặp. Cả 10 kiểm tra đạt (độ đủ 99,34% và 99,92%; đối chiếu 99,84%). Các chỉ số khác vẫn chỉ đo.
    - Kiểm mẫu bằng dữ liệu đã có, không gọi nguồn:
      - 5 mã có độ đủ nến ngày thấp nhất (CRV 65,7%, TTE 78,4%, FDC 87,2%, PMG 90,2%, ASG 90,5%): trong 1.242 phiên thiếu có dòng khối ngoại, không phiên nào có khối lượng khối ngoại khác 0; trong 1.236 phiên thiếu kể từ 11/09/2023, không phiên nào có nến phút. Kết luận: đó là ngày không có giao dịch mà nguồn bỏ qua, không phải thiếu dữ liệu. Nguồn không nhất quán: cùng các mã này vẫn có dòng nến ngày khối lượng 0 ở những ngày khác (TTE 53,9% số dòng).
      - Bước nhảy trên 10% (sau khi bỏ giá 0 và cặp phiên cách nhau quá 10 ngày): 2.597 trên 2.616 rơi vào TRƯỚC ngày niêm yết HOSE của mã (theo `company_profile`), tức lúc mã giao dịch ở sàn có biên độ rộng hơn; chỉ 19 bước rơi vào sau. 10 bước kiểm mẫu: 5 bước từ 11/09/2023 đều khớp nến phút cùng ngày (nến ngày không sai); 8 trên 10 nằm trước ngày niêm yết HOSE; 5 bước 2019–2022 không kiểm được vì không có nến phút và khối ngoại bằng 0. `listed_date` của BMJ, ECO, MZG trong hồ sơ là ngày năm 2026, muộn hơn nhiều so với dữ liệu giá; chưa rõ là chuyển sàn thật hay hồ sơ sai.
    - Đợt D: `make curated` dựng `curated/market_daily` (2.971 phiên; `total_value` là xấp xỉ bằng giá đóng cửa điều chỉnh nhân khối lượng vì clean không có cột giá trị khớp lệnh; 918 phiên trước 30/08/2018 không có khối ngoại) và `curated/symbol_daily_features` (1.049.936 dòng, 412 mã, 4 file), 50 giây cả hai. `make market-sql` chạy 8 câu Spark SQL cho bốn chủ đề toàn sàn, độ rộng, thanh khoản, khối ngoại, 31 giây.
      - Phiên 09/11/2026 của VBB, VFG, VNL, SFI: phần phân tích nhân giá của 4 mã tới hết 06/11/2026 với hệ số trong `known_price_basis_diffs` trước khi tính (10.607 dòng); lớp clean không đổi.
      - Chống rò rỉ: `feature_available_at` là mốc muộn nhất của mọi dòng đầu vào; job tự kiểm mọi dòng có `feature_available_at` không muộn hơn 15:30 của ngày dự đoán và dừng, không ghi gì nếu có vi phạm. Lần chạy đầu: 1.049.936 dòng, 0 vi phạm. Hệ quả thiết kế: khối ngoại 5 phiên lấy tới phiên liền trước (dữ liệu ngày t chỉ có lúc 18:00); vĩ mô lấy theo thời điểm có dữ liệu, không theo ngày lịch.
      - Nhãn `label_up_t5`: 45,9% là 1 trên 1.047.876 dòng có nhãn.

17. **Curated chỉ dùng dữ liệu từ ngày niêm yết HOSE; mô hình và kiểm rò rỉ (29/11/2026).**
    - Curated (`market_daily`, `symbol_daily_features`) và các khung của Spark SQL chỉ dùng nến ngày và khối ngoại của mỗi mã từ `listed_date` trong `company_profile`; lớp clean giữ nguyên. Dòng trước ngày niêm yết bị bỏ trước mọi phép tính cửa sổ, nên phiên HOSE đầu tiên của mã không có lợi suất.
    - Đối chiếu `listed_date` với ngày chuyển sàn suy ra trong `dq_notes.yaml` (28 mã có giai đoạn `truoc_chuyen_san`), bằng dữ liệu đã có: 26 mã trùng đúng ngày (gồm BMJ 20/11/2026, MZG 02/07/2026). ECO lệch 37 ngày (hồ sơ 02/10/2026; nến phút theo giờ HOSE từ 26/08/2026, bằng chứng yếu vì không có khoảng trống chuyển sàn); HNA lệch 16 ngày (hồ sơ 12/01/2024; suy ra 27/12/2023). Chưa sửa: bộ lọc dùng `listed_date` của hồ sơ cho cả hai mã.
    - Cả 412 mã có `listed_date`. 103 mã có nến ngày trước ngày niêm yết (đều sớm hơn trên 30 ngày), tổng 104.542 dòng bị bỏ; không mã nào mất hết dữ liệu. 25 mã còn dưới 250 phiên sau khi lọc (10 mã mới niêm yết, 15 mã chuyển sàn gần đây; ít nhất: BMJ 5, AMY 5, HIO 9, GDA 11).
    - Sau khi lọc: `symbol_daily_features` 945.394 dòng (trước 1.049.936), 412 mã; lợi suất ngày lệch quá 10% còn 14 dòng (trước 2.630 ở lớp clean), quá 7,5% còn 24; tỷ lệ nhãn 1 là 46,15% (trước 45,90%); kiểm chống rò rỉ 945.394 dòng, 0 vi phạm.
    - Tên ngành trong kết quả SQL: `company_profile.icb_code` là mã ICB cấp 2; tên lấy từ bảng ICB chuẩn 19 ngành chép tay trong `stocklake/analytics/icb.py`, vì lúc tải bảng ngành chỉ lưu mã. Ba tên (0500, 1300, 9500) đã thấy khớp nguồn; lấy lại tên từ nguồn cần 1 request VNDirect, chưa gọi.
    - `market_daily.total_value` vẫn là XẤP XỈ: giá đóng cửa đã điều chỉnh nhân khối lượng, vì clean không có cột giá trị khớp lệnh; thấp hơn giá trị thật ở các năm xa. Không dùng con số này như giá trị giao dịch chính thức.
    - Mô hình (`make ml`, 70 giây, đỉnh worker 2,45GB, ghi 24 dòng vào `curated/ml_results`): Logistic Regression của Spark MLlib trên 7 feature và một cờ thiếu khối ngoại; điền trung vị và chuẩn hoá theo thống kê của tập train; tham số cố định (regParam 0,01), không dò trên tập test; ngưỡng 0,5. Chia theo thời gian: train tới hết 2023 (672.810 dòng), validation 2024 (93.028), test 2025–2026 (177.496). Bảng không có cột tập đánh giá nên cột `model` ghi dạng `logreg@validation`.

      | Kịch bản | Mô hình | Validation: Accuracy / F1-macro / AUC | Test: Accuracy / F1-macro / AUC |
      |---|---|---|---|
      | Sạch | Logistic Regression | 0,545 / 0,395 / 0,533 | 0,572 / 0,439 / 0,540 |
      | Sạch | Lớp đa số | 0,540 / 0,351 / 0,500 | 0,564 / 0,361 / 0,500 |
      | Sạch | Persistence | 0,481 / 0,478 / 0,463 | 0,488 / 0,480 / 0,462 |
      | Rò rỉ 1: chia ngẫu nhiên | Logistic Regression | 0,546 / 0,422 / 0,531 | 0,544 / 0,420 / 0,533 |
      | Rò rỉ 2: vĩ mô cùng ngày | Logistic Regression | 0,545 / 0,397 / 0,534 | 0,571 / 0,436 / 0,541 |
      | Rò rỉ 3: chuẩn hoá cả ba tập | Logistic Regression | 0,545 / 0,396 / 0,533 | 0,572 / 0,439 / 0,540 |

      - Mô hình sạch chỉ nhỉnh hơn lớp đa số (Accuracy cao hơn 0,5–0,8 điểm phần trăm, AUC 0,53–0,54) và gần như luôn đoán "không tăng" (chỉ 4–8% dự đoán là tăng). Đây là kết quả hợp lệ như mục 5(d) đã lường; không chỉnh gì để đẹp số.
      - Ba kịch bản rò rỉ KHÔNG làm chỉ số tăng rõ trên bộ feature này. Chia ngẫu nhiên chỉ nâng F1-macro ở validation (0,395 → 0,422), AUC không đổi; vĩ mô cùng ngày và chuẩn hoá cả ba tập thay đổi dưới 0,003. Lý do nhìn từ dữ liệu: feature vĩ mô là độ biến động 20 phiên nên lệch một ngày gần như không đổi giá trị; thống kê chuẩn hoá của 0,94 triệu dòng gần như bằng của tập train. Bài kiểm vẫn có ý nghĩa ở chỗ bộ kiểm tự động bắt được rò rỉ: kịch bản vĩ mô cùng ngày có 938.230 dòng dùng quan sát chưa có tại thời điểm dự đoán; ba kịch bản còn lại 0 dòng.
      - Persistence (đoán tăng nếu 5 phiên trước tăng) kém hơn cả lớp đa số về Accuracy và có AUC dưới 0,5: lợi suất 5 phiên có xu hướng đảo chiều nhẹ, khớp với hệ số âm của `ret_1d`, `ret_5d` trong mô hình.

18. **Feature S&P 500 cho bài kiểm rò rỉ, tên ngành theo nguồn, chạy thử bốn bộ benchmark (29/11/2026).**
    - ECO và HNA giữ `listed_date` của hồ sơ, không sửa. 25 mã dưới 250 phiên giữ trong curated và chưa lọc khỏi mô hình.
    - Tên ngành: gọi 1 request VNDirect `/v4/industry_classification` (industryLevel 2), 19 ngành. 8 tên khớp bảng chép tay; 11 tên lệch đã sửa theo `vietnameseName` của nguồn (1700 Tài nguyên, 2300 Xây dựng & Vật liệu, 2700 Hàng hóa và dịch vụ công nghiệp, 3300 Ôtô & linh kiện phụ tùng, 3500 Thực phẩm & Đồ uống, 3700 Đồ dùng cá nhân và đồ gia dụng, 5300 Dịch vụ bán lẻ, 5500 Phương tiện truyền thông, 5700 Du lịch & Giải trí, 7500 Dịch vụ tiện ích, 9500 Công nghệ). Ghi chú ở quyết định 17 rằng 9500 đã khớp nguồn là sai.
    - Feature mới `sp500_ret_1d` (cột mới trong contract `symbol_daily_features`): lợi suất 1 phiên của `^GSPC`. Bản sạch lấy as-of theo `available_at` của cả hai quan sát dùng để tính (<= 15:30 giờ VN ngày t); kịch bản rò rỉ 2 lấy theo cùng ngày lịch (`obs_date <= t`) cho cả `macro_vol_20d` lẫn `sp500_ret_1d`. `make curated`: 945.394 dòng, 0 vi phạm rò rỉ, `sp500_ret_1d` null 216 dòng. Không đổi siêu tham số hay cách chia tập.
    - `make ml` sau khi thêm feature (68 giây):

      | Kịch bản | Mô hình | Validation: Accuracy / F1-macro / AUC | Test: Accuracy / F1-macro / AUC |
      |---|---|---|---|
      | Sạch | Logistic Regression | 0,549 / 0,414 / 0,538 | 0,572 / 0,456 / 0,541 |
      | Sạch | Lớp đa số | 0,540 / 0,351 / 0,500 | 0,564 / 0,361 / 0,500 |
      | Sạch | Persistence | 0,481 / 0,478 / 0,463 | 0,488 / 0,480 / 0,462 |
      | Rò rỉ 1: chia ngẫu nhiên | Logistic Regression | 0,547 / 0,432 / 0,534 | 0,545 / 0,430 / 0,537 |
      | Rò rỉ 2: vĩ mô cùng ngày | Logistic Regression | 0,547 / 0,436 / 0,552 | 0,565 / 0,470 / 0,536 |
      | Rò rỉ 3: chuẩn hoá cả ba tập | Logistic Regression | 0,549 / 0,414 / 0,538 | 0,572 / 0,457 / 0,541 |

      - Kịch bản rò rỉ 2 giờ có chênh lệch nhưng không nhất quán: trên validation AUC +0,014 và F1-macro +0,022; trên test AUC −0,005, Accuracy −0,007, F1-macro +0,014. Mô hình có dùng tín hiệu rò rỉ (hệ số chuẩn hoá của S&P 0,053 ở bản sạch, 0,103 ở bản cùng ngày) nhưng không đủ để vượt bản sạch trên test. Rò rỉ 1 và 3 vẫn không làm chỉ số tăng. Báo cáo ghi đúng như vậy.
      - Bộ kiểm tự động: kịch bản cùng ngày có 942.361 dòng dùng quan sát chưa có (938.230 do độ biến động vĩ mô, 914.167 do S&P); ba kịch bản còn lại 0 dòng.
    - Benchmark: orchestrator chạy trên host (`benchmarks/<bộ>/run.py`, chỉ stdlib, dùng chung `benchmarks/common.py`), job Spark in JSON, kết quả ghi `benchmarks/results/<bộ>_<run_id>.json|csv` theo cột của `benchmark_results`. spark-driver mount thêm `./benchmarks` (chỉ đọc). Dữ liệu benchmark ghi dưới `/bench/` trên HDFS và topic Kafka `bench-*`, không ghi vào `/data` hay topic thật; script không xoá gì.
    - Số CHẠY THỬ một lần (chưa phải đo chính thức):
      - Storage (26.918.886 dòng nến phút): `year` 4 file 273MB, `year/symbol` 1.607 file 503MB (clean hiện tại `year/month` 39 file 352MB). Đọc nguội / nóng: một mã một năm 8,0 / 0,9 giây so với 14,8 / 5,7; một tháng 9,7 / 2,0 so với 19,5 / 5,7; quét toàn bộ 8,7 / 1,3 so với 20,9 / 7,1. Raw so với clean: nến ngày 4.680 file 53MB đọc 22,2 / 7,9 giây so với 12 file 25MB đọc 7,6 / 0,9; khối ngoại 3.479 file 20,2 / 6,3 so với 9 file 7,4 / 0,8.
      - Scale-out (dữ liệu thật, không nhân bản; 1 lần làm nóng + 5 lần đo): trung vị 4,53 / 2,89 / 2,33 giây với 1 / 2 / 3 worker (độ lệch 0,50 / 0,40 / 0,51), tăng tốc 1,57 và 1,94 lần. Job chỉ dài 2–5 giây nên phần cố định chiếm tỷ trọng lớn.
      - Streaming (trigger 10 giây, 60 giây mỗi tốc độ): p50 / p95 là 6,9 / 11,2 giây ở 500 msg/giây; 7,4 / 11,7 ở 2.000; 7,7 / 12,6 ở 5.000; 7,9 / 12,2 ở mục tiêu 10.000 (đạt 9.833 msg/giây).
      - Chịu lỗi: dừng `datanode2` giữa job: job xong, kết quả khớp, 84 giây so với 23 giây lúc khoẻ; NameNode coi DataNode chết sau 40 giây, đỉnh 8.534 block thiếu bản sao, hồi phục 19 giây sau khi khởi động lại, `fsck /data` HEALTHY. Dừng `spark-worker2`: job xong, kết quả khớp, 30,5 giây so với 26,6; mất 1 executor, 4 task lỗi được chạy lại; worker trở lại sau 4,5 giây. `kill -9` driver streaming giữa 120.000 bản tin, nghỉ 16 giây, chạy lại cùng checkpoint: 0 mất, 0 trùng, bắt kịp 36 giây sau lúc kill.

19. **Dashboard đọc curated và kết quả benchmark; dọn dữ liệu chạy thử; nguyên nhân job chậm khi tắt DataNode (29/11/2026).**
    - Dashboard (Streamlit, chỉ import `stocklake.contracts`, `stocklake.common`, không Spark) có thêm 6 trang: Thị trường, Độ rộng thị trường, Khối ngoại (`market_daily`, `symbol_daily_features`), Chất lượng dữ liệu (`dq_report`), Mô hình (`ml_results`), Benchmark (`benchmarks/results/*.json`, mount chỉ đọc vào container dashboard). Đã mở cả 7 trang trên PC với dữ liệu thật: không trang nào lỗi hay thiếu dữ liệu. Giới hạn: `ml_results` không lưu số dòng bộ kiểm rò rỉ bắt được, nên trang Mô hình hiện câu kết luận chép từ quyết định 18 kèm ghi chú nguồn. Khối ngoại toàn sàn chỉ có từ 30/08/2018.
    - Kiểm rò rỉ: chấp nhận kết quả của quyết định 18, không thêm feature. Báo cáo ghi: kịch bản rò rỉ 2 (vĩ mô cùng ngày) chỉ nhỉnh hơn bản sạch trên validation (AUC 0,552 so với 0,538), không vượt bản sạch trên test (AUC 0,536 so với 0,541); bộ kiểm tự động bắt được 942.361 dòng dùng quan sát chưa có ở kịch bản này, 0 ở ba kịch bản còn lại.
    - Dữ liệu chạy thử ngày 29/11/2026 đã xoá theo duyệt: HDFS `/bench` (827MB, 4 thư mục của các lần chạy) và 5 topic `bench-*`; `/data` và các topic `intraday_prices`, `market_news`, `smoke_test` giữ nguyên. Còn 56KB file metrics tạm của lần chạy thử trong container spark-driver (`/tmp/stocklake-bench/`), không thuộc danh sách được xoá.
    - Script benchmark có cờ `--cleanup` (mặc định tắt): sau khi ghi kết quả, xoá đúng `/bench/<bộ>/<run_id>`, topic `bench-` chứa `run_id` và thư mục tạm của lần chạy đó; chỉ dọn khi lần chạy thành công (`--cleanup-on-failure` để dọn cả khi lỗi); đường dẫn và tên topic khác bị từ chối. Đã kiểm trên cụm bằng hai lần chạy nhỏ (storage, streaming): dọn đúng, không còn gì.
    - Scale-out: lần đo chính thức dùng nhân bản ×3 (`--replicate 3`), ghi hệ số nhân trong kết quả. Chưa đo.
    - Job chậm thêm ~60 giây khi tắt DataNode (chỉ đọc log và cấu hình đã có, không dừng thêm container): executor đang mở kết nối ĐỌC tới datanode2 vừa dừng; kết nối mới tới container đã dừng không bị từ chối mà treo cho tới khi hết `dfs.client.socket-timeout` = 60.000 ms (không đặt trong `conf/`, dùng mặc định Hadoop), rồi client mới chuyển sang bản sao ở datanode1/3. Log executor có 4 lần `ConnectTimeoutException: 60000 millis ... datanode2`, cùng kết thúc lúc 09:41:42 UTC (dừng lúc 09:40:41); chúng chạy song song nên chỉ tính một lần vào thời gian job (70,3 − 10,6 = 59,7 giây). Không task nào lỗi vì client HDFS tự chuyển bản sao. Phía ghi không bị ảnh hưởng: tới lúc ghi, NameNode đã loại datanode2 (09:41:30) và cấp block cho datanode1/3. Heartbeat đã chỉnh chỉ quyết định lúc NameNode báo chết, không rút ngắn được thời gian chờ của client đang đọc.
      - Đề xuất, CHƯA sửa: nếu muốn minh hoạ tinh chỉnh thì đặt `spark.hadoop.dfs.client.socket-timeout=10000` (dự kiến còn chờ ~10 giây, chưa đo) và chạy thêm một lượt, báo cáo hai số đo song song. Đánh đổi: đây cũng là timeout đọc/ghi socket thường ngày, đặt thấp trên một máy đang bận (Kafka, Spark, GC) dễ gây lỗi giả và thử lại; không nên dưới 10 giây. Khuyến nghị giữ cấu hình hiện tại và ghi vào báo cáo như một phát hiện: chịu lỗi ở đây nghĩa là kết quả đúng, không phải không chậm.

20. **Bộ kiểm rò rỉ lưu thành bảng, đo chính thức 5 bộ benchmark, kiểm tra tái lập (30/11/2026).**
    - Bảng curated mới `ml_leakage_guard`, khoá (`run_id`, `scenario`): `make ml` ghi số dòng bộ kiểm rò rỉ của từng kịch bản. Trang Mô hình đọc bảng này thay câu chép từ Planning. Chạy lại `make ml` (không đổi siêu tham số, feature, cách chia tập): chỉ số trùng lượt trước; kịch bản vĩ mô cùng ngày 942.361 / 943.334 dòng vi phạm, ba kịch bản còn lại 0.
    - Dashboard hiện ô trống thay "None" (bảng chịu lỗi, bảng bộ kiểm). Từ điển dữ liệu đủ mô tả mọi cột của 3 lớp, có đường dẫn HDFS, phân vùng, topic. Cột giá nến ngày ghi rõ VNINDEX, VN30 tính bằng điểm.
    - `make bench-summary` sinh 9 biểu đồ PNG (5 bộ benchmark, DQ, ML) trong container dashboard (thêm matplotlib 3.10.9 vào nhóm `dashboard`).
    - Đo chính thức 5 bộ (`--official --cleanup`, lần lượt, `make health` OK sau mỗi bộ). Số và danh sách biểu đồ ở `docs/ket_qua_bao_cao.md`. Tóm tắt: phân vùng `year` đọc nhanh hơn `year/symbol` ở mọi truy vấn (một mã một năm 7,7 so với 14,8 giây khi nguội); scale-out ×3 dữ liệu tăng tốc 1,54 và 1,98 lần với 2 và 3 worker; streaming p95 10,2–12,6 giây ở 500–10.000 msg/giây (đạt 9.933 ở mức 10.000); tắt DataNode: kết quả đúng, chậm thêm 61,5 giây (timeout đọc 60 giây, quyết định 19, cấu hình giữ nguyên); tắt worker: chậm thêm 1,8 giây; kill consumer: 0 mất, 0 trùng.
    - Kiểm tra tái lập (theo duyệt): sao lưu `/data/raw` (10.299 file, 712.005.818 byte, danh sách đường dẫn và kích thước khớp HDFS) và collector state ra đĩa host `~/backups/stocklake-20261130/` (giữ lại); `make clean-all CONFIRM=yes`, `make up`, `make e2e-sample` trên PC sạch; xoá `/data`, `/checkpoints` của e2e; khôi phục raw (danh sách khớp từng file) và state (md5 khớp), không gọi nguồn; dựng lại clean, curated, `make dq`, `make ml`. Từ lúc e2e xong tới khi đếm xong khoảng 12 phút.
      - Lần đầu `make e2e-sample` trên PC sạch lỗi ở bước replay: volume Kafka mới không có topic, broker không tự tạo. Sửa: `e2e-sample` gọi `make topics` trước. Lần chạy lại qua (279 giây, 0 lỗi 429/403).
      - Số dòng: 7 bảng raw và 6 bảng clean nguồn khớp đúng từng dòng (vd `intraday_1m` 26.921.142, `daily_ohlcv` 1.053.391). Lệch 5 bảng, đều do trạng thái trước khi xoá chứ không do mất dữ liệu:
        - `trading_calendar` 4.345 → 4.348 (+28, 29, 30/11) và `market_daily` 2.971 → 2.972 (+30/11), `symbol_daily_features` 945.394 → 945.404 (+10 dòng ngày 30/11 của 10 mã mẫu). Trước khi xoá, `make etl-clean-ref` và `make curated` chạy lần cuối ngày 29/11, trước khi các lượt `e2e-sample` ngày 30/11 thêm nến 30/11 vào clean; lượt dựng lại dùng clean hiện tại. Bộ kiểm rò rỉ theo đó cũng +10 dòng (943.344 kiểm, 942.371 vi phạm ở kịch bản vĩ mô cùng ngày).
        - `dq_report` 630 → 117 và `ml_results` 72 → 24: hai bảng ghi nối thêm mỗi lượt; trước khi xoá có 17 lượt DQ và 3 lượt ML, sau chỉ còn 1 lượt mỗi loại. Mọi kiểm tra có ngưỡng đều đạt; 2 dòng không đạt là kiểm tham khảo `__all_data` với cùng giá trị như trước (0,965 và 47). 24 chỉ số ML trùng lượt trước tới 3 chữ số thập phân (vd sạch, test: 0,572 / 0,456 / 0,541).
      - `/bench` không còn sau `clean-all` (đã duyệt xoá 3 thư mục rỗng).
      - `make e2e-sample` chạy SAU khi khôi phục thì lỗi ở `verify-replay` (raw 0 / 11.276 bản tin): xem việc còn mở.

21. **Khôi phục raw streaming từ bản sao lưu: đầu ra sink cũ vào `_restored/<id>`, job dừng khi checkpoint không khớp sink (01/12/2026).**
    - Khi khôi phục raw từ bản sao lưu, đầu ra cũ của mỗi sink streaming (`raw/intraday_prices`, `raw/market_news`; file dữ liệu cùng `_spark_metadata` của nó) đặt vào `<bảng>/_restored/<restore_id>`. Không khôi phục `/checkpoints`. Sink bắt đầu nhật ký mới ở gốc bảng.
    - Job raw → clean (`read_stream_table`, `list_input_dirs`) và `make counts` đọc gộp gốc bảng với từng `_restored/*`. Mỗi thư mục đọc qua nhật ký `_spark_metadata` của chính nó, nên dữ liệu cũ và mới đều giữ exactly-once. Spark và reader pyarrow bỏ qua thư mục tên bắt đầu bằng "_", nên đọc gốc bảng không đếm trùng. `verify-replay` chỉ đọc gốc bảng (run id của lượt replay là mới).
    - Job streaming kiểm trước khi start query: nếu batch cuối trong `_spark_metadata` của sink lớn hơn batch cuối trong `offsets/` của checkpoint (checkpoint mới coi như chưa có batch) thì dừng với `SinkCheckpointMismatch`, thông báo chỉ cách khôi phục. Không có cờ bỏ qua: bỏ qua chỉ làm mất dữ liệu. Ca chạy tiếp và ca kill consumer có batch sink ≤ batch checkpoint nên không bị chặn.
    - Không chọn: gieo checkpoint để batch tiếp theo là 86, hay sửa hoặc gộp `_spark_metadata`. Cả hai phụ thuộc định dạng nội bộ của Spark (nhật ký offset/commit, state store của bước khử trùng). Cũng không chọn khôi phục bỏ `_spark_metadata`: khi sink ghi batch mới, Spark chỉ đọc file có trong nhật ký mới và dữ liệu cũ biến mất khỏi ETL mà không báo lỗi.
    - Contract: `paths.RESTORED_DIR`, `paths.restored_path`, `paths.STREAMING_SINK_TABLES`; từ điển dữ liệu ghi thêm ở hai bảng. Ngưỡng DQ không đổi. Nhóm trưởng chọn hướng (giữ dữ liệu streaming cũ, job dừng với lỗi rõ ràng) ngày 01/12/2026; thiết kế chi tiết do subagent đề xuất.
    - Nhật ký `_spark_metadata` lưu đường dẫn TUYỆT ĐỐI của file lúc ghi. Đầu ra đã chuyển vào `_restored/<id>` không đọc được bằng Spark như một sink (FileNotFound trỏ về chỗ cũ). Vì vậy `read_stream_table` đọc gốc bảng bằng Spark, còn mỗi `_restored/<id>` thì tự đọc nhật ký của nó (`sink_log_relpaths`: file `.compact` mới nhất và các batch sau đó, áp add/delete), lấy phần `k=v/.../part-*` ghép vào chỗ mới. File không có trong nhật ký vẫn bị bỏ qua. Chỉ đọc nhật ký, không sửa. Thiết kế ban đầu bỏ sót điểm này; lượt `make e2e-sample` đầu tiên ngày 01/12 lỗi ở bước clean nến phút. Đã sửa, và test chuyển hẳn thư mục (không chép) để bắt ca này.
    - Kết quả trên PC ngày 01/12/2026 (theo duyệt): chuyển `raw/intraday_prices` (516 file, 29,5MB) và `raw/market_news` (6 file) vào `_restored/20261130`, xoá `/checkpoints/intraday_to_raw`. Trước đó guard đã chặn cả hai job trên cụm thật (mã 2, không ghi dòng nào). `make e2e-sample` lần 1 lỗi ở bước clean như trên; sửa xong lần 2 qua (295 giây, 0 lỗi 429/403, replay 11.276/11.276). `make test` 978 qua, 16 bỏ qua. `make counts`: 18/19 bảng khớp số sau khôi phục; raw `intraday_prices` +45.104 = 4 lượt replay × 11.276 còn trong Kafka (2 lượt ngày 30/11, 2 lượt ngày 01/12), vì checkpoint đã xoá nên sink đọc topic từ đầu. Phần `_restored` giữ đủ 1.003.246 dòng.
    - Rủi ro: khôi phục hai lần sinh hai thư mục chồng dữ liệu (clean khử trùng theo khoá, nhưng số dòng raw cộng đôi); `hdfs dfs -put` vào đích đã có sẽ lồng thêm một cấp, nên kiểm `hdfs dfs -test -e` trước.

22. **Mở lại phạm vi sau mốc "từ 21/12 không thêm tính năng" (20/12/2026).**
    - Mốc ở Lát 4 (mục 6) bỏ. Nhóm làm thêm các việc V1–V15 trong `ViecHoanThien_Nhom17.md` (lập 20/12/2026, dựa trên bản kiểm `KiemTra_DoAn_Nhom17.md` ngày 19/12/2026) tới hết 29/12/2026, rồi chuyển sang báo cáo.
    - Lý do: bản kiểm chỉ ra lỗ hổng ở phần lưu trữ (B3: chưa so CSV / Parquet / Parquet phân vùng, chưa so snappy với zstd) và phần realtime (producer giá phút chưa chạy phiên thật). Đây là trọng tâm của đề tài nên ưu tiên hơn mốc đóng băng.
    - Bắt buộc: V1, V2 (bench định dạng và codec, chỉ ghi dưới `/bench/`), V3 (biểu đồ), V14 (tài liệu), V15 (kiểm tra cuối). Nên làm: V4 (producer realtime 1–2 phiên thật), V5 (đếm raw streaming theo nguồn), V6 (cron), V7 (số DQ/ML gốc vào repo), V8 (dọn compaction), V10 (thống kê dữ liệu), V11 (hình kiến trúc), V13 (tài liệu bảo mật). Tuỳ chọn: V9, V12.
    - Phân vùng `year/symbol`: không sửa code; báo cáo ghi chọn `year`/`year/month` là điểm cộng, kèm số đo `storage-20261130T123038Z`.
    - Giữ nguyên: ngưỡng DQ; quyết định 21 (không xoá hay tạo mới `/checkpoints/intraday_to_raw`); benchmark chỉ ghi `/bench/` và topic `bench-*`; không chạy `make clean-all`; không chạy `make e2e-sample` trong các ngày chạy V4; giới hạn 1 request/giây mỗi nguồn.

### Trạng thái V1–V15 và việc còn mở (20/12/2026)

Số đo và file nguồn: `docs/ket_qua_bao_cao.md`.

| Việc | Trạng thái 20/12 | Kết quả |
|---|---|---|
| V1, V2 | Xong | `storage-20261220T063824Z` (chính thức, 3 vòng), mục 2.1b |
| V3 | Xong | `summary_storage_format.png`, `summary_storage_codec.png` |
| V4 | Xong 2 phiên 21/12 và 22/12 (cron 8:55 bật, 15:05 tắt rồi `stream-intraday-once`) | Mục 1.3: 6.187 và 6.133 nến `vci`, 30 mã, 0 lỗi 429/403 |
| V5 | Xong | `counts_20261221T082021Z.json`: raw `intraday_prices` replay 1.048.350, vci 6.187 |
| V6 | Cron chạy được: lượt 21/12 có sự cố, đã khôi phục; lượt 22/12 với script đã sửa mã thoát 0. Tiêu chí chạy lại cùng ngày ĐẠT ở lần 2 (23/12, 18:41–18:56): 9/9 bảng giữ nguyên số dòng, `make daily` mã thoát 0, 0 lỗi 429/403; khối ngoại không được tải lại (state trong ngày). Lần 1 (22/12) chưa đạt: clean `macro_daily` +2 (`^GSPC`, `^TNX` ngày 22/12: thị trường Mỹ mở cửa giữa hai lượt) | Mục 1.4; script sửa ở `183ba5c`; `counts_20261222T113442Z.json`; trước/sau chạy lại: `counts_20261222T145855Z.json`, `counts_20261222T151433Z.json` (22/12), `counts_20261223T114100Z.json`, `counts_20261223T115600Z.json` (23/12) |
| V7 | Xong | `dq_report_20261130.*`, `ml_results_ml-20261130T163149-116db1.*`, `ml_leakage_guard_*` |
| V8 | Xong | Bỏ stub compaction |
| V9 | Xong | `streaming-20261220T065550Z`, mục 2.3b |
| V10 | Xong, chạy lại 22/12 | `data_profile_20261222T131946Z`, mục 1.2 |
| V11 | Xong | `docs/figures/kien_truc.svg`, `trien_khai.svg` |
| V12 | Xong | `data_sample/` (3,6MB), file `intraday_prices` là `source=vci` ngày 21/12 |
| V13 | Xong | `docs/bao_mat.md` |
| V14 | Xong | Mục 1.3, 1.4 đã điền số |
| V15 | Xong (`make test` 1019 qua, `ruff` sạch, `make docs` không đổi từ điển, `make health` OK) | `counts_20261221T165530Z.json` sau tải bù nến phút (19 bảng, thiếu `curated.benchmark_results`); `fsck /data` HEALTHY 21/12 sau tải bù (10.416 file, 0 block thiếu/hỏng); sao lưu `~/backups/stocklake-20261220/` (toàn bộ `/data`, `/checkpoints`) và `~/backups/stocklake-20261221/` (curated, raw `intraday_prices`, `market_news`, `foreign_flow`, `macro_daily`, `intraday_history` sau tải bù; 694MB, khớp số file và byte với HDFS); 22/12 21:54: `fsck /data` HEALTHY (10.423 file, 0 block thiếu/hỏng), log trên PC `~/logs/phaseB/fsck_20261222.log`; sao lưu toàn bộ `/data` (10.423 file, 1.173.209.885 byte), `/checkpoints` (35 file, 1.560.913 byte) và collector state ở `~/backups/stocklake-20261222/`, khớp từng file với HDFS, lấy trước lượt chạy lại V6 22/12; 23/12: `counts_20261223T114100Z.json`, `counts_20261223T115600Z.json` trước/sau lượt chạy lại V6 lần 2 (19 bảng) |

- ĐÃ XỬ LÝ 21/12 (nhóm duyệt cách kết hợp; số ở `ket_qua_bao_cao.md` mục 1.4): chép lại đúng 419 file từ bản sao lưu 20/12, tải lại khối ngoại 413 mã từ 30/08/2018 và 6 chuỗi Yahoo từ 2015 (0 lỗi 429/403, không gọi FRED), dựng lại clean ref, curated, DQ, counts, profile; khối ngoại 798.116 dòng, không file nào ít dòng hơn bản sao lưu. SỰ CỐ V6 (lượt cron 21/12/2026 18:00, log `~/logs/cron/daily_20261221_180001.log`): `daily_pipeline.sh` truyền `--start` (5 ngày) cho cả khối ngoại và vĩ mô, mà hai collector này ghi đè nguyên file bằng khoảng vừa lấy. Kết quả: 413 file raw `foreign_flow/source=vndirect/year=2026` chỉ còn 16–21/12 (raw/clean 791.508 → 702.006 dòng); 6 file raw `macro_daily/source=yahoo` chỉ còn 3–4 dòng (raw 29.995 → 11.942); clean và curated (`market_daily`, `symbol_daily_features`) dựng lại từ dữ liệu bị cắt. Nến ngày không bị (collector lấy trọn năm). FRED trả 403 một lần (DGS10), job tự dừng gọi FRED. Đã sửa script (commit `183ba5c`: bỏ `--start` cho hai bước này, tạm chỉ gọi Yahoo); Bản sao lưu 20/12 có đủ các file bị cắt.
- ĐÃ XỬ LÝ 22/12: `dq-intraday` sau lượt V6 22/12 đạt 7/8 do BMI được nguồn điều chỉnh giá (0,9587) mà nến phút lịch sử chưa lấy lại; tải bù nến phút 412 mã tới 22/12 (0 lỗi 429/403), nay 8/8. Pipeline ngày không có bước này nên sẽ lặp lại khi có mã điều chỉnh giá: `make weekly-check` cảnh báo, cách làm ở `huong_dan_chay.md` ("Vận hành dài ngày"). Ngưỡng không đổi.
- CÒN MỞ (23/12): `dq-intraday` đạt 7/8 do CCI, CMG được nguồn điều chỉnh giá (0,9741; 0,9091) mà nến phút lịch sử chưa lấy lại; cần chạy `make ingest-intraday-history` ngoài 8:55–15:05 và lượt cron 18:00. Ngưỡng không đổi.
- CÒN MỞ (23/12): raw/clean `macro_daily` thiếu ngày 22/12 của `^GSPC`, `^TNX`, `^VIX`, `DX-Y.NYB` từ lượt cron 23/12 (Yahoo không trả giá đóng cửa ngày này, collector ghi đè nguyên file). Kiểm lại sau các lượt cron tới; nếu vẫn thiếu, nhóm quyết định có sửa collector để không ghi đè khi mất ngày đã có hay không.
- CÒN MỞ: FRED trả 403 (DGS10); pipeline chỉ gọi Yahoo, nhóm quyết định khi nào thử lại FRED.
- ĐÃ XỬ LÝ 21/12: tải bù nến phút 01–21/12 cho 412 mã (560 request, 0 lỗi 429/403, 16 mã điều chỉnh giá được lấy lại các năm cũ); clean `intraday_1m` 27.356.534 dòng, `dq-intraday` đạt 8/8 kiểm có ngưỡng. Trước đó, `dq-intraday` sau lượt V6 (và sau khôi phục) không đạt 3 kiểm có ngưỡng (`intraday_day_coverage_ratio` 0,9978, `intraday_symbol_coverage_ratio_min` 0,9385, `intraday_close_symbols_fixed_ratio_run_unexplained` 16): lịch giao dịch nay có 01–21/12 nhưng nến phút chỉ có 21/12 của 30 mã VN30 (chưa nạp lịch sử phút từ 01/12), và nguồn vừa điều chỉnh giá một số mã (vd AFX hệ số 0,769). `dq-tables` không đạt `foreign_flow_session_coverage_ratio` 0,88 do sự cố trên; sau khôi phục đạt 10/10. Ngưỡng không đổi.
- Cụm và cron chạy tiếp khoảng 1 tháng, tới khi xong môn; kiểm hằng tuần bằng `make weekly-check`, cách gỡ ở `huong_dan_chay.md` ("Vận hành dài ngày", "Khi xong môn").
- Crontab của `dave` trên PC có 4 dòng gắn thẻ `# stocklake-reboot` (từ 22/12, bật lại cụm sau khi PC khởi động), `# stocklake-realtime-start`, `# stocklake-realtime-stop`, `# stocklake-daily`. Gỡ: `crontab -l | grep -vxFf conf/cron/stocklake.cron | crontab -`.
- Sao lưu trước pha B: `~/backups/stocklake-20261220/` (`/data` 10.405 file, 1.155.796.872 byte; `/checkpoints` 19 file), khớp HDFS từng byte.
- Không có job streaming chạy liên tục: `intraday_to_raw` chạy kiểu availableNow sau phiên (cron 15:05). Chạy liên tục cùng lúc sẽ tranh checkpoint với lượt đó.
- `summary_dq_history.png` chỉ còn 2 lượt (30/11) vì `curated/dq_report` mất lịch sử khi xoá volume; báo cáo dùng `summary_dq_history_20261129.png`.
- Phát tin trong collector (0,5 CPU) đạt tối đa khoảng 28.000 msg/giây, nên ngưỡng bão hoà phía Spark chỉ ước lượng được (25.000–30.000 msg/giây).

### Việc còn mở và rủi ro (30/11/2026)

- Ngoại lệ quy trình push (01/12/2026, nhóm trưởng duyệt một lần): 3 commit `756e32f`, `933bca6`, `1936b6a` được push dù `make e2e-sample` lỗi trên cụm đã khôi phục (lỗi streaming ở mục dưới). Lý do: cùng mã này đã chạy `make e2e-sample` qua trên cụm sạch ngày 30/11 (279 giây) và `make test` qua (964 qua, 16 bỏ qua). Không áp dụng cho các lần push sau.
- ĐÃ XỬ LÝ (quyết định 21): sau khi khôi phục raw từ bản sao lưu, streaming không ghi được vào `raw/intraday_prices` và `raw/market_news`. Nguyên nhân: `_spark_metadata` khôi phục có batch tới 85, checkpoint mới bắt đầu từ 0, và sink file bỏ qua batch có số ≤ batch cuối đã ghi. Lượt `stream-intraday-once` ngày 30/11 16:41 UTC đọc 22.552 offset nhưng ghi 0 dòng.
- `/data` sau khôi phục có chủ sở hữu `hadoop` (lệnh `chown` không chạy vì không phải superuser); HDFS tắt kiểm quyền nên không ảnh hưởng.
- Từ điển dữ liệu: đơn vị của cột giá trị vĩ mô (`macro_daily.value`) theo từng chuỗi, chưa ghi chi tiết; `room_left` không có đơn vị ở nguồn.
- Test biểu đồ của `benchmarks/summary` bỏ qua trong `make test` trên PC (image Spark không có matplotlib, pandas); chỉ chạy được ở máy có nhóm phụ thuộc `dashboard`.
- Job chậm ~60 giây khi tắt DataNode: giữ `dfs.client.socket-timeout` mặc định (quyết định 19, 20), báo cáo ghi như một phát hiện.

### Việc còn mở và rủi ro (29/11/2026)

- ĐÃ CHỐT (quyết định 18): ECO và HNA giữ `listed_date` của hồ sơ (lệch ngày suy ra từ nến phút 37 và 16 ngày); 25 mã dưới 250 phiên giữ trong curated và trong tập train/test.
- Bài kiểm rò rỉ: sau khi thêm `sp500_ret_1d`, kịch bản vĩ mô cùng ngày chỉ nhỉnh hơn trên validation, không vượt bản sạch trên test.
- ĐÃ XỬ LÝ (quyết định 19): dữ liệu chạy thử benchmark đã xoá; script có `--cleanup` (mặc định tắt).
- ĐÃ XỬ LÝ (quyết định 20): scale-out đo chính thức với nhân bản ×3.
- Job chậm ~60 giây khi tắt DataNode do `dfs.client.socket-timeout` mặc định (quyết định 19); cấu hình chưa đổi.
- ĐÃ XỬ LÝ (quyết định 20): số dòng bộ kiểm rò rỉ lưu ở `curated/ml_leakage_guard`, trang Mô hình đọc từ đó.

- ĐÃ XỬ LÝ (quyết định 16): lớp clean nến ngày loại dòng giá không dương và `high < low`, gắn cờ dòng sai quan hệ OHLC.
- ĐÃ XỬ LÝ (quyết định 17): curated chỉ dùng dữ liệu của mã từ ngày niêm yết HOSE; lợi suất ngày lệch quá 10% còn 14 dòng.
- `total_value` trong `market_daily` là xấp xỉ (giá điều chỉnh nhân khối lượng), thấp hơn giá trị khớp lệnh thật ở các năm xa.
- `clean/daily_ohlcv` có mã chỉ số `VN30` (từ danh sách mẫu) ngoài 412 cổ phiếu và VNINDEX; không có trong hồ sơ công ty và khối ngoại.

- Còn 3 file ẩn không dùng nữa trong `raw/macro_daily/source=yahoo/` (`_TNX.parquet`, `_GSPC.parquet`, `_VIX.parquet`, tổng 181KB). Spark không đọc chúng nên không ảnh hưởng kết quả; chưa xoá vì xoá dữ liệu trên PC cần được duyệt.
- `raw/daily_ohlcv/source=vndirect/year=2026/` có thêm HTV và HU1 từ lần VCI lỗi 502; lớp clean vẫn chọn dòng VCI nên không ảnh hưởng.
- AMY và DVV chưa có mã ngành ở nguồn VNDirect.

- 26 mã ngoài VN30 có dấu hiệu chuyển sàn giống BSR/MCH (nến ngoài giờ HOSE tới một ngày, rồi 5–18 phiên trống, rồi theo mẫu HOSE): GDA, BVB, AFX, VBB, HIO, KLB, VAB, NTC, ANT, PDV, MZG, ECO, GHC, DSC, TAL, TSA, DSH, BMJ, MCM, VVS, VTP, NAB, GEE, TCI, HTG, HNA. Đã ghi vào `dq_notes.yaml` (28/11/2026) như BSR/MCH; suy ra từ dữ liệu, chưa đối chiếu nguồn niêm yết; ECO và HNA bằng chứng yếu hơn.
- Clean `--full` dùng tới 3,6GB trên giới hạn 4GB mỗi worker (mục 5(a)); lượt tăng dần dựng lại cả 39 tháng ngày 28/11 đạt đỉnh 3,7GB trên 4GB. Con số này là trần của cấu hình chứ không tăng tuyến tính theo dữ liệu: tiến trình worker khoảng 0,34GB cộng heap executor 3GB cộng bộ nhớ ngoài heap; phần dư cho bộ nhớ ngoài heap còn khoảng 0,35GB. Lượt dựng lại 11 tháng đạt đỉnh 3,0GB, 1 tháng 1,3–1,5GB. ĐÃ XỬ LÝ 29/11/2026: dựng lại theo lô 12 tháng, đỉnh còn 3,08GB (quyết định 13). Lô lớn nhất hiện là một năm đầy (khoảng 8,5 triệu dòng raw); đỉnh sẽ tăng theo số dòng của một năm, không theo cả bảng.
- File raw nến phút rất nhỏ (trung bình khoảng 360KB, 1.607 file): đầu vào cho phần gộp file.
- ĐÃ XỬ LÝ (quyết định 13): job clean dựng lại mọi tháng của năm khi collector ghi lại file năm hiện tại (lượt e2e-sample 28/11 dựng lại 11 tháng của 2026 dù chỉ tháng 11 có nến mới). Nguyên nhân: nến phút VCI là giá ĐÃ ĐIỀU CHỈNH; trong 25–27/11/2026 toàn bộ giá lịch sử của FPT bị nhân 0,9775 (9 mã mẫu khác không đổi), nên mọi nến FPT của 2026 đổi thật.
- 4 mã VBB (0,9646), VFG (0,9755), VNL (0,963), SFI (0,96) có giá đóng cửa nến phút cuối ngày lệch một tỷ lệ cố định so với nến ngày ở mọi phiên tới 06/11/2026 (654–772 phiên mỗi mã); các phiên từ đó về sau khớp. Tải lại ngày 28/11 không đổi gì, tức hai bảng của chính nguồn VCI đang ở hai hệ số điều chỉnh khác nhau. Đã đối chiếu VNDirect ngày 29/11/2026 (quyết định 13): nến phút đã áp sự kiện 09/11/2026, nến ngày chưa. Đã ghi `known_price_basis_diffs` trong `dq_notes.yaml`, chờ nguồn sửa; khi tính lợi suất ngày phải loại hoặc xử lý phiên 09/11/2026 của 4 mã. Khi VCI sửa nến ngày thì xoá 4 mục ghi chú.
- Phép so giá đóng cửa nến phút cuối ngày với nến ngày (từ 29/11/2026 là kiểm tra DQ; ngưỡng: số mã có run chưa ghi chú bằng 0) trên 300.260 cặp (mã, ngày): 4.382 ngày lệch quá 0,1% (1,46%) thuộc 215 mã, phần lớn ở mã thưa có nến phút cuối sớm hơn 14:45 và dồn vào 9/2023–1/2024. Phép so này không bắt được lệch hệ số qua ranh giới năm khi cả hai bảng cùng cũ (ca FPT).
- Tự phát hiện điều chỉnh giá chỉ có một cơ hội: nếu lượt phát hiện rơi vào trường hợp (c), file năm hiện tại vẫn được ghi theo hệ số mới và lượt sau không còn thấy lệch; khi đó phải chạy tay với `--refetch-all-years`.
