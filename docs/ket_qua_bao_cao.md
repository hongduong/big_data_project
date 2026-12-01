# Số liệu và biểu đồ cho báo cáo

Mọi số dưới đây là số đo thật trên PC chung (một máy: 31GB RAM, cụm giới hạn 24,5GB / 14 vCPU, một
ổ NVMe; xem Planning mục 2.2, 2.5). Benchmark là lần đo CHÍNH THỨC ngày 30/11/2026
(`--official --cleanup`, chạy lần lượt, không job nào khác cùng lúc, `make health` OK sau mỗi bộ).
File gốc nằm trong `benchmarks/results/`: JSON có cấu hình, môi trường và ghi chú; CSV có cùng các
dòng `case, metric, value, unit`.

## 1. Dữ liệu (`make counts`, 30/11/2026, trước lượt kiểm tra tái lập)

Sau khi xoá volume và khôi phục raw từ bản sao lưu, 13 bảng raw và clean nguồn khớp đúng từng dòng.
5 bảng lệch vì lúc đó được dựng lại từ clean mới hơn hoặc chỉ còn một lượt ghi; giải thích ở Planning,
quyết định 20.

| Lớp | Bảng | Số dòng | Ghi chú |
|---|---|---:|---|
| raw | daily_ohlcv | 1.127.846 | 414 mã (412 cổ phiếu HOSE, VNINDEX, VN30), 2015-01-05 → 2026-11-30; VCI và VNDirect |
| raw | foreign_flow | 791.508 | 413 mã, từ 2018-08-30 |
| raw | company_profile | 412 | ảnh chụp 2026-11-29 |
| raw | macro_daily | 29.995 | 10 chuỗi (Yahoo, FRED) từ 2015 |
| raw | intraday_history | 26.921.142 | nến 1 phút 412 mã, từ 2023-09-11 |
| raw | intraday_prices | 1.003.246 | qua Kafka (phát lại), 30 mã VN30 |
| raw | market_news | 130 | RSS qua Kafka |
| clean | daily_ohlcv | 1.053.391 | một nguồn mỗi (mã, ngày); loại giá không dương, `high < low` |
| clean | foreign_flow | 791.508 | |
| clean | company_profile | 412 | |
| clean | macro_daily | 29.612 | |
| clean | intraday_1m | 26.921.142 | hợp history và streaming theo thứ tự ưu tiên |
| clean | market_news | 130 | |
| clean | trading_calendar | 4.345 | suy ra từ VNINDEX |
| curated | market_daily | 2.971 | |
| curated | symbol_daily_features | 945.394 | 412 mã, chỉ từ ngày niêm yết HOSE |
| curated | dq_report | 630 | cộng dồn 17 lượt DQ (24–29/11) |
| curated | ml_results | 72 | 3 lượt `make ml` × 24 dòng |
| curated | ml_leakage_guard | 4 | lượt ML mới nhất |

Dung lượng raw: 10.299 file, 712MB trước nhân bản (1,42GB với replication 2).

### 1.1 Sau khi sửa streaming trên cụm đã khôi phục (01/12/2026)

Đầu ra sink cũ chuyển vào `_restored/20261130` (quyết định 21), xoá checkpoint, rồi
`make e2e-sample` và `make counts`. So với số ngay sau khôi phục, 18 trên 19 bảng khớp đúng từng
dòng; chỉ raw `intraday_prices` lệch:

| Bảng | Sau khôi phục (30/11) | 01/12 | Chênh | Lý do |
|---|---:|---:|---:|---|
| raw intraday_prices | 1.003.246 | 1.048.350 | +45.104 | `_restored/20261130` giữ đủ 1.003.246 dòng cũ. Gốc bảng có 4 lượt replay × 11.276 bản tin = toàn bộ topic Kafka (end offset 45.104): 2 lượt e2e ngày 01/12 và 2 lượt e2e ngày 30/11 (16:18 và 16:40 UTC) vẫn còn trong Kafka. Checkpoint đã xoá nên sink đọc topic từ đầu. |

Dòng replay có `replay_run_id` riêng và không đi vào clean nến phút: clean `intraday_1m` vẫn
26.921.142 dòng.

## 2. Benchmark

### 2.1 Lưu trữ: cách phân vùng và small files (`storage-20261130T123038Z`, 3 vòng)

Cùng 26.921.142 dòng nến phút, ghi theo hai cách phân vùng; truy vấn mã FPT năm 2025, tháng 12/2025
và quét toàn bộ. "Nguội": xoá page cache của hệ điều hành rồi chạy lần đầu trong một spark-submit
mới (trung bình 3 vòng); "nóng": chạy lại trong cùng phiên (6 lần). Thời gian khởi động JVM không
tính vào.

| Bố cục | Số file | Dung lượng | Kích thước TB/file |
|---|---:|---:|---:|
| `year` | 4 | 273MB | 68MB |
| `year/symbol` | 1.607 | 503MB | 0,31MB |
| clean hiện tại `year/month` | 39 | 352MB | 9MB |

| Truy vấn (giây, nguội / nóng) | `year` | `year/symbol` |
|---|---|---|
| Một mã, một năm | 7,7 / 0,8 | 14,8 / 5,9 |
| Một tháng | 9,4 / 1,2 | 18,8 / 5,8 |
| Quét toàn bộ | 8,7 / 1,3 | 20,4 / 7,1 |

| Bảng (truy vấn đếm và trung bình theo năm) | Raw: file, nguội / nóng | Clean: file, nguội / nóng |
|---|---|---|
| Nến ngày | 4.680 file (53MB): 21,9 / 7,5 giây | 12 file (25MB): 7,9 / 0,9 giây |
| Khối ngoại | 3.479 file (42MB): 19,3 / 6,1 giây | 9 file (21MB): 7,7 / 0,9 giây |

Đọc kết quả: `year/symbol` chậm hơn ở cả truy vấn một mã, nơi nó lẽ ra có lợi nhờ cắt phân vùng.
Lý do là thời gian lập kế hoạch (liệt kê 1.612 thư mục): 12 giây khi nguội, so với 3,9 giây của
`year`. Gộp file nhỏ ở lớp clean giảm thời gian đọc 2,5–3 lần khi nguội và 7–8 lần khi nóng.

### 2.2 Mở rộng theo số worker (`scaleout-20261130T124546Z`)

Job: nến phút → nến ngày theo (mã, bản sao, ngày) → MA20, dữ liệu nhân bản ×3 (80,8 triệu dòng
đầu vào), 1 lần làm nóng + 5 lần đo, ghi `noop`.

| Worker | Core | Trung vị (giây) | Độ lệch | Tăng tốc | Hiệu suất |
|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 12,22 | 0,93 | 1,00 | 1,00 |
| 2 | 4 | 7,94 | 1,44 | 1,54 | 0,77 |
| 3 | 6 | 6,16 | 0,70 | 1,98 | 0,66 |

Hiệu suất giảm vì mọi worker chung CPU, RAM và một ổ đĩa của một máy, và phần cố định của job
(lập kế hoạch, đọc metadata) không chia được.

### 2.3 Độ trễ streaming (`streaming-20261130T125121Z`)

Kafka → Spark Structured Streaming (trigger 10 giây, 2 core) → Parquet trên HDFS. Mỗi tốc độ 300
giây, topic riêng. Độ trễ một bản ghi = lúc commit micro-batch chứa nó − `produced_ts`.

| Mục tiêu (msg/giây) | Đạt | Bản tin | p50 | p95 | p99 | Batch trung vị |
|---:|---:|---:|---:|---:|---:|---:|
| 500 | 500 | 150.000 | 5,75 | 10,15 | 10,90 | 0,47 |
| 2.000 | 2.000 | 600.000 | 5,99 | 10,47 | 11,45 | 0,82 |
| 5.000 | 5.000 | 1.500.000 | 6,67 | 11,50 | 18,02 | 1,41 |
| 10.000 | 9.933 | 3.000.000 | 7,83 | 12,56 | 14,00 | 2,39 |

Đơn vị độ trễ và batch là giây. Không mất bản tin nào ở mọi tốc độ (`unmatched_records` = 0). p50 gần
nửa chu kỳ trigger cộng thời gian batch; thời gian batch tăng theo tốc độ nhưng vẫn dưới 10 giây
nên hệ thống chưa bão hoà ở 10.000 msg/giây.

### 2.4 Chịu lỗi (`fault_tolerance-20261130T131717Z`, `fault_tolerance-consumer-20261130T132208Z`)

| Kịch bản | Kết quả |
|---|---|
| Dừng `datanode2` giữa job (replication 2) | Job xong, kết quả khớp bản chuẩn. 84,7 giây so với 23,2 giây lúc khoẻ (+61,5 giây). NameNode coi node chết sau 39,8 giây (cấu hình 40 giây). Đỉnh 7.197 block thiếu bản sao, 0 block mất, 0 task lỗi. Khởi động lại: hồi phục sau 21,0 giây, `fsck` HEALTHY |
| Dừng `spark-worker2` giữa job | Job xong, kết quả khớp. 29,2 giây so với 27,4 giây. Mất 1 executor, 2 task lỗi được chạy lại. Master phát hiện sau 0,84 giây, worker trở lại sau 4,5 giây |
| `kill -9` driver streaming, chạy lại cùng checkpoint | 120.000 bản tin ở 2.000 msg/giây: 0 mất, 0 trùng. Nghỉ 16,3 giây; batch đầu sau khi chạy lại 20,4 giây; bắt kịp 36,8 giây sau lúc kill |

Job chậm thêm ~60 giây khi tắt DataNode vì client đang đọc phải chờ hết `dfs.client.socket-timeout`
mặc định 60 giây rồi mới chuyển sang bản sao khác (Planning, quyết định 19). Cấu hình giữ nguyên:
chịu lỗi ở đây nghĩa là kết quả đúng, không phải không chậm.

## 3. Chất lượng dữ liệu và mô hình

Số của lượt dựng lại sau kiểm tra tái lập (30/11/2026): DQ `dq-tables-20261130T162942-e461cb`,
`dq-intraday-20261130T163048-c598c2`; ML `ml-20261130T163149-116db1`.

**DQ:** 117 dòng (88 kiểm trên bảng batch, 29 kiểm nến phút). 18 kiểm có ngưỡng (10 bảng batch, 8
nến phút) đều đạt. Hai kiểm tham khảo trên toàn bộ dữ liệu không đạt, cùng giá trị với lượt trước khi xoá volume:
`intraday_symbol_coverage_ratio_min__all_data` 0,965 (ngưỡng 0,98) và
`intraday_volume_days_minute_gt_daily__all_data` 47 ngày (ngưỡng 0). Dòng kết luận của hai kiểm này tính
trên bộ loại trừ (bỏ giai đoạn đã biết, khoảng trống nguồn và ngày bất thường ghi trong
`conf/app/dq_notes.yaml`) và đều đạt.

**Mô hình** (Logistic Regression, dự đoán close T+5 > close T; train tới 2023, validation 2024, test
2025–2026; Accuracy / F1-macro / AUC):

| Kịch bản | Mô hình | Validation | Test |
|---|---|---|---|
| Sạch | Logistic Regression | 0,549 / 0,414 / 0,538 | 0,572 / 0,456 / 0,541 |
| Sạch | Lớp đa số | 0,540 / 0,351 / 0,500 | 0,564 / 0,361 / 0,500 |
| Sạch | Persistence | 0,481 / 0,478 / 0,463 | 0,488 / 0,480 / 0,462 |
| Rò rỉ 1: chia ngẫu nhiên | Logistic Regression | 0,547 / 0,432 / 0,534 | 0,545 / 0,430 / 0,537 |
| Rò rỉ 2: vĩ mô cùng ngày | Logistic Regression | 0,547 / 0,436 / 0,552 | 0,565 / 0,470 / 0,536 |
| Rò rỉ 3: chuẩn hoá cả ba tập | Logistic Regression | 0,549 / 0,414 / 0,538 | 0,572 / 0,457 / 0,541 |

Bộ kiểm rò rỉ (`ml_leakage_guard`): kịch bản vĩ mô cùng ngày có 942.371 / 943.344 dòng dùng quan sát
chưa có tại thời điểm dự đoán (938.240 do độ biến động vĩ mô, 914.177 do S&P 500); ba kịch bản còn lại
0 dòng. Lượt ML trước khi xoá volume cho cùng chỉ số tới 3 chữ số thập phân; số dòng kiểm ít hơn 10 vì
chưa có nến 30/11 của 10 mã mẫu.

Đọc kết quả: mô hình sạch chỉ nhỉnh hơn lớp đa số (AUC 0,54). Rò rỉ 2 nhỉnh hơn bản sạch trên
validation (AUC 0,552 so với 0,538) nhưng không vượt trên test (0,536 so với 0,541). Bộ kiểm tự động
vẫn bắt được rò rỉ ở đúng kịch bản đó.

## 4. Danh sách biểu đồ

Sinh bằng `make bench-summary BENCH_ARGS=--official-only` (matplotlib, trong container dashboard).
File PNG trong `benchmarks/results/`; danh sách nguồn từng hình ở `summary_<ts>.json`.

| File | Nội dung | Nguồn |
|---|---|---|
| `summary_storage.png` | Đọc nguội/nóng theo cách phân vùng; raw so với clean | `storage-20261130T123038Z` |
| `summary_scaleout.png` | Thời gian và tăng tốc theo số worker | `scaleout-20261130T124546Z` |
| `summary_streaming.png` | p50/p95 độ trễ theo tốc độ | `streaming-20261130T125121Z` |
| `summary_fault_tolerance.png` | Thời gian job khoẻ so với khi tắt DataNode/worker | `fault_tolerance-20261130T131717Z` |
| `summary_fault_consumer.png` | Bản ghi mất/trùng và thời gian phục hồi khi kill consumer | `fault_tolerance-consumer-20261130T132208Z` |
| `summary_dq.png` | Kết quả kiểm DQ của lượt mới nhất | `curated/dq_report` |
| `summary_dq_history.png` | Số kiểm đạt/không đạt qua các lượt | `curated/dq_report` |
| `summary_ml.png` | Accuracy, F1-macro, AUC theo kịch bản | `curated/ml_results` |
| `summary_ml_guard.png` | Số dòng bộ kiểm rò rỉ bắt được theo kịch bản | `curated/ml_leakage_guard` |

Dashboard Streamlit (`http://<HOST_BIND>:8501`, 7 trang) hiển thị cùng các số này để chụp màn hình.
