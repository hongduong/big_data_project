# Hướng dẫn chạy từ đầu

Các bước dưới đây dựng lại toàn bộ hệ thống trên một máy sạch. Thời gian ghi kèm là số đo thật trên
PC chung ngày 30/11/2026 (lượt kiểm tra tái lập: xoá mọi volume rồi dựng lại; Planning, quyết định
20). Máy khác sẽ nhanh hoặc chậm hơn.

## 1. Yêu cầu máy

| Hạng mục | Tối thiểu | PC chung (đã chạy) |
|---|---|---|
| CPU | 14 vCPU (tổng `cpus` của các container) | 16 luồng |
| RAM | 26GB trống cho container (tổng `mem_limit` 24,5GB) | 31GB |
| Đĩa trống | 20GB (image khoảng 9GB, dữ liệu HDFS khoảng 2GB sau nhân bản, dữ liệu benchmark tạm vài GB) | NVMe, 189GB trống |
| Hệ điều hành | Linux x86_64 có Docker Engine và Docker Compose v2 | Ubuntu 26.04, Docker 29.10 |
| Công cụ trên host | `make`, `bash`, `python3` (≥ 3.10, chỉ thư viện chuẩn, cho orchestrator benchmark), `git` | |
| Mạng | Cần Internet khi build image và khi tải dữ liệu từ nguồn; khôi phục từ bản sao lưu thì không cần | |

- Cụm không có xác thực (HDFS, Spark, Kafka). Đặt `HOST_BIND` là `127.0.0.1` hoặc một IP mạng riêng, không bao giờ `0.0.0.0` trên mạng chung.
- Cổng 8000 và 9443 dành cho portainer (không thuộc dự án). `make down` / `make clean-all` chỉ đụng container và volume của project `stocklake`.

## 2. Chuẩn bị

```bash
git clone <repo> big_data_project && cd big_data_project
git checkout develop
cp .env.example .env
```

Sửa `.env` nếu cần: `HOST_BIND`, `KAFKA_EXTERNAL_HOST`, các cổng và giới hạn tài nguyên. Không có bí
mật nào trong file này.

## 3. Dựng cụm và kiểm tra

Chạy theo thứ tự; mỗi lệnh dừng với mã khác 0 nếu lỗi.

| # | Lệnh | Việc | Thời gian |
|---|---|---|---|
| 1 | `make build` | Build 3 image: `spark` (kèm jar Kafka), `collector`, `dashboard` | chưa đo trên máy sạch (lượt tái lập dùng lại image đã có); phụ thuộc tốc độ mạng |
| 2 | `make up` | Bật 12 container (Kafka, NameNode, 3 DataNode, Spark master, 3 worker, spark-driver, collector, dashboard), chờ healthy và chờ HDFS rời safe mode | 30 giây (image đã có) |
| 3 | `make health` | Trạng thái container, 3 DataNode sống, 3 worker ALIVE | dưới 10 giây |
| 4 | `make test` | Unit test trong image Spark (gồm test đánh dấu `spark`) | khoảng 4–5 phút |
| 5 | `make e2e-sample` | Đường ống mẫu (10 mã): tạo topic Kafka (`make topics`), tải nến ngày và nến phút từ nguồn, phát lại qua Kafka, streaming vào raw, kiểm số bản tin, clean, DQ nến phút | khoảng 5 phút (279 giây, khoảng 90 request VCI) |

`make e2e-sample` gọi nguồn thật (VCI) với 1 request/giây. Bước tải nến phút từ chối chạy trong giờ
giao dịch, trừ lượt mẫu này. Lỗi 429/403 làm job thoát mã 2: dừng gọi nguồn đó và chờ.

## 4. Nạp dữ liệu đầy đủ

Có hai cách. Cách A là cách đã kiểm trong lượt tái lập. Cách B là cách nhóm đã tải dữ liệu lần đầu.

### Cách A: khôi phục từ bản sao lưu raw (không gọi nguồn)

Bản sao lưu là thư mục `/data/raw` lấy ra bằng `hdfs dfs -get`, kèm collector state. Trên PC chung nó
nằm ở `~/backups/stocklake-20261130/` (10.299 file, 712MB). Sau `make e2e-sample`, xoá dữ liệu mẫu
để không lẫn với dữ liệu khôi phục, rồi chép vào:

```bash
docker exec namenode hdfs dfs -rm -r -skipTrash /data /checkpoints
docker cp <backup>/raw namenode:/tmp/restore_raw
docker exec namenode hdfs dfs -mkdir -p /data/raw
for d in company_profile daily_ohlcv foreign_flow intraday_history macro_daily; do
  docker exec -e HADOOP_USER_NAME=stocklake namenode hdfs dfs -put /tmp/restore_raw/$d /data/raw/
done
# Bảng streaming: đầu ra sink cũ (cả _spark_metadata) vào <bảng>/_restored/<restore_id>
# Thư mục đích phải chưa có (put vào đích đã có sẽ lồng thêm một cấp):
# docker exec namenode hdfs dfs -test -e /data/raw/<bảng>/_restored/$RID phải trả mã 1.
RID=20261130   # mã bản sao lưu
for d in intraday_prices market_news; do
  docker exec -e HADOOP_USER_NAME=spark namenode hdfs dfs -mkdir -p /data/raw/$d/_restored
  docker exec -e HADOOP_USER_NAME=spark namenode hdfs dfs -put /tmp/restore_raw/$d /data/raw/$d/_restored/$RID
done
docker exec namenode rm -rf /tmp/restore_raw
docker cp -a <backup>/collector_state/. collector:/opt/stocklake/state/
```

**Vì sao bảng streaming khôi phục vào `_restored/` (quyết định 21):** sink file của Spark bỏ qua
mọi batch có số không lớn hơn batch cuối trong `_spark_metadata`. Nếu chép nguyên đầu ra sink cũ
(batch 0–85) vào gốc bảng, checkpoint mới bắt đầu lại từ batch 0 và streaming không ghi được dòng
nào. Khi đó job streaming dừng ngay với lỗi `SinkCheckpointMismatch` chỉ cách sửa. Đặt đầu ra cũ ở
`_restored/<id>` thì sink bắt đầu nhật ký mới ở gốc bảng; job clean và `make counts` đọc gộp hai
nơi, mỗi nơi theo nhật ký của chính nó. Không khôi phục `/checkpoints`: offset trong đó thuộc Kafka
cũ đã xoá. Đã kiểm ngày 01/12/2026: sau khi chuyển đầu ra cũ, `make e2e-sample` qua (295 giây)
và mọi bảng giữ đúng số dòng, chỉ raw `intraday_prices` tăng thêm số bản tin đọc từ Kafka
(`docs/ket_qua_bao_cao.md`, mục 1.1).

Khôi phục khi volume Kafka còn (chỉ xoá dữ liệu HDFS): sink với checkpoint mới đọc topic từ đầu,
nên mọi bản tin còn trong Kafka được ghi lại vào raw, mỗi lượt replay giữ `replay_run_id` riêng.

Chủ sở hữu file chỉ để giống bản gốc (HDFS tắt kiểm quyền). Nên so danh sách (đường dẫn, kích
thước) của `hdfs dfs -ls -R /data/raw` với bản sao lưu trước khi chạy tiếp; với hai bảng streaming,
bỏ tiền tố `_restored/<RID>/` trước khi so. Thời gian: 2,5 phút cho raw (gồm so danh sách), vài giây cho collector state.

### Cách B: tải lại từ nguồn

Tổng khoảng 5.200 request ở 1 request/giây, khoảng 2–3 giờ, chia nhiều lượt. Chạy NGOÀI giờ giao
dịch. Job lưu state nên bị ngắt thì chạy lại sẽ làm tiếp. Danh sách 412 mã HOSE lấy từ hồ sơ công ty
(bước 1); lúc làm đồ án nhóm ghi nó ra một file một dòng dạng `AAA,AAM,...` rồi truyền vào `--symbols`.

| # | Lệnh | Nguồn, số request |
|---|---|---|
| 1 | `make ingest-profile` | VNDirect, 2 |
| 2 | `make ingest-macro` | Yahoo và FRED, khoảng 13 |
| 3 | `make ingest-daily INGEST_ARGS="--symbols <412 mã>,VNINDEX,VN30 --start 2015-01-01"` | VCI (dự phòng VNDirect), khoảng 3.700 |
| 4 | `make ingest-daily INGEST_ARGS="--symbols <VN30> --start 2015-01-01 --only-source vndirect"` | VNDirect, khoảng 360 (đối chiếu chéo, có giá gốc) |
| 5 | `make ingest-foreign-flow FLOW_ARGS="--symbols <412 mã>,VNINDEX"` | VNDirect, khoảng 1.150 |
| 6 | `make ingest-intraday-history HIST_GROUP=vn30`, rồi `make ingest-intraday-history SYMBOLS=<382 mã còn lại>` | VCI, khoảng 1.150; đợt 2 khoảng 18 phút |
| 7 | `make replay REPLAY_GROUP=vn30` rồi `make stream-intraday-once`; `make rss-once` rồi `make stream-news-once` | Kafka → raw (RSS gọi các feed tin) |

## 5. Dựng clean, curated, DQ, mô hình

| # | Lệnh | Việc | Thời gian |
|---|---|---|---|
| 1 | `make etl-clean CLEAN_ARGS=--full` | raw → clean cho nến ngày và nến phút (dựng lại mọi tháng theo lô 12 tháng) | 3 phút |
| 2 | `make etl-clean-ref` | raw → clean cho vĩ mô, khối ngoại, hồ sơ, tin tức, lịch giao dịch | 2 phút |
| 3 | `make curated` | `market_daily`, `symbol_daily_features` (kèm kiểm chống rò rỉ của feature) | 1 phút |
| 4 | `make dq` | 5 nhóm kiểm trên bảng batch và kiểm nến phút → `curated/dq_report` | 2 phút |
| 5 | `make ml` | Logistic Regression T+5, 2 baseline, 3 kịch bản rò rỉ → `ml_results`, `ml_leakage_guard` | 1–2 phút |
| 6 | `make market-sql` | In kết quả Spark SQL (thị trường, độ rộng, thanh khoản, khối ngoại); không ghi bảng | không chạy trong lượt tái lập |
| 7 | `make counts` | Số dòng và khoảng ngày của mọi bảng | 1 phút |

Sau lần đầu, `make etl-clean` (không `--full`) chỉ dựng lại tháng có đầu vào thay đổi.

Dashboard: `http://<HOST_BIND>:8501` (trang chủ và 7 trang: Biểu đồ giá, Thị trường, Độ rộng thị
trường, Khối ngoại, Chất lượng dữ liệu, Mô hình, Benchmark).

### Chạy hằng ngày (cron)

`make daily` (= `scripts/daily_pipeline.sh`) cập nhật dữ liệu sau giờ đóng cửa: `make health` →
danh sách mã HOSE từ `clean/company_profile` (`jobs/ingest/universe_symbols.py`, đọc WebHDFS) →
nến ngày 412 mã + VNINDEX, VN30 → khối ngoại 412 mã + VNINDEX → vĩ mô → `make etl-clean` (tăng
dần) → `make etl-clean-ref` → `make dq` → `make curated` → `make counts`. Nến ngày lấy trọn năm chứa
5 ngày gần nhất (`--days N`); khối ngoại và vĩ mô lấy lại cả lịch sử (collector ghi đè nguyên file).
1 request/giây mỗi nguồn, khoảng 35 phút cho 412 mã.

| Lệnh | Việc |
|---|---|
| `make daily DAILY_ARGS=--dry-run` | Chỉ in các bước và lệnh, không chạy gì |
| `make daily` | Chạy một lượt thật (ngoài giờ giao dịch) |
| `make daily DAILY_ARGS="--days 10"` | Lấy bù 10 ngày |

- Log: `~/logs/cron/daily_<YYYYmmdd_HHMMSS>.log`, mỗi dòng có ngày giờ, mỗi bước ghi số giây.
- Từ chối chạy trong 8:45–15:15 thứ 2–6 (mã 4) và khi đang có lượt khác (mã 3, `flock`).
- Bước tải nguồn lỗi (vài mã lỗi, hay nguồn chặn 429/403) không chặn ETL: các bước sau vẫn chạy,
  cuối cùng thoát mã 5. Bước ETL/DQ/curated lỗi thì dừng ngay.
- Chạy lại cùng ngày: job ingest có state và ghi đè theo khoá, job clean khử trùng, nên số dòng
  clean không đổi.
- Cài lịch (4 dòng gắn thẻ `# stocklake-*`: `@reboot` bật lại cụm, 8:55 và 15:05 cho realtime,
  18:00 cho pipeline ngày; giờ VN), chỉ khi nhóm đã duyệt; cụm phải chạy liên tục những ngày đó:

```bash
crontab -l 2>/dev/null | cat - conf/cron/stocklake.cron | crontab -   # cài
crontab -l | grep -vxFf conf/cron/stocklake.cron | crontab -                    # gỡ
```

### Vận hành dài ngày

Lịch cron tự chạy mỗi ngày làm việc. Việc cần người làm:

| Khi nào | Việc |
|---|---|
| Mỗi tuần một lần, ngoài 18:00–19:00 | `make weekly-check` (khoảng 1 phút, chỉ đọc) |
| Có cảnh báo DQ nến phút `..._fixed_ratio_run_unexplained` | Có mã vừa được nguồn điều chỉnh giá. Tải lại nến phút (lệnh dưới), ngoài 8:55–15:05 và 18:00–19:00 |
| PC khởi động lại | Không phải làm gì: dòng `@reboot` chờ 2 phút rồi chạy `make up && make health`, log ở `~/logs/cron/reboot.log`. Nếu khởi động lại trong phiên (8:55–15:00) thì chạy thêm `make produce-intraday`, vì cron chỉ bật producer lúc 8:55 |
| Trước buổi bảo vệ | Sao lưu ra `~/backups/stocklake-<ngày>/` (lệnh dưới) |

`make weekly-check` in và ghi ra `~/logs/weekly/<ngày>.log`: `make health`; các lượt cron 7 ngày gần
nhất (giờ, mã thoát, 429/403, DQ, ngày làm việc không có lượt nào); số dòng từng bảng so với lần kiểm
trước; dung lượng HDFS và đĩa host. Mỗi lần kiểm lưu mốc `~/logs/weekly/counts_<ts>.json`. Mã thoát 1
khi có cảnh báo: bảng giảm dòng, lượt cron lỗi hoặc thiếu, nguồn chặn, DQ không đạt, block HDFS thiếu,
đĩa dùng từ 80%. Bảng giảm dòng: chưa chạy lại gì, so với bản sao lưu trước (sự cố 21/12/2026,
`ket_qua_bao_cao.md` mục 1.4).

Tải lại nến phút (1 request/giây, khoảng 13 phút; gặp 429/403 job tự dừng với mã 2, không thử lại):

```bash
SYMS=$(docker exec collector python jobs/ingest/universe_symbols.py) && make ingest-intraday-history SYMBOLS="$SYMS" && make etl-clean && make dq-intraday
```

Sao lưu `/data`, `/checkpoints` và collector state (chỉ đọc HDFS, khoảng 1,2GB; ngoài giờ cron):

```bash
B=~/backups/stocklake-$(date +%Y%m%d); T=/tmp/bk
test ! -e "$B" && mkdir -p "$B/collector_state" && \
docker exec namenode bash -c "rm -rf $T && mkdir -p $T && hdfs dfs -get /data /checkpoints $T/" && \
docker cp namenode:$T/data "$B/data" && docker cp namenode:$T/checkpoints "$B/checkpoints" && \
docker cp -a collector:/opt/stocklake/state/. "$B/collector_state/" && docker exec namenode rm -rf $T
docker exec namenode hdfs dfs -count /data /checkpoints   # cột 2, 3: số file, số byte
for d in data checkpoints; do find "$B/$d" -type f -printf '%s\n' | awk -v d=$d '{n++; s+=$1} END {print d, n, s}'; done
```

Hai lệnh cuối phải cho cùng số file và số byte.

### Khi xong môn

Chạy trên PC, ngoài giờ cron, theo thứ tự. Sao lưu trước (lệnh ở trên).

```bash
crontab -l | grep -vxFf conf/cron/stocklake.cron | crontab -   # gỡ cả 4 dòng cron
crontab -l | grep -c stocklake-                                # phải in 0
make produce-intraday-stop
make down
```

`make down` giữ nguyên volume; `make up` bật lại với đủ dữ liệu. KHÔNG chạy `make clean-all`: lệnh đó
xoá mọi volume và không hoàn tác được.

## 6. Benchmark

Chạy từng bộ một; không chạy cùng job Spark nào khác; chạy `make health` sau mỗi bộ. `--cleanup` xoá
dữ liệu tạm của chính lần chạy trong `/bench/` và topic `bench-*` khi chạy thành công. Bỏ
`--official` thì kết quả ghi là chạy thử.

| # | Lệnh | Thời gian |
|---|---|---|
| 1 | `make bench-storage BENCH_ARGS="--official --cleanup --rounds 3"` | 15 phút |
| 2 | `make bench-scaleout BENCH_ARGS="--official --cleanup --replicate 3"` (tự đổi số worker 1 → 3, cuối cùng về 3) | 6 phút |
| 3 | `make bench-streaming BENCH_ARGS="--official --cleanup --rates 500,2000,5000,10000 --seconds 300"` | 26 phút |
| 4 | `make bench-fault BENCH_ARGS="--official --cleanup"` (dừng rồi bật lại `datanode2`, `spark-worker2`) | 5 phút |
| 5 | `make bench-fault-consumer BENCH_ARGS="--official --cleanup"` | 3 phút |
| 6 | `make bench-summary BENCH_ARGS=--official-only` | dưới 1 phút |

Bước `bench-storage` gọi `sudo -n` để xoá page cache (đọc nguội), nên cần quyền sudo không hỏi mật
khẩu cho đúng lệnh này; không có quyền thì vẫn đo và ghi `cache=cold_nodrop`. Kết quả ở `benchmarks/results/`; số và danh sách biểu đồ ở
[ket_qua_bao_cao.md](ket_qua_bao_cao.md).

## 7. Dừng và xoá

| Lệnh | Việc |
|---|---|
| `make down` | Dừng và xoá container; giữ volume (dữ liệu HDFS, Kafka, collector state) |
| `make up` | Bật lại; dữ liệu còn nguyên |
| `make clean-all CONFIRM=yes` | Dừng và XOÁ MỌI volume của dự án; không hoàn tác được. Sao lưu `/data/raw` trước nếu cần (cách A ở mục 4) |
