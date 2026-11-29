# benchmarks/scaleout

Chủ: Hùng Dương.

Đo: thời gian job trên 1, 2, 3 worker với cùng dữ liệu nến phút thật (mục tiêu 60-70 triệu dòng), cố định 2 core + 3GB mỗi executor và shuffle partitions; 1 lần làm nóng + 5 lần đo, báo trung vị và độ lệch.

## Cách chạy

Trên PC (host), từ thư mục repo. Benchmark tự đổi số worker (`make up W=1|2|3`), nên không chạy cùng lúc với job Spark khác (streaming sẽ mất worker khi W=1):

```bash
python3 benchmarks/scaleout/run.py                          # chạy thử: W=1,2,3, 1 làm nóng + 5 đo
python3 benchmarks/scaleout/run.py --workers 1 3 --runs 2   # thử nhanh
python3 benchmarks/scaleout/run.py --official               # số đo chính thức
python3 benchmarks/scaleout/run.py --official --replicate 3 # chỉ khi ×1 chưa thấy tăng tốc rõ
```

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--trial` / `--official` | trial | trial ghi `"trial": true` vào config |
| `--workers` | `1 2 3` | các W cần đo, theo thứ tự |
| `--warmup`, `--runs` | 1, 5 | số lần làm nóng / đo trong cùng session Spark |
| `--replicate` | 1 | nhân bản dữ liệu N lần (union, cột `replica` trong khoá gom nhóm) |
| `--shuffle-partitions` | 24 | `spark.sql.shuffle.partitions` cố định |
| `--scan-partitions` | 24 | `spark.sql.files.minPartitionNum` cố định |
| `--health-timeout` | 300 | giây chờ `make health` OK sau mỗi `make up` |
| `--timeout` | 3600 | giây tối đa cho mỗi spark-submit |

Kết thúc (kể cả lỗi hay Ctrl-C) luôn chạy `make up W=3` + chờ health. Không dùng `make down`, không xoá volume. Mã thoát khác 0 nếu có lỗi; phần đã đo vẫn được ghi.

**`--cleanup`** (mặc định TẮT): job ghi sink `noop` nên không tạo gì trên HDFS/Kafka; cờ chỉ ghi `details.cleanup` rỗng vào JSON cho thống nhất với các bộ khác (có thêm `--cleanup-on-failure`). Ví dụ: `make bench-scaleout BENCH_ARGS=--cleanup`.

## Cái gì được đo

Với mỗi W: `make up W=<W>` → `common.wait_health(W)` → MỘT spark-submit `job_scaleout.py`:

1. chờ đủ W executor đăng ký (tối đa 120 s), giữ khoá đọc `clean.intraday_1m` suốt job;
2. phép tính: `clean/intraday_1m` (≈ 66 triệu dòng) → nến ngày theo (symbol, replica, trade_date) (`min_by`/`max_by` theo bar_ts cho open/close; trade_date của clean đã là ngày giờ VN) → window theo (symbol, replica) sắp theo trade_date: MA20 giá đóng cửa, MA20 khối lượng, lợi suất ngày → sink `noop`. Hai lần shuffle thật (groupBy, window);
3. `--warmup` + `--runs` lần, mỗi lần dựng lại DataFrame từ đầu, không cache; đo `perf_counter()` quanh lệnh ghi noop;
4. sau các lần đo mới đếm số dòng đầu vào/đầu ra (không ảnh hưởng số đo).

Orchestrator tính trên các lần đo (bỏ làm nóng): trung vị, độ lệch chuẩn mẫu, min, max, trung bình; tăng tốc `speedup = median(W=1) / median(W)` và hiệu suất `efficiency = speedup / W` (nếu không đo W=1 thì so với W nhỏ nhất, `efficiency = speedup / (W / W_min)`).

### Lựa chọn cấu hình (giữ số task không đổi theo W)

- Executor 2 core + 3g: lấy từ `conf/spark/spark-defaults.conf` của image (mỗi worker một executor), job không đặt lại; giá trị thực tế ghi trong `config.spark_conf`.
- `spark.sql.shuffle.partitions = 24` (spark-defaults là 12; 24 = 4 × 6 core khi W=3).
- **Tắt AQE gộp partition** (`spark.sql.adaptive.coalescePartitions.enabled=false`), AQE vẫn bật cho phần khác: mặc định AQE gộp partition sau shuffle theo `defaultParallelism` (= tổng core = 2W) nên số task reduce sẽ đổi theo W, làm so sánh lệch.
- `spark.sql.files.minPartitionNum = 24`: kích thước split khi đọc file mặc định chia theo `defaultParallelism`, cũng đổi theo W; cố định để số task đọc như nhau (`input_partitions` ghi trong kết quả).

## Kết quả

`benchmarks/results/scaleout_<run_id>.json` + `.csv`. `case` = `W=1|2|3` (thêm `/replicate=N` khi N > 1):

| metric | đơn vị |
|---|---|
| `median_seconds`, `stdev_seconds`, `min_seconds`, `max_seconds`, `mean_seconds` | s |
| `runs` | count |
| `speedup` | x |
| `efficiency` | ratio |
| `warmup_seconds`, `submit_seconds`, `health_wait_seconds` | s |
| `executors`, `app_cores`, `input_partitions`, `input_rows`, `output_rows` | count |
| `replicate` | x |

`notes` cảnh báo khi: số executor job thấy khác W, có app Spark khác đang chạy cùng lúc (lấy từ JSON của spark-master), số dòng đầu vào khác nhau giữa các W. `details` giữ thời gian từng lần, thông tin master.

## Giới hạn

- Cả cụm trên MỘT máy vật lý, 3 DataNode chung một ổ NVMe: thêm worker chỉ thêm CPU/RAM được cấp cho container, I/O đĩa không tăng; dữ liệu 335MB nằm gọn trong page cache nên các lần đo đều là đọc nóng. Tăng tốc đo được là tăng tốc tính toán + shuffle, không phải I/O.
- Driver, master, NameNode, Kafka... cùng chạy trên máy đó, tranh CPU với worker.
- Dữ liệu nhỏ nên chi phí cố định (lập lịch task, khởi động stage) chiếm tỉ trọng đáng kể; nếu ×1 chưa thấy tăng tốc rõ, chạy thêm `--replicate 3` (quy ước nhóm).
