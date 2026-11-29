# benchmarks/fault_tolerance

Chủ: Hùng Dương (DataNode, Worker), Tuyền (consumer).

Đo: hành vi và thời gian phục hồi khi dừng một DataNode, một Spark worker, hoặc kill consumer streaming (checkpoint, không mất/trùng bản ghi).

## File

| File | Vai trò |
|---|---|
| `run.py` | Orchestrator chạy TRÊN HOST (python3, chỉ stdlib): preflight, chạy job, dừng/khởi động container, đo hồi phục, ghi `benchmarks/results/fault_tolerance_<run_id>.json` + `.csv`. |
| `job_fault.py` | Job Spark (chạy trong spark-driver): đọc `clean/intraday_1m`, union `--replicate` lần, tổng hợp theo (rep, symbol, trade_date) có shuffle, ghi Parquet ra `/bench/fault_tolerance/<run_id>/<kịch bản>/<phase>/`, đọc lại để tính số dòng + checksum. Chỉ in JSON ra stdout. |
| `consumer.py` | Kịch bản consumer (Tuyền), `run.py --scenarios consumer` gọi `consumer.main()` nếu có. |

## Chạy

```bash
make up W=3 && make health W=3
python3 benchmarks/fault_tolerance/run.py                          # datanode + worker, trial
python3 benchmarks/fault_tolerance/run.py --scenarios datanode --official
python3 benchmarks/fault_tolerance/run.py --scenarios worker --replicate-worker 3 --kill-after 20
```

Tham số chính: `--datanode datanode1..3` (mặc định `datanode2`), `--worker spark-worker1..3`
(mặc định `spark-worker2`), `--kill-after S` (giây kể từ sự kiện `main_started`; mặc định
`--kill-fraction` 0.4 x thời gian phần chính của baseline), `--replicate-datanode` (1),
`--replicate-worker` (2), `--observe-dead` (90 s), `--recovery-timeout` (900 s), `--trial`
(mặc định) / `--official`.

`--cleanup` (mặc định TẮT, không dọn): sau khi đã ghi kết quả và cụm hồi phục, xoá `/bench/fault_tolerance/<run_id>` của lần chạy này (kịch bản consumer: `consumer.py` tự xoá `/bench/fault_tolerance/<run_id>`, topic `bench-<run_id>-consumer` và `/tmp/stocklake-bench/<run_id>` của nó; `run.py` chuyển cờ cho nó). Chỉ dọn khi mã thoát 0; `--cleanup-on-failure` để dọn cả khi lỗi. Kết quả ghi ở `details.cleanup` trong JSON. Ví dụ: `make bench-fault BENCH_ARGS=--cleanup`.

Nên tạm dừng job ETL ghi `clean/intraday_1m` trong lúc đo (job giữ khoá đọc, nhưng nếu ETL ghi
giữa baseline và lần dừng thì đầu vào đổi; `run.py` phát hiện qua `input_bytes/input_files`).

Mã thoát: 0 ổn; 1 kịch bản không đạt (job lỗi, kết quả lệch, không dừng kịp giữa job); 2
preflight không đạt (chưa đụng container nào); 3 cụm chưa hồi phục (cần người xử lý); 130 Ctrl-C.

## Kịch bản

**datanode**
1. Baseline khi cụm khoẻ: đo `job_seconds` (cả spark-submit) và `main_seconds` (đọc + shuffle + ghi).
2. Chạy lại; khi job in `main_started` (job Spark chính bắt đầu, theo dõi bằng `statusTracker`
   của nhóm job `bench_main`) thì đợi `--kill-after` giây rồi `docker stop datanode2`. Nếu phần
   chính đã xong trước đó thì KHÔNG dừng, kịch bản báo không đạt (giảm `--kill-after` hoặc tăng
   `--replicate-*`). Trong lúc job chạy, poll JMX NameNode (live/dead/stale DataNodes,
   under-replicated, missing). Job xong mà NameNode chưa coi DataNode chết thì chờ thêm tối đa
   `--observe-dead` giây (kể từ lúc dừng) để ghi nhận.
3. `docker start datanode2`, đo tới live = 3 và under-replicated = missing = 0
   (`recovery_seconds`), `make health W=3`, rồi `hdfs dfsadmin -report` + `hdfs fsck /data` và
   `fsck /bench/fault_tolerance/<run_id>` (chứng minh không mất dữ liệu).

Phát hiện DataNode chết: `2 x dfs.namenode.heartbeat.recheck-interval + 10 x dfs.heartbeat.interval`
= 2 x 15 s + 10 x 1 s = **40 s** theo `conf/hadoop/hdfs-site.xml` (mặc định Hadoop 630 s). Giá trị
đã chỉnh cho bài đo, phải ghi rõ trong báo cáo; `run.py` ghi vào `config.expected_dead_detect_seconds`.
Trước mốc này DataNode chỉ "stale"; client HDFS tự bỏ qua replica không kết nối được.

**worker**
1. Baseline 3 worker (`--replicate-worker` mặc định 2 để job đủ dài).
2. Chạy lại, `docker stop spark-worker2` giữa job: executor trên worker đó mất, task chạy lại trên
   2 worker còn lại; shuffle output trên executor mất phải tính lại (FetchFailed, stage thử lại).
3. `docker start spark-worker2`, đo tới khi master thấy worker2 ALIVE với id MỚI và đủ 3 worker.

## Kết quả (`common.row`)

`case`: `datanode/baseline`, `datanode/kill`, `worker/baseline`, `worker/kill`.

| metric | Ý nghĩa |
|---|---|
| `job_seconds`, `main_seconds` | thời gian cả spark-submit / phần chính |
| `job_succeeded` | 1/0 |
| `result_matches_baseline` | 1/0: số dòng, tổng n_bars, tổng volume, checksum khớp baseline |
| `job_seconds_delta` | kill - baseline (s) |
| `failed_tasks`, `killed_tasks`, `stage_attempts_retried`, `executors_lost` | từ REST `/api/v1/applications/<id>/stages`, `/allexecutors` của driver (đọc trong job trước `spark.stop()`) |
| `kill_after_seconds`, `killed`, `killed_during_main` | thời điểm dừng và việc dừng có rơi vào giữa phần chính |
| `recovery_seconds` | từ `docker start` tới khi hồi phục (DN: live 3 + under-replicated 0; worker: 3 ALIVE) |
| `under_replicated_blocks_peak`, `missing_blocks_peak`, `live_datanodes_min`, `dead_detect_seconds`, `live_recovery_seconds` | (datanode) |
| `fsck_after_healthy`, `fsck_after_missing_blocks`, `fsck_after_corrupt_blocks`, `fsck_after_under_replicated` | (datanode) fsck /data sau hồi phục |
| `alive_workers_min`, `worker_lost_detect_seconds` | (worker) |

JSON đi kèm có chuỗi mẫu theo thời gian (`details.<kịch bản>.kill.samples`), executor mất và lý
do, kết quả preflight.

## Ràng buộc an toàn (thể hiện trong code)

- Mỗi kịch bản chỉ dừng đúng MỘT container, thuộc `datanode1..3` hoặc `spark-worker1..3`
  (`validate_target` + `common.assert_project_container`). Không bao giờ dừng namenode, kafka,
  spark-master, spark-driver; không đụng container ngoài dự án (portainer).
- Không `docker rm`, không `compose down`, không xoá volume, không sudo, không format/decommission,
  không xoá dữ liệu HDFS (ngoài `--cleanup` ở dưới). Job chỉ ghi dưới `/bench/fault_tolerance/` (kiểm trong job, ghi
  `errorifexists`); thư mục này để nguyên sau bài đo trừ khi bật `--cleanup` (chỉ xoá đúng
  `/bench/fault_tolerance/<run_id>` của lần chạy, qua `common.cleanup_hdfs`).
- Preflight bắt buộc, không có cờ bỏ qua: `make health W=3`; 3 DataNode sống, 0 chết; safe mode
  OFF; `hdfs fsck /data` HEALTHY, 0 missing/corrupt/under-replicated; không file nào dưới `/data`
  có replication < 2 (có thì dừng và báo, bài đo không tự sửa); JMX toàn cụm under-replicated =
  missing = corrupt = 0; không ứng dụng Spark nào khác đang chạy; container đích đang chạy.
  Trước lần dừng còn kiểm lại nhanh (health, under-replicated, app khác).
- Container đã dừng LUÔN được `docker start` trong `finally` (job lỗi, hết giờ, Ctrl-C, SIGTERM,
  SIGHUP); đoạn stop/start bỏ qua SIGINT để Ctrl-C lần hai không cắt ngang. Sau đó chờ hồi phục
  và `make health W=3`; không OK -> thoát mã 3 với thông báo rõ. Giữa hai kịch bản luôn
  `wait_health(3)`.
- Job bị ngắt/hết giờ: `docker exec spark-driver pkill -f .../job_fault.py` (chỉ đúng script này).

## Giới hạn

- Một máy vật lý (Docker Compose): mọi DataNode/worker chung CPU, đĩa, mạng ảo. Bài đo minh hoạ
  cơ chế chịu lỗi của HDFS/Spark, không đại diện cụm nhiều máy (không có lỗi mạng, lỗi đĩa thật,
  độ trễ giữa máy).
- Kafka chỉ 1 broker nên không đo lỗi broker.
- Thời gian phát hiện DataNode chết phụ thuộc cấu hình heartbeat đã rút ngắn (40 s).
- `docker stop` là dừng êm (SIGTERM); không mô phỏng mất điện đột ngột.
