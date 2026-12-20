# benchmarks/storage

Chủ: Hùng Dương.

Đo: kích thước và thời gian đọc (cold/warm) theo cách phân vùng (year vs year/symbol), trước/sau compaction (raw vs clean), theo định dạng (CSV / Parquet / Parquet year/month) và theo codec Parquet (snappy / zstd); số file và dung lượng. Ghi kèm tag image, cấu hình Spark.

## Cách chạy

Trên PC (host), từ thư mục repo, cụm đang `make health` OK:

```bash
python3 benchmarks/storage/run.py                         # chạy thử (trial), toàn bộ dữ liệu
python3 benchmarks/storage/run.py --symbols FPT VNM HPG --years 2025 --repeats 1   # thử nhanh
python3 benchmarks/storage/run.py --official --rounds 3   # số đo chính thức
# định dạng + codec (V1, V2): thử nhanh 1 năm rồi dọn; chính thức qua make
python3 benchmarks/storage/run.py --sections format codec --years 2025 --repeats 1 --cleanup
make bench-storage BENCH_ARGS="--official --cleanup --sections format codec --rounds 3"
```

| Tham số | Mặc định | Ý nghĩa |
|---|---|---|
| `--trial` / `--official` | trial | trial ghi `"trial": true` vào config (không lẫn với số chính thức) |
| `--sections` | `partition rawclean` | `partition`: year vs year/symbol; `rawclean`: raw vs clean; `format`: CSV / Parquet / Parquet year/month; `codec`: snappy vs zstd |
| `--formats` | `csv parquet parquet_year_month` | bản sao của section `format` |
| `--codecs` | `snappy zstd` | bản sao của section `codec` |
| `--layouts` | `by_year by_year_symbol` | bản sao cần dựng và đo |
| `--queries` | cả 3 | `one_symbol_year`, `one_month`, `full_scan_by_year` |
| `--symbols`, `--years` | tất cả | thu hẹp tập dữ liệu CHÉP vào bản sao (raw/clean luôn đọc toàn bộ) |
| `--symbol` | FPT (hoặc mã đầu trong `--symbols`) | mã cho truy vấn (a) |
| `--year`, `--month` | năm gần nhất đủ 12 tháng; tháng cuối của năm đó | năm/tháng cho truy vấn (a), (b); lấy từ `hdfs dfs -ls` các phân vùng của `clean/intraday_1m` |
| `--repeats` | 2 | số lần warm sau mỗi lần cold |
| `--rounds` | 1 | số vòng cold+warm độc lập (mỗi vòng xoá cache + JVM mới); chính thức nên 3 |
| `--shuffle-partitions` | theo spark-defaults (12) | `spark.sql.shuffle.partitions` |
| `--bench-root` | `/bench/storage` | gốc thư mục bản sao (bắt buộc dưới `/bench/`) |
| `--timeout` | 3600 | giây tối đa cho mỗi spark-submit |

Mã thoát khác 0 nếu có lỗi; kết quả phần đã đo vẫn được ghi (lỗi nằm trong `notes`).

## Cái gì được đo

1. **Phân vùng year so với year/symbol** (nến phút). Job `build` đọc `clean/intraday_1m` (phân vùng gốc year/month, giữ khoá đọc `clean.intraday_1m`) rồi ghi hai bản sao vào `/bench/storage/<run_id>/by_year` và `/by_year_symbol` (`repartition(cột phân vùng)`, sắp xếp trong file theo year, symbol, bar_ts; bỏ cột month). Đo thời gian ghi, số file Parquet, dung lượng (logic và gồm replication), số thư mục. Rồi đo 3 truy vấn trên mỗi bản sao:
   - (a) `one_symbol_year`: lọc `symbol` + `year`, tổng hợp một dòng;
   - (b) `one_month`: lọc `year` + `trade_date` trong tháng, tổng hợp theo mã;
   - (c) `full_scan_by_year`: quét toàn bộ, tổng hợp theo năm.
   Số dòng khớp của cùng truy vấn trên hai bản sao được so chéo (lệch thì ghi vào `notes`).
2. **Đọc nguội / nóng.** Mỗi (bộ dữ liệu, truy vấn) = `common.drop_caches()` rồi MỘT spark-submit mới; trong session đó truy vấn chạy 1 lần (cold) + `--repeats` lần (warm). Mỗi lần dựng lại DataFrame, đo bằng `perf_counter()` quanh (tạo DataFrame: liệt kê file + suy schema) + `collect()` kết quả tổng hợp; `plan_seconds` và `action_seconds` là hai phần đó. Thời gian khởi động JVM không tính vào `read_seconds`, ghi riêng ở `submit_seconds` (cả lệnh spark-submit). Không xoá được cache thì vẫn đo, case ghi `cache=cold_nodrop` và có ghi chú.
3. **Raw nhiều file nhỏ so với clean đã gộp**: `raw/daily_ohlcv` vs `clean/daily_ohlcv`, `raw/foreign_flow` vs `clean/foreign_flow`, cùng truy vấn `count_avg_by_year` (đếm dòng + trung bình `close` / `net_val` theo năm), cold/warm như trên. Raw đọc như job etl (`basePath`, `mergeSchema`, `pathGlobFilter=*.parquet`); clean giữ khoá đọc `clean.<bảng>` (raw không có khoá). Số file/dung lượng lấy sau các lần đo ở vòng đầu.

4. **Định dạng** (section `format`): cùng job `build` ghi thêm (`--variants`) vào `/bench/storage/<run_id>/fmt_csv`, `fmt_parquet`, `fmt_parquet_year_month`. Mọi bản giữ đủ cột của `clean/intraday_1m` cùng `year`, `month` (int).
   - CSV: không nén, có dòng tiêu đề; đọc lại bằng schema cho sẵn (`csv_schema`, từ contract), không suy kiểu.
   - CSV và Parquet không phân vùng: cùng số file = ceil(số dòng / 10 triệu), `repartitionByRange` theo (year, symbol, bar_ts) để file Parquet có min/max gọn (lọc theo mã/năm bỏ được row group).
   - Parquet `year/month`: một file mỗi tháng, sắp theo symbol, bar_ts, như bảng clean.
   Số file đếm theo đuôi `.csv` / `.parquet`. Đo cùng 3 truy vấn, cold/warm như (2).
5. **Codec** (section `codec`): Parquet `year/month` ghi với `compression=snappy` (`codec_snappy`) và `zstd` (`codec_zstd`); còn lại như (4).

Số dòng khớp của cùng truy vấn được so chéo giữa MỌI bản sao nến phút (phân vùng, định dạng, codec); lệch thì ghi `notes`.

Dung lượng: bản CSV lớn hơn Parquet nhiều lần và nhân replication 2 trên HDFS. Trước lượt chính thức kiểm `df -h` trên PC và `hdfs dfs -du -s -h /data/clean/intraday_1m`; thiếu chỗ thì dùng `--years`.

Thứ tự: dựng bản sao một lần, rồi mỗi vòng chạy lần lượt mọi case (vòng ngoài là `--rounds` để nhiễu phân tán đều).

## Kết quả

`benchmarks/results/storage_<run_id>.json` + `.csv` (cột `curated.benchmark_results`). `case` / `metric`:

| case | metric |
|---|---|
| `partition=year_month/table=clean.intraday_1m` (nguồn) | `rows`, `files`, `bytes`, `avg_file_bytes`, `space_consumed_bytes` |
| `partition=year`, `partition=year_symbol` | `write_seconds`, `rows`, `files`, `bytes`, `avg_file_bytes`, `space_consumed_bytes`, `dirs` |
| `partition=<p>/query=<q>/cache=cold\|cold_nodrop\|warm` | `read_seconds` (trung vị), `stdev_seconds` (khi n ≥ 2), `n`, `plan_seconds`, `action_seconds` |
| `partition=<p>/query=<q>` | `submit_seconds` |
| `format=csv\|parquet\|parquet_year_month`, `codec=snappy\|zstd` | `write_seconds`, `rows`, `files`, `bytes`, `avg_file_bytes`, `space_consumed_bytes`, `dirs` |
| `format=<f>/query=<q>/cache=...`, `codec=<c>/query=<q>/cache=...` | như dòng `partition=` ở trên |
| `table=<t>/layer=raw\|clean` | `files`, `bytes`, `avg_file_bytes`, `space_consumed_bytes` |
| `table=<t>/layer=<l>/query=count_avg_by_year/cache=...` | như trên |
| `build` | `submit_seconds` |

`config`: tham số, mã/năm/tháng truy vấn, `bench_root`, cấu hình Spark thực tế (executor memory/cores, shuffle partitions, AQE, maxPartitionBytes...), số executor; `env` (do `common`): commit, image, số worker ALIVE. `details`: từng lần đo (`samples`), output job build, thống kê thư mục (`bench_dirs`, `table_stats`).

**Không xoá gì trên HDFS**: `/bench/storage/<run_id>/` để nguyên sau khi chạy (đường dẫn và dung lượng trong kết quả). Dọn tay khi không cần: `docker exec namenode hdfs dfs -rm -r -skipTrash /bench/storage/<run_id>`.

**`--cleanup`** (mặc định TẮT, không dọn): sau khi đã ghi kết quả, xoá đúng `/bench/storage/<run_id>` của lần chạy này (kiểm đường dẫn chặt, không đụng `/data`). Chỉ dọn khi lần chạy thành công; thêm `--cleanup-on-failure` để dọn cả khi lỗi (mặc định giữ lại để điều tra). Lỗi khi dọn chỉ cảnh báo, không đổi mã thoát; kết quả dọn ghi ở `details.cleanup` trong file JSON. Ví dụ: `make bench-storage BENCH_ARGS=--cleanup`.

## Giới hạn

- Cả cụm chạy trên MỘT máy vật lý, 3 DataNode chung một ổ NVMe và chung page cache của host: "cold" là cold của page cache host + JVM mới, không phải đĩa riêng từng node; số tuyệt đối nhỏ vì dữ liệu nhỏ (335MB).
- Warm gồm cả hiệu ứng JIT/JVM đã nóng trong session, không chỉ page cache.
- Bản sao chép với số worker đang chạy lúc đó (ghi trong `env.alive_workers`); không đổi W.
- Bản sao `by_year` có ít file lớn (mỗi năm ~1 file), `by_year_symbol` có ~412 × số năm file nhỏ: đó chính là điều cần so sánh, không phải cấu hình tối ưu.
