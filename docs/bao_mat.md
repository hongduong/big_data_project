# Bảo mật: hiện trạng, rủi ro, cách bật

Lập 20/12/2026 (V13). Tài liệu này chỉ mô tả; không bật gì trên cụm khi nhóm chưa quyết định.
Đường dẫn tính từ gốc repo, `file:dòng` theo commit hiện tại.

## 1. Hiện trạng

Cụm chạy cho đồ án trên một PC, ưu tiên dễ dựng và đo. Hầu hết cơ chế bảo mật của Hadoop, Kafka,
Spark đang TẮT; phần bảo vệ chính là giới hạn mạng.

| Thành phần | Hiện trạng | Trích dẫn |
|---|---|---|
| HDFS: kiểm quyền | Tắt. Mọi client ghi/xoá được mọi đường dẫn, kể cả `/data` | `conf/hadoop/hdfs-site.xml:41-42` (`dfs.permissions.enabled=false`) |
| HDFS: danh tính | Không Kerberos. Client tự khai user (`HDFS_USER=stocklake`); WebHDFS không kèm `user.name` thì coi là `hadoop` | `docker-compose.yml:25`, `src/stocklake/common/config.py:24`, `conf/hadoop/core-site.xml:21-22` |
| HDFS: WebHDFS | Bật, HTTP không TLS, không xác thực; collector và dashboard đọc ghi qua đây | `conf/hadoop/hdfs-site.xml:36-37` |
| Kafka: giao thức | PLAINTEXT cho cả 3 listener (nội bộ, controller, external): không mã hoá, không xác thực | `conf/kafka/kraft.env:19-21` |
| Kafka: phân quyền | Không có authorizer, không ACL: client nào kết nối được cũng đọc/ghi/xoá topic được | `conf/kafka/kraft.env` (không khai `authorizer`) |
| Spark | Không `spark.authenticate`, không SSL; master 7077 nhận job từ bất kỳ ai kết nối được | `conf/spark/spark-defaults.conf` (không có khoá `spark.authenticate`, `spark.ssl.*`) |
| Dashboard | Streamlit không đăng nhập, chỉ đọc | `docker-compose.yml:348` |
| Cổng mở ra host | Mọi cổng bind vào `HOST_BIND`, mặc định `127.0.0.1`. Trên PC `.env` đặt `HOST_BIND` là IP Tailscale (100.x), nên máy trong tailnet của nhóm truy cập được, mạng LAN/Internet thì không | `.env.example:13-16`, `docker-compose.yml:108, 136-137, 210, 272, 348` |
| Bí mật | Không có khoá API nào: các nguồn đều công khai (FRED dùng `fredgraph.csv` không cần khoá). `.env` không commit; `.env.example` ghi rõ không để bí mật | `.gitignore:12`, `.env.example:2`, `src/stocklake/sources/fred.py:1` |
| User trong container | Collector, dashboard chạy user `app` (uid 1000), Spark chạy user `spark`, không container nào `privileged`, không mount `docker.sock` | `docker/collector/Dockerfile:35`, `docker/dashboard/Dockerfile:31`, `docker/spark/Dockerfile:85` |
| Mã nguồn trong container | `src/`, `jobs/`, `conf/app/`, `benchmarks/` mount chỉ đọc (`:ro`) vào Spark, driver, collector, dashboard | `docker-compose.yml:30-32, 276-279, 315-317, 350-354` |
| sudo | Chỉ một lệnh không hỏi mật khẩu: xoá page cache cho benchmark đọc nguội | `benchmarks/common.py:115-118`, `docs/Planning.md` mục 8, quyết định 2 |
| Ghi nhầm dữ liệu thật | Không phải cơ chế bảo mật mà là rào chắn trong code: benchmark chỉ ghi `/bench/` và topic `bench-*` | `benchmarks/storage/job_storage.py` (`check_bench_path`), `benchmarks/common.py` (`hdfs_cleanup_refusal`, `PROTECTED_TOPICS`) |

## 2. Rủi ro và cách bật

| # | Rủi ro | Hậu quả | Cách bật (chưa làm) | Đánh đổi |
|---|---|---|---|---|
| 1 | Ai vào được tailnet hay chạy lệnh trong một container cũng xoá được `/data` (không kiểm quyền) | Mất dữ liệu raw (đã xảy ra một lần do `make clean-all`, không do tấn công) | Bật `dfs.permissions.enabled=true`; tạo user riêng cho từng service (`collector`, `spark`, `dashboard`) và nhóm `stocklake`; `/data/raw` chỉ collector và Spark streaming ghi, `/data/clean`, `/data/curated` chỉ Spark ghi, dashboard chỉ đọc (`hdfs dfs -chown`, `-chmod 750`, hoặc ACL `dfs.namenode.acls.enabled=true`) | Cần đổi chủ sở hữu toàn bộ `/data` (hiện là `hadoop`, `Planning.md` mục việc còn mở 30/11) và đặt `HADOOP_USER_NAME` cho từng container |
| 2 | Danh tính HDFS do client tự khai | Bật kiểm quyền nhưng client vẫn khai là superuser được | Kerberos (KDC, keytab cho NameNode, DataNode, từng service) | Nặng nhất: thêm KDC, gia hạn vé, WebHDFS cần SPNEGO. Không hợp với cụm 1 PC trong thời gian đồ án |
| 3 | Kafka PLAINTEXT, không ACL | Client trong mạng đọc được mọi bản tin, ghi rác vào `intraday_prices`, xoá topic | Listener `SASL_PLAINTEXT` (hoặc `SASL_SSL`) với SCRAM-SHA-512; tạo user `producer`, `spark`, `bench`; bật `authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer`; ACL theo topic: `producer` chỉ Write `intraday_prices`, `market_news`; `spark` Read + nhóm consumer; `bench` toàn quyền với tiền tố `bench-` | Phải sửa `make_producer`, cấu hình `kafka.*` của Spark, script tạo topic; số đo streaming cần đo lại vì SASL thêm chi phí |
| 4 | Spark master nhận job từ bất kỳ ai | Chạy mã tuỳ ý trên worker, đọc ghi HDFS | `spark.authenticate=true` với secret chung (truyền qua biến môi trường, không commit), `spark.network.crypto.enabled=true`; UI sau reverse proxy có đăng nhập | Secret phải có ở master, worker, driver; quên một nơi là job không chạy |
| 5 | WebHDFS, UI (9870, 8080, 4040, 8501) không xác thực | Xem cấu trúc dữ liệu, tải file, đọc dashboard | Giữ `HOST_BIND` ở loopback hoặc IP Tailscale; nếu cần mở rộng thì đặt reverse proxy (nginx) có HTTP Basic/OIDC và TLS phía trước | Thêm một container và cấu hình chứng chỉ |
| 6 | Bí mật về sau (nếu thêm nguồn cần khoá API) | Lộ khoá qua repo hoặc log | Chỉ để trong `.env` (không commit) hoặc Docker secrets, đọc qua `Settings`; không in ra log; quét repo bằng `gitleaks` trước khi push | Ít tốn công; hiện chưa cần vì không có khoá nào |
| 7 | `HOST_BIND=0.0.0.0` do nhầm | Toàn bộ cổng không xác thực mở ra LAN | `.env.example` đã cảnh báo; có thể thêm kiểm trong `make up` từ chối `0.0.0.0` | Một dòng kiểm trong Makefile |

Thứ tự nên làm nếu nhóm quyết bật: (7) → (1) → (3) → (4) → (5); (2) chỉ khi chuyển lên nhiều máy.

## 3. Giới hạn vì chạy trên một PC

- Mọi container chung một kernel, một ổ đĩa, một Docker daemon: ai có quyền `docker` trên PC (user `dave` thuộc nhóm `docker`) coi như có quyền root trên host và mọi volume; phân quyền HDFS/Kafka không chặn được người này.
- Mạng giữa các container là bridge nội bộ của Compose, không mã hoá; bật TLS giữa các service trên cùng máy chủ yếu để minh hoạ, ít giảm rủi ro thật.
- Kerberos và TLS đầy đủ cần KDC, CA, gia hạn chứng chỉ: tốn tài nguyên (ngân sách 26GB RAM đã dùng 24,5GB) và làm lệch số đo benchmark so với các lượt đã có.
- Một PC là một điểm hỏng duy nhất: replication 2 trên 3 DataNode (`conf/hadoop/hdfs-site.xml:6-7`) chỉ chống mất một container, không chống mất ổ hay mất máy; bảo vệ dữ liệu thật sự dựa vào sao lưu ra đĩa host (`~/backups/stocklake-<ngày>/`, `docs/huong_dan_chay.md` mục 4).
- Vì vậy biện pháp đang dùng là giới hạn mạng (loopback/Tailscale), không có khoá API, container không chạy root, và rào chắn trong code chống ghi nhầm vào dữ liệu thật.
