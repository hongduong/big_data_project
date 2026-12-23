# Số liệu và biểu đồ cho báo cáo

Mọi số dưới đây là số đo thật trên PC chung (một máy: 31GB RAM, cụm giới hạn 24,5GB / 14 vCPU, một
ổ NVMe; xem Planning mục 2.2, 2.5). Benchmark là lần đo CHÍNH THỨC ngày 30/11/2026 và 20/12/2026 (mục 2.1b, 2.3b)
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

### 1.2 Thống kê và phân bố lớp clean/curated (`data_profile_20261220T060826Z`, 20/12/2026)

`make profile` (chỉ đọc, 26,5 giây trong Spark): 12 bảng, thiếu `curated.benchmark_results`
(chưa nạp). Dung lượng là byte Parquet, trong ngoặc là dung lượng chiếm thật với replication 2.

| Bảng | Dòng | Cột (giá trị) | File | Dung lượng | Dòng/mã (min / trung vị / max) |
|---|---:|---:|---:|---:|---|
| clean `intraday_1m` | 26.921.142 | 10 (6) | 39 | 351,5MB (703MB) | 165 / 43.130 / 184.902 (412 mã) |
| clean `daily_ohlcv` | 1.053.391 | 11 (6) | 12 | 25,2MB (50MB) | 5 / 2.954 / 2.972 (414 mã) |
| clean `foreign_flow` | 791.508 | 12 (7) | 9 | 20,8MB (42MB) | trung vị 2.058 |
| clean `macro_daily` | 29.612 | 4 (1) | 1 | 0,2MB | 10 chuỗi, 2.513–3.101 dòng mỗi chuỗi |
| clean `market_news` | 130 | 10 (6) | 1 | < 0,1MB | VnExpress 60, CafeF 50, Vietstock 20 |
| curated `symbol_daily_features` | 945.404 | 12 (8) | 4 | 44,5MB (89MB) | trung vị 2.880 |
| curated `market_daily` | 2.972 | 8 (7) | 1 | 0,1MB | |

- Nguồn: nến ngày VCI 1.053.240 dòng, VNDirect 151 dòng (dự phòng); khối ngoại, hồ sơ công ty đều từ
  VNDirect; nến phút toàn bộ VCI.
- Null đáng chú ý: `daily_ohlcv.raw_close` 99,99% (chỉ dòng VNDirect có giá chưa điều chỉnh),
  `market_daily.foreign_net_val` 30,9% (khối ngoại bắt đầu từ 30/08/2018), `company_profile.icb_code`
  0,49% (2 mã). Các cột giá và khối lượng không có null.
- Ngành ICB cấp 2: 412 mã thuộc 19 ngành và nhóm "Không rõ"; nhiều nhất Bất động sản 61 mã
  (5,59 triệu nến phút), Xây dựng & Vật liệu 54, Hàng hoá và dịch vụ công nghiệp 47.
- Nến phút theo năm: 2023 2,71 triệu (từ tháng 9), 2024 8,53 triệu, 2025 8,76 triệu, 2026 6,93 triệu.

Chạy lại 21/12/2026 sau V4, V6, khôi phục và tải bù nến phút (`data_profile_20261221T165611Z`, 3 biểu
đồ `summary_data_*` vẽ lại): clean `daily_ohlcv` 1.059.488 dòng (trung vị 2.964,5 dòng/mã),
`foreign_flow` 798.116 (trung vị 2.074), `intraday_1m` 27.356.534 (40 file, 357,1MB; dòng/mã 340 /
43.990 / 188.494), `macro_daily` 29.708, curated `symbol_daily_features` 951.471, `market_daily` 2.987.
Bảng trên giữ số 20/12.

Chạy lại 22/12/2026 sau lượt cron V6 và tải bù nến phút 22/12 (`data_profile_20261222T131946Z`, biểu đồ vẽ
lại từ lượt này): clean `daily_ohlcv` 1.059.860, `foreign_flow` 798.529, `intraday_1m` 27.384.896 (40 file,
357,5MB; dòng/mã 340 / 44.027 / 188.717), `macro_daily` 29.712, curated `symbol_daily_features` 951.841,
`market_daily` 2.988.

### 1.3 Realtime với nguồn thật (V4, phiên 21/12/2026)

Nguồn số: `~/logs/realtime/2026-12-21.log`, `~/logs/realtime/cron.log` trên PC và
`benchmarks/results/counts_20261221T082021Z.json` (`make counts` 15:20).

Producer gọi VCI 1 request/giây (`make produce-intraday`, nhóm VN30), cron tự bật lúc 8:55 và tắt
lúc 15:05 thứ 2–6 (`conf/cron/stocklake.cron`). Tắt xong, cron chạy `make stream-intraday-once`
(availableNow, cùng checkpoint `/checkpoints/intraday_to_raw`) để ghi phần còn trong Kafka vào raw.

| Chỉ số | Giá trị |
|---|---|
| Thời gian producer chạy | 8:55:01 → 15:05:01 (cron bật và tắt đúng giờ) |
| Số lượt poll / bản tin gửi vào Kafka | 274 / 6.187 (poll đầu có nến lúc 9:16; lỗi giao Kafka 0) |
| Lỗi 429/403 | 0 |
| raw `intraday_prices`, `source=vci`, `trade_date=2026-12-21` | 6.187 dòng, 30 mã (trung bình 206 nến/mã), 2 file |
| `stream-intraday-once` sau phiên | 2 batch, 6.187 dòng, không `SinkCheckpointMismatch` |
| clean `intraday_1m` sau `make etl-clean` | 26.927.329 dòng (+6.187 so với 26.921.142, toàn bộ từ `vci`), dựng lại tháng 2026-12, 41,7 giây |
| `make dq-intraday` (`dq-intraday-20261221T082250-250038`) | 20/21 kiểm đạt. `intraday_days_outside_calendar` = 30 không đạt (ngưỡng 0): lịch giao dịch suy từ nến ngày VNINDEX, lúc đó mới tới 30/11, nên 30 (mã, ngày) của 21/12 nằm ngoài lịch. Chạy lại sau lượt V6 18:00 (mục 1.4) |

Số bản tin gửi vào Kafka bằng đúng số dòng raw (6.187): không mất, không trùng.

Phiên thứ hai, 22/12/2026 (cron tự chạy, 8:55:01 → 15:05:01): 274 lượt poll, gửi 6.133 nến, lỗi giao 0,
0 lỗi 429/403; `stream-intraday-once` 2 batch, 6.133 dòng, không `SinkCheckpointMismatch`. raw
`intraday_prices` `source=vci` 12.320 dòng (= 6.187 + 6.133).

### 1.4 Pipeline ngày bằng cron (V6)

`scripts/daily_pipeline.sh --days 5`, cron 18:00 thứ 2–6, cài cho user `dave` ngày 20/12/2026. Log:
`~/logs/cron/daily_<ts>.log`. Lượt đầu tiên 21/12/2026 18:00.

| Chỉ số | Giá trị |
|---|---|
| Mã thoát, thời gian chạy | 5 (xong, có bước tải lỗi: `ingest-macro`), 18:00:01 → 18:24:08 (24 phút) |
| clean `daily_ohlcv`: ngày cuối, số dòng | 2026-12-21, 1.059.488 (trước: 2026-11-30, 1.053.391); raw 1.133.943. Nguồn điều chỉnh giá một số mã (vd AFX hệ số 0,769), job tự lấy lại các năm cũ của mã đó |
| clean `foreign_flow`: số dòng | 798.116 sau khi khôi phục (trước: 791.508; +6.608 = 413 mã × 16 phiên 01–21/12) |
| Lỗi 429/403 | 1: FRED trả 403 (chuỗi DGS10), job tự dừng gọi FRED. Pipeline đã bỏ FRED cho tới khi nhóm quyết định |

**Sự cố của lượt đầu và cách khôi phục (21/12/2026).** Script truyền `--start` (5 ngày gần nhất) cho cả
khối ngoại và vĩ mô, mà hai collector này ghi đè nguyên file bằng khoảng vừa lấy. 413 file
`foreign_flow/year=2026` chỉ còn 16–21/12 (791.508 → 702.006 dòng) và 6 file Yahoo của `macro_daily`
chỉ còn 3–4 dòng (raw 29.995 → 11.942). Nến ngày không bị vì collector luôn lấy trọn năm. Khôi phục
(nhóm duyệt): sửa script (`183ba5c`, hai bước này không nhận `--start`), chép lại đúng 419 file từ bản
sao lưu 20/12, tải lại khối ngoại 413 mã từ 30/08/2018 (1.154 request, 1.207 giây, 0 lỗi 429/403) và 6
chuỗi Yahoo từ 2015, rồi `make etl-clean-ref curated dq counts profile`. So từng file với bản sao lưu:
không file nào ít dòng hơn.

| Bảng | 20/12 (trước lượt V6) | Sau lượt V6 lỗi | Sau khôi phục |
|---|---:|---:|---:|
| raw/clean `foreign_flow` | 791.508 | 702.006 | 798.116 |
| raw `macro_daily` | 29.995 | 11.942 | 30.091 |
| clean `macro_daily` | 29.612 | 11.559 | 29.708 |
| clean `daily_ohlcv` | 1.053.391 | 1.059.488 | 1.059.488 |
| curated `symbol_daily_features` | 945.404 | 951.471 | 951.471 (dựng lại từ dữ liệu đủ) |
| curated `market_daily` | 2.972 | 2.987 | 2.987 |

DQ sau khôi phục (`counts_20261221T161400Z.json`): `dq-tables-20261221T161132-44e41d` đạt 10/10 kiểm có
ngưỡng. `dq-intraday-20261221T161238-dd7329` đạt 5/8; ba kiểm không đạt đều do nến phút: lịch giao dịch
nay có 01–21/12 nhưng nến phút chỉ có 21/12 của 30 mã VN30 (`intraday_day_coverage_ratio` 0,9978 so với
0,998; `intraday_symbol_coverage_ratio_min` 0,9385 so với 0,98), và nến ngày vừa được nguồn điều chỉnh
giá trong khi nến phút lịch sử chưa lấy lại (`intraday_close_symbols_fixed_ratio_run_unexplained` 16 so
với 0). Ngưỡng giữ nguyên; hết khi nạp lại nến phút 01–20/12 (`make ingest-intraday-history`).

**Tải bù nến phút 01–21/12 (21/12/2026, 23:36–23:50, nhóm duyệt).** `make ingest-intraday-history`
cho 412 mã (thử FPT trước): 560 request, 782 giây, 0 lỗi 429/403, 0 mã lỗi. 16 mã có điều chỉnh giá
(AFX, AMY, BID, DMX, DPR, DRL, GDT, MSB, NLG, SJS, SPM, THG, TRA, TV2, VHC, VNM), job tự lấy lại các
năm cũ của các mã này. So từng file với bản sao lưu 20/12: 1.607 file, không file nào ít dòng hơn.
raw `intraday_history` 26.921.142 → 27.356.534 dòng (+435.392); clean `intraday_1m` 26.927.329 →
27.356.534. Ngày 21/12, nến lịch sử thay cho nến realtime theo thứ tự ưu tiên của lớp clean (raw
`intraday_prices` vẫn giữ 6.187 dòng `vci`). `dq-intraday-20261221T165352-c147dd`: 8/8 kiểm có ngưỡng
đạt (`counts_20261221T165530Z.json`).

**Lượt cron 22/12/2026 18:00 (script đã sửa).** Log `~/logs/cron/daily_20261222_180001.log`, số dòng ở
`counts_20261222T113442Z.json`.

| Chỉ số | Giá trị |
|---|---|
| Mã thoát, thời gian chạy | 0 (`== pipeline ngày xong`), 18:00:01 → 18:34:42 (34 phút 41 giây); khối ngoại 1.171 giây, nến ngày 427 giây |
| Lỗi 429/403 | 0 |
| raw/clean `foreign_flow` (không được giảm so với 798.116) | 798.529 (+413 = 413 mã × 1 phiên), 30/08/2018 → 22/12/2026 |
| raw `macro_daily` (không được giảm so với 30.091) | 30.095 (+4); clean 29.712 (+4) |
| clean `daily_ohlcv`: ngày cuối, số dòng | 2026-12-22, 1.059.860 (trước: 2026-12-21, 1.059.488); raw 1.134.315 |
| clean `intraday_1m` | 27.362.667 (+6.133, nến realtime 22/12 của 30 mã VN30) |
| curated `symbol_daily_features` / `market_daily` | 951.841 / 2.988, tới 22/12 |
| DQ bảng / nến phút | `dq-tables-20261222T113055-9c5ad7` đạt 10/10; `dq-intraday-20261222T113202-9757ec` đạt 7/8 |

Kiểm không đạt là `intraday_close_symbols_fixed_ratio_run_unexplained` = 1 (ngưỡng 0), do mã BMI: trong
lượt này nguồn điều chỉnh giá BMI theo hệ số 0,9587, job nến ngày đã lấy lại các năm cũ, còn nến phút
lịch sử vẫn là giá trước điều chỉnh (giá nến phút = 1,0431 lần nến ngày, 818 phiên). Pipeline ngày không
tải nến phút lịch sử nên kiểm này sẽ không đạt mỗi khi có mã điều chỉnh giá, tới khi chạy
`make ingest-intraday-history`. Ngưỡng giữ nguyên.

**Tải bù nến phút 22/12 (22/12/2026, 20:00–20:20).** Chạy riêng BMI trước (3 request, tải lại đủ 4 năm
theo hệ số 0,9587), rồi cả 412 mã: 525 request, 754 giây, 0 lỗi 429/403, 0 mã lỗi, không có mã điều chỉnh
giá mới. So từng file với bản sao lưu 21/12: 1.607 file, không file nào mất hay ít dòng hơn. raw
`intraday_history` 27.356.534 → 27.384.896 (+28.362); clean `intraday_1m` 27.362.667 → 27.384.896.
`dq-intraday-20261222T131725-5aa2ab`: 8/8 kiểm có ngưỡng đạt (`counts_20261222T131916Z.json`).

**Chạy lại cùng ngày (22/12/2026, 21:58–22:14).** Để kiểm chạy lại không đổi số dòng clean: sau lượt cron
18:00 và tải bù nến phút, chạy `make counts` → `make daily` → `make counts`. `make daily` mã thoát 0, 14 phút
48 giây, 0 lỗi 429/403, log `~/logs/cron/daily_20261222_215855.log`. DQ: `dq-tables-20261222T150955-cf5b2e`
và `dq-intraday-20261222T151103-747a5a` đều đạt.

| Bảng | Trước (`counts_20261222T145855Z.json`) | Sau (`counts_20261222T151433Z.json`) | Chênh |
|---|---:|---:|---:|
| clean `daily_ohlcv` | 1.059.860 | 1.059.860 | 0 |
| clean `intraday_1m` | 27.384.896 | 27.384.896 | 0 |
| clean `foreign_flow` | 798.529 | 798.529 | 0 |
| clean `macro_daily` | 29.712 | 29.714 | **+2** |
| clean `company_profile` | 412 | 412 | 0 |
| clean `market_news` | 130 | 130 | 0 |
| clean `trading_calendar` | 4.370 | 4.370 | 0 |
| curated `market_daily` | 2.988 | 2.988 | 0 |
| curated `symbol_daily_features` | 951.841 | 951.841 | 0 |
| raw `macro_daily` | 30.095 | 30.097 | +2 |
| curated `dq_report` (tăng là bình thường) | 555 | 672 | +117 |

Các bảng raw khác không đổi. Kết quả: 8/9 bảng cần giữ nguyên không đổi; `macro_daily` tăng 2 dòng nên
**chưa đạt tiêu chí "không bảng nào đổi số dòng"**. So raw với bản sao lưu lúc 21:55: hai dòng thêm là
`^GSPC` và `^TNX` ngày 22/12. Lúc cron gọi Yahoo (18:26) thị trường Mỹ chưa mở cửa (21:30 giờ VN) nên hai
chuỗi này mới tới 21/12; lúc chạy lại (22:06) nguồn đã có nến đang chạy của phiên 22/12. Không dòng nào mất;
bốn chuỗi Yahoo còn lại giữ số dòng, chỉ đổi giá trị ngày 22/12 (cũng là giá trong phiên, lượt cron sau
ghi đè).

Phạm vi của phép kiểm: nến ngày được tải lại thật (414 mã, 93.846 dòng); khối ngoại không gọi nguồn vì
collector lưu state đã xong trong ngày (bỏ qua 413 mã), nên phép kiểm này không cho biết gì về việc tải lại
khối ngoại.

**Chạy lại cùng ngày lần 2 (23/12/2026, 18:41–18:56).** Lặp lại phép kiểm trên, lần này cả hai lượt đều
trước giờ thị trường Mỹ mở cửa (21:30 giờ VN): sau lượt cron 18:00 (xong 18:35:01), chạy `make counts` →
`make daily` → `make counts`. `make daily` mã thoát 0, 13 phút 56 giây, 0 lỗi 429/403, log
`~/logs/cron/daily_20261223_184113.log`; nhật ký phép đo `~/logs/phaseB/v6_rerun_20261223.log`.

| Bảng | Trước (`counts_20261223T114100Z.json`) | Sau (`counts_20261223T115600Z.json`) | Chênh |
|---|---:|---:|---:|
| clean `daily_ohlcv` | 1.060.283 | 1.060.283 | 0 |
| clean `intraday_1m` | 27.390.882 | 27.390.882 | 0 |
| clean `foreign_flow` | 798.942 | 798.942 | 0 |
| clean `macro_daily` | 29.714 | 29.714 | 0 |
| clean `company_profile` | 412 | 412 | 0 |
| clean `market_news` | 130 | 130 | 0 |
| clean `trading_calendar` | 4.371 | 4.371 | 0 |
| curated `market_daily` | 2.989 | 2.989 | 0 |
| curated `symbol_daily_features` | 952.262 | 952.262 | 0 |
| raw `macro_daily` | 30.097 | 30.097 | 0 |
| curated `dq_report` (tăng là bình thường) | 789 | 906 | +117 |

Các bảng raw khác không đổi. Kết quả: 9/9 bảng cần giữ nguyên không đổi số dòng, **đạt tiêu chí V6**.

DQ: `dq-tables-20261223T115115-449bbd` đạt 10/10; `dq-intraday-20261223T115220-4bde1f` **không đạt**, 7/8.
Kiểm không đạt là `intraday_close_symbols_fixed_ratio_run_unexplained` = 2 (ngưỡng 0), do CCI và CMG: lượt
cron 18:00 cùng ngày phát hiện nguồn điều chỉnh giá hai mã này (hệ số 0,9741 và 0,9091) và đã lấy lại nến
ngày các năm cũ, còn nến phút lịch sử vẫn là giá trước điều chỉnh (nến phút = 1,0266 và 1,1 lần nến ngày).
Lượt cron cũng không đạt đúng kiểm này. Cùng nguyên nhân với BMI ngày 22/12; hết khi chạy
`make ingest-intraday-history` (chưa chạy). Ngưỡng giữ nguyên.

Phạm vi của phép kiểm: nến ngày (414 mã, 94.269 dòng) và 6 chuỗi Yahoo được tải lại thật; khối ngoại không
được tải lại vì collector lưu state đã xong trong ngày (`skipped=413`); nến phút lịch sử không thuộc
pipeline ngày.

Phép kiểm chỉ so hai lượt trong cùng ngày nên không thấy thay đổi giữa hai ngày. So raw vĩ mô trước lượt chạy
lại với các lượt 22/12: sau lượt cron 23/12, bốn chuỗi `^GSPC`, `^TNX`, `^VIX`, `DX-Y.NYB` thiếu ngày 22/12 dù
hôm trước đã có (`^GSPC`, `^TNX` ở lượt 22:06, hai chuỗi kia ở lượt 18:26). Các lượt 23/12 không nhận được
giá đóng cửa 22/12 của bốn chuỗi này từ Yahoo, và collector ghi đè nguyên file. Log không cho biết nguồn
thiếu dòng hay trả giá trống. Chưa xử lý.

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

Chọn `year`/`year/month` thay cho `year/symbol` là một điểm cộng của phần lưu trữ: số liệu trên
(`storage-20261130T123038Z`) cho thấy phân vùng theo mã sinh 1.607 file nhỏ (0,31MB/file) và chậm
hơn ở mọi truy vấn. Code không đổi (quyết định 22).

### 2.1b Lưu trữ: định dạng và codec (`storage-20261220T063824Z`, 3 vòng, 20/12/2026)

Cùng 26.921.142 dòng nến phút (cả 5 bản sao đếm đúng số này), truy vấn như mục 2.1 (FPT năm 2025,
tháng 12/2025, quét toàn bộ). CSV đọc với schema khai báo sẵn và dòng tiêu đề (không suy schema).
Bản phân vùng chia `year/month` như clean; bản không phân vùng ghi 3 file theo khoảng (`repartitionByRange`).
Nguội: trung bình 3 vòng, độ lệch chuẩn ≤ 0,6 giây; nóng: trung bình 6 lần.

| Bản sao | Số file | Dung lượng | Ghi (giây) | Một mã, một năm | Một tháng | Quét toàn bộ |
|---|---:|---:|---:|---|---|---|
| CSV | 3 | 3.101MB | 54,0 | 12,3 / 5,6 | 16,9 / 7,4 | 13,9 / 6,2 |
| Parquet snappy | 3 | 385MB | 26,0 | 8,4 / 1,0 | 9,5 / 1,6 | 9,3 / 1,5 |
| Parquet snappy `year/month` | 39 | 260MB | 14,3 | 8,4 / 0,9 | 8,9 / 1,6 | 9,2 / 1,5 |
| codec snappy (`year/month`) | 39 | 260MB | 12,5 | 8,0 / 0,9 | 9,0 / 1,8 | 9,5 / 1,4 |
| codec zstd (`year/month`) | 39 | 224MB | 12,3 | 7,9 / 0,9 | 9,0 / 1,3 | 9,4 / 1,7 |

Thời gian đọc là giây, nguội / nóng; dung lượng chưa nhân replication 2.

Đọc kết quả:
- CSV lớn gấp 8 lần Parquet không phân vùng và gấp 12 lần Parquet `year/month`; đọc chậm hơn 1,5–1,9
  lần khi nguội và 4–6 lần khi nóng, vì phải đọc và tách mọi cột của mọi dòng.
- Parquet phân vùng `year/month` nhỏ hơn bản không phân vùng 32% (dữ liệu trong mỗi file liền mạch
  theo thời gian nén tốt hơn) và ghi nhanh gần gấp đôi. Đọc gần như ngang nhau ở quy mô này: thời gian
  nguội chủ yếu là lập kế hoạch và mở file, không phải lượng byte đọc.
- zstd nhỏ hơn snappy 14% (224 so với 260MB), thời gian ghi và đọc chênh trong phạm vi nhiễu (dưới
  0,5 giây). Lớp clean giữ snappy (mặc định Spark): lợi về dung lượng không lớn so với 2,2GB đang dùng.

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

### 2.3b Ngưỡng bão hoà streaming (`streaming-20261220T065550Z`, 20/12/2026)

Cùng cách đo, mục tiêu 20.000 và 40.000 msg/giây, mỗi mức 120 giây.

| Mục tiêu (msg/giây) | Đạt | Bản tin | p50 | p95 | p99 | Batch trung vị | Batch lâu nhất |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 20.000 | 18.429 | 2.400.000 | 8,75 | 13,22 | 14,93 | 3,58 | 10,20 |
| 40.000 | 28.059 | 4.800.000 | 10,44 | 15,19 | 17,14 | 5,03 | 10,48 |

Đọc kết quả: không mất bản tin nào (`unmatched_records` = 0). Giới hạn đầu tiên là phía phát:
replay trong collector (0,5 CPU) chỉ đạt khoảng 28.000 msg/giây. Ở tốc độ đó phía Spark bắt đầu bão
hoà: batch trung vị 5 giây và batch lâu nhất 10,5 giây, vượt chu kỳ trigger 10 giây, nên p50 tăng
từ 7,8 giây (10.000 msg/giây) lên 10,4 giây. Ngưỡng bão hoà của cấu hình hiện tại (2 core cho job
streaming, trigger 10 giây) vào khoảng 25.000–30.000 msg/giây; dữ liệu thật VN30 (khoảng 30 bản
tin/phút) thấp hơn hàng chục nghìn lần.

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
Bản xuất gốc trong repo (V7, `make bench-export-curated`, 20/12/2026): `dq_report_20261130.csv`
(117 dòng), `ml_results_ml-20261130T163149-116db1.csv` (24 dòng),
`ml_leakage_guard_ml-20261130T163149-116db1.csv` (4 dòng), kèm bản JSON cùng tên.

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
| `summary_storage_format.png` | Dung lượng và đọc nguội/nóng: CSV, Parquet, Parquet `year/month` | `storage-20261220T063824Z` |
| `summary_storage_codec.png` | Dung lượng và đọc nguội/nóng: snappy so với zstd | `storage-20261220T063824Z` |
| `summary_scaleout.png` | Thời gian và tăng tốc theo số worker | `scaleout-20261130T124546Z` |
| `summary_streaming.png` | p50/p95/p99 độ trễ và thông lượng theo tốc độ (500–40.000) | `streaming-20261130T125121Z` + `streaming-20261220T065550Z` (gộp theo tốc độ) |
| `summary_fault_tolerance.png` | Thời gian job khoẻ so với khi tắt DataNode/worker | `fault_tolerance-20261130T131717Z` |
| `summary_fault_consumer.png` | Bản ghi mất/trùng và thời gian phục hồi khi kill consumer | `fault_tolerance-consumer-20261130T132208Z` |
| `summary_dq.png` | Kết quả kiểm DQ của lượt mới nhất | `curated/dq_report` |
| `summary_dq_history_20261129.png` | Số kiểm đạt/không đạt qua 17 lượt DQ (24–29/11). Dùng hình này cho báo cáo | `curated/dq_report` trước khi xoá volume ngày 30/11, không vẽ lại được |
| `summary_dq_history.png` | Như trên, chỉ các lượt còn trên HDFS (hiện 2 lượt ngày 30/11) | `curated/dq_report` |
| `summary_ml.png` | Accuracy, F1-macro, AUC theo kịch bản | `curated/ml_results` |
| `summary_data_by_year.png` | Số dòng clean theo năm (nến ngày, nến phút, khối ngoại, tin) | `data_profile_20261222T131946Z` (`make profile`) |
| `summary_data_per_symbol.png` | Phân bố số dòng mỗi mã | `data_profile_20261222T131946Z` |
| `summary_data_industry.png` | Số mã theo ngành ICB cấp 2 | `data_profile_20261222T131946Z` |
| `summary_ml_guard.png` | Số dòng bộ kiểm rò rỉ bắt được theo kịch bản | `curated/ml_leakage_guard` |

Dashboard Streamlit (`http://<HOST_BIND>:8501`, 7 trang) hiển thị cùng các số này để chụp màn hình.
