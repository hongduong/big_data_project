# jobs/analytics

Chủ: Thanh.

Điểm vào mỏng cho bảng curated, Spark SQL và ML. Logic ở `stocklake.analytics` (chỉ import
`contracts`, `common`, `sources`).

## Quyết định chung

- **Universe (A)**: chỉ các mã có trong clean `company_profile` (bỏ mã chỉ số); `VNINDEX` chỉ dùng
  ở chỗ cần giá trị chỉ số; dòng `VN30` luôn bị loại.
- **Bước giá giả đã biết (B)**: mục `known_price_basis_diffs` của `conf/app/dq_notes.yaml`
  (symbol, start, end, ratio). Nến ngày của mã trong [start (null = từ đầu), end] cao hơn 1/ratio
  vì nguồn chưa áp sự kiện quyền có hiệu lực phiên sau `end`: analytics nhân open/high/low/close
  với `ratio` TRONG BỘ NHỚ trước khi tính (clean giữ nguyên). Thiếu file/mục -> không điều chỉnh.
  JSON kết quả có `known_price_steps` (mục đã dùng, `adjusted_rows`, `adjusted_symbols`).
- **Cắt theo niêm yết HOSE (quyết định 29/11/2026)**: với mỗi cổ phiếu chỉ dùng dữ liệu TỪ ngày
  niêm yết: nến ngày và dòng khối ngoại có `trade_date >= listed_date` của clean
  `company_profile` (clean giữ nguyên). Cắt MỘT chỗ chung (`_common.universe_listing` +
  `cut_to_hose_listing`), TRƯỚC mọi phép tính cửa sổ, nên áp cho `market_daily`,
  `symbol_daily_features` và view `stock_daily` / `stock_flow` của job SQL. Hệ quả: phiên HOSE
  đầu tiên của mã không có giá đóng cửa phiên trước (ret_1d null, không thuộc nhóm tăng/giảm/đứng
  giá nào) và feature lịch sử null cho tới khi đủ phiên HOSE. `listed_date` null -> giữ mọi dòng
  của mã (đếm ở `listed_date_null_symbols`). Dòng `VNINDEX` không bị ảnh hưởng. Khối JSON
  `hose_listing_filter` của cả hai job curated: `rows_before_listing_dropped`,
  `symbols_with_rows_dropped`, `symbols_fully_dropped` (mã không còn dòng nào),
  `listed_date_null_symbols`; `daily_rows_used` đã trừ các dòng này.
- **Giá trị giao dịch (XẤP XỈ)**: clean KHÔNG có cột giá trị khớp lệnh và chỉ có giá ĐÃ ĐIỀU
  CHỈNH, nên `market_daily.total_value` (và "giá trị" trong các truy vấn SQL) = close điều chỉnh ×
  volume — chỉ là XẤP XỈ (`total_value_basis: "adjusted_close_x_volume"`), KHÔNG phải giá trị
  khớp lệnh thật; các năm cũ thấp hơn giá trị thật vì giá bị kéo xuống theo các lần điều chỉnh.
  Dùng để so sánh tương đối, không trích như số liệu giao dịch thật.
- **Tên ngành**: `company_profile.icb_code` là mã ICB cấp 2 (supersector) của VNDirect. Tên ngành
  lấy từ bảng tĩnh `stocklake.analytics.icb` (19 mã; tên chép từ `vietnameseName` của VNDirect
  `/v4/industry_classification`, 1 request ngày 29/11/2026, vì tên không được lưu khi tải bảng
  nguồn). Mã lạ/null -> `Không rõ`. Job SQL
  đăng ký temp view `icb_names` rồi join, kết quả có `industry_name` cạnh `icb_code`.
- **Khoá**: đọc clean dưới khoá đọc `clean.<bảng>` theo thứ tự daily_ohlcv, company_profile,
  foreign_flow, macro_daily, trading_calendar (như DQ). Job curated persist + đếm đầu vào trong
  khoá rồi nhả, tính và ghi ngoài khoá. Curated chưa có giao thức reader: ghi vào thư mục tạm
  `<bảng>.tmp-*` cạnh bảng rồi đổi tên đè (bảng cũ -> `.old-*` -> xoá); ghi lỗi thì bảng cũ còn
  nguyên.

## build_curated.py

`spark-submit jobs/analytics/build_curated.py [--tables market_daily,symbol_daily_features]`
(mặc định cả hai, market_daily trước). In MỘT dòng JSON `{"ok", "error", "tables": {...}}`; thoát
mã 1 khi chặn rò rỉ thất bại (bảng feature không được ghi). Lỗi khoá/thiếu bảng clean: traceback,
mã khác 0.

### curated/market_daily (một dòng mỗi ngày `is_trading_day`, một file, sắp theo trade_date)

- Tập mã của phiên D: cổ phiếu universe có nến D và có close phiên trước của chính mã (phiên đầu
  của một mã không thuộc tập nào). advancers/decliners/unchanged: close_D so với close phiên
  trước (đứng giá khi lệch <= 1e-9 tương đối); total_volume, total_value (xấp xỉ) cộng trên cùng
  tập đó.
- foreign_net_val: dòng `VNINDEX` của clean foreign_flow (null trước 2018-08-30); vnindex_close:
  dòng `VNINDEX` của clean daily_ohlcv. Thiếu trading_calendar -> dùng ngày có nến VNINDEX.
- JSON: rows, first/last_trade_date, calendar_source, sessions_without_stock_bars,
  null_foreign_net_val, null_vnindex_close, total_value_basis, universe_symbols, daily_rows_in,
  daily_rows_used, daily_rows_dropped_universe, hose_listing_filter, known_price_steps, lock_waited_s, written, path.

### curated/symbol_daily_features (~4 file, chia khoảng theo symbol, trade_date)

Cửa sổ đếm theo số nến của chính mã; c_k = close điều chỉnh của nến k phiên trước t.

| Cột | Định nghĩa |
|---|---|
| ret_1d / ret_5d / ret_20d | c_t / c_{t-k} - 1 (k = 1, 5, 20) |
| vol_20d | độ lệch chuẩn mẫu của 20 ret_1d gần nhất kết thúc tại t (cần đủ 20) |
| volume_ratio_20d | volume_t / trung bình volume 20 nến TRƯỚC t (null nếu thiếu hoặc TB = 0) |
| foreign_net_5d | tổng net_val 5 dòng khối ngoại gần nhất của mã có trade_date < t (khối ngoại ngày t có lúc 18:00 > 15:30) |
| macro_vol_20d | trung bình trên 6 chuỗi yahoo (^TNX, DX-Y.NYB, BZ=F, ^GSPC, ^VIX, VND=X) của độ lệch chuẩn mẫu 20 log-change gần nhất, chỉ dùng quan sát có available_at <= t 15:30 VN (as-of theo available_at); null nếu thiếu chuỗi nào |
| sp500_ret_1d | lợi suất 1 phiên S&P 500 (chuỗi yahoo ^GSPC): v_i / v_{i-1} - 1 của 2 quan sát liên tiếp theo obs_date, lấy tại quan sát mới nhất mà cả 2 quan sát có available_at <= t 15:30 VN (as-of theo available_at; thường là phiên Mỹ đóng cửa đêm trước t); null nếu không có quan sát trước hoặc v_{i-1} <= 0 |
| label_up_t5 | 1 nếu c_{t+5} > c_t, 0 nếu không, null nếu chưa có nến t+5 (không phải feature) |
| feature_available_at | max available_at của nến t-20..t, 5 dòng khối ngoại đã dùng, quan sát vĩ mô đã dùng (21 quan sát mỗi chuỗi cho macro_vol_20d, 2 quan sát ^GSPC cho sp500_ret_1d) |

**Chặn rò rỉ (C)**: thời điểm dự đoán của (symbol, t) = t 15:30 giờ VN. Một phép gộp Spark đếm
dòng có feature_available_at null hoặc > thời điểm đó; có vi phạm -> không ghi, `ok: false`, mã 1.
JSON: rows, symbols, first/last_trade_date, null_counts (theo feature), label (non_null, ones,
share_up), leakage_guard (rule, rows_checked, violations, sample), known_price_steps, universe
(symbols, daily_rows_in, daily_rows_used, daily_rows_dropped, dropped_symbols),
hose_listing_filter, ret_1d_abs_gt_10pct và ret_1d_abs_gt_7_5pct (số dòng có |ret_1d| > 10% /
> 7,5%, để so tác động của cắt HOSE lên các bước nhảy giá), foreign_flow
(rows_used, stale_rows = số dòng mà dòng khối ngoại gần nhất cũ hơn phiên trước của mã), macro
(series_expected, series_found, sp500_series), files, lock_waited_s, written, path.

## market_sql.py

`spark-submit jobs/analytics/market_sql.py`. Cần curated/market_daily; thiếu -> JSON `ok: false`
kèm lỗi hướng dẫn chạy build_curated, mã 1. Truy vấn là chuỗi SQL thật (`stocklake.analytics.sql
.market.QUERIES`) chạy trên temp view `market_daily`, `stock_daily` (universe, close điều chỉnh),
`stock_flow`, `profile`. "250 phiên gần nhất" = 250 dòng market_daily mới nhất có cổ phiếu.

| Chủ đề (`topics`) | Khoá | Truy vấn |
|---|---|---|
| toan_san | yearly: phiên, VNINDEX đầu/cuối năm, lợi suất %, TB total_value/total_volume | Q_MARKET_YEARLY |
| do_rong | yearly: TB tỉ lệ mã tăng, số phiên tăng > 2× giảm và ngược lại | Q_BREADTH_YEARLY |
| do_rong | top_one_sided: 10 phiên lệch một phía nhất | Q_BREADTH_ONE_SIDED |
| thanh_khoan | top_symbols: 20 mã giá trị bình quân ngày lớn nhất + icb_code, industry_name | Q_LIQUIDITY_TOP_SYMBOLS |
| thanh_khoan | by_industry: giá trị theo icb_code + industry_name, tỉ trọng | Q_LIQUIDITY_BY_INDUSTRY |
| khoi_ngoai | market_yearly: ròng toàn thị trường, số phiên mua/bán ròng | Q_FOREIGN_MARKET_YEARLY |
| khoi_ngoai | top_net_buy / top_net_sell: 10 mã mua/bán ròng nhiều nhất | Q_FOREIGN_TOP_SYMBOLS |

Khoá đọc `clean.daily_ohlcv`, `clean.company_profile`, `clean.foreign_flow` giữ suốt lúc chạy
truy vấn (kết quả nhỏ).

## train_model.py

`spark-submit jobs/analytics/train_model.py [--scenarios clean,leak_random_split,leak_same_day_macro,leak_global_scaling] [--no-write] [--seed 42]`
(mặc định cả 4 kịch bản). Logic ở `stocklake.analytics.ml` (`spec.py` thuần, `train.py` Spark).
In MỘT dòng JSON; thoát mã 1 khi chặn rò rỉ của kịch bản `clean` có vi phạm (không train, không
ghi). Thiếu curated symbol_daily_features / clean macro_daily (khi chọn same-day): traceback.

- **Bài toán**: phân loại nhị phân `label_up_t5`; dòng label null bị loại trước mọi bước. Thời
  điểm dự đoán của (symbol, t) = t 15:30 giờ VN.
- **Chia theo thời gian** (trade_date): train <= 2023-12-31, validation = 2024, test >= 2025-01-01.
  Chỉ số báo trên validation và test.
- **Mô hình**: `LogisticRegression` (binomial, regParam 0.01, elasticNetParam 0, maxIter 100,
  tol 1e-6, standardization false vì đã chuẩn hoá, ngưỡng 0.5); không dò siêu tham số.
- **Luật null + chuẩn hoá (một luật, mọi nơi)**: feature null/NaN -> trung vị
  (`percentile_approx`, accuracy 10000) tính trên dòng train của kịch bản; thêm cột 0/1
  `foreign_net_5d_missing` (null TRƯỚC khi điền); cả cột null -> 0.0. `StandardScaler` (mean, std)
  fit trên cùng tập dòng đó. 9 cột vào mô hình (8 feature + cờ).
- **Baseline** (cùng dòng validation/test): `majority` = lớp đa số của train (hoà -> 0), AUC = 0.5
  theo định nghĩa; `persistence` = 1 nếu ret_5d > 0, 0 nếu <= 0, null -> lớp đa số; điểm AUC =
  ret_5d (null -> 0).
- **Kịch bản** (chạy riêng từng cái trên cùng bảng đã persist):

| Kịch bản | Khác với clean |
|---|---|
| clean | — |
| leak_random_split | chia theo u = pmod(xxhash64(symbol, trade_date, seed), 1e6)/1e6, tỉ lệ train/validation/test bằng tỉ lệ của chia thời gian (nhãn 5 phiên chồng nhau của ngày kề nhau rò qua các tập) |
| leak_same_day_macro | macro_vol_20d và sp500_ret_1d thay bằng biến thể as-of theo `obs_date <= t` (`macro_vol_20d_same_day`, `sp500_ret_1d_same_day`: phiên Mỹ cùng ngày D, đóng cửa sau phiên VN ngày D, chỉ có lúc D+1 08:00 VN) tính từ clean macro_daily (khoá đọc `clean.macro_daily`); std20 / lợi suất dùng lại `macro_series_state` / `sp500_ret_state` của builder, bước as-of viết lại trong `ml/train.py` (`macro_by_date` / `sp500_by_date` cố định so trên available_at) |
| leak_global_scaling | trung vị và scaler fit trên train+validation+test |

- **Chặn rò rỉ**: một phép gộp trên mọi dòng có nhãn. clean / leak_random_split /
  leak_global_scaling: số dòng `feature_available_at` null hoặc > t 15:30 (clean phải = 0, nếu
  không job thất bại). leak_same_day_macro: availability hiệu dụng = greatest(feature_available_at,
  available_at thật của quan sát vĩ mô đã dùng cho cả 2 biến thể) và `rows_using_unavailable_macro`
  (dòng có ít nhất một biến thể dùng quan sát chưa có; kỳ vọng > 0), tách riêng
  `rows_using_unavailable_macro_vol` và `rows_using_unavailable_sp500`.
- **Chỉ số** (mỗi kịch bản × {logreg, majority, persistence} × {validation, test}): Accuracy và
  F1-macro (trung bình F1 hai lớp; lớp không được dự đoán có F1 = 0) từ bảng nhầm lẫn bằng một
  phép gộp Spark; AUC bằng `BinaryClassificationEvaluator` (areaUnderROC; null nếu tập chỉ có một
  lớp); kèm số dòng, tỉ lệ dương.
- **curated/ml_results** (đúng contract; NỐI THÊM như dq_report vì khoá chính có `run_id`; một file
  mỗi lần chạy): một dòng mỗi (scenario, model, split): `model` = `<model>@<split>` (vd
  `logreg@validation`) vì contract không có cột split; train_start/train_end = ngày đầu/cuối của
  dòng train; test_start/test_end = ngày đầu/cuối của tập được đánh giá. Số dòng, tỉ lệ dương,
  bảng nhầm lẫn chỉ có trong JSON.
- **JSON**: run_id, label_rule, null_rule, features, hyper_params, seed, dataset (rows_in,
  rows_label_null_dropped, time_split, random_split_bounds, random_split), guard, macro_same_day,
  results.<kịch bản> (guard, train, splits, majority_class, imputation_medians, scaler,
  coefficients theo tên feature — trong không gian đã chuẩn hoá, intercept, total_iterations,
  metrics.<model>.<split>, timings_s), ml_results (rows, written, path), timings_s.
