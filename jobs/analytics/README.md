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
- **Giá trị giao dịch**: clean chỉ có giá ĐÃ ĐIỀU CHỈNH và không có cột giá trị khớp lệnh, nên
  "giá trị" = close điều chỉnh × volume, là XẤP XỈ (`total_value_basis:
  "adjusted_close_x_volume"`); quá khứ xa bị kéo thấp theo các lần điều chỉnh.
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
  daily_rows_used, daily_rows_dropped_universe, known_price_steps, lock_waited_s, written, path.

### curated/symbol_daily_features (~4 file, chia khoảng theo symbol, trade_date)

Cửa sổ đếm theo số nến của chính mã; c_k = close điều chỉnh của nến k phiên trước t.

| Cột | Định nghĩa |
|---|---|
| ret_1d / ret_5d / ret_20d | c_t / c_{t-k} - 1 (k = 1, 5, 20) |
| vol_20d | độ lệch chuẩn mẫu của 20 ret_1d gần nhất kết thúc tại t (cần đủ 20) |
| volume_ratio_20d | volume_t / trung bình volume 20 nến TRƯỚC t (null nếu thiếu hoặc TB = 0) |
| foreign_net_5d | tổng net_val 5 dòng khối ngoại gần nhất của mã có trade_date < t (khối ngoại ngày t có lúc 18:00 > 15:30) |
| macro_vol_20d | trung bình trên 6 chuỗi yahoo (^TNX, DX-Y.NYB, BZ=F, ^GSPC, ^VIX, VND=X) của độ lệch chuẩn mẫu 20 log-change gần nhất, chỉ dùng quan sát có available_at <= t 15:30 VN (as-of theo available_at); null nếu thiếu chuỗi nào |
| label_up_t5 | 1 nếu c_{t+5} > c_t, 0 nếu không, null nếu chưa có nến t+5 (không phải feature) |
| feature_available_at | max available_at của nến t-20..t, 5 dòng khối ngoại đã dùng, quan sát vĩ mô đã dùng |

**Chặn rò rỉ (C)**: thời điểm dự đoán của (symbol, t) = t 15:30 giờ VN. Một phép gộp Spark đếm
dòng có feature_available_at null hoặc > thời điểm đó; có vi phạm -> không ghi, `ok: false`, mã 1.
JSON: rows, symbols, first/last_trade_date, null_counts (theo feature), label (non_null, ones,
share_up), leakage_guard (rule, rows_checked, violations, sample), known_price_steps, universe
(symbols, daily_rows_in, daily_rows_used, daily_rows_dropped, dropped_symbols), foreign_flow
(rows_used, stale_rows = số dòng mà dòng khối ngoại gần nhất cũ hơn phiên trước của mã), macro
(series_expected, series_found), files, lock_waited_s, written, path.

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
| thanh_khoan | top_symbols: 20 mã giá trị bình quân ngày lớn nhất + icb_code | Q_LIQUIDITY_TOP_SYMBOLS |
| thanh_khoan | by_industry: giá trị theo icb_code, tỉ trọng | Q_LIQUIDITY_BY_INDUSTRY |
| khoi_ngoai | market_yearly: ròng toàn thị trường, số phiên mua/bán ròng | Q_FOREIGN_MARKET_YEARLY |
| khoi_ngoai | top_net_buy / top_net_sell: 10 mã mua/bán ròng nhiều nhất | Q_FOREIGN_TOP_SYMBOLS |

Khoá đọc `clean.daily_ohlcv`, `clean.company_profile`, `clean.foreign_flow` giữ suốt lúc chạy
truy vấn (kết quả nhỏ).
