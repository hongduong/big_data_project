# jobs/ingest

Chủ: Hồng Dương.

Điểm vào mỏng cho collector batch (nến ngày, khối ngoại, hồ sơ, vĩ mô).

## macro_daily.py

Nạp chuỗi vĩ mô hằng ngày vào `raw.macro_daily`: Yahoo (`^TNX`, `DX-Y.NYB`, `BZ=F`, `^GSPC`,
`^VIX`, `VND=X`) và FRED (`DGS10`, `DCOILBRENTEU`, `SP500`, `VIXCLS`). Hai nguồn là hai tập chuỗi
khác nhau nên không dự phòng lẫn nhau. Mỗi lượt lấy lại toàn bộ chuỗi từ `--start` và ghi đè file
`<raw>/macro_daily/source=<nguồn>/<CHUOI>.parquet` (ký tự lạ trong mã chuỗi đổi thành `_`).

```
python jobs/ingest/macro_daily.py [--start 2015-01-01] [--end YYYY-MM-DD] \
    [--sources yahoo,fred] [--series ^TNX,DGS10]
```

In một dòng JSON (`units`, `requests` theo nguồn, `failed`, `stopped_blocked`); thoát mã 1 nếu
có chuỗi lỗi hoặc nguồn bị chặn.

## foreign_flow.py

Nạp khối ngoại VNDirect vào `raw.foreign_flow`. Một mã = một đơn vị việc: lấy cả lịch sử từ
`--start` (mặc định 2018-08-30) đến `--end` (mặc định hôm nay VN), khoảng 3 request/mã
(1 request/giây), rồi tách theo năm và ghi đè
`<raw>/foreign_flow/source=vndirect/year=<YYYY>/<MÃ>.parquet`. Có cả chỉ số (VNINDEX, room trống).
State theo `(mã, start, end)`: chạy bị ngắt thì chạy lại làm tiếp từ mã kế; sang ngày khác thì
lấy lại cả lịch sử của mã.

```
python jobs/ingest/foreign_flow.py [--symbols FPT,VNINDEX] [--start 2018-08-30] [--end YYYY-MM-DD]
```

In một dòng JSON (`done`, `failed`, `rows_written`, `files_written`, `requests`,
`requests_per_symbol`, `first_trade_date`, `last_trade_date`, `stopped_blocked`, `blocked`);
thoát mã 1 nếu có mã lỗi hoặc nguồn bị chặn.

## company_profile.py

Chụp hồ sơ doanh nghiệp vào `raw.company_profile`: 2 request (danh sách mã của sàn và ngành ICB
cấp 2), ghi một file `<raw>/company_profile/snapshot_date=<ngày VN>/vndirect.parquet` cho mọi mã
(chạy lại trong ngày thì ghi đè).

```
python jobs/ingest/company_profile.py [--board HOSE]
```

In một dòng JSON (`rows`, `with_icb`, `without_icb`, `with_listed_date`, `requests`); thoát mã 1
nếu lỗi hoặc bị chặn.
