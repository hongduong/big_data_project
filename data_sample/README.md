# Mẫu dữ liệu thô (V12)

Vài file lấy từ tầng raw trên HDFS để người đọc xem được dữ liệu thật mà không cần bật cụm.
Tổng dung lượng khoảng 3.6MB (giới hạn 10MB). Lấy ngày 21/12/2026 (sau phiên V4 và sau khi tải bù nến phút, khối ngoại) bằng `bash data_sample/lay_mau.sh 2026-12-21`.

- Đường dẫn dưới `raw/` giữ nguyên đường dẫn gốc dưới `/data/raw/` trên HDFS.
- File được copy nguyên byte, trừ `market_news`: chỉ giữ 10 dòng đầu của file gốc.
- Định dạng Parquet (snappy). Đọc bằng `pandas.read_parquet` hoặc `pyarrow.parquet.read_table`.
- Schema đầy đủ của từng bảng: `docs/data_dictionary.md`.

## Danh sách file

| File trong `raw/` | Đường dẫn HDFS gốc | Số dòng | Nội dung |
|---|---|---|---|
| `daily_ohlcv/source=vci/year=2025/{FPT,VCB,HPG,VNINDEX}.parquet` | `/data/raw/daily_ohlcv/source=vci/year=2025/<mã>.parquet` | 249 mỗi file | Nến ngày cả năm 2025 (02/01–31/12), giá điều chỉnh, đơn vị đồng |
| `foreign_flow/source=vndirect/year=2025/{FPT,VCB,HPG,VNINDEX}.parquet` | `/data/raw/foreign_flow/source=vndirect/year=2025/<mã>.parquet` | 249 mỗi file | Khối ngoại mua/bán/ròng theo ngày, năm 2025 |
| `intraday_history/source=vci/year=2026/{FPT,VCB,HPG}.parquet` | `/data/raw/intraday_history/source=vci/year=2026/<mã>.parquet` | 53,998 / 53,876 / 53,999 | Nến 1 phút từ 05/01 đến 21/12/2026 (`bar_ts` theo UTC) |
| `intraday_prices/trade_date=2026-12-21/part-00000-ca5234fd-….snappy.parquet` | cùng đường dẫn dưới `/data/raw/` | 3,040 | Một trong 2 file Spark Structured Streaming ghi từ topic Kafka `intraday_prices` sau phiên thật 21/12/2026: `source=vci`, 30 mã VN30, nến 9:15–14:45 giờ VN. Có cột Kafka (`kafka_partition`, `kafka_offset`, `kafka_ts`) và `spark_batch_ts` |
| `market_news/_restored/20261130/ingest_date=2026-11-29/news_10_tin.parquet` | 10 dòng đầu của `part-00000-cf458a58-….snappy.parquet` trong thư mục đó | 10 | Tin RSS VnExpress Kinh doanh, đăng 27–29/11/2026 |

### Ghi chú

- File `intraday_prices` do producer realtime (V4) gọi VCI trong phiên 21/12/2026 rồi `make stream-intraday-once` ghi vào raw. Các ngày trước 21/12 trong bảng này là `source=replay` (nến lịch sử phát lại bằng `make replay`).
- `_restored/20261130/` là dữ liệu streaming được khôi phục khi dựng lại cụm (quyết định 21 trong `docs/Planning.md`).
- Đây là ảnh chụp tại thời điểm lấy. Các lần nạp sau có thể ghi đè file `year=2026` trên HDFS.

## Nguồn và cách lấy

Endpoint là API JSON nội bộ của website công ty chứng khoán, không phải API công khai có cam kết (`conf/app/sources.yaml`). Mọi client giới hạn tốc độ và dừng khi gặp 403/429.

| Bảng | Nguồn | Endpoint | Lệnh nạp vào HDFS |
|---|---|---|---|
| `daily_ohlcv` | VCI (Vietcap) | `POST https://trading.vietcap.com.vn/api/chart/OHLCChart/gap-chart` (`src/stocklake/sources/vci.py`) | `make ingest-foreign-flow` |
| `intraday_history` | VCI (Vietcap) | Cùng endpoint, khung 1 phút. Có từ 11/09/2023 | `make ingest-intraday-history` |
| `foreign_flow` | VNDirect finfo | `GET https://api-finfo.vndirect.com.vn/v4/foreigns` (`src/stocklake/sources/vndirect.py`) | `make ingest-foreign-flow` |
| `intraday_prices` | Kafka topic `intraday_prices`: producer realtime gọi VCI, hoặc `make replay` từ `intraday_history` | Như trên | `make stream-intraday-once` (Spark, availableNow) |
| `market_news` | RSS VnExpress Kinh doanh `https://vnexpress.net/rss/kinh-doanh.rss` | Feed RSS | `make rss-once` rồi `make stream-news-once` |

## Kiểm tra toàn vẹn (sha256)

```
b70d7a45b8aae85a3c4131518f2178a4cbe4275589efe78db2777288b3de4873  daily_ohlcv/source=vci/year=2025/FPT.parquet
f95944990caa9af90af9f1cca98c12eace15c2547d75221a258eb7cb47067957  daily_ohlcv/source=vci/year=2025/HPG.parquet
5978a3bce8dddfb146ae44d81c5339f4935f1cc64cb33a6773ea0947bcee958d  daily_ohlcv/source=vci/year=2025/VCB.parquet
7e5b3ad17c774d2e46e46dbfa1dcbfdd12244ea3fde920680124ec1a092808cf  daily_ohlcv/source=vci/year=2025/VNINDEX.parquet
8e63690beeab2d7107029794545a8094b67b81c5ae109373e6f2367edff98445  foreign_flow/source=vndirect/year=2025/FPT.parquet
adfb9c04d8f0f7194a8b561c80d2f5652fd8933f42dd762ac8ea463ed6a6abb3  foreign_flow/source=vndirect/year=2025/HPG.parquet
ba9afe758db5ac7122f560e31890cd5a0b923616d19159d36f7c78856174709a  foreign_flow/source=vndirect/year=2025/VCB.parquet
7864c4157aa894dbd6fd869a1d6a7952e43468ec099c2951a57469f0c56d5a7a  foreign_flow/source=vndirect/year=2025/VNINDEX.parquet
0829941d0aff296dba29662154ab1ef08dd02044c498cfcc322390ef7e49bc75  intraday_history/source=vci/year=2026/FPT.parquet
d98478ddede47c52a255a7689cf29db3f5ecddd758c85e1a79ccde28dc743581  intraday_history/source=vci/year=2026/HPG.parquet
b3994f18341b2154ebfc98fc4600f1dc8d705e3515696744c2adc0773148306f  intraday_history/source=vci/year=2026/VCB.parquet
fb638270d1d15375016686a894e0133fd3a9ff84c78d714e9f079ed5521bcbec  intraday_prices/trade_date=2026-12-21/part-00000-ca5234fd-0b65-4036-859f-ecf9fb4ec01c.c000.snappy.parquet
f6c0cf8f173068a81906934f7ee2acf6ee1f1ba4acffb8a04eac74d98e83e738  market_news/_restored/20261130/ingest_date=2026-11-29/news_10_tin.parquet
```

Kiểm tra: `cd data_sample/raw && shasum -a 256 -c <(sed -n '/^```$/,/^```$/p' ../README.md | grep parquet)`.
