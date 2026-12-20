#!/usr/bin/env bash
# Lấy lại mẫu dữ liệu thô từ HDFS vào data_sample/raw/ (V12).
# Chỉ đọc HDFS: không gọi nguồn ngoài, không ghi Kafka/HDFS. Chạy trên PC chung, từ thư mục repo:
#   bash data_sample/lay_mau.sh [ngày intraday_prices, mặc định 2026-11-30]
# Đường dẫn trong data_sample/raw/ giữ nguyên đường dẫn dưới /data/raw/ trên HDFS.
# File copy nguyên byte, trừ market_news: chỉ giữ 10 tin đầu (lọc bằng pyarrow trong collector).
set -euo pipefail

NGAY=${1:-2026-11-30}
MA="FPT VCB HPG"
DICH=$(cd "$(dirname "$0")" && pwd)/raw
TMP=/tmp/data_sample_$$

docker exec namenode mkdir -p "$TMP"
trap 'docker exec namenode rm -rf "$TMP"; docker exec collector rm -rf "$TMP"' EXIT

lay() { # lay <đường dẫn dưới /data/raw> : copy 1 file HDFS về data_sample/raw/<cùng đường dẫn>
  docker exec namenode mkdir -p "$TMP/$(dirname "$1")"
  docker exec namenode hdfs dfs -get -f "/data/raw/$1" "$TMP/$1"
  mkdir -p "$DICH/$(dirname "$1")"
  docker cp -q "namenode:$TMP/$1" "$DICH/$1"
  echo "  $1"
}

rm -rf "$DICH"
echo "== nến ngày 2025 (VCI) và khối ngoại 2025 (VNDirect)"
for m in $MA VNINDEX; do
  lay "daily_ohlcv/source=vci/year=2025/$m.parquet"
  lay "foreign_flow/source=vndirect/year=2025/$m.parquet"
done

echo "== nến phút 2026 (VCI), cả năm của $MA"
for m in $MA; do lay "intraday_history/source=vci/year=2026/$m.parquet"; done

echo "== 1 file raw intraday_prices ngày $NGAY (file nhỏ nhất)"
f=$(docker exec namenode hdfs dfs -ls "/data/raw/intraday_prices/trade_date=$NGAY" \
  | awk '/\.parquet$/ {print $5, $8}' | sort -n | head -1 | cut -d' ' -f2)
[ -n "$f" ] || { echo "không có file intraday_prices ngày $NGAY" >&2; exit 1; }
lay "${f#/data/raw/}"

echo "== 10 tin RSS (market_news)"
n=$(docker exec namenode hdfs dfs -ls -R /data/raw/market_news \
  | awk '/\.parquet$/ && !/_spark_metadata/ {print $8}' | sort | head -1)
[ -n "$n" ] || { echo "không có file market_news" >&2; exit 1; }
rel=${n#/data/raw/}
docker exec namenode hdfs dfs -get -f "$n" "$TMP/news.parquet"
docker cp -q "namenode:$TMP/news.parquet" "$DICH/.news_full.parquet"
docker exec collector mkdir -p "$TMP"
docker cp -q "$DICH/.news_full.parquet" "collector:$TMP/news.parquet"
docker exec collector python -c "
import pyarrow.parquet as pq
pq.write_table(pq.read_table('$TMP/news.parquet').slice(0, 10), '$TMP/news10.parquet')"
mkdir -p "$DICH/$(dirname "$rel")"
docker cp -q "collector:$TMP/news10.parquet" "$DICH/$(dirname "$rel")/news_10_tin.parquet"
rm -f "$DICH/.news_full.parquet"
echo "  $(dirname "$rel")/news_10_tin.parquet  (10 dòng đầu của $(basename "$rel"))"

du -sh "$DICH"
