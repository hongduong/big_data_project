#!/usr/bin/env bash
# Kiểm tra hằng tuần (make weekly-check), chạy trên PC. Chỉ đọc: không ghi HDFS, không gọi nguồn
# dữ liệu, không đụng crontab; chỉ ghi log dưới ~/logs/weekly/.
#   make health + make counts + dung lượng HDFS (chạy song song, khoảng 1 phút)
#   -> scripts/weekly_check.py: tóm tắt log cron 7 ngày, so số dòng với lần kiểm trước, in bảng.
# Chạy ngoài giờ pipeline ngày (18:00–19:00) để số dòng không đổi giữa chừng.
#
# Dùng: scripts/weekly_check.sh [--log-dir DIR] [--days N]
# Kết quả: <log-dir>/<YYYY-MM-DD>.log (chạy lại trong ngày thì ghi nối) và
#   <log-dir>/counts_<YYYYmmdd_HHMMSS>.json (mốc để lần sau so).
# Mã thoát: 0 không có cảnh báo; 1 có cảnh báo; 2 sai tham số.
set -uo pipefail

LOG_DIR="${HOME}/logs/weekly"
DAYS=7
while [[ $# -gt 0 ]]; do
  case "$1" in
    --log-dir) LOG_DIR="${2:?thiếu giá trị --log-dir}"; shift 2 ;;
    --days) DAYS="${2:?thiếu giá trị --days}"; shift 2 ;;
    -h|--help) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "tham số lạ: $1" >&2; exit 2 ;;
  esac
done
[[ "$DAYS" =~ ^[1-9][0-9]?$ ]] || { echo "--days phải là số nguyên 1..99" >&2; exit 2; }

cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 2
mkdir -p "$LOG_DIR"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# Ba lệnh độc lập, chỉ đọc; lệnh nào lỗi thì phần tóm tắt báo, không dừng các phần khác.
( make -s health > "$TMP/health.txt" 2>&1; echo $? > "$TMP/health.rc" ) &
( make -s counts > "$TMP/counts.txt" 2>&1; echo $? > "$TMP/counts.rc" ) &
( docker exec namenode hdfs dfsadmin -report > "$TMP/hdfs.txt" 2>/dev/null ) &
wait
df -Pk "$HOME" > "$TMP/df.txt" 2>/dev/null

python3 scripts/weekly_check.py --work-dir "$TMP" --log-dir "$LOG_DIR" --days "$DAYS" \
  --cron-dir "${HOME}/logs/cron" --realtime-dir "${HOME}/logs/realtime" \
  --baseline-dir benchmarks/results | tee -a "$LOG_DIR/$(date +%F).log"
exit "${PIPESTATUS[0]}"
