#!/usr/bin/env bash
# Pipeline ngày (V6), chạy trên PC từ gốc repo, sau giờ đóng cửa (cron 18:00 thứ 2–6, xem
# conf/cron/stocklake.cron):
#   make health -> danh sách mã HOSE (clean company_profile) -> nến ngày 412 mã + VNINDEX, VN30
#   -> khối ngoại 412 mã + VNINDEX -> vĩ mô -> raw->clean (tăng dần) -> clean bảng tham chiếu
#   -> DQ -> curated -> make counts.
# Nến ngày lấy từ N ngày gần nhất (--days, mặc định 5; job lấy trọn năm chứa ngày đó) để bù ngày lỡ; job ingest lưu state và ghi
# đè theo khoá nên chạy lại cùng ngày không đổi số dòng clean. Nguồn gọi 1 request/giây.
#
# Dùng:
#   scripts/daily_pipeline.sh [--days N] [--dry-run] [--log-dir DIR] [--now 'YYYY-MM-DD HH:MM']
#   --dry-run  chỉ in các bước và lệnh, không chạy gì (không gọi nguồn, không đụng cụm)
#   --now      giờ VN giả lập cho kiểm giờ giao dịch (dùng khi test)
# Log: <log-dir>/daily_<YYYYmmdd_HHMMSS>.log (mặc định ~/logs/cron), mỗi dòng có ngày giờ.
# Mã thoát: 0 xong; 2 sai tham số; 3 đang có lượt khác; 4 trong giờ giao dịch; 5 xong nhưng có
# bước tải nguồn lỗi (vd vài mã lỗi, hoặc nguồn chặn 429/403: job đó tự dừng gọi nguồn, các bước
# sau vẫn chạy với dữ liệu đã có); khác: mã của bước lỗi (các bước sau không chạy).
set -Eeuo pipefail

DAYS=5
DRY_RUN=0
LOG_DIR="${HOME}/logs/cron"
NOW=""
COLLECTOR_JOBS=/opt/stocklake/jobs

usage() { sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --days) DAYS="${2:-}"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    --log-dir) LOG_DIR="${2:-}"; shift 2 ;;
    --now) NOW="${2:-}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "tham số lạ: $1" >&2; usage >&2; exit 2 ;;
  esac
done
if ! [[ "$DAYS" =~ ^[0-9]+$ ]] || (( DAYS < 1 || DAYS > 60 )); then
  echo "--days phải là số nguyên 1..60, nhận '$DAYS'" >&2
  exit 2
fi

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

# Giờ VN: ngày bắt đầu tải, thứ trong tuần, HHMM (python3 để chạy giống nhau trên PC và Mac).
read -r START WEEKDAY HHMM < <(python3 - "$NOW" "$DAYS" <<'PY'
import sys, datetime as dt
if sys.argv[1]:
    now = dt.datetime.strptime(sys.argv[1], "%Y-%m-%d %H:%M")
else:
    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=7)))  # giờ VN, không có giờ mùa hè
start = now.date() - dt.timedelta(days=int(sys.argv[2]))
print(start.isoformat(), now.isoweekday(), now.strftime("%H%M"))
PY
)

mkdir -p "$LOG_DIR"
LOG="$LOG_DIR/daily_$(date +%Y%m%d_%H%M%S).log"
exec > >(tee -a "$LOG") 2>&1

log() { printf '%s %s\n' "$(date '+%F %T')" "$*"; }

log "== pipeline ngày: days=$DAYS start=$START dry_run=$DRY_RUN repo=$REPO log=$LOG"

# Không chạy trong giờ giao dịch (8:45–15:15, thứ 2–6): producer realtime đang chạy, và job
# ingest nến phút cũng chặn giờ này.
if (( WEEKDAY <= 5 )) && (( 10#$HHMM >= 845 && 10#$HHMM < 1515 )); then
  if (( DRY_RUN )); then
    log "CẢNH BÁO: đang trong giờ giao dịch; lượt thật sẽ từ chối chạy"
  else
    log "TỪ CHỐI: đang trong giờ giao dịch (thứ $WEEKDAY, $HHMM)"
    exit 4
  fi
fi

if (( ! DRY_RUN )) && command -v flock >/dev/null 2>&1; then
  exec 9>"$LOG_DIR/.daily_pipeline.lock"
  if ! flock -n 9; then
    log "TỪ CHỐI: đang có lượt pipeline khác"
    exit 3
  fi
fi

STEP=""
on_err() {
  local rc=$?
  log "LỖI ở bước '$STEP' (mã $rc); dừng, các bước sau không chạy"
  exit "$rc"
}
trap on_err ERR

# step <tên> <lệnh...>: ghi giờ bắt đầu/kết thúc và số giây; --dry-run chỉ in lệnh.
step() {
  STEP="$1"
  shift
  local shown="$*"
  (( ${#shown} > 220 )) && shown="${shown:0:220}…"
  log "BẮT ĐẦU $STEP: $shown"
  if (( DRY_RUN )); then
    log "  (dry-run, không chạy)"
    return 0
  fi
  local t0=$SECONDS rc=0
  "$@" || rc=$?  # bắt mã lỗi cả khi set -e đang tắt (gọi trong if của soft_step)
  if (( rc )); then
    return "$rc"
  fi
  log "XONG $STEP ($((SECONDS - t0)) giây)"
}

SOFT_FAILED=()
# soft_step: như step, nhưng lỗi chỉ ghi lại (bước tải nguồn: một nguồn lỗi không chặn ETL).
soft_step() {
  local name="$1"
  if (trap - ERR; step "$@"); then
    return 0
  else
    local rc=$?
    STEP="$name"
    log "LỖI ở bước '$name' (mã $rc); vẫn chạy tiếp, xem JSON của job ở trên"
    SOFT_FAILED+=("$name")
  fi
}

step health make health

STEP=universe
log "BẮT ĐẦU universe: mã cổ phiếu HOSE từ clean company_profile"
if (( DRY_RUN )); then
  SYMS="<mã HOSE từ clean.company_profile>"
  log "  (dry-run, không chạy)"
else
  SYMS="$(docker exec collector python "$COLLECTOR_JOBS/ingest/universe_symbols.py")"
  log "XONG universe: $(tr ',' '\n' <<<"$SYMS" | wc -l | tr -d ' ') mã"
fi

soft_step ingest-daily make ingest-daily INGEST_ARGS="--symbols $SYMS,VNINDEX,VN30 --start $START"
# Khối ngoại và vĩ mô KHÔNG nhận --start: hai collector này ghi đè cả file (mỗi mã-năm, mỗi
# chuỗi) bằng đúng khoảng vừa lấy, nên phải lấy lại từ đầu lịch sử (mặc định của job: khối
# ngoại từ 30/08/2018, ~3 request/mã; vĩ mô từ 01/01/2015, 1 request/chuỗi). Truyền --start
# ngắn sẽ cắt file còn vài ngày (lượt 21/12/2026). Chỉ nến ngày lấy theo năm nên dùng được START.
soft_step ingest-foreign-flow make ingest-foreign-flow FLOW_ARGS="--symbols $SYMS,VNINDEX"
# FRED trả 403 ở lượt 21/12/2026: dừng gọi FRED (chỉ Yahoo) cho tới khi nhóm quyết định.
soft_step ingest-macro make ingest-macro MACRO_ARGS="--sources yahoo"
step etl-clean make etl-clean
step etl-clean-ref make etl-clean-ref
step dq make dq
step curated make curated
step counts make counts

trap - ERR
if (( ${#SOFT_FAILED[@]} )); then
  log "== pipeline ngày xong, có bước tải lỗi: ${SOFT_FAILED[*]}"
  exit 5
fi
log "== pipeline ngày xong"
