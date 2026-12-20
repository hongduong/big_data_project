"""Điểm vào mỏng: producer nến phút realtime VCI -> Kafka (vòng lặp hoặc --once).

SIGTERM (`make produce-intraday-stop`) dừng vòng lặp và thoát mã 0: state chỉ tiến khi bản tin đã
giao, nên dừng giữa chừng không mất hay trùng nến ở lần chạy sau. Bị nguồn chặn (429/403) thì
thoát mã 2.
"""

import argparse
import json
import signal
import sys
from dataclasses import asdict

from stocklake.common.http import SourceBlockedError
from stocklake.common.logging import get_logger
from stocklake.streaming.producers.intraday import run_intraday_producer
from stocklake.streaming.producers.replay import default_symbols

log = get_logger("intraday_producer")


class _Stop(Exception):
    pass


def _on_sigterm(_signum, _frame):
    raise _Stop


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--symbols", help="Danh sách mã, cách nhau dấu phẩy (mặc định theo --group)")
    p.add_argument("--group", choices=["sample", "vn30"], default="sample", help="Rổ mã mặc định")
    p.add_argument("--once", action="store_true", help="Poll một lần (bỏ qua giờ giao dịch)")
    p.add_argument("--interval", type=float, default=60.0, help="Giây giữa hai lần poll")
    a = p.parse_args()
    if a.symbols:
        symbols = [s.strip().upper() for s in a.symbols.split(",") if s.strip()]
    else:
        symbols = default_symbols(group=a.group)
    log.info("Producer realtime: %d mã, poll mỗi %.0f giây", len(symbols), a.interval)
    signal.signal(signal.SIGTERM, _on_sigterm)
    try:
        result = run_intraday_producer(symbols, once=a.once, interval_s=a.interval)
    except _Stop:
        log.info("Producer realtime: nhận SIGTERM, dừng")
        return
    except SourceBlockedError as exc:
        log.error("Producer realtime: nguồn chặn, dừng: %s", exc)
        sys.exit(2)
    if result is not None:
        print(json.dumps(asdict(result), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
