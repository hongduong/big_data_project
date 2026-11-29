"""Điểm vào mỏng: producer tin tức RSS -> Kafka market_news; in một dòng JSON tóm tắt."""

import argparse
import json
import sys

from stocklake.streaming.producers.rss import run_rss_producer


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--poll-seconds", type=float, default=300.0, help="Giây giữa hai lần poll")
    p.add_argument("--max-polls", type=int, help="Số lần poll tối đa (1 = chạy một lần)")
    p.add_argument(
        "--feeds", help="Tên feed cách nhau dấu phẩy (mặc định: vnexpress,cafef,vietstock)"
    )
    a = p.parse_args()
    feeds = [f.strip() for f in a.feeds.split(",") if f.strip()] if a.feeds else None
    summary = run_rss_producer(a.poll_seconds, a.max_polls, feeds)
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    # Thoát 1 nếu không feed nào lấy được hoặc có feed bị chặn.
    sys.exit(1 if not summary["fetched"] or summary["blocked"] else 0)


if __name__ == "__main__":
    main()
