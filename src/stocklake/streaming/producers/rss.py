"""Producer tin tức RSS vào topic market_news.

Mỗi lần poll: lấy từng feed đúng một lần (qua stocklake.sources.rss.RssClient), tạo bản tin
{news_id = SHA-1 hex của link, published_ts, produced_ts = lúc poll, available_at = pubDate
(contracts.available_at.news)}, gửi `serialize(record, MARKET_NEWS)` (key = news_id), flush.

Khử trùng: nhớ news_id đã giao thành công trong tiến trình này (bộ nhớ) nên các lần poll sau
không gửi lại cùng tin. Giữa các lần chạy không có state: tin trùng đi vào Kafka lần nữa và
được loại ở job clean (sink chỉ khử trong cửa sổ watermark).

Lỗi: một feed lỗi (không phải bị chặn) không làm dừng feed khác, lần poll sau thử lại;
SourceBlockedError (429/403) dừng poll feed đó đến hết lần chạy và được ghi kèm Retry-After.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from stocklake.common.config import Settings
from stocklake.common.http import HttpError, SourceBlockedError
from stocklake.common.logging import get_logger
from stocklake.contracts import available_at
from stocklake.contracts.topics import MARKET_NEWS
from stocklake.sources.base import SourceError
from stocklake.sources.rss import NewsItem, RssClient
from stocklake.streaming.producers.base import make_producer, serialize
from stocklake.streaming.producers.replay import flush_all, produce_with_backpressure

log = get_logger(__name__)

UTC = timezone.utc
FLUSH_TIMEOUT_S = 30.0


def news_id(link: str) -> str:
    """SHA-1 (hex) của link."""
    return hashlib.sha1(link.encode("utf-8")).hexdigest()  # noqa: S324 - định danh, không phải bảo mật


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def item_to_record(item: NewsItem, produced_ts: int) -> dict[str, Any]:
    """NewsItem -> bản tin đúng schema topic market_news."""
    return {
        "news_id": news_id(item.link),
        "feed": item.feed,
        "title": item.title,
        "link": item.link,
        "summary": item.summary,
        "published_ts": _ms(item.published),
        "produced_ts": produced_ts,
        "available_at": _ms(available_at.news(item.published)),
    }


def _iso(ms: int | None) -> str | None:
    return None if ms is None else datetime.fromtimestamp(ms / 1000, UTC).isoformat()


def run_rss_producer(
    poll_seconds: float = 300.0,
    max_polls: int | None = None,
    feeds: Sequence[str] | None = None,
    settings: Settings | None = None,
    *,
    client: Any = None,
    producer: Any = None,
    now: Callable[[], datetime] | None = None,
    sleep: Callable[[float], None] | None = None,
) -> dict[str, Any]:
    """Poll RSS mỗi `poll_seconds` giây, `max_polls` lần (None = chạy tới khi bị dừng).

    `feeds`: tên feed cần lấy (mặc định mọi feed của client). `max_polls=1` = chạy một lần.
    Trả dict tóm tắt (polls, requests, requests_per_feed, fetched, sent, duplicates_skipped,
    items_skipped_invalid, delivery_failed, failed_feeds, blocked, first/last_published_ts).
    `fetched` chỉ có các feed đã lấy thành công ít nhất một lần.
    """
    now = now or (lambda: datetime.now(UTC))
    sleep = sleep or time.sleep
    if client is None:
        client = RssClient()
    names = list(feeds) if feeds else list(client.feeds)
    if producer is None:
        producer = make_producer(settings)

    seen: set[str] = set()
    active = list(names)
    requests_per_feed = {n: 0 for n in names}
    fetched: dict[str, int] = {}
    sent = {n: 0 for n in names}
    failed: dict[str, dict[str, Any]] = {}
    blocked: dict[str, dict[str, Any]] = {}
    duplicates = 0
    delivery_failed = 0
    first_ms: int | None = None
    last_ms: int | None = None
    polls = 0

    while max_polls is None or polls < max_polls:
        if not active:
            break
        polls += 1
        t0 = time.monotonic()
        produced_ts = _ms(now())
        delivered: set[str] = set()
        queued: dict[str, str] = {}  # news_id -> feed, chờ giao nhận

        def make_cb(nid: str, _d: set[str] = delivered) -> Callable[[Any, Any], None]:
            def cb(err: Any, _msg: Any) -> None:
                if err is None:
                    _d.add(nid)
                else:
                    log.error("RSS %s: lỗi giao nhận: %s", nid, err)

            return cb

        for feed in list(active):
            requests_per_feed[feed] += 1
            try:
                items = client.fetch(feed)
            except SourceBlockedError as exc:
                blocked[feed] = {
                    "status": exc.status,
                    "retry_after": exc.retry_after_raw,
                    "retry_after_seconds": exc.retry_after_seconds,
                }
                active.remove(feed)
                log.error(
                    "RSS %s: bị chặn, dừng feed này (Retry-After=%s)", feed, exc.retry_after_raw
                )
                continue
            except (HttpError, SourceError) as exc:
                info = failed.setdefault(feed, {"count": 0, "last_error": ""})
                info["count"] += 1
                info["last_error"] = f"{type(exc).__name__}: {exc}"
                log.warning("RSS %s: bỏ qua lần này: %s", feed, info["last_error"])
                continue
            fetched[feed] = fetched.get(feed, 0) + len(items)
            for item in items:
                rec = item_to_record(item, produced_ts)
                nid = rec["news_id"]
                if nid in seen or nid in queued:
                    duplicates += 1
                    continue
                key, value = serialize(rec, MARKET_NEWS)
                produce_with_backpressure(producer, MARKET_NEWS.name, key, value, make_cb(nid))
                queued[nid] = feed
                first_ms = (
                    rec["published_ts"] if first_ms is None else min(first_ms, rec["published_ts"])
                )
                last_ms = (
                    rec["published_ts"] if last_ms is None else max(last_ms, rec["published_ts"])
                )
            producer.poll(0)

        if queued:
            remaining = flush_all(producer, FLUSH_TIMEOUT_S)
            if remaining:
                log.error("RSS: %d bản tin chưa giao xong sau flush", remaining)
        for nid, feed in queued.items():
            if nid in delivered:
                seen.add(nid)  # chỉ nhớ tin đã giao; tin lỗi sẽ được gửi lại ở lần poll sau
                sent[feed] += 1
        delivery_failed += len(queued) - sum(1 for n in queued if n in delivered)
        log.info("RSS poll %d: gửi %d/%d", polls, len(delivered), len(queued))

        if max_polls is not None and polls >= max_polls:
            break
        if not active:
            break
        sleep(max(1.0, poll_seconds - (time.monotonic() - t0)))

    client_skipped: Mapping[str, int] = getattr(client, "skipped", {}) or {}
    return {
        "polls": polls,
        "requests": getattr(client, "requests", sum(requests_per_feed.values())),
        "requests_per_feed": requests_per_feed,
        "fetched": fetched,
        "sent": sent,
        "duplicates_skipped": duplicates,
        "items_skipped_invalid": sum(client_skipped.values()),
        "delivery_failed": delivery_failed,
        "failed_feeds": failed,
        "blocked": blocked,
        "first_published_ts": _iso(first_ms),
        "last_published_ts": _iso(last_ms),
    }
