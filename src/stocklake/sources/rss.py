"""Tin tức RSS 2.0 của báo tài chính Việt Nam (vnexpress, cafef, vietstock).

Mỗi feed là một URL RSS; `fetch(feed)` gửi đúng 1 GET rồi phân tích. Việc phân tích
(`parse_feed`) chỉ dùng thư viện chuẩn (xml.etree + email.utils) nên không cần feedparser.

Quy ước:
- `pubDate` theo RFC 822 (vd `Sun, 29 Nov 2026 08:15:00 +0700`), đổi sang UTC; không có múi giờ
  thì coi là giờ VN (Asia/Ho_Chi_Minh).
- `summary` = `description` đã bỏ thẻ HTML/CDATA, gộp khoảng trắng, cắt tối đa 1000 ký tự;
  rỗng thì None.
- Mục thiếu title/link/pubDate hoặc ngày không đọc được bị bỏ và được đếm (`ParsedFeed.skipped`,
  `RssClient.skipped[feed]`).

URL feed dưới đây là hiểu biết tốt nhất tại thời điểm viết; sẽ kiểm bằng chạy thử thật, nên
giữ ở một chỗ (`FEEDS`) và cho ghi đè qua constructor.
"""

from __future__ import annotations

import html
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

from stocklake.common.http import HttpClient
from stocklake.common.logging import get_logger
from stocklake.contracts.available_at import VN_TZ
from stocklake.sources.base import SourceClient, SourceParseError

log = get_logger(__name__)

SOURCE_NAME = "rss"
FEEDS: dict[str, str] = {
    "vnexpress": "https://vnexpress.net/rss/kinh-doanh.rss",
    "cafef": "https://cafef.vn/thi-truong-chung-khoan.rss",
    "vietstock": "https://vietstock.vn/830/chung-khoan/co-phieu.rss",
}
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)
HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "application/rss+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.5",
}
SUMMARY_MAX = 1000

_TAG_RE = re.compile(r"<[^>]*>")
_WS_RE = re.compile(r"\s+")


@dataclass(frozen=True)
class NewsItem:
    """Một tin; khớp topic market_news (trừ news_id, produced_ts, available_at)."""

    feed: str
    title: str
    link: str
    summary: str | None
    published: datetime  # có múi giờ, UTC


@dataclass(frozen=True)
class ParsedFeed:
    items: list[NewsItem]
    skipped: int  # số mục bị bỏ vì thiếu title/link/pubDate hoặc ngày hỏng


def clean_text(raw: str | None) -> str:
    """Bỏ thẻ HTML, giải mã entity, gộp khoảng trắng (CDATA đã được XML parser mở sẵn)."""
    if not raw:
        return ""
    text = html.unescape(_TAG_RE.sub(" ", raw))
    return _WS_RE.sub(" ", text.replace("\xa0", " ")).strip()


def parse_pub_date(raw: str | None) -> datetime | None:
    """RFC 822 -> datetime UTC; thiếu múi giờ thì coi là giờ VN; hỏng thì None."""
    if not raw or not raw.strip():
        return None
    try:
        dt = parsedate_to_datetime(raw.strip())
    except (TypeError, ValueError, IndexError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=VN_TZ)
    return dt.astimezone(timezone.utc)


def _child_text(item: ET.Element, tag: str) -> str | None:
    el = item.find(tag)
    return el.text if el is not None else None


def parse_feed_with_stats(text: str, feed: str) -> ParsedFeed:
    """Phân tích RSS 2.0 thành NewsItem và đếm mục bị bỏ. XML hỏng -> SourceParseError."""
    try:
        root = ET.fromstring(text.lstrip("﻿").strip())
    except ET.ParseError as exc:
        raise SourceParseError(f"RSS {feed}: XML hỏng: {exc}") from exc
    items: list[NewsItem] = []
    skipped = 0
    for el in root.iter("item"):
        title = clean_text(_child_text(el, "title"))
        link = (_child_text(el, "link") or "").strip()
        published = parse_pub_date(_child_text(el, "pubDate"))
        if not title or not link or published is None:
            skipped += 1
            continue
        summary = clean_text(_child_text(el, "description"))[:SUMMARY_MAX].strip() or None
        items.append(NewsItem(feed, title, link, summary, published))
    if skipped:
        log.warning("RSS %s: bỏ %d mục thiếu title/link/pubDate", feed, skipped)
    return ParsedFeed(items, skipped)


def parse_feed(text: str, feed: str) -> list[NewsItem]:
    """Như `parse_feed_with_stats` nhưng chỉ trả danh sách tin."""
    return parse_feed_with_stats(text, feed).items


class RssClient(SourceClient):
    name = SOURCE_NAME

    def __init__(
        self,
        http: HttpClient | None = None,
        feeds: dict[str, str] | None = None,
        max_per_second: float = 1.0,
    ):
        self.http = http or HttpClient(SOURCE_NAME, max_per_second=max_per_second)
        self.feeds: dict[str, str] = dict(FEEDS if feeds is None else feeds)
        # Số lệnh GET logic đã gửi (mỗi `fetch` một lần; retry trong HttpClient không đếm thêm).
        self.requests = 0
        # Số mục bị bỏ (cộng dồn) theo feed.
        self.skipped: dict[str, int] = {}

    def fetch(self, feed: str) -> list[NewsItem]:
        """Một GET tới URL của `feed`; KeyError nếu feed không có trong cấu hình."""
        try:
            url = self.feeds[feed]
        except KeyError:
            raise KeyError(f"RSS: feed không rõ {feed!r}; có {sorted(self.feeds)}") from None
        self.requests += 1
        text: Any = self.http.get_text(url, headers=dict(HEADERS))
        parsed = parse_feed_with_stats(text, feed)
        self.skipped[feed] = self.skipped.get(feed, 0) + parsed.skipped
        return parsed.items
