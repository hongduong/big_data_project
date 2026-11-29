from datetime import datetime, timezone

import pytest

from stocklake.common.http import HttpClient, RetryPolicy, SourceBlockedError
from stocklake.sources.base import SourceParseError
from stocklake.sources.rss import FEEDS, NewsItem, RssClient, parse_feed, parse_feed_with_stats

UTC = timezone.utc

# Kiểu vnexpress: title/description thường, description có thẻ <a><img> và CDATA.
VNEXPRESS = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Kinh doanh</title>
<item>
  <title>VN-Index tăng điểm</title>
  <description><![CDATA[<a href="https://x.vn/a"><img src="i.jpg"></a>Cổ phiếu ngân hàng
    dẫn dắt &amp; thanh khoản   cao]]></description>
  <pubDate>Sun, 29 Nov 2026 08:15:00 +0700</pubDate>
  <link>https://vnexpress.net/vn-index-tang-diem-1.html</link>
</item>
<item>
  <title>Tin thứ hai</title>
  <description>Mô tả thường</description>
  <pubDate>Sun, 29 Nov 2026 01:00:00 +0000</pubDate>
  <link>https://vnexpress.net/tin-2.html</link>
</item>
</channel></rss>"""

# Kiểu cafef: giờ GMT, title trong CDATA, description rỗng.
CAFEF = """<?xml version="1.0" encoding="utf-8"?>
<rss version="2.0"><channel>
<item>
  <title><![CDATA[ HPG báo lãi quý 3 ]]></title>
  <link>https://cafef.vn/hpg-lai-q3.chn</link>
  <description></description>
  <pubDate>Sat, 28 Nov 2026 10:00:00 GMT</pubDate>
</item>
</channel></rss>"""

# Kiểu vietstock: pubDate không múi giờ, entity HTML đã escape trong description.
VIETSTOCK = """<?xml version="1.0" encoding="utf-8"?>
<rss version="2.0"><channel>
<item>
  <title>FPT chia cổ tức</title>
  <link>https://vietstock.vn/2026/11/fpt.htm</link>
  <description>&lt;p&gt;FPT&amp;nbsp;chia &lt;b&gt;cổ tức&lt;/b&gt;&lt;/p&gt;</description>
  <pubDate>Sun, 29 Nov 2026 08:15:00</pubDate>
</item>
</channel></rss>"""


def test_parse_vnexpress_cdata_html_and_offset():
    items = parse_feed(VNEXPRESS, "vnexpress")
    assert len(items) == 2
    a = items[0]
    assert a == NewsItem(
        "vnexpress",
        "VN-Index tăng điểm",
        "https://vnexpress.net/vn-index-tang-diem-1.html",
        "Cổ phiếu ngân hàng dẫn dắt & thanh khoản cao",
        datetime(2026, 11, 29, 1, 15, tzinfo=UTC),
    )
    assert a.published.utcoffset().total_seconds() == 0
    assert items[1].summary == "Mô tả thường"
    assert items[1].published == datetime(2026, 11, 29, 1, 0, tzinfo=UTC)


def test_parse_cafef_gmt_and_empty_summary():
    (a,) = parse_feed(CAFEF, "cafef")
    assert a.title == "HPG báo lãi quý 3"
    assert a.summary is None
    assert a.published == datetime(2026, 11, 28, 10, 0, tzinfo=UTC)


def test_parse_vietstock_tz_less_is_vn_time():
    (a,) = parse_feed(VIETSTOCK, "vietstock")
    assert a.published == datetime(2026, 11, 29, 1, 15, tzinfo=UTC)  # 08:15 giờ VN
    assert a.summary == "FPT chia cổ tức"


def test_summary_capped_at_1000():
    xml = (
        "<rss><channel><item><title>t</title><link>l</link><pubDate>Sun, 29 Nov 2026 08:15:00 "
        f"+0700</pubDate><description>{'x ' * 800}</description></item></channel></rss>"
    )
    (a,) = parse_feed(xml, "f")
    assert len(a.summary) <= 1000


def test_missing_fields_and_bad_dates_are_skipped_and_counted():
    d = "<pubDate>Sun, 29 Nov 2026 08:15:00 +0700</pubDate>"
    xml = f"""<rss><channel>
    <item><title>ok</title><link>https://a/1</link>{d}</item>
    <item><title>no link</title>{d}</item>
    <item><link>https://a/2</link>{d}</item>
    <item><title>no date</title><link>https://a/3</link></item>
    <item><title>bad date</title><link>https://a/4</link><pubDate>hôm qua</pubDate></item>
    <item><title>   </title><link>https://a/5</link>{d}</item>
    </channel></rss>"""
    parsed = parse_feed_with_stats(xml, "f")
    assert [i.link for i in parsed.items] == ["https://a/1"]
    assert parsed.items[0].summary is None
    assert parsed.skipped == 5


def test_malformed_xml_raises():
    with pytest.raises(SourceParseError):
        parse_feed("<rss><channel><item></rss>", "f")
    with pytest.raises(SourceParseError):
        parse_feed("", "f")


def test_no_items_is_empty():
    parsed = parse_feed_with_stats("<rss><channel></channel></rss>", "f")
    assert parsed.items == [] and parsed.skipped == 0


# ------------------------------------------------------------- client


class FakeResponse:
    def __init__(self, text, status=200):
        self.status_code = status
        self.text = text
        self.headers = {}


class FakeSession:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, **kw):
        self.calls.append((method, url, kw))
        r = self.responses.pop(0)
        return r if isinstance(r, FakeResponse) else FakeResponse(r)


def client(*responses, feeds=None):
    s = FakeSession(*responses)
    http = HttpClient(
        "rss", max_per_second=1000, retry=RetryPolicy(jitter=0.0), session=s, sleep=lambda _: None
    )
    return RssClient(http, feeds=feeds), s


def test_default_feeds_are_the_three_sources():
    assert set(FEEDS) == {"vnexpress", "cafef", "vietstock"}
    assert all(u.startswith("https://") for u in FEEDS.values())


def test_fetch_counts_one_request_per_call_and_sends_browser_ua():
    c, s = client(VNEXPRESS, CAFEF)
    assert len(c.fetch("vnexpress")) == 2
    assert c.requests == 1
    method, url, kw = s.calls[0]
    assert method == "GET" and url == FEEDS["vnexpress"]
    assert "Mozilla" in kw["headers"]["User-Agent"]
    assert len(c.fetch("cafef")) == 1
    assert c.requests == 2


def test_fetch_overridden_feeds_and_unknown_feed():
    c, s = client(CAFEF, feeds={"x": "https://example.test/rss"})
    c.fetch("x")
    assert s.calls[0][1] == "https://example.test/rss"
    with pytest.raises(KeyError):
        c.fetch("cafef")
    assert c.requests == 1  # feed lạ không tốn request


def test_fetch_accumulates_skipped_and_raises_on_bad_xml():
    bad = "<rss><channel><item><title>x</title></item></channel></rss>"
    c, _ = client(bad, bad, "<rss>")
    c.fetch("vnexpress")
    c.fetch("vnexpress")
    assert c.skipped == {"vnexpress": 2}
    with pytest.raises(SourceParseError):
        c.fetch("cafef")
    assert c.requests == 3


def test_fetch_blocked_propagates():
    c, _ = client(FakeResponse("", 429))
    with pytest.raises(SourceBlockedError):
        c.fetch("vnexpress")
    assert c.requests == 1
