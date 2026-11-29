import hashlib
import json
from datetime import datetime, timezone

from stocklake.common.http import HttpError, SourceBlockedError
from stocklake.contracts.topics import MARKET_NEWS
from stocklake.sources.rss import NewsItem
from stocklake.streaming.producers.base import serialize
from stocklake.streaming.producers.rss import item_to_record, news_id, run_rss_producer

UTC = timezone.utc
NOW = datetime(2026, 11, 29, 3, 0, tzinfo=UTC)
NOW_MS = int(NOW.timestamp() * 1000)


def _item(feed, n, hour=1):
    return NewsItem(
        feed, f"Tin {n}", f"https://{feed}.test/{n}", None if n % 2 else f"Tóm tắt {n}",
        datetime(2026, 11, 29, hour, n, tzinfo=UTC),
    )  # fmt: skip


class FakeClient:
    """polls[feed] = danh sách; mỗi phần tử là list tin hoặc Exception cho một lần fetch."""

    def __init__(self, polls, skipped=None):
        self.feeds = {f: f"https://{f}.test/rss" for f in polls}
        self.polls = {f: list(v) for f, v in polls.items()}
        self.requests = 0
        self.skipped = skipped or {}

    def fetch(self, feed):
        self.requests += 1
        r = self.polls[feed].pop(0) if len(self.polls[feed]) > 1 else self.polls[feed][0]
        if isinstance(r, Exception):
            raise r
        return r


class FakeProducer:
    def __init__(self, fail_ids=()):
        self.queue, self.sent, self.fail_ids = [], [], set(fail_ids)
        self.flushes = 0

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.queue.append((topic, key, value, on_delivery))

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        self.flushes += 1
        q, self.queue = self.queue, []
        for topic, key, value, cb in q:
            if key.decode() in self.fail_ids:
                cb("boom", None)
            else:
                self.sent.append((topic, key, value))
                cb(None, None)
        return 0


def run(client, producer, **kw):
    kw.setdefault("max_polls", 1)
    return run_rss_producer(
        client=client, producer=producer, now=lambda: NOW, sleep=lambda _: None, **kw
    )


def test_record_fields_sha1_and_available_at():
    it = _item("cafef", 2)
    rec = item_to_record(it, NOW_MS)
    assert rec["news_id"] == hashlib.sha1(it.link.encode()).hexdigest() == news_id(it.link)
    assert rec["feed"] == "cafef" and rec["title"] == "Tin 2" and rec["summary"] == "Tóm tắt 2"
    assert rec["published_ts"] == int(it.published.timestamp() * 1000)
    assert rec["available_at"] == rec["published_ts"]
    assert rec["produced_ts"] == NOW_MS
    assert item_to_record(_item("cafef", 1), NOW_MS)["summary"] is None
    key, value = serialize(rec, MARKET_NEWS)
    assert key == rec["news_id"].encode() and json.loads(value) == rec


def test_one_shot_sends_all_feeds_and_summary():
    c = FakeClient({"a": [[_item("a", 1), _item("a", 2)]], "b": [[_item("b", 1, hour=2)]]})
    p = FakeProducer()
    s = run(c, p)
    assert len(p.sent) == 3 and p.flushes == 1
    assert {t for t, _, _ in p.sent} == {"market_news"}
    for _, key, value in p.sent:
        assert key.decode() == json.loads(value)["news_id"]
        assert json.loads(value)["produced_ts"] == NOW_MS
    assert s["polls"] == 1 and s["requests"] == 2
    assert s["requests_per_feed"] == {"a": 1, "b": 1}
    assert s["fetched"] == {"a": 2, "b": 1} and s["sent"] == {"a": 2, "b": 1}
    assert s["duplicates_skipped"] == 0 and s["failed_feeds"] == {} and s["blocked"] == {}
    assert s["first_published_ts"] == "2026-11-29T01:01:00+00:00"
    assert s["last_published_ts"] == "2026-11-29T02:01:00+00:00"


def test_in_process_dedupe_across_polls_and_within_poll():
    same = [_item("a", 1), _item("a", 2), _item("a", 1)]  # tin 1 lặp trong cùng poll
    c = FakeClient({"a": [same, same + [_item("a", 3)]]})
    p = FakeProducer()
    s = run(c, p, max_polls=2, poll_seconds=0)
    assert len(p.sent) == 3  # 1, 2 ở poll 1; 3 ở poll 2
    assert s["polls"] == 2 and s["sent"] == {"a": 3}
    assert s["duplicates_skipped"] == 1 + 3 + 0  # trùng trong poll 1; 3 tin cũ ở poll 2 (1,1,2)


def test_failing_feed_does_not_stop_others_and_is_retried():
    c = FakeClient({"a": [HttpError("500"), [_item("a", 1)]], "b": [[_item("b", 1)]]})
    p = FakeProducer()
    s = run(c, p, max_polls=2, poll_seconds=0)
    assert s["sent"] == {"a": 1, "b": 1}
    assert (
        s["failed_feeds"]["a"]["count"] == 1 and "HttpError" in s["failed_feeds"]["a"]["last_error"]
    )
    assert s["requests_per_feed"] == {"a": 2, "b": 2}


def test_blocked_feed_stops_only_that_feed():
    blocked = SourceBlockedError("x", 429, "u", "120", 120.0)
    c = FakeClient({"a": [blocked], "b": [[_item("b", 1)]]})
    p = FakeProducer()
    s = run(c, p, max_polls=3, poll_seconds=0)
    assert s["requests_per_feed"] == {"a": 1, "b": 3}
    assert s["blocked"] == {
        "a": {"status": 429, "retry_after": "120", "retry_after_seconds": 120.0}
    }
    assert s["sent"] == {"a": 0, "b": 1} and "a" not in s["fetched"]


def test_all_blocked_ends_early():
    blocked = SourceBlockedError("x", 403, "u")
    c = FakeClient({"a": [blocked], "b": [blocked]})
    s = run(c, FakeProducer(), max_polls=5, poll_seconds=0)
    assert s["polls"] == 1 and s["fetched"] == {} and set(s["blocked"]) == {"a", "b"}


def test_max_polls_sleep_between_only_and_feed_selection():
    sleeps = []
    c = FakeClient({"a": [[_item("a", 1)]], "b": [[_item("b", 1)]]})
    s = run_rss_producer(
        300.0, 3, ["a"], client=c, producer=FakeProducer(), now=lambda: NOW, sleep=sleeps.append
    )
    assert s["polls"] == 3 and s["requests"] == 3 and s["requests_per_feed"] == {"a": 3}
    assert len(sleeps) == 2 and all(x > 1 for x in sleeps)


def test_delivery_failure_is_not_remembered_so_it_is_retried():
    it = _item("a", 1)
    c = FakeClient({"a": [[it]]})
    p = FakeProducer(fail_ids={news_id(it.link)})
    s = run(c, p, max_polls=2, poll_seconds=0)
    assert s["sent"] == {"a": 0} and s["delivery_failed"] == 2 and p.sent == []
    p.fail_ids.clear()
    c2 = FakeClient({"a": [[it]]})
    assert run(c2, p)["sent"] == {"a": 1}


def test_reports_invalid_items_from_client():
    c = FakeClient({"a": [[_item("a", 1)]]}, skipped={"a": 4})
    assert run(c, FakeProducer())["items_skipped_invalid"] == 4
