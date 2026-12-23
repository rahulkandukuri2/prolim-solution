"""Offline tests: config expansion, connectors against faked HTTP, runner behaviour."""

import json

import pytest
import yaml

from ci_scraper.config import ClientConfig, load_config
from ci_scraper.connectors.base import Connector
from ci_scraper.errors import ConfigError, ResponseTooLarge
from ci_scraper.registry import _REGISTRY, get_connector, register
from ci_scraper.runner import run_client, validate_sources
from ci_scraper.sinks.jsonl import JsonlSink
from ci_scraper.state import LocalStateStore

BASE = {
    "client": {"id": "acme", "name": "Acme", "country": "in", "keywords": ["widgets india"]},
    "competitors": [
        {"id": "acme", "name": "Acme", "is_client": True,
         "apps": {"google_play": "com.acme", "app_store": "111"}},
        {"id": "rival", "name": "Rival Co", "keywords": ["Rival", "Rival Plus"]},
    ],
}

RSS = b"""<?xml version="1.0"?><rss version="2.0"><channel><title>Feed</title>
<item><title>Rival launches plan</title><link>https://n.example/a</link><guid>a</guid>
<description>&lt;b&gt;Cheaper&lt;/b&gt; pack</description><pubDate>Tue, 10 Nov 2026 09:00:00 GMT</pubDate></item>
<item><title>Weather today</title><link>https://n.example/b</link><guid>b</guid></item>
</channel></rss>"""


class Resp:
    headers = {"Content-Type": "text/html"}

    def __init__(self, content=b"", payload=None):
        self.content = content
        self.text = content.decode("utf-8")
        self._payload = payload

    def json(self):
        return self._payload


class FakeHttp:
    rate_limit_seconds = 0.0
    timeout = 30.0

    def __init__(self, responses):
        self.responses = responses
        self.calls = []
        self.checked = []     # addresses passed to before_request

    def get(self, url, **kwargs):
        self.calls.append(url)
        return self.responses(url) if callable(self.responses) else self.responses

    def get_bytes(self, url, max_bytes, **kwargs):
        content = self.get(url, **kwargs).content
        if len(content) > max_bytes:
            raise ResponseTooLarge(f"{url} is larger than {max_bytes} bytes")
        return content

    def throttle(self, host):
        pass

    def before_request(self, url):
        self.checked.append(url)


def fake_factory(*_):
    return FakeHttp(None)


def cfg(**extra) -> ClientConfig:
    return ClientConfig.model_validate({**BASE, **extra})


def source(config, source_id):
    return next(s for s in config.sources if s.id == source_id)


def make(config, source_id, http, state=None):
    s = source(config, source_id)
    return get_connector(s.type)(s, config, http, state)


def test_auto_sources_are_generated_from_keywords_and_apps():
    c = cfg(auto_sources={})
    assert {s.id for s in c.sources} == {
        "news_market_widgets_india", "news_acme_acme", "news_rival_rival", "news_rival_rival_plus",
        "play_reviews_acme", "play_app_acme", "ios_app_acme",
    }
    assert source(c, "news_rival_rival_plus").competitor == "rival"
    validate_sources(c)


def test_play_reviews_are_on_by_default():
    assert "play_reviews_acme" in {s.id for s in cfg(auto_sources={}).sources}
    assert "play_reviews_acme" not in {s.id for s in cfg(auto_sources={"store_reviews": False}).sources}


def test_app_store_reviews_are_opt_in():
    """Apple's robots.txt disallows the reviews feed, so the source is only generated on request."""
    assert "ios_reviews_acme" in {s.id for s in cfg(auto_sources={"app_store_reviews": True}).sources}


def test_config_without_any_source_is_rejected():
    with pytest.raises(Exception, match="no sources"):
        cfg()


def test_unknown_competitor_reference_is_rejected(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(yaml.safe_dump({**BASE, "sources": [
        {"id": "x", "type": "rss_feed", "competitor": "nobody", "params": {"url": "u"}}]}))
    with pytest.raises(ConfigError, match="unknown competitor"):
        load_config(p)


def test_missing_required_param_is_reported():
    c = cfg(sources=[{"id": "x", "type": "rss_feed"}])
    with pytest.raises(ConfigError, match="missing params: url"):
        validate_sources(c)


def test_rss_keyword_filter_and_seen_state():
    c = cfg(sources=[{"id": "f", "type": "rss_feed", "competitor": "rival",
                      "params": {"url": "https://n.example/rss", "keywords": ["rival"]}}])
    conn = make(c, "f", FakeHttp(Resp(RSS)))
    records = list(conn.fetch())
    assert [r.record_key for r in records] == ["a"]
    assert records[0].payload["summary"] == "Cheaper pack"
    assert records[0].payload["published_at"].startswith("2026-11-10T09:00:00")
    assert records[0].competitor == "rival" and records[0].record_type == "news"
    again = make(c, "f", FakeHttp(Resp(RSS)), conn.new_state)
    assert list(again.fetch()) == []


def test_bing_news_builds_keyword_url_and_unwraps_links():
    c = cfg(auto_sources={"store_reviews": False, "store_stats": False})
    feed = RSS.replace(
        b"https://n.example/a",
        b"http://www.bing.com/news/apiclick.aspx?ref=x&amp;url=https%3a%2f%2freal.example%2fstory",
    )
    http = FakeHttp(Resp(feed))
    records = list(make(c, "news_rival_rival_plus", http).fetch())
    search = "https://www.bing.com/news/search?q=%22Rival+Plus%22&format=rss&setmkt=en-IN"
    assert http.calls[:2] == [search, search + "&qft=interval%3d%229%22"]
    assert records[0].url == "https://real.example/story"
    assert records[0].payload["keyword"] == "Rival Plus"


def test_web_page_emits_only_when_text_changes():
    c = cfg(sources=[{"id": "w", "type": "web_page", "params": {"url": "https://x.example/"}}])
    html = b"<html><head><title>Plans</title><script>var a=1</script></head><body><p>Pack 199</p></body></html>"
    first = make(c, "w", FakeHttp(Resp(html)))
    rec = list(first.fetch())
    assert rec[0].payload["text"] == "Plans Pack 199" and rec[0].payload["title"] == "Plans"
    assert list(make(c, "w", FakeHttp(Resp(html)), first.new_state).fetch()) == []
    changed = make(c, "w", FakeHttp(Resp(html.replace(b"199", b"249"))), first.new_state)
    rec2 = list(changed.fetch())
    assert rec2[0].payload["changed_from_hash"] == rec[0].payload["text_hash"]


def test_a_page_text_that_comes_back_is_a_new_version():
    """A price that goes 199 -> 149 -> 199 -> 149: four versions, none merged with an earlier one."""
    c = cfg(sources=[{"id": "w", "type": "web_page", "params": {"url": "https://x.example/"}}])

    def visit(price, state):
        conn = make(c, "w", FakeHttp(Resp(f"<body><p>Pack {price}</p></body>".encode())), state)
        return [r.finalize("run") for r in conn.fetch()], conn.new_state

    state, hashes = {}, []
    for price in (199, 149, 199, 149):
        before = state
        records, state = visit(price, before)
        hashes += [r.content_hash for r in records]
        # A run repeated from the same state (its load failed) gives the same version again.
        assert [r.content_hash for r in visit(price, before)[0]] == hashes[-1:]
        assert visit(price, state)[0] == []
    assert len(set(hashes)) == 4 and state["version"] == 4

    # State saved before versions were counted: nothing is reported until the page changes.
    old = {k: v for k, v in state.items() if k != "version"}
    assert visit(149, old)[0] == []
    assert visit(199, old)[0][0].payload["page_version"] == 2


def test_app_store_reviews_parse_and_drop_author():
    entry = {"id": {"label": "r1"}, "im:rating": {"label": "2"}, "title": {"label": "Bad"},
             "content": {"label": "Crashes"}, "im:version": {"label": "1.2"},
             "updated": {"label": "2026-11-01T00:00:00-07:00"}, "author": {"name": {"label": "Someone"}}}
    pages = {1: {"feed": {"entry": [entry]}}, 2: {"feed": {}}}
    http = FakeHttp(lambda url: Resp(payload=pages[int(url.split("page=")[1].split("/")[0])]))
    c = cfg(auto_sources={"news": False, "app_store_reviews": True})
    records = list(make(c, "ios_reviews_acme", http).fetch())
    assert len(records) == 1 and records[0].payload["rating"] == 2
    assert "Someone" not in records[0].to_json()
    assert "/in/rss/customerreviews/page=1/id=111/" in http.calls[0]


@pytest.fixture
def test_connectors():
    @register("t_ok")
    class Ok(Connector):
        def fetch(self):
            start = self.state.get("n", 0)
            for i in range(start, start + 3):
                yield self.record(f"k{i}", {"i": i})
            self.new_state = {"n": start + 3}

    @register("t_boom")
    class Boom(Connector):
        def fetch(self):
            raise RuntimeError("site down")
            yield  # pragma: no cover

    yield
    _REGISTRY.pop("t_ok")
    _REGISTRY.pop("t_boom")


def test_runner_isolates_failures_writes_jsonl_and_advances_state(tmp_path, test_connectors):
    c = cfg(sources=[{"id": "bad", "type": "t_boom"}, {"id": "good", "type": "t_ok"},
                     {"id": "weekly", "type": "t_ok", "frequency": "weekly"}])
    sink, state = JsonlSink(tmp_path / "out"), LocalStateStore(tmp_path / "state")
    summary = run_client(c, [sink], state, frequency="daily", http_factory=fake_factory)

    assert [(r.source_id, r.status, r.records) for r in summary.results] == [
        ("bad", "failed", 0), ("good", "ok", 3)]
    assert "site down" in summary.failed[0].error
    lines = (tmp_path / "out" / "acme" / f"{summary.run_id}.jsonl").read_text().splitlines()
    rows = [json.loads(line) for line in lines]
    assert [r["record_key"] for r in rows] == ["k0", "k1", "k2"]
    assert all(r["run_id"] == summary.run_id and len(r["content_hash"]) == 64 for r in rows)
    assert state.get("acme", "good") == {"n": 3} and state.get("acme", "bad") == {}


def test_limit_and_dry_run_do_not_advance_state(tmp_path, test_connectors):
    c = cfg(sources=[{"id": "good", "type": "t_ok"}])
    sink, state = JsonlSink(tmp_path / "out"), LocalStateStore(tmp_path / "state")
    limited = run_client(c, [sink], state, limit=2, http_factory=fake_factory)
    assert limited.total_records == 2 and state.get("acme", "good") == {}
    dry = run_client(c, [sink], state, dry_run=True, http_factory=fake_factory)
    assert dry.total_records == 3 and state.get("acme", "good") == {}
    assert not (tmp_path / "out" / "acme" / f"{dry.run_id}.jsonl").exists()


def test_dishtv_config_is_valid():
    c = load_config("configs/clients/dishtv.yaml")
    validate_sources(c)
    assert {x.id for x in c.competitors if not x.is_client} == {
        "tata_play", "airtel_dth", "sun_direct", "dd_free_dish", "jiotv"}


def test_rss_keywords_are_whole_word_and_excludes_apply():
    feed = b"""<?xml version="1.0"?><rss version="2.0"><channel><title>F</title>
<item><title>Society meeting</title><link>https://n.example/1</link><guid>1</guid></item>
<item><title>New TV tariff order</title><link>https://n.example/2</link><guid>2</guid></item>
<item><title>Consumer Awareness Program on TV</title><link>https://n.example/3</link><guid>3</guid></item>
</channel></rss>"""
    c = cfg(sources=[{"id": "f", "type": "rss_feed",
                      "params": {"url": "https://n.example/rss", "keywords": ["TV"],
                                 "exclude_keywords": ["Consumer Awareness Program"]}}])
    recs = list(make(c, "f", FakeHttp(Resp(feed))).fetch())
    assert [r.payload["title"] for r in recs] == ["New TV tariff order"]


def test_failed_source_keeps_records_collected_before_the_failure(tmp_path):
    @register("t_half")
    class Half(Connector):
        def fetch(self):
            yield self.record("k0", {"i": 0})
            yield self.record("k1", {"i": 1})
            self.new_state = {"n": 2}
            raise TimeoutError("read timed out")

    try:
        c = cfg(sources=[{"id": "half", "type": "t_half", "timeout_seconds": 90}])
        sink, state = JsonlSink(tmp_path / "out"), LocalStateStore(tmp_path / "state")
        seen_timeouts = []

        def factory(config, src):
            seen_timeouts.append(src.timeout_seconds)
            return FakeHttp(None)

        summary = run_client(c, [sink], state, http_factory=factory)
        r = summary.results[0]
        assert (r.status, r.records) == ("failed", 2) and "read timed out" in r.error
        lines = (tmp_path / "out" / "acme" / f"{summary.run_id}.jsonl").read_text().splitlines()
        assert [json.loads(line)["record_key"] for line in lines] == ["k0", "k1"]
        assert state.get("acme", "half") == {}       # watermark not saved: next run fetches them again
        assert seen_timeouts == [90]

        dry = run_client(c, [sink], state, dry_run=True, http_factory=factory)
        assert not (tmp_path / "out" / "acme" / f"{dry.run_id}.jsonl").exists()
    finally:
        _REGISTRY.pop("t_half")


def test_source_timeout_overrides_default():
    from ci_scraper.runner import default_http
    c = cfg(sources=[{"id": "slow", "type": "rss_feed", "timeout_seconds": 90, "params": {"url": "https://x"}},
                     {"id": "fast", "type": "rss_feed", "params": {"url": "https://y"}}])
    assert default_http(c, source(c, "slow")).timeout == 90
    assert default_http(c, source(c, "fast")).timeout == c.defaults.timeout_seconds


def test_runner_closes_each_sources_http_client(tmp_path):
    closed = []

    class ClosingHttp(FakeHttp):
        def close(self):
            closed.append(self)

    c = cfg(sources=[{"id": "a", "type": "rss_feed", "params": {"url": "https://f.example/a"}},
                     {"id": "b", "type": "rss_feed", "params": {"url": "https://f.example/b"}}])
    run_client(c, [JsonlSink(tmp_path / "out")], LocalStateStore(tmp_path / "state"),
               http_factory=lambda *_: ClosingHttp(Resp(RSS)))
    assert len(closed) == 2


def test_state_lock_lets_one_run_of_a_client_in_at_a_time(tmp_path):
    from ci_scraper.errors import ScraperError

    first, second = LocalStateStore(tmp_path), LocalStateStore(tmp_path)   # e.g. two processes
    with first.lock("acme"):
        with pytest.raises(ScraperError, match="Another run of 'acme'"):
            with second.lock("acme", wait_seconds=0):
                pass
        with second.lock("other", wait_seconds=0):   # other clients are not held up
            pass
    with second.lock("acme", wait_seconds=0):          # free again once the first run is done
        pass
