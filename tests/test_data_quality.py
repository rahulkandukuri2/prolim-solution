"""Offline tests for what keeps collected data fresh, relevant and complete, for any client."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
import requests

from ci_scraper import browser, news
from ci_scraper.connectors import web_page
from ci_scraper.connectors.base import Connector
from ci_scraper.content import article_text, main_text, structured_prices
from ci_scraper.errors import RobotsDisallowed, ScraperError, SiteRefused
from ci_scraper.http import HttpClient
from ci_scraper.registry import _REGISTRY, register
from ci_scraper.runner import HEALTH_KEY, run_client, volume_warning
from ci_scraper.sinks.jsonl import JsonlSink
from ci_scraper.state import LocalStateStore
from protego import Protego

from test_pipeline import FakeHttp, Resp, cfg, fake_factory, make, source

LONG = "A real paragraph about the product, its features and who it is for. " * 8


@pytest.fixture(autouse=True)
def fresh_caches(monkeypatch):
    monkeypatch.setattr(news, "_articles", {})
    monkeypatch.setattr(news, "_bad_hosts", set())
    monkeypatch.setattr(news, "_blocked", {})
    monkeypatch.setattr(news, "_browser_ready", True)
    monkeypatch.setattr(browser, "fetch_browser_html", lambda *a, **k: pytest.fail("no browser in tests"))


def _refused(status):
    resp = requests.Response()
    resp.status_code = status

    def answer(url):
        raise requests.HTTPError(response=resp)
    return answer


# ---- robots.txt ------------------------------------------------------------------------

def test_robots_wildcards_are_honoured(monkeypatch):
    rules = Protego.parse("User-agent: *\nDisallow: /*/rss/*\n")
    monkeypatch.setattr(HttpClient, "_robots_cache", {"https://x.example": rules})
    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0)
    assert not http.allowed("https://x.example/in/rss/reviews")
    assert http.allowed("https://x.example/lookup?id=1")


@pytest.mark.parametrize("answer, allowed", [
    (200, True),          # rules that allow the page
    (404, True),          # no robots.txt: everything is allowed
    (401, False),         # the site refuses automated access
    (500, False),         # RFC 9309: a server error means complete disallow
    (503, False),
    (requests.ConnectionError("down"), False),   # unreachable: complete disallow too
    (requests.exceptions.RetryError("5xx after retries"), False),
])
def test_robots_txt_status_decides_access(monkeypatch, answer, allowed):
    monkeypatch.setattr(HttpClient, "_robots_cache", {})
    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0)

    def get(url, **_):
        assert url == "https://site.example/robots.txt"
        if isinstance(answer, Exception):
            raise answer
        return SimpleNamespace(status_code=answer, text="User-agent: *\nAllow: /\n")

    monkeypatch.setattr(http.session, "get", get)
    assert http.allowed("https://site.example/page") is allowed


def test_unreadable_robots_txt_skips_the_site_without_blocking_it(monkeypatch):
    monkeypatch.setattr(HttpClient, "_robots_cache", {"https://flaky.example": "HTTP 503"})
    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0)
    with pytest.raises(RobotsDisallowed, match=r"could not be read \(HTTP 503\)") as e:
        http.before_request("https://flaky.example/pricing")
    assert not isinstance(e.value, SiteRefused)
    assert news.fetch_article(http, "https://flaky.example/story").text is None
    assert "flaky.example" not in news.blocked_hosts()     # asked again next run, not for 30 days


# ---- redirects -------------------------------------------------------------------------

def _site(monkeypatch, http, pages, robots):
    """Answer http's requests from {url: redirect target | status | body}; returns the urls asked for."""
    monkeypatch.setattr(HttpClient, "_robots_cache", dict(robots))
    asked = []

    def get(url, **_):
        asked.append(url)
        answer, resp = pages[url], requests.Response()
        resp.url, resp.status_code, resp._content, resp._content_consumed = url, 200, b"", True
        if isinstance(answer, int):
            resp.status_code = answer
        elif isinstance(answer, bytes):
            resp._content = answer
        else:
            resp.status_code, resp.headers["Location"] = 302, answer
        return resp

    for session in (http.session, http._once):
        monkeypatch.setattr(session, "get", get)
    return asked


def test_redirects_are_followed_and_checked_against_robots_txt(monkeypatch):
    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0)
    closed = Protego.parse("User-agent: *\nDisallow: /private\n")
    asked = _site(monkeypatch, http, {
        "https://a.example/old": "/new",                              # relative address
        "https://a.example/new": "https://b.example/page",
        "https://b.example/page": b"the page",
        "https://a.example/secret": "https://b.example/private/x",
        "https://a.example/loop": "/loop",
    }, {"https://a.example": True, "https://b.example": closed})

    assert http.get("https://a.example/old").content == b"the page"
    with pytest.raises(RobotsDisallowed, match="b.example/private/x"):
        http.get("https://a.example/secret")
    assert "https://b.example/private/x" not in asked
    with pytest.raises(requests.TooManyRedirects):
        http.get("https://a.example/loop")


def test_a_refusal_after_a_redirect_blocks_the_site_that_refused(monkeypatch):
    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0)
    _site(monkeypatch, http, {
        "https://links.example/1": "https://hidden.example/story",    # robots.txt answers 401/403
        "https://links.example/2": "https://no.example/story", "https://no.example/story": 403,
        "https://own.example/3": "https://www.own.example/3", "https://www.own.example/3": 403,
    }, {"https://links.example": True, "https://hidden.example": False, "https://no.example": True,
        "https://own.example": True, "https://www.own.example": True})
    for url in ("https://links.example/1", "https://links.example/2", "https://own.example/3"):
        assert news.fetch_article(http, url).text is None
    assert set(news.blocked_hosts()) == {"hidden.example", "no.example", "own.example"}


# ---- rate limit across threads ---------------------------------------------------------

def test_throttle_spaces_requests_to_a_host_across_threads(monkeypatch):
    import threading
    import time

    monkeypatch.setattr(HttpClient, "_host_last_request", {})
    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0.1)
    starts = []

    def request():
        http.throttle("one.example")
        starts.append(time.monotonic())

    threads = [threading.Thread(target=request) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    gaps = [b - a for a, b in zip(sorted(starts), sorted(starts)[1:], strict=False)]
    assert len(gaps) == 4 and min(gaps) >= 0.09     # one request per 0.1 s, never two at once


# ---- news ------------------------------------------------------------------------------

def test_articles_are_read_in_parallel(monkeypatch):
    import threading
    import time

    lock, active, peak = threading.Lock(), [0], [0]

    def get(url, **_):
        with lock:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(0.05)                       # a slow site
        with lock:
            active[0] -= 1
        return Resp(f"<article><p>{LONG}</p></article>".encode())

    http = FakeHttp(get)
    urls = [f"https://site{i}.example/a" for i in range(6)]
    found = news.fetch_articles(http, urls + [urls[0], None])
    assert list(found) == urls                  # each link once, in order
    assert all(a.text == LONG.strip() for a in found.values())
    assert peak[0] > 1



def _feed(*items):
    body = "".join(
        f"<item><title>{t}</title><link>https://n.example/{i}</link><guid>{i}</guid><pubDate>"
        f"{(datetime.now(timezone.utc) - timedelta(days=d)).strftime('%a, %d %b %Y %H:%M:%S GMT')}</pubDate></item>"
        for i, t, d in items)
    return f'<?xml version="1.0"?><rss version="2.0"><channel><title>F</title>{body}</channel></rss>'.encode()


def test_bing_merges_both_searches_and_drops_old_and_unrelated():
    default = _feed(("a", "Rival cuts prices", 3), ("b", "Rival history", 900))
    month = _feed(("a", "Rival cuts prices", 3), ("c", "Rival signs deal", 5), ("d", "Arrivals at the airport", 1))
    http = FakeHttp(lambda url: Resp(month if "qft=" in url else default))
    c = cfg(auto_sources={"news_full_text": False})
    conn = make(c, "news_rival_rival", http)
    assert [r.payload["title"] for r in conn.fetch()] == ["Rival cuts prices", "Rival signs deal"]


def test_ambiguous_names_use_required_and_excluded_words():
    comp = [{"id": "apple", "name": "Apple", "require_keywords": ["iPhone"], "exclude_keywords": ["orchard"]}]
    c = cfg(competitors=comp, auto_sources={"news_full_text": False})
    feed = _feed(("1", "Apple iPhone launch", 1), ("2", "Apple pie recipe", 1), ("3", "Apple orchard iPhone app", 1))
    out = list(make(c, "news_apple_apple", FakeHttp(Resp(feed))).fetch())
    assert [r.payload["title"] for r in out] == ["Apple iPhone launch"]


def test_article_text_is_fetched_once_and_failures_are_harmless():
    http = FakeHttp(Resp(f"<nav>Menu</nav><article><p>{LONG}</p></article>".encode()))
    assert news.fetch_article(http, "https://n.example/a").text == LONG.strip()
    news.fetch_article(http, "https://n.example/a")
    assert len(http.calls) == 1

    def down(url):
        raise requests.ConnectionError
    broken = FakeHttp(down)
    assert news.fetch_article(broken, "https://down.example/1").text is None
    assert news.fetch_article(broken, "https://down.example/2").text is None
    assert len(broken.calls) == 1            # the host is not tried again


def test_sites_that_refuse_us_are_skipped_for_later_runs():
    http = FakeHttp(_refused(403))
    assert news.fetch_article(http, "https://Paywall.example/1").text is None
    assert news.fetch_article(http, "https://paywall.example/2").text is None
    assert len(http.calls) == 1
    today = datetime.now(timezone.utc).date().isoformat()
    assert news.blocked_hosts() == {"paywall.example": today}

    news.load_blocked_hosts({"paywall.example": today, "old.example": "2020-01-01"})
    assert news.blocked_hosts() == {"paywall.example": today}      # old refusals are retried

    rate_limited = FakeHttp(_refused(429))
    news.fetch_article(rate_limited, "https://busy.example/1")
    assert "busy.example" not in news.blocked_hosts()                # only skipped for this run


def test_a_site_that_hides_robots_txt_is_refusing_us(monkeypatch):
    monkeypatch.setattr(HttpClient, "_robots_cache", {
        "https://walled.example": False,
        "https://rules.example": Protego.parse("User-agent: *\nDisallow: /\n"),
    })
    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0)
    with pytest.raises(SiteRefused, match="refuses automated access"):
        http.before_request("https://walled.example/story")
    assert news.fetch_article(http, "https://walled.example/story").text is None
    assert news.fetch_article(http, "https://rules.example/story").text is None
    assert list(news.blocked_hosts()) == ["walled.example"]    # a robots.txt rule is respected, not recorded


def test_runner_keeps_refusing_sites_between_runs(tmp_path):
    @register("t_news")
    class News(Connector):
        def fetch(self):
            news.fetch_article(self.http, "https://paywall.example/a")
            yield from ()

    http = FakeHttp(_refused(403))
    try:
        c = cfg(sources=[{"id": "n", "type": "t_news"}])
        state = LocalStateStore(tmp_path / "state")
        run_client(c, [JsonlSink(tmp_path / "out")], state, http_factory=lambda *_: http)
        news._articles.clear()
        run_client(c, [JsonlSink(tmp_path / "out")], state, http_factory=lambda *_: http)
    finally:
        _REGISTRY.pop("t_news")
    assert len(http.calls) == 1
    assert list(state.get("acme", "_blocked_hosts")) == ["paywall.example"]


SUCURI = ('<html><title>You are being redirected...</title><noscript>Javascript is required.</noscript>'
          '<script>var sucuri_cloudproxy_js="";</script></html>')
SHELL = '<html><title>News</title><body><app-root></app-root><script src="main.js"></script></body></html>'


def _news_http(page):
    http = FakeHttp(Resp(page.encode()))
    http.before_request = lambda url: None
    http.user_agent = "ci-scraper/test"
    return http


def test_bot_checks_count_as_refusals():
    http = _news_http(SUCURI)
    assert news.fetch_article(http, "https://guarded.example/1").text is None
    assert news.fetch_article(http, "https://guarded.example/2").text is None
    assert len(http.calls) == 1 and "guarded.example" in news.blocked_hosts()


def test_articles_built_with_javascript_are_rendered(monkeypatch):
    rendered = []
    monkeypatch.setattr(browser, "fetch_browser_html", lambda url, **_: rendered.append(url) or f"<p>{LONG}</p>")
    assert news.fetch_article(_news_http(SHELL), "https://spa.example/a").text == LONG.strip()
    assert rendered == ["https://spa.example/a"]


def test_without_a_browser_javascript_articles_are_skipped_quietly(monkeypatch):
    tries = []

    def missing(url, **_):
        tries.append(url)
        raise browser.BrowserUnavailable("no playwright")
    monkeypatch.setattr(browser, "fetch_browser_html", missing)
    http = _news_http(SHELL)
    assert news.fetch_article(http, "https://spa.example/a").text is None
    assert news.fetch_article(http, "https://spa.example/b").text is None
    assert tries == ["https://spa.example/a"]          # not tried again for every article
    assert news.blocked_hosts() == {}


MSN = "https://www.msn.com/en-in/news/other/rival-cuts-prices/ar-AA1abcDE"


def test_msn_articles_are_read_through_msn_and_keep_the_original_address():
    detail = {"body": f"<p>{LONG}</p>", "publishedDateTime": "2026-11-17T17:32:39Z",
              "sourceHref": "https://publisher.example/rival-cuts-prices"}
    http = FakeHttp(Resp(payload=detail))
    article = news.fetch_article(http, MSN)
    assert http.calls == ["https://assets.msn.com/content/view/v2/Detail/en-in/AA1abcDE"]
    assert article == (LONG.strip(), "2026-11-17T17:32:39+00:00", "https://publisher.example/rival-cuts-prices")


def test_msn_without_text_follows_the_original_and_skips_videos():
    page = f'<meta property="article:published_time" content="2026-11-10T00:00:00Z"><p>{LONG}</p>'.encode()
    detail = {"body": "", "publishedDateTime": "2026-11-17T17:32:39Z", "sourceHref": "https://publisher.example/a"}
    http = FakeHttp(lambda url: Resp(payload=detail) if "msn.com" in url else Resp(page))
    article = news.fetch_article(http, MSN)
    assert http.calls[-1] == "https://publisher.example/a"
    assert article == (LONG.strip(), "2026-11-10T00:00:00+00:00", "https://publisher.example/a")

    video = FakeHttp(Resp(b"<p>never read</p>"))
    assert news.fetch_article(video, "https://www.msn.com/en-in/news/video/x/vi-AA1xyz") == news.Article()
    assert video.calls == []


def test_old_article_with_a_new_search_date_is_dropped():
    page = b'<meta property="article:published_time" content="2020-04-11T09:00:00Z">'
    feed = _feed(("a", "Rival celebrates", 2))
    http = FakeHttp(lambda url: Resp(page if "n.example" in url else feed))
    conn = make(cfg(auto_sources={}), "news_rival_rival", http)
    assert list(conn.fetch()) == []
    assert conn.new_state["seen"] == ["https://n.example/a"]      # not fetched again next run


def test_market_topics_match_words_in_any_order():
    month = _feed(("a", "India sees more widgets", 2), ("b", "Cricket in India", 2))
    http = FakeHttp(lambda url: Resp(month if "qft=" in url else _feed()))
    conn = make(cfg(auto_sources={"news_full_text": False}), "news_market_widgets_india", http)
    assert [r.payload["title"] for r in conn.fetch()] == ["India sees more widgets"]
    assert "q=widgets+india&" in http.calls[0]


def test_article_text_rejects_pages_without_an_article():
    assert article_text("<p>Subscribe to read</p>") is None


# ---- web pages -------------------------------------------------------------------------

def _soup(html):
    from bs4 import BeautifulSoup
    return BeautifulSoup(html, "html.parser")


def test_menu_and_footer_edits_are_not_changes():
    a = main_text(_soup(f"<nav>Home</nav><p>{LONG}</p><footer>2025</footer>"))
    b = main_text(_soup(f"<nav>Home Jobs</nav><p>{LONG}</p><footer>2026</footer>"))
    assert a == b == LONG.strip()


def test_structured_prices():
    ld = ('<script type="application/ld+json">{"@type":"Product","name":"Pro",'
          '"offers":{"price":"1,299","priceCurrency":"EUR"}}</script>')
    assert structured_prices(_soup(ld), "") == ["Pro: EUR 1299"]
    nxt = '<script type="application/json">{"plans":[{"title":"Basic","price":9},{"title":"Free","price":0}]}</script>'
    assert structured_prices(_soup(nxt), "Our plans") == ["Basic: 9"]
    assert structured_prices(_soup(nxt), "Basic costs $9") == []     # already in the visible text


def _web(html, state=None, **params):
    c = cfg(sources=[{"id": "w", "type": "web_page", "params": {"url": "https://x.example/", **params}}])
    http = FakeHttp(Resp(html.encode()))
    http.before_request = lambda url: None
    return make(c, "w", http, state)


def test_empty_js_page_is_retried_in_a_browser(monkeypatch):
    monkeypatch.setattr(web_page, "_fetch_browser_html", lambda url, **_: f"<p>{LONG}</p>")
    shell = '<div id="root"></div><script src="/app.js"></script>'
    assert list(_web(shell).fetch())[0].payload["text"] == LONG.strip()
    conn = _web(shell, render="http")
    assert list(conn.fetch()) == []          # an empty shell is reported, never stored
    assert "only 0 characters" in conn.warnings[0]


def test_browser_gets_the_sources_own_timeout(monkeypatch):
    seen = {}
    monkeypatch.setattr(web_page, "_fetch_browser_html",
                        lambda url, **kw: seen.update(kw) or f"<p>{LONG}</p>")
    conn = _web("", render="browser")
    conn.http.timeout = 90.0       # a slow site's timeout_seconds, as default_http applies it
    conn.http.before_request = lambda url: None
    list(conn.fetch())
    assert seen["timeout_ms"] == 90000


def test_bot_checks_are_never_opened_in_a_browser(monkeypatch):
    monkeypatch.setattr(web_page, "_fetch_browser_html", lambda *a, **k: pytest.fail("must not pass a bot check"))
    cloudflare = ('<title>Just a moment...</title><script>window._cf_chl_opt={}</script>'
                  '<script src="/cdn-cgi/challenge-platform/h/b/orchestrate/chl_page/v1"></script>')
    for page in (cloudflare, SUCURI):
        with pytest.raises(ScraperError, match="block or captcha"):
            list(_web(page).fetch())


def test_browser_respects_robots(monkeypatch):
    monkeypatch.setattr(web_page, "_fetch_browser_html", lambda *a, **k: pytest.fail("must not load the page"))
    conn = _web("", render="browser")

    def deny(url):
        raise RobotsDisallowed(url)
    conn.http.before_request = deny
    with pytest.raises(RobotsDisallowed):
        list(conn.fetch())


def test_block_pages_and_sudden_emptiness_are_errors_not_changes():
    with pytest.raises(ScraperError, match="captcha"):
        list(_web("<p>Access Denied</p>").fetch())
    with pytest.raises(ScraperError, match="nearly empty"):
        list(_web("<p>Oops</p>", {"text_hash": "x", "text_length": 5000}).fetch())


def test_upgrade_does_not_report_every_page_as_changed():
    html = f"<nav>Home</nav><p>{LONG}</p>"
    old_state = {"text_hash": web_page._sha("Home " + LONG.strip())}      # how it was hashed before
    conn = _web(html, old_state)
    assert list(conn.fetch()) == []
    assert list(_web(html, conn.new_state).fetch()) == []
    assert len(list(_web(html.replace("real", "new"), conn.new_state).fetch())) == 1


# ---- stores ----------------------------------------------------------------------------

def test_app_store_listing_stats():
    http = FakeHttp(Resp(payload={"results": [{
        "trackName": "Acme", "averageUserRating": 4.1, "userRatingCount": 120, "version": "2.0",
        "currentVersionReleaseDate": "2026-11-05T10:00:00Z", "price": 0.0}]}))
    r = list(make(cfg(auto_sources={}), "ios_app_acme", http).fetch())[0]
    assert r.record_type == "app_stats" and r.payload["store"] == "app_store"
    assert r.payload["last_updated"] == "Nov 05, 2026" and r.payload["free"] is True


def test_extra_review_languages_become_sources():
    c = cfg(auto_sources={"review_languages": ["en", "hi"]})
    assert source(c, "play_reviews_acme_hi").params["language"] == "hi"
    assert not [s for s in c.sources if s.id == "play_reviews_acme_en"]     # already the default source


# ---- source health -----------------------------------------------------------------------

def test_volume_warning():
    assert volume_warning(None, [50] * 5) is None
    assert volume_warning(0, []) == "source returned nothing"
    assert "usually about 50" in volume_warning(5, [50, 50, 50])
    assert volume_warning(5, [50]) is None and volume_warning(45, [50] * 3) is None


def test_runner_reports_empty_and_disallowed_sources(tmp_path):
    @register("t_empty")
    class Empty(Connector):
        def fetch(self):
            self.fetched = 0
            yield from ()

    @register("t_robots")
    class Robots(Connector):
        def fetch(self):
            raise RobotsDisallowed("robots.txt disallows it")
            yield  # pragma: no cover

    try:
        c = cfg(sources=[{"id": "e", "type": "t_empty"}, {"id": "r", "type": "t_robots"}])
        state = LocalStateStore(tmp_path / "state")
        summary = run_client(c, [JsonlSink(tmp_path / "out")], state, http_factory=fake_factory)
    finally:
        _REGISTRY.pop("t_empty")
        _REGISTRY.pop("t_robots")
    assert [(r.status, r.warning) for r in summary.results] == [
        ("ok", "source returned nothing"), ("skipped", "robots.txt disallows it")]
    assert summary.failed == [] and state.get("acme", HEALTH_KEY) == {"e": [0]}


# ---- reading responses -----------------------------------------------------------------

class _Streamed:
    """A streamed response whose body never ends."""

    is_redirect = False

    def __init__(self):
        self.read = 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, size):
        while True:
            self.read += size
            yield b"x" * size


def test_get_bytes_stops_reading_past_the_limit(monkeypatch):
    from ci_scraper.errors import ResponseTooLarge

    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0, respect_robots=False)
    resp = _Streamed()
    monkeypatch.setattr(http.session, "get", lambda url, **kw: kw.get("stream") and resp)
    with pytest.raises(ResponseTooLarge, match="larger than 0.1 MB"):
        http.get_bytes("https://big.example/sitemap.xml", 100_000)
    assert resp.read < 200_000                          # stopped soon after the limit

    monkeypatch.setattr(http.session, "get", lambda url, **kw: _Body(b"abc"))
    assert http.get_bytes("https://small.example/sitemap.xml", 100) == b"abc"
    http.close()


class _Body(_Streamed):
    def __init__(self, body):
        self.body = body

    def iter_content(self, size):
        yield from (self.body[i:i + size] for i in range(0, len(self.body), size))


def test_each_thread_gets_its_own_sessions_and_close_closes_them_all(monkeypatch):
    import threading

    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0)
    mine = http.session
    assert http.session is mine and http._once is not mine
    theirs = []
    t = threading.Thread(target=lambda: theirs.append((http.session, http._once)))
    t.start()
    t.join()
    assert theirs[0][0] is not mine and theirs[0][1] is not http._once
    assert theirs[0][0].headers["User-Agent"] == "ci-scraper/0.1"
    assert theirs[0][0].get_adapter("https://x.example").max_retries.total == 3    # retries in every thread

    closed = []
    for s in (mine, http._once, *theirs[0]):
        monkeypatch.setattr(s, "close", lambda s=s: closed.append(s))
    http.close()
    assert len(closed) == 4
    assert http.session is not mine                     # a new one if the client is used again
