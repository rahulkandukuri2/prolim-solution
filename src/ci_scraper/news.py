"""Shared by every news connector: relevance rules, age limit and full article text."""

from __future__ import annotations

import logging
import re
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, NamedTuple
from urllib.parse import urlsplit

import requests

from ci_scraper import browser
from ci_scraper.content import article_date, article_text, is_challenge, needs_browser, utc_iso
from ci_scraper.errors import RobotsDisallowed, ScraperError, SiteRefused

log = logging.getLogger(__name__)

ARTICLE_TIMEOUT = 12
MAX_ARTICLE_CHARS = 3000
BLOCK_DAYS = 30            # a site that refused us is asked again after this long
ARTICLE_WORKERS = 6        # articles read at once; each site keeps its own rate limit

# MSN pages are built in the browser, so their HTML has no article. MSN's content API has the
# syndicated text, its date and the publisher's own address. Only "ar-" links are articles;
# videos ("vi-") and slideshows ("ss-", "gm-") have no text to read.
_MSN_ARTICLE = re.compile(r"^https?://(?:www\.)?msn\.com/([a-z]{2}-[a-z]{2})/.*/ar-([A-Za-z0-9]+)", re.I)
MSN_API = "https://assets.msn.com/content/view/v2/Detail/{locale}/{id}"


class Article(NamedTuple):
    text: str | None = None
    published_at: str | None = None
    url: str | None = None     # the publisher's own address, when the link was a wrapper (MSN)


# For the life of the process: one article is often found by several keywords, and a site
# that is down or rate-limits us should be asked once, not once per article.
_articles: dict[str, Article] = {}
_bad_hosts: set[str] = set()
# False once Playwright turned out to be missing, so it is not tried for every article.
_browser_ready = True
# Sites that refused us (401/403 on the article or on robots.txt, or a bot check), and the day
# they did. Kept between runs by the runner, so a site that blocks scrapers is not asked again
# every day.
_blocked: dict[str, str] = {}
# Articles are read by several threads (fetch_articles); this guards the state above.
_lock = threading.Lock()
# One browser at a time: each render starts its own Chromium.
_browser_slot = threading.Semaphore(1)


def load_blocked_hosts(saved: dict[str, Any]) -> None:
    """Start a run with the sites that refused us in the last BLOCK_DAYS days."""
    since = (datetime.now(timezone.utc) - timedelta(days=BLOCK_DAYS)).date().isoformat()
    with _lock:
        _blocked.clear()
        _blocked.update({h: d for h, d in saved.items() if isinstance(d, str) and d >= since})


def blocked_hosts() -> dict[str, str]:
    """The sites that refused us, to save for the next run."""
    with _lock:
        return dict(sorted(_blocked.items()))


def word_pattern(phrase: str) -> re.Pattern:
    """Whole-word, case-insensitive: "TV" must not match inside "Society"."""
    body = r"\s+".join(re.escape(w) for w in phrase.split())
    # Scripts written without spaces (e.g. Japanese) have no word boundaries to check.
    return re.compile(rf"(?<!\w){body}(?!\w)" if phrase.isascii() else body, re.I)


class NewsFilter:
    """params: keywords (any must appear), exclude_keywords (none may), max_age_days."""

    def __init__(self, params: dict[str, Any]):
        self.require = [word_pattern(k) for k in params.get("keywords") or []]
        self.exclude = [word_pattern(k) for k in params.get("exclude_keywords") or []]
        days = params.get("max_age_days")
        self.oldest = datetime.now(timezone.utc) - timedelta(days=int(days)) if days else None

    def fresh(self, published_at: str | None) -> bool:
        return not (self.oldest and published_at and datetime.fromisoformat(published_at) < self.oldest)

    def accepts(self, text: str, published_at: str | None) -> bool:
        if not self.fresh(published_at):
            return False
        if self.require and not any(p.search(text) for p in self.require):
            return False
        return not any(p.search(text) for p in self.exclude)


def earliest(*dates: str | None) -> str | None:
    """Search engines sometimes date an old article by when they re-indexed it."""
    return min((d for d in dates if d), key=datetime.fromisoformat, default=None)


def _is_msn(host: str) -> bool:
    return host == "msn.com" or host.endswith(".msn.com")


class _Refused(Exception):
    """The site answered with a bot check instead of the article."""


def _rendered(http, url: str) -> str | None:
    """The page as a browser shows it, or None when no browser is available."""
    global _browser_ready
    if not _browser_ready:
        return None
    try:
        with _browser_slot:
            http.before_request(url)   # robots.txt and rate limit, as for any other request
            return browser.fetch_browser_html(url, user_agent=http.user_agent, timeout_ms=ARTICLE_TIMEOUT * 1000)
    except browser.BrowserUnavailable:
        log.info("Articles built with JavaScript are skipped: install the [browser] extra to read them")
        _browser_ready = False
    except ScraperError as e:          # RobotsDisallowed included
        log.info("Skipping article text from %s: %s", url, e)
    return None


def _page_article(http, url: str) -> Article:
    resp = http.get(url, timeout=ARTICLE_TIMEOUT, retry=False)
    if "html" not in resp.headers.get("Content-Type", "html"):
        return Article()
    html: bytes | str = resp.content
    if is_challenge(html):
        raise _Refused
    text = article_text(html)
    if not text and needs_browser(html):
        html = _rendered(http, url) or html
        if is_challenge(html):
            raise _Refused
        text = article_text(html)
    return Article(text[:MAX_ARTICLE_CHARS] if text else None, article_date(html))


def _msn_article(http, url: str) -> Article:
    """An MSN copy of an article, read through MSN's content API, else from the publisher's site."""
    m = _MSN_ARTICLE.match(url)
    if not m:
        return Article()
    resp = http.get(MSN_API.format(locale=m[1].lower(), id=m[2]), timeout=ARTICLE_TIMEOUT, retry=False)
    try:
        data = resp.json()
    except ValueError:
        return Article()
    if not isinstance(data, dict):
        return Article()
    original = data.get("sourceHref")
    if not (isinstance(original, str) and original.startswith(("http://", "https://"))
            and not _is_msn(urlsplit(original).netloc.lower())):
        original = None
    published = utc_iso(data.get("publishedDateTime"))
    body = data.get("body")
    text = article_text(body) if isinstance(body, str) and body else None
    if text:
        return Article(text[:MAX_ARTICLE_CHARS], published, original)
    if original:
        found = fetch_article(http, original)
        return Article(found.text, earliest(published, found.published_at), original)
    return Article(None, published)


def _block(host: str, why: str) -> None:
    log.info("%s refused us (%s); not asking again for %d days", host, why, BLOCK_DAYS)
    with _lock:
        _blocked[host] = datetime.now(timezone.utc).date().isoformat()


def _refusing_host(host: str, url: str | None) -> str:
    """The site to block when a link to ``host`` ended in a refusal at ``url``: a site that only
    redirected us to the one refusing is not blocked. MSN is asked through its API's address."""
    final = urlsplit(url or "").netloc.lower()
    same = final.removeprefix("www.") == host.removeprefix("www.")
    return host if not final or same or _is_msn(host) else final


def fetch_article(http, url: str | None) -> Article:
    """The article's text and date. Never raises: a news item without its text is still useful."""
    if not url or not url.startswith(("http://", "https://")):
        return Article()
    host = urlsplit(url).netloc.lower()
    with _lock:
        if url in _articles:
            return _articles[url]
        if host in _bad_hosts or host in _blocked:
            return Article()
    article = Article()
    try:
        article = _msn_article(http, url) if _is_msn(host) else _page_article(http, url)
    except SiteRefused as e:
        _block(_refusing_host(host, e.url), "robots.txt answered 401/403")
    except RobotsDisallowed:
        pass
    except _Refused:
        _block(host, "a bot check")
    except requests.HTTPError as e:
        status = e.response.status_code if e.response is not None else None
        if status in (401, 403):
            _block(_refusing_host(host, e.response.url), f"HTTP {status}")
        elif status == 429:
            with _lock:
                _bad_hosts.add(host)
    except requests.RequestException as e:
        log.info("Skipping article text from %s: %s", host, type(e).__name__)
        with _lock:
            _bad_hosts.add(host)
    with _lock:
        _articles[url] = article
    return article


def fetch_articles(http, urls: Iterable[str | None]) -> dict[str, Article]:
    """fetch_article for many links at once: {url: Article}. Waiting for slow sites is what
    takes the time, so several are read in parallel; each site keeps its own rate limit."""
    todo = list(dict.fromkeys(u for u in urls if u))
    if len(todo) <= 1:
        return {u: fetch_article(http, u) for u in todo}
    with ThreadPoolExecutor(max_workers=min(ARTICLE_WORKERS, len(todo)),
                            thread_name_prefix="article") as pool:
        return dict(zip(todo, pool.map(lambda u: fetch_article(http, u), todo), strict=True))
