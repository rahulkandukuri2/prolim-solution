"""New pricing, offer and product pages, found in the sitemap a site publishes for search engines."""

from __future__ import annotations

import gzip
import hashlib
import html
import io
import re
from typing import Iterator
from urllib.parse import unquote, urljoin, urlsplit

import requests
from protego import Protego

from ci_scraper.connectors.base import Connector
from ci_scraper.connectors.web_page import Page
from ci_scraper.content import is_block_page
from ci_scraper.errors import ResponseTooLarge, RobotsDisallowed
from ci_scraper.models import Record
from ci_scraper.registry import register

MAX_SITEMAPS = 150
MAX_SITEMAP_BYTES = 60_000_000      # the sitemap standard allows 50 MB
MAX_FIRST_RUN_RECORDS = 2000
MAX_PAGES_READ = 25                 # new pages whose text is also fetched, per run
MAX_TEXT = 3000

KINDS = {
    "pricing": {"price", "prices", "pricing", "plan", "plans", "pack", "packs", "package", "packages",
                "tariff", "tariffs", "subscription", "subscriptions", "recharge", "fees"},
    "offer": {"offer", "offers", "deals", "promo", "promotion", "promotions", "discount",
              "discounts", "coupon", "coupons", "sale"},
    "product": {"product", "products", "feature", "features", "solution", "solutions", "service", "services"},
}
# Articles and help pages mention plans and products without being about a new one.
IGNORED = {"blog", "blogs", "news", "newsroom", "press", "article", "articles", "help", "support", "faq", "faqs",
           "docs", "documentation", "knowledge", "community", "forum", "legal", "privacy", "terms", "careers",
           "jobs", "author", "authors", "tag", "tags", "academy", "learn", "glossary", "events", "webinars", "kb",
           "guide", "guides", "playbook", "resources"}
_LOC = re.compile(r"<loc>\s*(?:<!\[CDATA\[)?\s*(.*?)\s*(?:\]\]>)?\s*</loc>", re.S | re.I)
# "/en/", "/pt-br/", but not two-letter product areas such as "/ai/" or "/tv/".
_LOCALE = re.compile(r"^/(?!(?:ai|ev|hr|pr|qa|tv|ui|ux|vr)(?:/|$))[a-z]{2}(?:[-_][a-z]{2,4})?(?=/|$)", re.I)


def _words(url: str) -> set[str]:
    return set(re.split(r"[\W_]+", unquote(urlsplit(url).path).lower()))


def page_kind(url: str, extra_words: set[str] = frozenset()) -> str | None:
    """pricing | offer | product, judged by the words in the address; None for any other page."""
    words = _words(url)
    if words & IGNORED:
        return None
    return next((kind for kind, known in KINDS.items() if words & known),
                "product" if words & extra_words else None)


def _page_id(url: str) -> str:
    """Same for every language version of a page (/pricing, /en/pricing, /pt-br/pricing)."""
    parts = urlsplit(url)
    path = _LOCALE.sub("", parts.path).rstrip("/")
    return hashlib.sha256(f"{parts.netloc.lower()}{path}?{parts.query}".encode("utf-8")).hexdigest()[:12]


@register("sitemap")
class Sitemap(Connector):
    default_record_type = "site_page"
    required_params = ("url",)
    description = ("New pricing, offer and product pages on a site. params: url (the website), "
                   "words (more words that mark a product page), keywords (the address must contain one)")

    def _locale_rank(self, url: str) -> int:
        """0: no language or country in the address, 1: the client's own, 2: another one."""
        locale = _LOCALE.match(urlsplit(url).path)
        if not locale:
            return 0
        mine = {self.client.client.language.lower(), self.client.client.country.lower()}
        return 1 if set(re.split(r"[/_-]", locale.group().lower())) & mine else 2

    def _start(self) -> list[str]:
        root = urljoin(self.params["url"], "/")
        try:
            listed = list(Protego.parse(self.http.get(urljoin(root, "robots.txt")).text).sitemaps)
        except requests.HTTPError:
            listed = []
        return [urljoin(root, s) for s in listed] or [urljoin(root, "sitemap.xml")]

    def _read(self, url: str) -> str:
        content = self.http.get_bytes(url, MAX_SITEMAP_BYTES)
        if content[:2] == b"\x1f\x8b":
            content = gzip.GzipFile(fileobj=io.BytesIO(content)).read(MAX_SITEMAP_BYTES + 1)
            if len(content) > MAX_SITEMAP_BYTES:
                raise ResponseTooLarge(f"{url} unpacks to more than {MAX_SITEMAP_BYTES / 1e6:g} MB")
        return content.decode("utf-8", errors="replace")

    def _site_urls(self) -> tuple[dict[str, str], list[str]]:
        """{page url: the sitemap listing it}, and the sitemaps that could not be read."""
        queue, pages, unread, read = self._start(), {}, [], 0
        queued, disallowed = set(queue), None
        site = (urlsplit(self.params["url"]).hostname or "").lower().removeprefix("www.")
        while queue:
            sitemap = queue.pop(0)
            if read >= MAX_SITEMAPS:
                unread.append(sitemap)
                continue
            read += 1
            try:
                text = self._read(sitemap)
            except RobotsDisallowed as e:
                disallowed = e
                continue
            except ResponseTooLarge as e:
                unread.append(sitemap)
                self.warnings.append(f"skipped {sitemap}: {e}")
                continue
            except (requests.RequestException, OSError, EOFError) as e:
                unread.append(sitemap)
                self.warnings.append(f"could not read {sitemap}: {type(e).__name__}")
                continue
            urls = [urljoin(sitemap, html.unescape(u)) for u in _LOC.findall(text)]
            if "<sitemapindex" in text[:5000].lower():
                new = [u for u in dict.fromkeys(urls) if u not in queued and not _words(u) & IGNORED]
                new = [u for u in new if self._locale_rank(u) < 2] or new      # skip translations
                queued.update(new)
                queue.extend(new)
            else:
                for u in urls:
                    host = (urlsplit(u).hostname or "").lower()
                    if host == site or host.endswith(f".{site}"):
                        pages.setdefault(u, sitemap)
        if read >= MAX_SITEMAPS and unread:
            self.warnings.append(f"large site: read {MAX_SITEMAPS} of its sitemaps, {len(unread)} left out")
        if disallowed and not pages:
            raise disallowed
        return pages, unread

    def _details(self, url: str) -> dict[str, str | None]:
        try:
            page = Page(self.http.get(url, retry=False).content, None)
        except (requests.RequestException, RobotsDisallowed):
            return {}
        if is_block_page(page.text):
            return {}
        return {"title": page.title, "description": page.description, "text": page.text[:MAX_TEXT]}

    def fetch(self) -> Iterator[Record]:
        pages, unread = self._site_urls()
        self.fetched = len(pages)
        if not pages:
            return                           # state is kept, so the next run compares with the last good one
        extra = {str(w).lower() for w in self.params.get("words") or []}
        required = {str(w).lower() for w in self.params.get("keywords") or []}
        found: dict[str, tuple[str, str]] = {}
        # Of several language versions of a page, report the neutral one, else the client's own.
        for url in sorted(pages, key=lambda u: (self._locale_rank(u), len(u))):
            kind = page_kind(url, extra)
            if kind and (not required or _words(url) & required):
                found.setdefault(_page_id(url), (url, kind))

        known, first_run = set(self.state.get("seen", [])), "seen" not in self.state
        late = set(self.state.get("unread", []))       # sitemaps read for the first time now
        fresh = [i for i in found if i not in known]
        reorganised = not first_run and len(fresh) > max(50, len(known) / 5)
        if reorganised:
            self.warnings.append(f"{len(fresh)} unknown pages at once: the site was probably reorganised, "
                                 "so they are not reported as new")
        self.new_state = {"seen": sorted(known | set(found)), "unread": unread}
        if first_run and len(fresh) > MAX_FIRST_RUN_RECORDS:
            self.warnings.append(f"{len(fresh)} pages found; only the first {MAX_FIRST_RUN_RECORDS} were stored")
            fresh = fresh[:MAX_FIRST_RUN_RECORDS]

        read = 0
        for page_id in fresh:
            url, kind = found[page_id]
            is_new = not (first_run or reorganised or pages[url] in late)
            details = {}
            if is_new and read < MAX_PAGES_READ:
                read += 1
                details = self._details(url)
            yield self.record(url, {"kind": kind, "is_new": is_new, **details}, url=url)
