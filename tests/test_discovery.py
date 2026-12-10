"""Offline tests for price history (Internet Archive) and new-page discovery (sitemaps)."""

import gzip
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import requests
from wayback.exceptions import MementoPlaybackError, WaybackException

from ci_scraper.connectors import web_archive
from ci_scraper.connectors.sitemap import page_kind
from ci_scraper.content import price_mentions
from ci_scraper.errors import RobotsDisallowed

from test_pipeline import FakeHttp, Resp, cfg, make

FILLER = "Plans for every home, with channels, support and installation included. " * 5
COMP = [{"id": "rival", "name": "Rival", "website": "https://www.rival.example",
         "pricing_urls": ["https://www.rival.example/pricing"]}]


class Http(FakeHttp):
    def before_request(self, url):
        pass


# ---- price history ---------------------------------------------------------------------

class Archive:
    """A fake Internet Archive: {date: page html, or the exception opening it raises}."""

    def __init__(self, copies):
        self.copies, self.opened = copies, []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def search(self, url, from_date, filter_field):
        for day in self.copies:
            ts = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
            if ts >= from_date:
                yield SimpleNamespace(timestamp=ts, day=day, view_url=f"https://web.archive.org/web/{day}/{url}")

    def get_memento(self, copy, exact):
        self.opened.append(copy.day)
        page = self.copies[copy.day]
        if isinstance(page, Exception):
            raise page
        return SimpleNamespace(content=f"<body>{FILLER}{page}</body>".encode())


def history(monkeypatch, copies, state=None):
    archive = Archive(copies)
    monkeypatch.setattr(web_archive, "archive_client", lambda *_: archive)
    c = cfg(competitors=COMP, auto_sources={"price_history_years": 100})
    conn = make(c, "price_history_rival", Http(None), state)
    return conn, list(conn.fetch()), archive


def test_one_priced_copy_per_month_and_same_prices_share_a_hash(monkeypatch):
    conn, out, archive = history(monkeypatch, {
        "2025-01-03": "Basic ₹199", "2025-01-20": "Basic ₹1", "2025-02-02": "Basic ₹ 199.00 now in HD",
        "2025-03-01": "No prices today", "2025-04-01": MementoPlaybackError("damaged"), "2025-05-01": "Basic ₹249"})
    assert [r.record_key[-7:] for r in out] == ["2025-01", "2025-02", "2025-05"]
    assert out[0].payload["text_hash"] == out[1].payload["text_hash"] != out[2].payload["text_hash"]
    assert "2025-01-20" not in archive.opened
    assert conn.new_state["last"].startswith("2025-05-01")


def test_history_continues_after_an_outage(monkeypatch):
    copies = {"2025-01-03": "₹199", "2025-02-03": WaybackException("down"), "2025-03-03": "₹299"}
    conn, out, _ = history(monkeypatch, copies)
    assert len(out) == 1 and "will continue next run" in conn.warnings[0]
    copies["2025-02-03"] = "₹249"
    _, out, archive = history(monkeypatch, copies, conn.new_state)
    assert archive.opened == ["2025-02-03", "2025-03-03"] and len(out) == 2


def test_page_the_site_disallows_is_not_read_from_the_archive():
    class Disallowed(Http):
        def before_request(self, url):
            raise RobotsDisallowed(url)
    with pytest.raises(RobotsDisallowed):
        list(make(cfg(competitors=COMP, auto_sources={}), "price_history_rival", Disallowed(None)).fetch())


def test_price_mentions_ignore_formatting():
    assert price_mentions("Rs. 1,499/month, ₹ 499.00, 20 EUR and $14.50. Call 12345") == \
        ["$14.50", "20EUR", "RS.1,499", "₹499"]


# ---- new pages -------------------------------------------------------------------------

def site(urls, robots=b"Sitemap: https://www.rival.example/index.xml", index=None, pages=None):
    """Fake website with a sitemap index pointing at one gzipped sitemap."""
    def get(url):
        if url.endswith("robots.txt"):
            return Resp(robots)
        if url.endswith("index.xml"):
            return Resp(index or b"<sitemapindex><sitemap><loc>https://www.rival.example/a.xml.gz</loc></sitemap></sitemapindex>")
        if url.endswith("a.xml.gz"):
            r = Resp()
            body = "<urlset>" + "".join(f"<url><loc>{u}</loc></url>" for u in urls) + "</urlset>"
            r.content = gzip.compress(body.encode())
            return r
        if pages and url in pages:
            return Resp(pages[url])
        raise requests.HTTPError("404")
    return Http(get)


BASE = "https://www.rival.example"


def new_pages(http, state=None, **auto):
    conn = make(cfg(competitors=COMP, auto_sources=auto), "new_pages_rival", http, state)
    return conn, list(conn.fetch())


def test_first_run_is_a_baseline_then_only_new_pages_are_reported():
    old = [f"{BASE}/pricing", f"{BASE}/de/pricing", f"{BASE}/blog/new-pricing-plans", f"{BASE}/about",
           "https://other.example/pricing"]
    conn, out = new_pages(site(old))
    assert [(r.url, r.payload["is_new"]) for r in out] == [(f"{BASE}/pricing", False)]

    offer = f"{BASE}/offers/diwali"
    page = f"<title>Diwali offer</title><body>{FILLER}</body>".encode()
    conn, out = new_pages(site([*old, offer, f"{BASE}/fr/pricing"], pages={offer: page}), conn.new_state)
    assert [(r.url, r.payload["kind"], r.payload["is_new"], r.payload["title"]) for r in out] == \
        [(offer, "offer", True, "Diwali offer")]
    assert new_pages(site([*old, offer]), conn.new_state)[1] == []


def test_reorganised_site_is_not_a_wave_of_launches():
    conn, _ = new_pages(site([f"{BASE}/pricing"]))
    conn, out = new_pages(site([f"{BASE}/products/{i}" for i in range(80)]), conn.new_state)
    assert len(out) == 80 and not any(r.payload["is_new"] for r in out)
    assert "reorganised" in conn.warnings[0]


def test_unreadable_sitemap_keeps_state_and_is_not_new_later():
    index = (b"<sitemapindex><sitemap><loc>https://www.rival.example/a.xml.gz</loc></sitemap>"
             b"<sitemap><loc>https://www.rival.example/down.xml</loc></sitemap></sitemapindex>")
    conn, _ = new_pages(site([f"{BASE}/pricing"], index=index))
    assert conn.new_state["unread"] == ["https://www.rival.example/down.xml"]

    back = site([f"{BASE}/pricing"], index=index,
                pages={f"{BASE}/down.xml": f"<urlset><url><loc>{BASE}/plans</loc></url></urlset>".encode()})
    _, out = new_pages(back, conn.new_state)
    assert [(r.url, r.payload["is_new"]) for r in out] == [(f"{BASE}/plans", False)]

    conn, out = new_pages(site([]), {"seen": ["x"]})
    assert out == [] and conn.fetched == 0 and conn.new_state == {"seen": ["x"]}


def test_industry_words_and_locales():
    assert page_kind("https://bank.example/personal/loans") is None
    assert page_kind("https://bank.example/personal/loans", {"loans"}) == "product"
    assert page_kind("https://x.example/planet/earth") is None
    http = site([f"{BASE}/ai/features", f"{BASE}/features"])
    assert len(new_pages(http)[1]) == 2          # /ai/ is a product area, not a language


def test_a_sitemap_too_large_to_read_is_skipped_and_reported(monkeypatch):
    from ci_scraper.connectors import sitemap

    monkeypatch.setattr(sitemap, "MAX_SITEMAP_BYTES", 400)
    big = [f"{BASE}/pricing/{i}" for i in range(50)]
    conn, out = new_pages(site(big))            # the gzipped sitemap unpacks to more than 400 bytes
    assert out == [] and conn.fetched == 0 and conn.new_state == {}     # state kept for the next run
    assert conn.warnings == [f"skipped {BASE}/a.xml.gz: {BASE}/a.xml.gz unpacks to more than 0.0004 MB"]

    index = (b"<sitemapindex><sitemap><loc>https://www.rival.example/huge.xml</loc></sitemap>"
             b"<sitemap><loc>https://www.rival.example/a.xml.gz</loc></sitemap></sitemapindex>")
    huge = ("<urlset>" + "".join(f"<url><loc>{u}</loc></url>" for u in big) + "</urlset>").encode()
    conn, out = new_pages(site([f"{BASE}/plans"], index=index, pages={f"{BASE}/huge.xml": huge}))
    assert [r.url for r in out] == [f"{BASE}/plans"]    # the other sitemaps are still read
    assert conn.new_state["unread"] == [f"{BASE}/huge.xml"]
    assert any(w.startswith(f"skipped {BASE}/huge.xml") for w in conn.warnings)
