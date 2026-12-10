"""Keyword news search through the GDELT DOC 2.0 API (a public API for programmatic use)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterator

from ci_scraper.connectors.base import Connector
from ci_scraper.errors import ScraperError
from ci_scraper.models import Record
from ci_scraper.news import Article, NewsFilter, earliest, fetch_articles
from ci_scraper.registry import register

API_HOST = "api.gdeltproject.org"
API = f"https://{API_HOST}/api/v2/doc/doc"
MIN_INTERVAL_SECONDS = 6.0   # GDELT asks for at most one request every 5 seconds
MAX_SEEN = 2000


def _seen_date(value: str | None) -> str | None:
    try:
        return datetime.strptime(value or "", "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).isoformat()
    except ValueError:
        return None


@register("gdelt_news")
class GdeltNews(Connector):
    default_record_type = "news"
    required_params = ("query",)
    description = ("News by keyword. params: query, source_country, source_lang, timespan, max_records, "
                   "keywords, exclude_keywords, max_age_days, full_text, match (phrase | words)")

    def fetch(self) -> Iterator[Record]:
        keyword = str(self.params["query"]).strip()
        query = f'"{keyword}"' if " " in keyword and self.params.get("match") != "words" else keyword
        if self.params.get("source_country"):
            query += f" sourcecountry:{self.params['source_country']}"
        if self.params.get("source_lang"):
            query += f" sourcelang:{self.params['source_lang']}"
        # Only for GDELT itself: the articles found are on other sites, read at the usual rate.
        self.http.set_min_interval(API_HOST, MIN_INTERVAL_SECONDS)
        resp = self.http.get(API, params={
            "query": query,
            "mode": "artlist",
            "format": "json",
            "sort": "datedesc",
            "timespan": self.params.get("timespan", "7d"),
            "maxrecords": int(self.params.get("max_records", 50)),
        })
        try:
            articles = resp.json().get("articles", [])
        except ValueError:
            # GDELT reports query problems as plain text with HTTP 200.
            raise ScraperError(f"GDELT rejected the query {query!r}: {resp.text.strip()[:200]}") from None

        seen: list[str] = list(self.state.get("seen", []))
        seen_set = set(seen)
        new_keys: list[str] = []
        wanted = NewsFilter(self.params)
        self.fetched = len(articles)
        picked = []
        for a in articles:
            url = a.get("url")
            if not url or url in seen_set:
                continue
            published_at = _seen_date(a.get("seendate"))
            if not wanted.accepts(a.get("title") or "", published_at):
                continue
            seen_set.add(url)
            new_keys.append(url)
            picked.append((a, url, published_at))

        texts = fetch_articles(self.http, [url for _, url, _ in picked]) if self.params.get("full_text") else {}
        for a, url, published_at in picked:
            article = texts.get(url, Article())
            published_at = earliest(published_at, article.published_at)
            if not wanted.fresh(published_at):
                continue
            yield self.record(
                url,
                {
                    "keyword": keyword,
                    "title": a.get("title"),
                    "summary": None,
                    "link": url,
                    "published_at": published_at,
                    "publisher": a.get("domain"),
                    "language": a.get("language"),
                    "source_country": a.get("sourcecountry"),
                    "article_text": article.text,
                    "original_url": article.url,
                },
                url=url,
            )
        self.new_state = {"seen": (new_keys + seen)[:MAX_SEEN]}
