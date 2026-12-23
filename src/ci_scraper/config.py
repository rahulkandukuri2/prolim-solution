"""Client configuration: one YAML file per client, validated with pydantic."""

from __future__ import annotations

import hashlib
import logging
import os
import re
import unicodedata
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, ValidationError, model_validator

from ci_scraper.errors import ConfigError

log = logging.getLogger(__name__)

ID_PATTERN = r"^[a-z0-9_]+$"
MARKET = "market"  # pseudo-competitor for market-level sources (news, trends, regulators)
_ENV_REF = re.compile(r"\$\{([A-Za-z0-9_]+)(?::-([^}]*))?\}")


def slugify(text: str, *, empty: str = "x", symbols: str = "") -> str:
    """An id (ID_PATTERN) for ``text``. When letters of other scripts, or one of ``symbols``, are
    lost on the way, a short hash of the text is added, so different texts keep different ids."""
    text = unicodedata.normalize("NFC", text).strip().lower()
    slug = re.sub(r"[^a-z0-9]+", "_", text).strip("_") or empty
    if any((ch.isalnum() and not ch.isascii()) or ch in symbols for ch in text):
        slug += "_" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:6]
    return slug


def _slug(text: str) -> str:
    return slugify(text, symbols="+#")      # "C++" and "C#" are different searches


def _expand_env(value: Any) -> Any:
    """Replace ${VAR} / ${VAR:-default} in strings, recursively."""
    if isinstance(value, str):
        def repl(m: re.Match) -> str:
            name, default = m.group(1), m.group(2)
            resolved = os.environ.get(name, default)
            if resolved is None:
                log.warning("Environment variable %s is not set; using empty string", name)
                return ""
            return resolved

        return _ENV_REF.sub(repl, value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class OwnBrand(_Strict):
    """A brand of the client itself: named in dashboards and benchmarks, never scraped."""

    id: str = Field(pattern=ID_PATTERN)
    name: str


class ClientInfo(_Strict):
    id: str = Field(pattern=ID_PATTERN)
    name: str
    domain: str = ""            # free text, e.g. "dth_tv_india", "saas_crm"
    country: str = "us"         # ISO-2, default for store/news/trends connectors
    language: str = "en"
    currency: str | None = None # ISO-4217 hint, e.g. "USD", "INR"
    keywords: list[str] = []    # market-level keywords (industry, regulator, ...)
    exclude_keywords: list[str] = []  # drop market news containing any of these words
    own_brands: list[OwnBrand] = []   # the client's brands (ids as they appear in data)


class TaxonomyConfig(_Strict):
    """Per-client AI classification, aspect sentiment, and industry filter labels."""

    industry_context: str | None = None
    review_topics: list[str] = []
    review_aspects: list[str] = []
    news_topics: list[str] = []


class Defaults(_Strict):
    rate_limit_seconds: float = 2.0     # min seconds between requests to the same host
    timeout_seconds: float = 30.0
    retries: int = 3
    respect_robots: bool = True
    user_agent: str = "ci-scraper/0.1 (competitive-intelligence research)"
    frequency: str = "daily"            # default schedule tag for sources


class Competitor(_Strict):
    id: str = Field(pattern=ID_PATTERN)
    name: str
    is_client: bool = False             # true for the client's own brands
    group: str = "direct"               # direct | substitute | free_alternative | ...
    website: str | None = None
    aliases: list[str] = []
    keywords: list[str] = []            # search terms; defaults to [name] when empty
    require_keywords: list[str] = []    # for ambiguous names: news must also contain one of these words
    exclude_keywords: list[str] = []    # drop news containing any of these words
    apps: dict[str, str] = {}           # {"google_play": "<package>", "app_store": "<numeric id>"}
    search_term: str | None = None      # Google Trends term; defaults to keywords[0] or name
    pricing_urls: list[str] = []        # pricing/product pages auto-tracked when auto_sources.pricing_pages=true
    pricing_render: str = "auto"        # auto | http | browser (Playwright)
    site_keywords: list[str] = []       # new-page search: the address must contain one of these words
    review_keywords: list[str] = []     # app sells more than this market: keep only reviews naming one of these

    @property
    def trends_term(self) -> str:
        return self.search_term or (self.keywords[0] if self.keywords else self.name)


class AutoSources(_Strict):
    """Generate sources from each competitor's keywords and app ids."""

    news: bool = True                   # one news-search source per keyword
    news_provider: str = "bing_news"    # bing_news | gdelt_news
    news_frequency: str = "daily"
    news_max_items: int = 50
    news_max_age_days: int | None = 90  # ignore older articles
    news_full_text: bool = True         # also fetch each new article's text (where robots.txt allows)
    news_timespan: str = "7d"
    news_source_country: str | None = None   # gdelt_news only: country name, e.g. "india"
    news_source_lang: str | None = None      # gdelt_news only: e.g. "english"
    store_reviews: bool = True          # Play reviews for every app id listed (App Store: below)
    # App Store reviews too. Off: Apple's robots.txt disallows the reviews feed, so with
    # respect_robots on the source is skipped (and flagged) on every run.
    app_store_reviews: bool = False
    review_languages: list[str] = []    # extra Play review languages besides client.language, e.g. [hi, ta]
    store_stats: bool = True            # daily listing snapshot, both stores
    reviews_frequency: str = "daily"
    review_count: int = 200             # Play page size (or fixed batch when review_days is unset)
    review_days: int | None = None      # look-back window, e.g. 183 = 6 months; backfilled on first run
    review_max: int = 20000             # safety cap on Play reviews per app per run
    app_store_pages: int = 2            # ignored when review_days is set (all 10 feed pages are used)
    pricing_pages: bool = True          # track competitors[].pricing_urls automatically
    pricing_frequency: str = "daily"
    price_history: bool = True          # past prices of every pricing_urls page (Internet Archive)
    price_history_years: float = 3
    new_pages: bool = True              # watch each competitor's sitemap for new pricing/offer/product pages
    new_pages_words: list[str] = []     # industry words that mark a product page, e.g. [loans, cards]
    search_trends: bool = False         # one Google Trends source comparing all competitors
    trends_geo: str | None = None       # ISO country, e.g. "IN"; defaults to client.country
    trends_timeframe: str = "today 3-m" # pytrends timeframe; daily points up to ~9 months
    trends_frequency: str = "weekly"


class SourceConfig(_Strict):
    id: str = Field(pattern=ID_PATTERN)
    type: str                           # connector type (see `ci-scraper connectors`)
    competitor: str = MARKET
    record_type: str | None = None      # override the connector default
    enabled: bool = True
    frequency: str | None = None        # daily | weekly | monthly | any tag you like
    rate_limit_seconds: float | None = None
    timeout_seconds: float | None = None   # for slow sites; overrides defaults.timeout_seconds
    respect_robots: bool | None = None
    params: dict[str, Any] = {}


class ClientConfig(_Strict):
    client: ClientInfo
    defaults: Defaults = Defaults()
    taxonomy: TaxonomyConfig = TaxonomyConfig()
    plugins: list[str] = []             # extra python modules that register connectors
    competitors: list[Competitor]
    auto_sources: AutoSources | None = None
    sources: list[SourceConfig] = []    # extra hand-written sources (web pages, feeds, ...)
    _manual_sources: list[SourceConfig] = PrivateAttr(default_factory=list)

    def _generated_sources(self) -> list[SourceConfig]:
        a = self.auto_sources
        if a is None:
            return []
        out: list[SourceConfig] = []

        def news(owner: str, keyword: str, require: list[str], exclude: list[str]) -> None:
            if a.news_provider == "gdelt_news":
                params = {
                    "query": keyword, "max_records": a.news_max_items,
                    "timespan": a.news_timespan, "source_country": a.news_source_country,
                    "source_lang": a.news_source_lang,
                }
            else:
                params = {"query": keyword, "max_items": a.news_max_items}
            params |= {"max_age_days": a.news_max_age_days, "full_text": a.news_full_text or None,
                       "match": "words" if owner == MARKET else None,   # topics, not names
                       "keywords": require or None, "exclude_keywords": exclude or None}
            out.append(SourceConfig(
                id=f"news_{owner}_{_slug(keyword)}", type=a.news_provider, competitor=owner,
                frequency=a.news_frequency,
                params={k: v for k, v in params.items() if v is not None},
            ))

        if a.news:
            for kw in self.client.keywords:
                news(MARKET, kw, [], self.client.exclude_keywords)
        for c in self.competitors:
            if a.news:
                for kw in c.keywords or [c.name]:
                    news(c.id, kw, c.require_keywords, c.exclude_keywords)
            play, ios = c.apps.get("google_play"), c.apps.get("app_store")
            if a.store_reviews and play:
                # Play returns reviews of one language at a time, so each language is a source.
                extra = [lang for lang in a.review_languages if lang.lower() != self.client.language.lower()]
                for lang in [None, *extra]:
                    out.append(SourceConfig(
                        id=f"play_reviews_{c.id}" + (f"_{_slug(lang)}" if lang else ""),
                        type="google_play_reviews", competitor=c.id, frequency=a.reviews_frequency,
                        params={"app_id": play, "count": a.review_count}
                        | ({"language": lang} if lang else {})
                        | ({"days": a.review_days, "max_reviews": a.review_max} if a.review_days else {})
                        | ({"keywords": c.review_keywords} if c.review_keywords else {}),
                    ))
            if a.store_stats and play:
                out.append(SourceConfig(
                    id=f"play_app_{c.id}", type="google_play_app", competitor=c.id,
                    frequency=a.reviews_frequency, params={"app_id": play},
                ))
            if a.store_stats and ios:
                out.append(SourceConfig(
                    id=f"ios_app_{c.id}", type="app_store_app", competitor=c.id,
                    frequency=a.reviews_frequency, params={"app_id": ios},
                ))
            if a.store_reviews and a.app_store_reviews and ios:
                out.append(SourceConfig(
                    id=f"ios_reviews_{c.id}", type="app_store_reviews", competitor=c.id,
                    frequency=a.reviews_frequency,
                    params=({"app_id": ios, "days": a.review_days} if a.review_days
                            else {"app_id": ios, "pages": a.app_store_pages})
                    | ({"keywords": c.review_keywords} if c.review_keywords else {}),
                ))
            if a.pricing_pages and c.pricing_urls:
                for idx, url in enumerate(c.pricing_urls, start=1):
                    sid = f"web_{c.id}_pricing" if len(c.pricing_urls) == 1 else f"web_{c.id}_pricing_{idx}"
                    params = {"url": url}
                    if c.pricing_render != "auto":
                        params["render"] = c.pricing_render
                    out.append(SourceConfig(
                        id=sid, type="web_page", competitor=c.id,
                        frequency=a.pricing_frequency, params=params,
                    ))
            if a.price_history:
                for idx, url in enumerate(c.pricing_urls, start=1):
                    out.append(SourceConfig(
                        id=f"price_history_{c.id}" + (f"_{idx}" if len(c.pricing_urls) > 1 else ""),
                        type="web_archive", competitor=c.id, frequency="weekly",
                        params={"url": url, "years": a.price_history_years},
                    ))
            site = c.website or next(iter(c.pricing_urls), None)
            if a.new_pages and site:
                params = {"url": site, "words": a.new_pages_words or None, "keywords": c.site_keywords or None}
                out.append(SourceConfig(
                    id=f"new_pages_{c.id}", type="sitemap", competitor=c.id, frequency="weekly",
                    params={k: v for k, v in params.items() if v is not None},
                ))
        if a.search_trends and self.competitors:
            # One comparison across all competitors, so interest is on a common scale.
            out.append(SourceConfig(
                id="trends_search", type="google_trends", competitor=MARKET,
                frequency=a.trends_frequency,
                params={
                    "terms": {c.id: c.trends_term for c in self.competitors},
                    "geo": (a.trends_geo or self.client.country).upper(),
                    "timeframe": a.trends_timeframe,
                    "language": self.client.language,
                },
            ))
        return out

    @model_validator(mode="after")
    def _check_refs(self) -> "ClientConfig":
        comp_ids = [c.id for c in self.competitors]
        for c in self.competitors:
            unknown_stores = set(c.apps) - {"google_play", "app_store"}
            if unknown_stores:
                raise ValueError(f"competitor '{c.id}': unknown app stores {sorted(unknown_stores)}")
            if c.pricing_render not in {"auto", "http", "browser"}:
                raise ValueError(f"competitor '{c.id}': pricing_render must be 'auto', 'http' or 'browser'")
        self._manual_sources = list(self.sources)
        self.sources = self._generated_sources() + list(self.sources)
        if not self.sources:
            raise ValueError("no sources: set auto_sources and/or list sources")
        if len(comp_ids) != len(set(comp_ids)):
            raise ValueError("competitor ids must be unique")
        src_ids = [s.id for s in self.sources]
        dupes = {s for s in src_ids if src_ids.count(s) > 1}
        if dupes:
            raise ValueError(f"duplicate source ids: {sorted(dupes)}")
        known = set(comp_ids) | {MARKET}
        for s in self.sources:
            if s.competitor not in known:
                raise ValueError(
                    f"source '{s.id}' references unknown competitor '{s.competitor}'"
                )
            if s.frequency is None:
                s.frequency = self.defaults.frequency
        return self

    @property
    def manual_sources(self) -> list[SourceConfig]:
        """Only the explicitly configured sources (excluding auto-generated ones)."""
        return list(self._manual_sources)

    def competitor(self, competitor_id: str) -> Competitor | None:
        return next((c for c in self.competitors if c.id == competitor_id), None)


def load_config(path: str | Path) -> ClientConfig:
    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"Config file not found: {path}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except yaml.YAMLError as e:
        raise ConfigError(f"{path}: invalid YAML: {e}") from e
    try:
        return ClientConfig.model_validate(_expand_env(raw))
    except ValidationError as e:
        raise ConfigError(f"{path}: invalid config:\n{e}") from e


def client_config_paths(configs_dir: str | Path) -> list[Path]:
    """All client configs in a directory (files starting with '_' are templates)."""
    d = Path(configs_dir)
    if not d.is_dir():
        raise ConfigError(f"Configs directory not found: {d.resolve()}")
    return sorted(p for p in d.glob("*.y*ml") if not p.name.startswith("_"))


def find_client_config(client_id: str, configs_dir: str | Path) -> Path:
    for p in client_config_paths(configs_dir):
        if p.stem == client_id:
            return p
    raise ConfigError(f"No config for client '{client_id}' in {Path(configs_dir).resolve()}")
