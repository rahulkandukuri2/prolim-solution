"""Keyword-driven Python builder for generalized, multi-client onboarding."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping, Sequence

import yaml

from ci_scraper.config import (
    AutoSources,
    ClientConfig,
    ClientInfo,
    Competitor,
    Defaults,
    OwnBrand,
    SourceConfig,
    TaxonomyConfig,
    slugify,
)
from ci_scraper.errors import ConfigError

DEFAULT_REVIEW_TOPICS = [
    "pricing",
    "billing and payments",
    "customer service",
    "app or website experience",
    "product quality",
    "delivery or onboarding",
    "offers and plans",
    "other",
]

DEFAULT_REVIEW_ASPECTS = [
    "price",
    "customer service",
    "app",
    "product quality",
]

DEFAULT_NEWS_TOPICS = [
    "product launch",
    "pricing and offers",
    "customer numbers",
    "financial results",
    "partnership",
    "regulation",
    "leadership",
    "technology",
    "legal",
    "other",
]


def slugify_id(text: str) -> str:
    """Convert arbitrary display text to a valid lowercase identifier (`^[a-z0-9_]+$`)."""
    return slugify(text, empty="item")


def _normalize_competitors(
    competitors: Mapping[str, Sequence[str] | Mapping[str, Any]] | Sequence[str | Mapping[str, Any]],
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if isinstance(competitors, Mapping):
        for key, spec in competitors.items():
            if isinstance(spec, Mapping):
                name = str(spec.get("name") or key)
                cid = str(spec.get("id") or slugify_id(key))
                item = dict(spec)
                item["id"] = cid
                item["name"] = name
                item.setdefault("keywords", [name])
                out.append(item)
            else:
                kws = [str(k).strip() for k in spec if str(k).strip()]
                out.append({
                    "id": slugify_id(key),
                    "name": key,
                    "keywords": kws or [key],
                })
        return out

    for entry in competitors:
        if isinstance(entry, str):
            name = entry.strip()
            out.append({"id": slugify_id(name), "name": name, "keywords": [name]})
        else:
            item = dict(entry)
            name = str(item.get("name") or item.get("id") or "").strip()
            if not name:
                raise ConfigError("Each competitor entry requires a 'name' or 'id'")
            item["id"] = str(item.get("id") or slugify_id(name))
            item["name"] = name
            item.setdefault("keywords", [name])
            out.append(item)
    return out


def parse_competitor_spec(raw: str) -> dict[str, Any]:
    """Parse CLI `--competitor 'Name:kw1,kw2|https://pricing.url'` into a Competitor dict."""
    main_part, _, url_part = raw.partition("|")
    name_part, has_colon, kw_part = main_part.partition(":")
    name = name_part.strip()
    if not name:
        raise ConfigError(f"Invalid competitor specification: {raw!r}")
    keywords = (
        [k.strip() for k in kw_part.split(",") if k.strip()]
        if has_colon
        else [name]
    )
    pricing_urls = [u.strip() for u in url_part.split(",") if u.strip()] if url_part.strip() else []
    return {
        "id": slugify_id(name),
        "name": name,
        "keywords": keywords or [name],
        "pricing_urls": pricing_urls,
    }


def build_client_config(
    *,
    client_id: str | None = None,
    client_name: str,
    domain: str = "",
    country: str = "us",
    language: str = "en",
    currency: str | None = None,
    market_keywords: Sequence[str] = (),
    own_brands: Sequence[str | Mapping[str, str]] = (),
    competitors: Mapping[str, Sequence[str] | Mapping[str, Any]] | Sequence[str | Mapping[str, Any]],
    industry_context: str | None = None,
    review_topics: Sequence[str] | None = None,
    review_aspects: Sequence[str] | None = None,
    news_topics: Sequence[str] | None = None,
    news_provider: str = "bing_news",
    search_trends: bool = True,
    trends_timeframe: str = "today 3-m",
    extra_sources: Sequence[Mapping[str, Any]] = (),
) -> ClientConfig:
    """Build a validated `ClientConfig` purely from keywords, competitors, and optional taxonomy."""
    cid = slugify_id(client_id or client_name)
    brands: list[dict[str, str]] = []
    for b in own_brands:
        if isinstance(b, str):
            brands.append({"id": slugify_id(b), "name": b})
        else:
            brands.append({"id": str(b["id"]), "name": str(b["name"])})

    payload: dict[str, Any] = {
        "client": ClientInfo(
            id=cid,
            name=client_name,
            domain=domain,
            country=country.lower(),
            language=language.lower(),
            currency=currency.upper() if currency else None,
            keywords=[k.strip() for k in market_keywords if k.strip()],
            own_brands=[OwnBrand.model_validate(b) for b in brands],
        ).model_dump(exclude_none=True),
        "defaults": Defaults().model_dump(),
        "taxonomy": TaxonomyConfig(
            industry_context=industry_context or (domain.replace("_", " ").strip() or None),
            review_topics=list(review_topics) if review_topics is not None else list(DEFAULT_REVIEW_TOPICS),
            review_aspects=list(review_aspects) if review_aspects is not None else list(DEFAULT_REVIEW_ASPECTS),
            news_topics=list(news_topics) if news_topics is not None else list(DEFAULT_NEWS_TOPICS),
        ).model_dump(exclude_none=True),
        "competitors": [
            Competitor.model_validate(c).model_dump(exclude_defaults=True) | {"id": c["id"], "name": c["name"]}
            for c in _normalize_competitors(competitors)
        ],
        "auto_sources": AutoSources(
            news_provider=news_provider,
            search_trends=search_trends,
            trends_timeframe=trends_timeframe,
        ).model_dump(exclude_none=True),
        "sources": [SourceConfig.model_validate(s).model_dump(exclude_none=True) for s in extra_sources],
    }
    return ClientConfig.model_validate(payload)


def config_to_dict(cfg: ClientConfig) -> dict[str, Any]:
    """Serialize a `ClientConfig` back to clean YAML-ready dict without duplicating auto-sources."""
    data: dict[str, Any] = {
        "client": cfg.client.model_dump(exclude_defaults=True) | {
            "id": cfg.client.id,
            "name": cfg.client.name,
            "country": cfg.client.country,
            "language": cfg.client.language,
        },
        "defaults": cfg.defaults.model_dump(exclude_defaults=True),
        "taxonomy": cfg.taxonomy.model_dump(exclude_defaults=True, exclude_none=True),
        "competitors": [
            c.model_dump(exclude_defaults=True) | {"id": c.id, "name": c.name}
            for c in cfg.competitors
        ],
    }
    if cfg.plugins:
        data["plugins"] = list(cfg.plugins)
    if cfg.auto_sources is not None:
        data["auto_sources"] = cfg.auto_sources.model_dump(exclude_none=True)
    if cfg.manual_sources:
        data["sources"] = [
            s.model_dump(exclude_defaults=True) | {"id": s.id, "type": s.type}
            for s in cfg.manual_sources
        ]
    return {k: v for k, v in data.items() if v != {} and v is not None}


def write_client_config(
    cfg: ClientConfig,
    configs_dir: str | Path = "configs/clients",
    *,
    overwrite: bool = False,
) -> Path:
    """Write `cfg` to `<configs_dir>/<client.id>.yaml` and return its path."""
    target_dir = Path(configs_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    out_path = target_dir / f"{cfg.client.id}.yaml"
    if out_path.exists() and not overwrite:
        raise ConfigError(f"Client config already exists: {out_path} (pass overwrite=True / --overwrite)")
    rendered = yaml.safe_dump(config_to_dict(cfg), sort_keys=False, allow_unicode=True)
    out_path.write_text(rendered, encoding="utf-8")
    return out_path
