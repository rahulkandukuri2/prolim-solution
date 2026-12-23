"""Tests for keyword-driven client builder, taxonomy sync, pipeline CLI, and currency helpers."""

import json

import pytest

from ci_logic import currency_symbol
from ci_scraper import cli
from ci_scraper.builder import build_client_config, parse_competitor_spec, write_client_config
from ci_scraper.config import load_config
from ci_scraper.sinks.snowflake import sync_taxonomy


def test_build_and_roundtrip_client_config(tmp_path):
    cfg = build_client_config(
        client_name="Acme Cloud",
        domain="cloud_hosting",
        country="us",
        currency="usd",
        market_keywords=["cloud infrastructure", "managed kubernetes"],
        own_brands=["Acme Cloud"],
        competitors={
            "DigitalOcean": {
                "keywords": ["DigitalOcean", "DO App Platform"],
                "pricing_urls": ["https://www.digitalocean.com/pricing"],
                "pricing_render": "browser",
            },
            "Linode": ["Linode", "Akamai Cloud"],
        },
        search_trends=True,
    )

    assert cfg.client.id == "acme_cloud"
    assert cfg.client.currency == "USD"
    assert cfg.taxonomy.industry_context == "cloud hosting"
    ids = {s.id for s in cfg.sources}
    assert "news_market_cloud_infrastructure" in ids
    assert "news_digitalocean_do_app_platform" in ids
    assert "web_digitalocean_pricing" in ids
    assert "trends_search" in ids

    pricing_src = next(s for s in cfg.sources if s.id == "web_digitalocean_pricing")
    assert pricing_src.params["render"] == "browser"

    out = write_client_config(cfg, tmp_path)
    reloaded = load_config(out)
    assert reloaded.client.id == "acme_cloud"
    assert [s.id for s in reloaded.sources] == [s.id for s in cfg.sources]
    assert reloaded.manual_sources == []


def test_ids_stay_apart_for_other_scripts_and_symbols():
    from ci_scraper.builder import slugify_id
    from ci_scraper.config import _slug

    assert _slug("Jio set-top box") == "jio_set_top_box"           # plain keywords keep their ids
    assert _slug("AT&T") == "at_t" and slugify_id("Yahoo!") == "yahoo"
    assert len({_slug(k) for k in ("डीटीएच", "टाटा प्ले", "テレビ", "C++", "C#", "C")}) == 6
    assert slugify_id("टाटा प्ले") != slugify_id("सन डायरेक्ट")

    cfg = build_client_config(client_name="टीवी", language="hi", country="in", market_keywords=["डीटीएच", "केबल टीवी"],
                              competitors=["टाटा प्ले", "सन डायरेक्ट"], search_trends=False)
    ids = [s.id for s in cfg.sources]
    assert len(ids) == len(set(ids)) == 4


def test_parse_competitor_spec_and_reject_bad_render():
    spec = parse_competitor_spec("HubSpot:HubSpot CRM,Sales Hub|https://hubspot.com/pricing")
    assert spec == {
        "id": "hubspot",
        "name": "HubSpot",
        "keywords": ["HubSpot CRM", "Sales Hub"],
        "pricing_urls": ["https://hubspot.com/pricing"],
    }

    with pytest.raises(ValueError, match="pricing_render"):
        build_client_config(
            client_name="Test",
            competitors={"Rival": {"pricing_render": "invalid"}},
        )


def test_sync_taxonomy_upserts_configured_labels():
    calls = []

    class Cur:
        def execute(self, sql, params=None):
            calls.append((sql.strip(), params))

        def close(self):
            pass

    class Conn:
        def cursor(self):
            return Cur()

    cfg = build_client_config(
        client_name="Acme",
        domain="b2b_saas",
        competitors=["Rival"],
        review_topics=["pricing", "support"],
        review_aspects=["price", "support"],
        news_topics=["product launch"],
    )
    count = sync_taxonomy(Conn(), cfg)
    assert count == 4
    assert all(sql.startswith("MERGE INTO ENRICHED.TAXONOMY") for sql, _ in calls)
    kinds = {(p[1], p[2]): json.loads(p[3]) for _, p in calls}
    assert kinds[("review", "topics")] == ["pricing", "support"]
    assert kinds[("news", "context")] == ["b2b saas"]

    plain = load_config("configs/clients/dishtv.yaml")
    assert sync_taxonomy(Conn(), plain) == 0


def test_cli_init_client_and_pipeline(tmp_path, monkeypatch, capsys):
    configs_dir = tmp_path / "configs"
    out_dir = tmp_path / "out"
    state_dir = tmp_path / "state"
    checks_dir = tmp_path / "checks"
    checks_dir.mkdir()
    (checks_dir / "ok_check.sql").write_text(
        "-- severity: error\n-- description: dummy\nSELECT 1 WHERE 1=0\n",
        encoding="utf-8",
    )

    rc = cli.main([
        "--configs-dir", str(configs_dir),
        "init-client",
        "--name", "Nova Pay",
        "--domain", "fintech_payments",
        "--country", "us",
        "--currency", "USD",
        "--market-keyword", "payment gateway",
        "--competitor", "Stripe:Stripe API|https://stripe.com/pricing",
        "--no-trends",
    ])
    assert rc == 0
    assert (configs_dir / "nova_pay.yaml").is_file()

    # Dry-run pipeline exercises validate -> run without network/Snowflake by stubbing run_client.
    import ci_scraper.runner as runner_mod
    from ci_scraper.runner import RunSummary, SourceResult

    monkeypatch.setattr(
        cli,
        "run_client",
        lambda cfg, sinks, state, **kw: RunSummary(
            run_id="r1",
            client_id=cfg.client.id,
            started_at="2026-11-30T00:00:00Z",
            finished_at="2026-11-30T00:00:01Z",
            results=[SourceResult("news_nova", "bing_news", "stripe", "ok", records=2)],
        ),
    )

    # Full pipeline with mocked Snowflake connection
    import ci_scraper.snowflake_conn as sc

    exec_calls = []

    class FakeCur:
        def execute(self, sql, params=None):
            exec_calls.append((sql.strip(), params))
            self._sql = sql.strip()
            return self

        def fetchone(self):
            if "ENRICHED.REFRESH" in self._sql:
                return (json.dumps({"refresh_id": "1", "review_ai": 0, "news_ai": 2}),)
            if "MART.REFRESH_INSIGHTS" in self._sql:
                return (json.dumps({"market_briefs": 1, "competitor_swots": 1}),)
            return None

        def fetchall(self):
            return []

        def close(self):
            pass

    class FakeConn:
        def cursor(self):
            return FakeCur()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def close(self):
            pass

    monkeypatch.setattr(sc, "connect", lambda **_: FakeConn())
    _ = runner_mod  # keep reference explicit

    rc2 = cli.main([
        "--configs-dir", str(configs_dir),
        "pipeline",
        "--client", "nova_pay",
        "--out-dir", str(out_dir),
        "--state-dir", str(state_dir),
        "--checks-dir", str(checks_dir),
    ])
    assert rc2 == 0
    out_text = capsys.readouterr().out
    assert "4 taxonomy row(s)" in out_text
    assert "market_briefs=1" in out_text
    assert any("MERGE INTO ENRICHED.TAXONOMY" in s for s, _ in exec_calls)
    assert any("CALL ENRICHED.REFRESH" in s for s, _ in exec_calls)
    assert any("CALL MART.REFRESH_INSIGHTS" in s for s, _ in exec_calls)


def test_currency_symbol_helper():
    assert currency_symbol(["USD", "usd"]) == "$"
    assert currency_symbol(["INR"]) == "₹"
    assert currency_symbol(["EUR"]) == "€"
    assert currency_symbol(["USD", "INR"]) == ""
    assert currency_symbol([]) == ""
