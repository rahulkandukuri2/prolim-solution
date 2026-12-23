"""Runs the dashboard script itself against a fake connection (needs the [dashboard] extra)."""

import json
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = Path(__file__).resolve().parents[1] / "apps" / "ci_dashboard" / "streamlit_app.py"
SWOT = json.dumps({"headline": "Tata leads", "strengths": ["s"], "weaknesses": [], "opportunities": [], "threats": []})


def _position(competitor, period, share):
    return {"competitor": competitor, "period": period, "share_of_voice": share, "share_of_search": share,
            "cx_index": 40.0, "price_index": 100.0, "install_growth_pct": 0.1, "moves": 2, "news_articles": 5,
            "avg_rating": 2.5, "pct_negative": 0.5, "reviews_scored": 10}


# What each table answers; a table not listed fails, which the dashboard shows as a warning.
TABLES = {
    "SELECT DISTINCT client_id FROM RAW.COMPETITORS": [{"client_id": "acme"}],
    "FROM RAW.COMPETITORS WHERE": [
        {"competitor_id": c, "name": n, "competitor_group": "direct", "is_client": False, "sort_order": i}
        for i, (c, n) in enumerate([("tata", "Tata"), ("sun", "Sun"), ("market", "Market (industry)")])],
    "FROM MART.COMPETITOR_POSITION": [_position(c, p, s) for p in ("current", "previous")
                                      for c, s in (("tata", 0.7), ("sun", 0.3))],
    "FROM MART.LATEST_BRIEF": [{"as_of": "2026-11-20", "brief": "The brief", "model": "m",
                                "generated_at": "2026-11-20"}],
    "FROM MART.LATEST_SWOT": [{"competitor": "tata", "swot": SWOT, "model": "m", "generated_at": "2026-11-20"}],
}


class FakeConnection:
    def cursor(self):
        return self

    def close(self):
        pass

    def execute(self, sql):
        rows = next((rows for part, rows in TABLES.items() if part in sql), None)
        if rows is None:
            raise RuntimeError("no such table in this test")
        self.description = [(name.upper(),) for name in rows[0]]
        self.rows = [tuple(r.values()) for r in rows]

    def fetchall(self):
        return self.rows


@pytest.fixture
def app(monkeypatch):
    import dotenv
    import streamlit as st

    from ci_scraper import snowflake_conn

    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **k: False)     # not the developer's .env
    monkeypatch.setattr(snowflake_conn, "connect", FakeConnection)
    st.cache_data.clear()
    st.cache_resource.clear()
    yield AppTest.from_file(str(APP), default_timeout=60).run()
    st.cache_data.clear()
    st.cache_resource.clear()


def _pick(app, names):
    return next(m for m in app.multiselect if m.label == "Competitors").set_value(names).run()


def test_market_tab_renders(app):
    assert not app.exception
    assert any("Tata leads" in m.value for m in app.markdown)


def test_no_competitor_selected_is_a_message_not_a_crash(app):
    _pick(app, [])
    assert not app.exception
    assert any("Pick at least one competitor" in i.value for i in app.info)


def test_selected_competitor_without_a_swot(app):
    _pick(app, ["Sun"])
    assert not app.exception
    assert any("No AI SWOTs yet" in i.value for i in app.info)
