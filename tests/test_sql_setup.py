"""Offline tests for the setup SQL: placeholders sf-setup fills in, and what every file must use."""

import re
from pathlib import Path

import pytest

from ci_scraper.cli import SQL_VARIABLES, render_sql
from ci_scraper.errors import ScraperError

ROOT = Path(__file__).resolve().parents[1]
SETUP_FILES = sorted((ROOT / "sql").glob("[0-9]*.sql"))


def test_models_default_and_follow_the_environment(monkeypatch):
    monkeypatch.delenv("CI_MODEL_FAST", raising=False)
    monkeypatch.setenv("CI_MODEL_SMART", "claude-sonnet-5-5")
    sql = "AI_COMPLETE('&{MODEL_FAST}', x); AI_COMPLETE(model => '&{MODEL_SMART}')"
    assert render_sql(sql) == "AI_COMPLETE('claude-haiku-4-5', x); AI_COMPLETE(model => 'claude-sonnet-5-5')"


def test_unknown_variable_or_unsafe_value_is_refused(monkeypatch):
    with pytest.raises(ScraperError, match="Unknown SQL variable"):
        render_sql("&{NOPE}")
    monkeypatch.setenv("CI_MODEL_FAST", "x'); DROP TABLE t; --")
    with pytest.raises(ScraperError, match="not a model name"):
        render_sql("'&{MODEL_FAST}'")


def test_setup_files_name_models_only_through_variables():
    for f in SETUP_FILES:
        text = f.read_text(encoding="utf-8")
        assert not re.search(r"'claude-[\w.-]+'", text), f"{f.name} hard-codes a model name"
        render_sql(text)      # every placeholder is a known one
    used = {m for f in SETUP_FILES for m in re.findall(r"&\{(\w+)\}", f.read_text(encoding="utf-8"))}
    assert used == set(SQL_VARIABLES)


@pytest.mark.parametrize("file, table, column", [
    ("03_enriched.sql", "ENRICHED.WEB_PAGE_AI", "EXTRACTED"),
    ("05_mart.sql", "MART.COMPETITOR_SWOT", "SWOT"),
])
def test_unreadable_ai_answers_are_removed_before_the_step_that_retries_them(file, table, column):
    text = (ROOT / "sql" / file).read_text(encoding="utf-8")
    delete = text.index(f"DELETE FROM {table} WHERE {column} IS NULL;")
    assert delete < text.index(f"INSERT INTO {table} (")


def test_ai_steps_share_the_row_budget_between_clients():
    """MAX_ROWS caps the total, but each client's newest rows come first (no starving)."""
    text = (ROOT / "sql" / "03_enriched.sql").read_text(encoding="utf-8")
    assert text.count("PARTITION BY r.CLIENT_ID ORDER BY r.REVIEWED_AT DESC") == 1
    assert text.count("ORDER BY CLIENT_RANK") == 3
    assert "QUALIFY ROW_NUMBER() OVER (ORDER BY r.REVIEWED_AT DESC) <= :MAX_ROWS" not in text
