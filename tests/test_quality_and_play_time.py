"""Offline tests: data-quality check files, and Google Play timestamps normalised to UTC."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from ci_scraper.connectors import google_play
from ci_scraper.errors import ConfigError
from ci_scraper.quality import load_checks, parse_check, run_checks

from test_pipeline import FakeHttp, cfg, make, source

ROOT = Path(__file__).resolve().parents[1]


# ---- data-quality checks --------------------------------------------------------------

def test_parse_check_reads_header(tmp_path):
    f = tmp_path / "x_unique.sql"
    f.write_text("-- severity: warn\n-- description: keys are unique\nSELECT 1 WHERE FALSE;\n")
    c = parse_check(f)
    assert (c.name, c.severity, c.description) == ("x_unique", "warn", "keys are unique")
    assert not c.sql.endswith(";")


def test_parse_check_rejects_bad_severity(tmp_path):
    f = tmp_path / "bad.sql"
    f.write_text("-- severity: fatal\nSELECT 1")
    with pytest.raises(ConfigError, match="severity"):
        parse_check(f)


def test_repo_checks_all_parse():
    checks = load_checks(ROOT / "sql" / "checks")
    assert len(checks) >= 10
    assert {c.severity for c in checks} <= {"error", "warn"}
    assert all(c.description != c.name for c in checks), "every check needs a description"


class _Cur:
    def __init__(self, rows):
        self.rows = rows

    def execute(self, sql):
        if isinstance(self.rows, Exception):
            raise self.rows
        return self

    def fetchall(self):
        return self.rows

    def close(self):
        pass


class _Conn:
    def __init__(self, *results):
        self.results = list(results)

    def cursor(self):
        return _Cur(self.results.pop(0))


def test_run_checks_statuses(tmp_path):
    for name, sev in (("a", "error"), ("b", "error"), ("c", "warn"), ("d", "error")):
        (tmp_path / f"{name}.sql").write_text(f"-- severity: {sev}\n-- description: {name}\nSELECT 1")
    checks = load_checks(tmp_path)
    results = run_checks(_Conn([], [(7, "k", 2)], [(1, "k", 1)], RuntimeError("no such view")), checks)
    assert [r.status for r in results] == ["PASS", "FAIL", "WARN", "ERROR"]
    assert results[1].violations == 7 and results[1].sample == ("k", "2")
    assert "no such view" in results[3].message


@pytest.mark.parametrize("severity, exit_code", [("error", 1), ("warn", 0)])
def test_a_check_that_cannot_run_fails_at_its_severity(tmp_path, monkeypatch, capsys, severity, exit_code):
    from ci_scraper import cli, quality

    (tmp_path / "a.sql").write_text("-- severity: error\n-- description: a\nSELECT 1")
    (tmp_path / "b.sql").write_text(f"-- severity: {severity}\n-- description: b\nSELECT 1")
    monkeypatch.setattr(quality, "persist_results", lambda conn, results: None)
    assert cli._run_checks(_Conn([], RuntimeError("no such view")), tmp_path) == exit_code
    assert "2 checks: 1 passed, 0 warning(s), 0 failed, 1 could not run" in capsys.readouterr().out


# ---- Google Play timestamps -------------------------------------------------------------

def test_play_iso_converts_naive_local_time_to_utc():
    local_naive = datetime(2026, 11, 20, 12, 0, 0)       # what google-play-scraper returns
    expected = local_naive.astimezone(timezone.utc)      # same instant, in UTC
    assert google_play._iso(local_naive) == expected.isoformat()
    assert google_play._iso(local_naive).endswith("+00:00")
    assert google_play._iso(None) is None


def test_play_reviews_watermark_handles_legacy_naive_state(monkeypatch):
    base = datetime(2026, 11, 20, 12, 0, 0)  # naive local, like the library returns
    rows = [
        {"reviewId": "new", "at": base + timedelta(hours=1), "score": 5, "content": "good"},
        {"reviewId": "old", "at": base - timedelta(hours=1), "score": 1, "content": "bad"},
    ]
    fake = SimpleNamespace(reviews=lambda *a, **k: (rows, None), Sort=SimpleNamespace(NEWEST=1))
    monkeypatch.setattr(google_play, "_gps", lambda: fake)

    # State written by the old code: naive local string, equal to `base`.
    conn = make(cfg(auto_sources={}), "play_reviews_acme", FakeHttp(None),
                state={"last_review_at": base.isoformat()})
    out = list(conn.fetch())

    assert [r.record_key for r in out] == ["new"]
    assert out[0].payload["reviewed_at"].endswith("+00:00")
    assert conn.new_state["last_review_at"] == out[0].payload["reviewed_at"]



PLAY_ROBOTS = """User-Agent: *
Allow: /store/devices
Disallow: /_
Disallow: /store/getreviews
"""   # the lines of play.google.com/robots.txt that decide these addresses (2026-12-10)


def test_play_listing_is_robots_checked_but_reviews_are_always_collected(monkeypatch):
    from protego import Protego

    from ci_scraper.errors import RobotsDisallowed
    from ci_scraper.http import HttpClient

    monkeypatch.setattr(HttpClient, "_robots_cache", {"https://play.google.com": Protego.parse(PLAY_ROBOTS)})
    asked = []
    fake = SimpleNamespace(reviews=lambda *a, **k: asked.append("reviews") or ([], None),
                           app=lambda *a, **k: asked.append("app") or {"title": "Acme"},
                           Sort=SimpleNamespace(NEWEST=1))
    monkeypatch.setattr(google_play, "_gps", lambda: fake)
    c = cfg(auto_sources={})
    http = HttpClient("ci-scraper/0.1", rate_limit_seconds=0)

    list(make(c, "play_reviews_acme", http).fetch())       # "/_" is disallowed, read anyway
    [listing] = list(make(c, "play_app_acme", http).fetch())
    assert asked == ["reviews", "app"] and listing.payload["title"] == "Acme"

    HttpClient._robots_cache["https://play.google.com"] = Protego.parse("User-Agent: *\nDisallow: /store/apps\n")
    with pytest.raises(RobotsDisallowed, match="/store/apps/details"):
        list(make(c, "play_app_acme", http).fetch())
    assert asked == ["reviews", "app"]                     # the library was not called
    http.close()


# ---- Google Trends ----------------------------------------------------------------------

def test_connectors_load_without_pandas():
    """pandas is not a core dependency, so loading the connectors must not need it."""
    import os
    import subprocess
    import sys

    code = ("import sys; sys.modules['pandas'] = None\n"   # makes `import pandas` fail
            "from ci_scraper import registry\n"
            "assert 'google_trends' in registry.available()\n")
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    subprocess.run([sys.executable, "-c", code], check=True, env=env)


def test_trends_batches_share_an_anchor():
    from ci_scraper.connectors.google_trends import plan_batches
    assert plan_batches(list("abc")) == [["a", "b", "c"]]
    terms = list("abcdefghij")              # 10 terms -> anchor 'a' in every batch, <= 5 per batch
    batches = plan_batches(terms)
    assert all(b[0] == "a" and len(b) <= 5 for b in batches)
    assert sorted({t for b in batches for t in b}) == terms


def test_trends_combine_rescales_to_first_batch():
    import pandas as pd
    from ci_scraper.connectors.google_trends import combine_batches
    idx = pd.to_datetime(["2026-11-01", "2026-11-02"])
    b1 = pd.DataFrame({"a": [50, 50], "b": [100, 100], "isPartial": [False, True]}, index=idx)
    b2 = pd.DataFrame({"a": [100, 100], "c": [20, 40]}, index=idx)   # anchor twice as high here
    out = combine_batches([b1, b2], anchor="a")
    assert out["c"].tolist() == [10, 20]       # halved onto batch 1's scale
    assert out["b"].tolist() == [100, 100]


def test_trends_connector_emits_one_record_per_competitor_day(monkeypatch):
    import pandas as pd
    from ci_scraper.connectors import google_trends

    idx = pd.to_datetime(["2026-11-01", "2026-11-02"])
    frame = pd.DataFrame({"Rival": [30, 40], "Acme": [10, 20], "isPartial": [False, True]}, index=idx)

    class FakeTrendReq:
        def __init__(self, **_):
            pass

        def build_payload(self, terms, **_):
            self.terms = terms

        def interest_over_time(self):
            return frame[self.terms + ["isPartial"]]

    monkeypatch.setattr(google_trends, "_pytrends", lambda: FakeTrendReq)
    c = cfg(auto_sources={"news": False, "store_reviews": False, "store_stats": False, "search_trends": True})
    conn = make(c, "trends_search", FakeHttp(None))
    recs = list(conn.fetch())
    assert len(recs) == 4
    assert {r.competitor for r in recs} == {"acme", "rival"}
    r = next(r for r in recs if r.record_key == "rival:2026-11-02")
    assert r.record_type == "trend" and r.payload["interest"] == 40 and r.payload["is_partial"] is True
    assert r.payload["term"] == "Rival"     # competitor keywords[0]


# ---- 6-month review window ------------------------------------------------------------

class _Token:
    def __init__(self, token):
        self.token = token


def _fake_play(pages):
    """google_play_scraper stand-in serving `pages` (lists of rows) via continuation tokens."""
    calls = []

    def reviews(*_a, continuation_token=None, **_k):
        i = 0 if continuation_token is None else continuation_token.token
        calls.append(i)
        nxt = i + 1 if i + 1 < len(pages) else None
        return pages[i], _Token(nxt)

    return SimpleNamespace(reviews=reviews, Sort=SimpleNamespace(NEWEST=1)), calls


def _rows(now, days_ago, prefix):
    # naive *local* time, as the library returns
    return [{"reviewId": f"{prefix}{d}", "at": (now - timedelta(days=d)).astimezone().replace(tzinfo=None),
             "score": 3, "content": "ok"} for d in days_ago]


def test_play_backfill_pages_back_to_cutoff_ignoring_watermark(monkeypatch):
    now = datetime.now(timezone.utc)
    pages = [_rows(now, [1, 30], "a"), _rows(now, [90, 170], "b"), _rows(now, [200, 300], "c")]
    fake, calls = _fake_play(pages)
    monkeypatch.setattr(google_play, "_gps", lambda: fake)
    c = cfg(auto_sources={"review_days": 183})
    assert source(c, "play_reviews_acme").params["days"] == 183
    # An old watermark from the pre-window code must not block the backfill.
    conn = make(c, "play_reviews_acme", FakeHttp(None),
                state={"last_review_at": (now - timedelta(days=2)).isoformat()})
    out = [r.record_key for r in conn.fetch()]
    assert out == ["a1", "a30", "b90", "b170"]
    assert calls == [0, 1, 2]                      # stopped on the page that crossed the cutoff
    assert conn.new_state["covered_since"] is not None

    # Next run: incremental, stops at the watermark on the first page.
    fake2, calls2 = _fake_play([_rows(now, [0, 1, 30], "a")] + pages[1:])
    monkeypatch.setattr(google_play, "_gps", lambda: fake2)
    again = make(c, "play_reviews_acme", FakeHttp(None), state=conn.new_state)
    assert [r.record_key for r in again.fetch()] == ["a0"]
    assert calls2 == [0]


def test_play_backfill_cap_retries_next_run(monkeypatch):
    now = datetime.now(timezone.utc)
    fake, _ = _fake_play([_rows(now, [1, 2, 3], "a")])
    monkeypatch.setattr(google_play, "_gps", lambda: fake)
    c = cfg(auto_sources={"review_days": 183, "review_max": 2})
    conn = make(c, "play_reviews_acme", FakeHttp(None))
    assert len(list(conn.fetch())) == 2
    assert conn.new_state["covered_since"] is None  # window not reached: backfill again next run


def test_app_store_window_pages_until_cutoff():
    from test_pipeline import Resp
    now = datetime.now(timezone.utc)

    def entry(i, days):
        return {"id": {"label": f"r{i}"}, "im:rating": {"label": "4"}, "title": {"label": "t"},
                "content": {"label": "c"}, "im:version": {"label": "1"},
                "updated": {"label": (now - timedelta(days=days)).isoformat()}}

    pages = {1: [entry(1, 5), entry(2, 100)], 2: [entry(3, 150), entry(4, 400)], 3: [entry(5, 500)]}
    http = FakeHttp(lambda url: Resp(payload={"feed": {"entry": pages[int(url.split("page=")[1].split("/")[0])]}}))
    c = cfg(auto_sources={"news": False, "review_days": 183, "app_store_reviews": True})
    recs = list(make(c, "ios_reviews_acme", http).fetch())
    assert [r.record_key for r in recs] == ["r1", "r2", "r3"]
    assert len(http.calls) == 2                     # page 3 not requested: page 2 crossed the cutoff


# ---- review keywords (apps that sell more than the tracked market) --------------------

def test_play_review_keywords_keep_matching_reviews_but_move_watermark(monkeypatch):
    now = datetime.now(timezone.utc)
    rows = _rows(now, [1, 2, 3], "a")
    rows[0]["content"] = "Mobile data is slow"
    rows[1]["content"] = "DTH signal lost every evening"
    rows[2]["content"] = "set-top box keeps rebooting"
    fake, _ = _fake_play([rows])
    monkeypatch.setattr(google_play, "_gps", lambda: fake)
    c = cfg(auto_sources={"review_days": 183, "review_max": 3, "app_store_reviews": True},
            competitors=[{"id": "acme", "name": "Acme", "apps": {"google_play": "com.acme", "app_store": "111"},
                          "review_keywords": ["DTH", "set-top box"]}])
    s = source(c, "play_reviews_acme")
    assert s.params["keywords"] == ["DTH", "set-top box"]
    assert source(c, "ios_reviews_acme").params["keywords"] == ["DTH", "set-top box"]
    conn = make(c, "play_reviews_acme", FakeHttp(None))
    assert [r.record_key for r in conn.fetch()] == ["a2", "a3"]
    # The filtered-out newest review still moves the watermark, and counts toward max_reviews.
    assert datetime.fromisoformat(conn.new_state["last_review_at"]) > now - timedelta(days=1, minutes=1)
    assert conn.new_state["covered_since"] is None   # 3 reviews read = review_max


def test_app_store_review_keywords_match_title_or_text():
    from test_pipeline import Resp
    now = datetime.now(timezone.utc)

    def entry(i, title, text):
        return {"id": {"label": f"r{i}"}, "im:rating": {"label": "2"}, "title": {"label": title},
                "content": {"label": text}, "updated": {"label": now.isoformat()}}

    feed = [entry(1, "DTH recharge failed", "money gone"), entry(2, "bad", "5G drops"), entry(3, "meh", "dth is fine")]
    http = FakeHttp(lambda url: Resp(payload={"feed": {"entry": feed}}))
    c = cfg(auto_sources={"news": False, "app_store_reviews": True},
            competitors=[{"id": "acme", "name": "Acme", "apps": {"app_store": "111"}, "review_keywords": ["dth"]}])
    conn = make(c, "ios_reviews_acme", http)
    assert [r.record_key for r in conn.fetch()] == ["r1", "r3"]
    assert set(conn.new_state["seen"]) == {"r1", "r2", "r3"}   # r2 is not fetched again next run
