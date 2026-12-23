"""Offline tests for the Snowflake sink and env-based connection params (no network)."""

import json

import pytest

from ci_scraper.errors import ScraperError
from ci_scraper.models import Record
from ci_scraper.sinks.snowflake import SnowflakeSink, backfill_client_dir
from ci_scraper.snowflake_conn import connection_params


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._last = None

    def execute(self, sql, params=None):
        self.conn.statements.append((sql.strip(), params))
        self._last = sql.strip()
        if self._last.startswith("PUT"):
            # Snowflake gzips the file; capture what was uploaded for assertions.
            local = self._last.split("'")[1].removeprefix("file://")
            with open(local, encoding="utf-8") as f:
                self.conn.uploaded.append([json.loads(line) for line in f])
        return self

    def fetchone(self):
        name = self._last.split("'")[1].rsplit("/", 1)[1]
        return (name, name + ".gz", 1, 1, 1, 1, "GZIP", "UPLOADED", "")

    def fetchall(self):
        if self._last.startswith("SELECT DISTINCT RUN_ID"):
            return list(self.conn.loaded_sources)
        if self._last.startswith("SELECT RUN_ID FROM RAW.RUNS"):
            return [(r,) for r in self.conn.logged_runs]
        n = len(self.conn.uploaded[-1]) if self.conn.uploaded else 0
        if self.conn.already_loaded:
            return [("Copy executed with 0 files processed.",)]
        return [("records/x.jsonl.gz", "LOADED", n, n, 1, 0, None, None, None, None)]

    def close(self):
        pass


class FakeConn:
    def __init__(self, already_loaded=False):
        self.statements, self.uploaded = [], []
        self.already_loaded = already_loaded
        self.loaded_sources = []   # (run_id, source_id) pairs already in RAW.RECORDS
        self.logged_runs = []      # run ids already in RAW.RUNS
        self.closed = False

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


def _record(i, source="news_x"):
    return Record("acme", source, "bing_news", "rival", "news", f"k{i}",
                  {"title": f"t{i}"}, url=f"https://e/{i}").finalize("20261120T000000-abcd")


def test_write_puts_one_file_per_source_and_copies_it():
    conn = FakeConn()
    sink = SnowflakeSink(conn)
    assert sink.write([_record(1), _record(2)]) == 2

    put, copy = conn.statements[0][0], conn.statements[1][0]
    assert put.startswith("PUT 'file://") and "@RAW.LANDING/records/acme/" in put
    assert "20261120T000000-abcd__news_x.jsonl" in put
    assert copy.startswith("COPY INTO RAW.RECORDS")
    assert "FILES = ('20261120T000000-abcd__news_x.jsonl.gz')" in copy
    assert [r["record_key"] for r in conn.uploaded[0]] == ["k1", "k2"]
    assert conn.uploaded[0][0]["content_hash"]
    sink.close()
    assert conn.closed


def test_write_empty_is_noop_and_reload_reports_zero():
    conn = FakeConn(already_loaded=True)
    sink = SnowflakeSink(conn)
    assert sink.write([]) == 0 and conn.statements == []
    assert sink.write([_record(1)]) == 0


def test_log_run_merges_on_run_id():
    conn = FakeConn()
    SnowflakeSink(conn).log_run({"run_id": "r1", "client_id": "acme", "total_records": 5})
    sql, params = conn.statements[0]
    assert sql.startswith("MERGE INTO RAW.RUNS") and "WHEN NOT MATCHED" in sql
    assert json.loads(params[0])["run_id"] == "r1"


def test_sink_leaves_a_borrowed_connection_open():
    conn = FakeConn()
    SnowflakeSink(conn, owns_conn=False).close()
    assert not conn.closed


def test_backfill_sends_only_runs_missing_from_raw_runs(tmp_path):
    d = tmp_path / "acme"
    d.mkdir()
    (d / "_runs.jsonl").write_text("".join(json.dumps({"run_id": r, "client_id": "acme"}) + "\n"
                                           for r in ("r1", "r2", "r3")), encoding="utf-8")
    conn = FakeConn()
    conn.logged_runs = ["r1", "r2"]
    assert backfill_client_dir(SnowflakeSink(conn), d) == (0, 0, 1)
    merged = [json.loads(p[0])["run_id"] for s, p in conn.statements if s.startswith("MERGE INTO RAW.RUNS")]
    assert merged == ["r3"]


def test_competitors_are_upserted_in_one_statement():
    from ci_scraper.config import ClientConfig
    from ci_scraper.sinks.snowflake import sync_competitors

    cfg = ClientConfig.model_validate({
        "client": {"id": "acme", "name": "Acme", "own_brands": [{"id": "acme_go", "name": "Acme Go"}]},
        "competitors": [{"id": "acme", "name": "Acme", "is_client": True},
                        {"id": "rival", "name": "Rival", "website": "https://rival.example"}],
        "sources": [{"id": "s", "type": "rss_feed", "params": {"url": "https://f.example"}}]})
    conn = FakeConn()
    assert sync_competitors(conn, cfg) == 4          # 2 competitors, 1 own brand, market
    (sql, params), = conn.statements
    assert sql.startswith("MERGE INTO RAW.COMPETITORS") and sql.count("(%s, %s, %s, %s, %s, %s, %s)") == 4
    assert params[7:14] == ["acme", "rival", "Rival", "direct", False, "https://rival.example", 2]
    assert params[-7:] == ["acme", "market", "Market (industry)", "market", False, None, 4]


def test_backfill_loads_run_files_and_runs_log(tmp_path):
    d = tmp_path / "acme"
    d.mkdir()
    (d / "r1.jsonl").write_text(_record(1).to_json() + "\n", encoding="utf-8")
    (d / "_runs.jsonl").write_text(json.dumps({"run_id": "r1", "client_id": "acme"}) + "\n",
                                   encoding="utf-8")
    conn = FakeConn()
    assert backfill_client_dir(SnowflakeSink(conn), d) == (1, 1, 1)
    assert sum(s.startswith("PUT") for s, _ in conn.statements) == 1  # _runs.jsonl not staged


def test_backfill_skips_runs_already_in_snowflake(tmp_path):
    d = tmp_path / "acme"
    d.mkdir()
    (d / "r1.jsonl").write_text(_record(1).to_json() + "\n", encoding="utf-8")
    (d / "r2.jsonl").write_text(_record(2).to_json() + "\n", encoding="utf-8")
    conn = FakeConn()
    conn.loaded_sources = [("r1", "news_x")]  # e.g. loaded live by `run --snowflake`
    files, rows, _ = backfill_client_dir(SnowflakeSink(conn), d)
    assert (files, rows) == (1, 1)
    puts = [s for s, _ in conn.statements if s.startswith("PUT")]
    assert len(puts) == 1 and "r2.jsonl" in puts[0]


def test_backfill_loads_sources_missing_from_a_partly_loaded_run(tmp_path):
    """`run --snowflake` loaded news_x, but news_y's load failed: its records are only local."""
    d = tmp_path / "acme"
    d.mkdir()
    (d / "r1.jsonl").write_text(
        "".join(r.to_json() + "\n" for r in (_record(1), _record(2, "news_y"), _record(3, "news_y"))),
        encoding="utf-8")
    conn = FakeConn()
    conn.loaded_sources = [("r1", "news_x")]
    assert backfill_client_dir(SnowflakeSink(conn), d)[:2] == (1, 2)
    assert [r["record_key"] for r in conn.uploaded[0]] == ["k2", "k3"]
    put = next(s for s, _ in conn.statements if s.startswith("PUT"))
    assert "r1__missing_" in put

    # Once news_y is in Snowflake too, the run has nothing left to load.
    conn2 = FakeConn()
    conn2.loaded_sources = [("r1", "news_x"), ("r1", "news_y")]
    assert backfill_client_dir(SnowflakeSink(conn2), d)[:2] == (0, 0)
    assert not any(s.startswith("PUT") for s, _ in conn2.statements)


@pytest.mark.parametrize("char", ["\u2028", "\u2029", "\x85"])
def test_backfill_reads_records_holding_unicode_line_separators(tmp_path, char):
    """JSON allows these inside a string; str.splitlines() would cut the record in two."""
    d = tmp_path / "acme"
    d.mkdir()
    odd = Record("acme", "play", "google_play_reviews", "rival", "review", "k9",
                 {"text": f"good{char}bad"}).finalize("r1")
    (d / "r1.jsonl").write_text(_record(1).to_json() + "\n" + odd.to_json() + "\n", encoding="utf-8")
    (d / "_runs.jsonl").write_text(
        json.dumps({"run_id": "r1", "client_id": "acme", "error": f"a{char}b"}, ensure_ascii=False) + "\n",
        encoding="utf-8")
    conn = FakeConn()
    conn.loaded_sources = [("r1", "news_x")]
    assert backfill_client_dir(SnowflakeSink(conn), d) == (1, 1, 1)
    assert conn.uploaded[0][0]["payload"]["text"] == f"good{char}bad"


def test_connection_params_prefer_key_pair(monkeypatch, tmp_path):
    key = tmp_path / "k.p8"
    key.write_text("x")
    for k, v in {"SNOWFLAKE_ACCOUNT": "ORG-ACC", "SNOWFLAKE_USER": "u",
                 "SNOWFLAKE_PRIVATE_KEY_PATH": str(key), "SNOWFLAKE_PASSWORD": "pw",
                 "SNOWFLAKE_WAREHOUSE": "WH", "SNOWFLAKE_DATABASE": "DB"}.items():
        monkeypatch.setenv(k, v)
    p = connection_params()
    assert p["authenticator"] == "SNOWFLAKE_JWT" and p["private_key_file"] == str(key)
    assert "password" not in p
    assert p["warehouse"] == "WH" and p["database"] == "DB"


def test_connection_params_errors(monkeypatch, tmp_path):
    for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PRIVATE_KEY_PATH", "SNOWFLAKE_PASSWORD"):
        monkeypatch.delenv(k, raising=False)
    with pytest.raises(ScraperError, match="SNOWFLAKE_ACCOUNT"):
        connection_params()
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "a")
    monkeypatch.setenv("SNOWFLAKE_USER", "u")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", str(tmp_path / "missing.p8"))
    with pytest.raises(ScraperError, match="Private key not found"):
        connection_params()


def test_sf_enrich_calls_refresh_with_cost_guard(monkeypatch, capsys):
    import ci_scraper.snowflake_conn as sc
    from ci_scraper import cli

    calls = []

    class Cur:
        def execute(self, sql, params=None):
            calls.append((sql, params))
            return self

        def fetchone(self):
            return (json.dumps({"refresh_id": "x", "review_ai": 5, "news_ai": 2}),)

    class Conn:
        def cursor(self):
            return Cur()

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(sc, "connect", lambda **_: Conn())
    assert cli.main(["sf-enrich", "--max-rows", "50", "--weeks", "4"]) == 0
    assert ("CALL ENRICHED.REFRESH(%s, %s)", (50, 4)) in calls
    assert "review_ai=5" in capsys.readouterr().out


def test_sf_load_holds_the_client_lock_while_loading(monkeypatch, tmp_path):
    """A run still writing its file must finish before the file is loaded."""
    import ci_scraper.sinks.snowflake as sf
    from ci_scraper import cli
    from ci_scraper.state import LocalStateStore

    (tmp_path / "out" / "acme").mkdir(parents=True)
    state_dir = tmp_path / "state"
    held = []

    def backfill(sink, client_dir):
        with pytest.raises(ScraperError, match="Another run"):
            with LocalStateStore(state_dir).lock(client_dir.name, wait_seconds=0):
                pass
        held.append(client_dir.name)
        return 0, 0, 0

    monkeypatch.setattr(sf, "backfill_client_dir", backfill)
    monkeypatch.setattr(cli, "_snowflake_sink", lambda: SnowflakeSink(FakeConn()))
    assert cli.main(["--configs-dir", str(tmp_path / "configs"), "sf-load", "--client", "acme",
                     "--out-dir", str(tmp_path / "out"), "--state-dir", str(state_dir)]) == 0
    assert held == ["acme"]
