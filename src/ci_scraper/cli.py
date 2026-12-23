"""Command line: ci-scraper init-client | pipeline | run | validate | sf-setup | sf-load |
sf-enrich | sf-check | sf-deploy-app | connectors | clients."""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from contextlib import nullcontext
from pathlib import Path

from ci_scraper import registry
from ci_scraper.config import client_config_paths, find_client_config, load_config
from ci_scraper.errors import ScraperError
from ci_scraper.runner import run_client, select_sources, validate_sources
from ci_scraper.sinks.jsonl import JsonlSink
from ci_scraper.state import LocalStateStore


def _config_paths(args) -> list:
    if getattr(args, "all", False):
        return client_config_paths(args.configs_dir)
    if not args.client:
        raise ScraperError("Pass --client <id> or --all")
    return [find_client_config(args.client, args.configs_dir)]


def _snowflake_sink():
    from ci_scraper.sinks.snowflake import SnowflakeSink
    from ci_scraper.snowflake_conn import connect

    return SnowflakeSink(connect())


def cmd_run(args) -> int:
    sinks: list = [JsonlSink(args.out_dir)]
    if args.snowflake and not args.dry_run:
        sinks.append(_snowflake_sink())
    state = LocalStateStore(args.state_dir)
    exit_code = 0
    try:
        exit_code = _run_configs(args, sinks, state)
    finally:
        for sink in sinks:
            sink.close()
    return exit_code


def _print_summary(cfg, summary) -> None:
    print(f"\n{cfg.client.name} ({cfg.client.id})  run {summary.run_id}")
    for r in summary.results:
        status = "warn" if r.warning and r.status == "ok" else r.status
        note = r.error or r.warning
        print(f"  {status:<7} {r.source_id:<34} {r.records:>5} records  {r.seconds:>6.1f}s"
              + (f"  {note}" if note else ""))
    print(f"  total: {summary.total_records} records, {len(summary.failed)} failed source(s), "
          f"{len(summary.warned)} warning(s)")


def _run_client_locked(args, cfg, sinks, state, source_ids=None):
    """run_client, holding the client's state lock unless nothing will be written."""
    with nullcontext() if args.dry_run else state.lock(cfg.client.id):
        return run_client(
            cfg, sinks, state,
            frequency=args.frequency, source_ids=source_ids,
            limit=args.limit, dry_run=args.dry_run,
        )


def _has_sources(cfg, frequency, source_ids=None) -> bool:
    """Whether a run would do anything for this client; says so when it would not."""
    if select_sources(cfg, frequency, source_ids):
        return True
    used = sorted({s.frequency for s in cfg.sources if s.enabled})
    print(f"skipped {cfg.client.id}: no enabled source matches"
          + (f" frequency '{frequency}' (used: {', '.join(used) or 'none'})" if frequency else ""))
    return False


def _run_configs(args, sinks, state) -> int:
    exit_code, ran = 0, False
    for path in _config_paths(args):
        cfg = load_config(path)
        if not _has_sources(cfg, args.frequency, args.source or None):
            continue
        ran = True
        summary = _run_client_locked(args, cfg, sinks, state, source_ids=args.source or None)
        _print_summary(cfg, summary)
        if summary.failed:
            exit_code = 1
    if not ran:
        raise ScraperError("Nothing to run: no source of any client was selected")
    return exit_code


def cmd_validate(args) -> int:
    for path in _config_paths(args):
        cfg = load_config(path)
        validate_sources(cfg)
        enabled = select_sources(cfg)
        print(f"OK  {cfg.client.id}: {len(cfg.competitors)} competitors, "
              f"{len(enabled)} enabled sources ({len(cfg.sources)} total)")
    return 0


# Placeholders in sql/*.sql, as SnowSQL writes variables: &{NAME} -> (environment variable, default).
# The AI models are named in one place; set the variable and re-run sf-setup to switch.
SQL_VARIABLES = {
    "MODEL_FAST": ("CI_MODEL_FAST", "claude-haiku-4-5"),      # per-row extraction and summaries
    "MODEL_SMART": ("CI_MODEL_SMART", "claude-sonnet-4-5"),   # market brief and SWOT
}
_SQL_VARIABLE = re.compile(r"&\{([A-Za-z_]+)\}")


def render_sql(text: str) -> str:
    """Fill in the &{NAME} placeholders of a setup SQL file."""
    def value(m: re.Match) -> str:
        name = m.group(1)
        if name not in SQL_VARIABLES:
            raise ScraperError(f"Unknown SQL variable &{{{name}}}; known: {', '.join(SQL_VARIABLES)}")
        env, default = SQL_VARIABLES[name]
        v = os.environ.get(env, "").strip() or default
        if not re.fullmatch(r"[A-Za-z0-9._-]+", v):
            raise ScraperError(f"{env}={v!r} is not a model name")
        return v

    return _SQL_VARIABLE.sub(value, text)


def cmd_sf_setup(args) -> int:
    from ci_scraper.snowflake_conn import connect

    files = sorted(Path(args.sql_dir).glob("[0-9]*.sql"))
    if args.only:
        files = [f for f in files if any(f.name.startswith(o) for o in args.only)]
    if not files:
        raise ScraperError(f"No numbered .sql files in {args.sql_dir}")
    database = os.environ.get("SNOWFLAKE_DATABASE", "COMPETITIVE_INTEL")
    with connect() as conn:
        cur = conn.cursor()
        cur.execute("CREATE DATABASE IF NOT EXISTS IDENTIFIER(%s)", (database,))
        cur.execute("USE DATABASE IDENTIFIER(%s)", (database,))
        for f in files:
            print(f"{f.name}")
            for c in conn.execute_string(render_sql(f.read_text(encoding="utf-8"))):
                print(f"  {c.fetchone()[0]}")
        print(f"OK  {database}: {len(files)} file(s) applied")
    return 0


def _run_enrich(conn, *, max_rows: int, weeks: int, timeout: int, no_insights: bool) -> None:
    cur = conn.cursor()
    try:
        cur.execute("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = %s", (timeout,))
        cur.execute("CALL ENRICHED.REFRESH(%s, %s)", (max_rows, weeks))
        result = json.loads(cur.fetchone()[0])
        steps = {k: v for k, v in result.items() if k != "refresh_id"}
        print("OK  enriched: " + ", ".join(f"{k}={v}" for k, v in steps.items()))
        if not no_insights:
            # Market brief + SWOTs; regenerated only when their inputs changed.
            cur.execute("CALL MART.REFRESH_INSIGHTS()")
            insights = json.loads(cur.fetchone()[0])
            print("OK  market insights: " + ", ".join(f"{k}={v}" for k, v in insights.items()))
    finally:
        if hasattr(cur, "close"):
            cur.close()


def _run_checks(conn, checks_dir: Path) -> int:
    from ci_scraper.quality import load_checks, persist_results, run_checks

    checks = load_checks(checks_dir)
    results = run_checks(conn, checks)
    try:
        persist_results(conn, results)
    except Exception as e:  # noqa: BLE001 - reporting must not fail the checks
        logging.warning("Could not store check results in RAW.QUALITY_RESULTS: %s", e)
    for r in results:
        print(f"  {r.status:<5} {r.check.name:<40} {r.message}")
    passed = sum(r.status == "PASS" for r in results)
    failed = sum(r.status == "FAIL" for r in results)
    warned = sum(r.status == "WARN" for r in results)
    errored = [r for r in results if r.status == "ERROR"]
    print(f"  {len(results)} checks: {passed} passed, {warned} warning(s), {failed} failed"
          + (f", {len(errored)} could not run" if errored else ""))
    # A check that could not run proves nothing, so it counts as failing at its own severity.
    return int(failed > 0 or any(r.check.severity == "error" for r in errored))


def cmd_sf_enrich(args) -> int:
    from ci_scraper.snowflake_conn import connect

    with connect() as conn:
        _run_enrich(
            conn,
            max_rows=args.max_rows,
            weeks=args.weeks,
            timeout=args.timeout,
            no_insights=args.no_insights,
        )
    return 0


# Warehouse runtime: environment.yml pins Streamlit/altair/pandas from the Snowflake Anaconda
# channel. (The container runtime needs a PyPI artifact repository to pin versions; without a
# pin the app got an old Streamlit lacking st.column_config.)
APP_FILES = ("streamlit_app.py", "ci_logic.py", "environment.yml")
WAREHOUSE_RUNTIME = "SYSTEM$WAREHOUSE_RUNTIME"


def cmd_sf_deploy_app(args) -> int:
    from ci_scraper.snowflake_conn import connect

    src = Path(args.app_dir)
    missing = [f for f in APP_FILES if not (src / f).is_file()]
    if missing:
        raise ScraperError(f"Missing app files in {src}: {missing}")
    name = args.name.upper()
    if not re.fullmatch(r"[A-Z0-9_]+", name):
        raise ScraperError(f"Invalid app name {args.name!r}")
    stage_dir = f"@APP.STREAMLIT_SRC/{name.lower()}"
    with connect() as conn:
        cur = conn.cursor()
        warehouse = args.warehouse or cur.execute("SELECT CURRENT_WAREHOUSE()").fetchone()[0]
        if not warehouse:
            raise ScraperError("No warehouse: set SNOWFLAKE_WAREHOUSE or pass --warehouse")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", warehouse):
            raise ScraperError(f"Invalid warehouse name {warehouse!r}")
        for f in APP_FILES:
            uri = "file://" + (src / f).resolve().as_posix()
            cur.execute(f"PUT '{uri}' {stage_dir} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
            print(f"  uploaded {f}")
        cur.execute(
            f"CREATE OR REPLACE STREAMLIT APP.{name} FROM '{stage_dir}' "
            f"MAIN_FILE = 'streamlit_app.py' QUERY_WAREHOUSE = {warehouse} "
            f"RUNTIME_NAME = '{WAREHOUSE_RUNTIME}' "
            f"TITLE = %s COMMENT = 'Competitive-intelligence dashboard (apps/ci_dashboard)'",
            (args.title,),
        )
        cur.execute(f"DESCRIBE STREAMLIT APP.{name}")
        info = dict(zip([d[0].lower() for d in cur.description], cur.fetchone(), strict=True))
        print(f"  runtime: {info.get('runtime_name') or 'warehouse'}")
        db = cur.execute("SELECT CURRENT_DATABASE()").fetchone()[0]
        org, acct = cur.execute("SELECT CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME()").fetchone()
    print(f"OK  {db}.APP.{name} deployed (warehouse {warehouse})")
    print(f"    https://app.snowflake.com/{org.lower()}/{acct.lower()}/#/streamlit-apps/{db}.APP.{name}")
    return 0


def cmd_sf_check(args) -> int:
    from ci_scraper.snowflake_conn import connect

    with connect() as conn:
        return _run_checks(conn, Path(args.checks_dir))


def _sync_client_metadata(conn, cfg) -> tuple[int, int]:
    from ci_scraper.sinks.snowflake import sync_competitors, sync_taxonomy

    n_comp = sync_competitors(conn, cfg)
    try:
        n_tax = sync_taxonomy(conn, cfg)
    except Exception as e:  # noqa: BLE001 - ENRICHED.TAXONOMY may not exist before 03_enriched.sql
        logging.warning("Taxonomy for %s not synced: %s", cfg.client.id, e)
        n_tax = 0
    return n_comp, n_tax


def _load_client_dir(sink, client_dir: Path, state: LocalStateStore) -> tuple[int, int, int]:
    """backfill_client_dir, holding the client's lock: a run still writing its file would
    otherwise be loaded with its last line cut off, and COPY would reject the file."""
    from ci_scraper.sinks.snowflake import backfill_client_dir

    with state.lock(client_dir.name):
        return backfill_client_dir(sink, client_dir)


def cmd_sf_load(args) -> int:
    out = Path(args.out_dir)
    if args.all:
        dirs = sorted(d for d in out.iterdir() if d.is_dir())
    elif args.client:
        dirs = [out / args.client]
    else:
        raise ScraperError("Pass --client <id> or --all")
    state = LocalStateStore(args.state_dir)
    sink = _snowflake_sink()
    try:
        for d in dirs:
            if not d.is_dir():
                raise ScraperError(f"No scraper output at {d}")
            files, rows, runs = _load_client_dir(sink, d, state)
            try:
                cfg = load_config(find_client_config(d.name, args.configs_dir))
                n_comp, n_tax = _sync_client_metadata(sink.conn, cfg)
            except ScraperError as e:
                logging.warning("Metadata for %s not synced: %s", d.name, e)
                n_comp, n_tax = 0, 0
            print(f"OK  {d.name}: {files} file(s), {rows} new row(s) -> RAW.RECORDS, "
                  f"{runs} run(s) -> RAW.RUNS, {n_comp} competitor(s), {n_tax} taxonomy row(s)")
    finally:
        sink.close()
    return 0


def cmd_init_client(args) -> int:
    from ci_scraper.builder import build_client_config, parse_competitor_spec, write_client_config

    if not args.competitor:
        raise ScraperError("Pass at least one --competitor 'Name:kw1,kw2|https://pricing.url'")
    comps = [parse_competitor_spec(c) for c in args.competitor]
    cfg = build_client_config(
        client_id=args.id,
        client_name=args.name,
        domain=args.domain,
        country=args.country,
        language=args.language,
        currency=args.currency,
        market_keywords=args.market_keyword or (),
        own_brands=args.own_brand or (),
        competitors=comps,
        industry_context=args.industry_context,
        search_trends=not args.no_trends,
    )
    validate_sources(cfg)
    path = write_client_config(cfg, args.configs_dir, overwrite=args.overwrite)
    print(f"OK  wrote {path} ({len(cfg.competitors)} competitors, {len(cfg.sources)} generated sources)")
    return 0


def cmd_pipeline(args) -> int:
    from ci_scraper.sinks.snowflake import SnowflakeSink
    from ci_scraper.snowflake_conn import connect

    configs = [load_config(p) for p in _config_paths(args)]
    for cfg in configs:
        validate_sources(cfg)

    runnable = [cfg for cfg in configs if _has_sources(cfg, args.frequency)]
    if not runnable:
        raise ScraperError("Nothing to run: no source of any client was selected")

    sinks: list = [JsonlSink(args.out_dir)]
    state = LocalStateStore(args.state_dir)
    worst = 0
    for cfg in runnable:
        summary = _run_client_locked(args, cfg, sinks, state)
        _print_summary(cfg, summary)
        if summary.failed:
            worst = 1

    if args.dry_run:
        return worst

    with connect() as conn:
        sink = SnowflakeSink(conn, owns_conn=False)   # conn is used for enrich and checks next
        try:
            for cfg in configs:
                client_dir = Path(args.out_dir) / cfg.client.id
                files, rows, runs = (
                    _load_client_dir(sink, client_dir, state) if client_dir.is_dir() else (0, 0, 0)
                )
                n_comp, n_tax = _sync_client_metadata(conn, cfg)
                print(f"OK  {cfg.client.id}: {files} file(s), {rows} new row(s) -> RAW.RECORDS, "
                      f"{runs} run(s) -> RAW.RUNS, {n_comp} competitor(s), {n_tax} taxonomy row(s)")
        finally:
            sink.close()

        if not args.skip_enrich:
            _run_enrich(
                conn,
                max_rows=args.max_rows,
                weeks=args.weeks,
                timeout=args.timeout,
                no_insights=args.no_insights,
            )
        if not args.skip_check:
            worst = max(worst, _run_checks(conn, Path(args.checks_dir)))
    return worst


def cmd_connectors(_args) -> int:
    for name, cls in registry.available().items():
        print(f"{name:<22} -> {cls.default_record_type:<10} {cls.description}")
    return 0


def cmd_clients(args) -> int:
    ids = [p.stem for p in client_config_paths(args.configs_dir)]
    print(json.dumps(ids) if args.json else "\n".join(ids))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="ci-scraper", description=__doc__)
    p.add_argument("--configs-dir", default="configs/clients")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="scrape one client or all clients")
    run.add_argument("--client")
    run.add_argument("--all", action="store_true", help="run every client config")
    run.add_argument("--frequency", help="only sources with this frequency tag (daily, weekly, ...)")
    run.add_argument("--source", action="append", help="only this source id (repeatable)")
    run.add_argument("--limit", type=int, help="max records per source (smoke test; state not saved)")
    run.add_argument("--dry-run", action="store_true", help="fetch but write nothing")
    run.add_argument("--out-dir", default="data/out")
    run.add_argument("--state-dir", default="data/state")
    run.add_argument("--snowflake", action="store_true",
                     help="also load records into Snowflake RAW.RECORDS (env: SNOWFLAKE_*)")
    run.set_defaults(func=cmd_run)

    sfs = sub.add_parser("sf-setup", help="create/refresh Snowflake objects (sql/[0-9]*.sql)")
    sfs.add_argument("--sql-dir", default="sql")
    sfs.add_argument("--only", action="append", help="only files starting with this prefix, e.g. 02")
    sfs.set_defaults(func=cmd_sf_setup)

    sfe = sub.add_parser("sf-enrich", help="score new rows with Cortex AI (CALL ENRICHED.REFRESH)")
    sfe.add_argument("--max-rows", type=int, default=2000,
                     help="max rows scored per step per run (cost guard)")
    sfe.add_argument("--weeks", type=int, default=8, help="weeks of weekly summaries to maintain")
    sfe.add_argument("--timeout", type=int, default=3600, help="statement timeout, seconds")
    sfe.add_argument("--no-insights", action="store_true",
                     help="skip the AI market brief / SWOT (MART.REFRESH_INSIGHTS)")
    sfe.set_defaults(func=cmd_sf_enrich)

    sfa = sub.add_parser("sf-deploy-app", help="upload and (re)create the Streamlit dashboard")
    sfa.add_argument("--app-dir", default="apps/ci_dashboard")
    sfa.add_argument("--name", default="CI_DASHBOARD")
    sfa.add_argument("--title", default="Competitive Intelligence")
    sfa.add_argument("--warehouse", help="query warehouse (default: the session's)")
    sfa.set_defaults(func=cmd_sf_deploy_app)

    sfc = sub.add_parser("sf-check", help="run data-quality checks (sql/checks/*.sql)")
    sfc.add_argument("--checks-dir", default="sql/checks")
    sfc.set_defaults(func=cmd_sf_check)

    sfl = sub.add_parser("sf-load", help="load existing JSON-lines output into Snowflake")
    sfl.add_argument("--client")
    sfl.add_argument("--all", action="store_true")
    sfl.add_argument("--out-dir", default="data/out")
    sfl.add_argument("--state-dir", default="data/state",
                     help="where the run locks are; a run still writing is waited for")
    sfl.set_defaults(func=cmd_sf_load)

    val = sub.add_parser("validate", help="check client config files")
    val.add_argument("--client")
    val.add_argument("--all", action="store_true")
    val.set_defaults(func=cmd_validate)

    sub.add_parser("connectors", help="list connector types").set_defaults(func=cmd_connectors)

    cl = sub.add_parser("clients", help="list client ids")
    cl.add_argument("--json", action="store_true")
    cl.set_defaults(func=cmd_clients)

    ic = sub.add_parser("init-client", help="generate a keyword-driven client YAML config")
    ic.add_argument("--id", help="client id (defaults to slugified --name)")
    ic.add_argument("--name", required=True, help="client display name")
    ic.add_argument("--domain", default="", help="industry / domain label")
    ic.add_argument("--country", default="us", help="ISO-2 country code (default: us)")
    ic.add_argument("--language", default="en", help="ISO-2 language code (default: en)")
    ic.add_argument("--currency", help="ISO-4217 currency hint, e.g. USD, INR, EUR")
    ic.add_argument("--market-keyword", action="append", help="market-level keyword (repeatable)")
    ic.add_argument("--own-brand", action="append", help="client's own brand name (repeatable)")
    ic.add_argument("--competitor", action="append",
                    help="competitor spec 'Name:kw1,kw2|https://pricing.url' (repeatable)")
    ic.add_argument("--industry-context", help="industry description for Cortex AI news relevance")
    ic.add_argument("--no-trends", action="store_true", help="disable Google Trends auto source")
    ic.add_argument("--overwrite", action="store_true", help="overwrite an existing client config")
    ic.set_defaults(func=cmd_init_client)

    pl = sub.add_parser("pipeline", help="end-to-end: validate -> scrape -> sf-load -> sf-enrich -> sf-check")
    pl.add_argument("--client")
    pl.add_argument("--all", action="store_true", help="run pipeline for every client config")
    pl.add_argument("--frequency", help="only sources with this frequency tag (daily, weekly, ...)")
    pl.add_argument("--limit", type=int, help="max records per source (smoke test)")
    pl.add_argument("--dry-run", action="store_true", help="scrape in dry-run mode without Snowflake steps")
    pl.add_argument("--out-dir", default="data/out")
    pl.add_argument("--state-dir", default="data/state")
    pl.add_argument("--checks-dir", default="sql/checks")
    pl.add_argument("--max-rows", type=int, default=2000)
    pl.add_argument("--weeks", type=int, default=8)
    pl.add_argument("--timeout", type=int, default=3600)
    pl.add_argument("--skip-enrich", action="store_true")
    pl.add_argument("--skip-check", action="store_true")
    pl.add_argument("--no-insights", action="store_true")
    pl.set_defaults(func=cmd_pipeline)
    return p


def main(argv: list[str] | None = None) -> int:
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    # The Snowflake connector is very chatty at INFO (and logs local cloud credential ids).
    logging.getLogger("snowflake").setLevel(logging.WARNING)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    try:
        return args.func(args)
    except ScraperError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
