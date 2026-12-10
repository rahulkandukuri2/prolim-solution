# ci-scraper: competitive intelligence on Snowflake

Collects public data about a client's competitors (news, app-store reviews and listings, pricing pages
and their history, new product pages, search interest), lands it in Snowflake, scores it with
Cortex AI and shows it in a Streamlit-in-Snowflake dashboard. Each client is one YAML file;
nothing in the code is specific to a client or an industry.

```
configs/clients/<client>.yaml
   -> ci-scraper run        fetch from the web    -> data/out/<client>/*.jsonl  (+ data/state/<client>.json)
   -> ci-scraper sf-load    load into Snowflake   -> RAW.RECORDS, RAW.RUNS       (CORE views update by themselves)
   -> ci-scraper sf-enrich  Cortex AI             -> ENRICHED.*, MART.*          (sentiment, topics, prices, brief, SWOT)
   -> ci-scraper sf-check   data-quality checks   -> RAW.QUALITY_RESULTS
```

`ci-scraper pipeline` runs all four. Scraping always writes local files first, so a Snowflake outage
never loses a run; the next load catches up.

## Quick start

```powershell
uv sync --python 3.11 --extra snowflake --extra trends --extra browser --extra dev
.venv\Scripts\Activate.ps1

ci-scraper validate --all                          # check the client configs
ci-scraper run --client dishtv --limit 5 --dry-run # smoke test: fetches, writes nothing
```

Snowflake credentials go in `.env` (see the runbook, section 1.2), then `ci-scraper sf-setup` creates
the schemas and `ci-scraper pipeline --client <id>` runs everything.

The full walk-through (setup, configuring a client, each step, scheduling, troubleshooting) is
[RUNBOOK_FETCH_DATA.md](RUNBOOK_FETCH_DATA.md).

## Configuration

- **A client**: `configs/clients/<id>.yaml`, starting from [`_template.yaml`](configs/clients/_template.yaml),
  or generated with `ci-scraper init-client`. Sources are generated from each competitor's keywords,
  app ids and pricing pages (`auto_sources`); hand-written sources go under `sources`.
  `ci-scraper connectors` lists the source types and their parameters.
- **Snowflake**: `SNOWFLAKE_*` variables in `.env` (key-pair login preferred).
- **AI models**: `CI_MODEL_FAST` (row-level scoring and extraction, default `claude-haiku-4-5`) and
  `CI_MODEL_SMART` (market brief and SWOT, default `claude-sonnet-4-5`). `sf-setup` writes them into
  the procedures, so re-run it after changing them. Check the model is available to Cortex in your
  account's region first.

## Repository layout

| Path | What it is |
|---|---|
| `src/ci_scraper/` | the scraper: CLI, runner, connectors (one per source type), sinks (JSON lines, Snowflake) |
| `sql/01_raw.sql` ... `05_mart.sql` | Snowflake objects, applied in order by `sf-setup` (RAW, CORE, ENRICHED, APP, MART) |
| `sql/checks/` | data-quality checks: each file selects the rows breaking one rule |
| `apps/ci_dashboard/` | Streamlit-in-Snowflake dashboard (`ci-scraper sf-deploy-app`) |
| `automation/` | Windows Task Scheduler scripts for the daily and weekly runs |
| `configs/clients/` | one YAML per client |
| `tests/` | offline tests: no network, no Snowflake |
| `sessions/`, `reports/` | work log and analysis reports |
| `CI_SOLUTION_PLAN.md`, `SOLUTION_DELIVERY_PLAN_6W.md` | solution outline, pitch and delivery plan |

## Development

```powershell
python -m pytest -q
python -m ruff check src tests apps
```

CI runs both on Linux (Python 3.11 and 3.14) and Windows (Python 3.14) for every pull request.

Dependency versions are pinned in `uv.lock`; `uv sync` installs exactly those. After changing
dependencies in `pyproject.toml`, run `uv lock` and commit `uv.lock` with it (CI fails otherwise).
`uv sync` also removes packages the lock does not list, so name every extra you use (or `--all-extras`).

## Ground rules for collecting

The scraper reads only public pages and respects robots.txt: a disallowed page is skipped, a site
whose robots.txt answers 401/403 is treated as refusing automated access, and one whose robots.txt
cannot be read is skipped for that run. One exception: Google Play reviews are always collected,
although Play's robots.txt disallows `/_`, where they are read from (Play listings are allowed and
checked). Apple's robots.txt disallows its reviews feed, so App Store reviews are off by default
(`auto_sources.app_store_reviews`). Bot checks (Cloudflare, Sucuri, ...) are never solved or
bypassed. Requests to each site are rate-limited. Reviewer names are never stored.
