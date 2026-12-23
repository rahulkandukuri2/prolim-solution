# Runbook: fetching competitor data end to end

How to go from a client YAML to fresh data in Snowflake. The commands are for **Windows PowerShell** and run from the project root (`prolim_solution\`).

```
configs/clients/<client>.yaml
   -> ci-scraper run        fetch from the web    -> data/out/<client>/*.jsonl   (+ data/state/<client>.json)
   -> ci-scraper sf-load    load into Snowflake   -> RAW.RECORDS, RAW.RUNS        (CORE views update automatically)
   -> ci-scraper sf-enrich  Cortex AI             -> ENRICHED.*, MART.*           (brief, SWOT)
   -> ci-scraper sf-check   data-quality checks   -> RAW.QUALITY_RESULTS
```

`ci-scraper pipeline` runs all four steps in one go.

---

## 1. One-time setup

### 1.1 Python environment

Requires Python 3.11 or newer (the commands below make the venv with 3.11 through `uv`).

```powershell
uv sync --python 3.11 --extra snowflake --extra trends --extra browser --extra dev   # versions from uv.lock
.venv\Scripts\python.exe -m playwright install chromium     # for JS-only pages (Tata Play packs, Sun Direct)
.venv\Scripts\Activate.ps1                                   # after this, `ci-scraper` is on PATH
```

| Extra | Needed for |
|---|---|
| `snowflake` | `sf-*` commands and `pipeline` |
| `trends` | `google_trends` source (share of search) |
| `browser` | pages that only render with JavaScript (`render: auto` / `browser`) |
| `dev` | `pytest`, `ruff` |

> **OneDrive note:** the project lives in a synced OneDrive folder. If `uv sync` fails with *Access is denied* on a `.dist-info` folder, pause OneDrive syncing and retry.

Check that the setup works:

```powershell
ci-scraper connectors              # lists 11 connector types
ci-scraper validate --all          # OK  dishtv: 5 competitors, 69 enabled sources
python -m pytest -q                # all tests pass, no network needed
```

### 1.2 Snowflake credentials (`.env`)

`.env` in the project root (never commit it):

```ini
SNOWFLAKE_ACCOUNT=<org>-<account>
SNOWFLAKE_USER=<user>
SNOWFLAKE_PRIVATE_KEY_PATH=rsa_key.p8      # key-pair login (preferred)
# SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=...     # only if the key is encrypted
# SNOWFLAKE_PASSWORD=...                   # fallback, used only when no key path is set
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=COMPETITIVE_INTEL
# SNOWFLAKE_ROLE=...
```

The public key must be attached to the user (`ALTER USER <user> SET RSA_PUBLIC_KEY='...'`). See `sessions/2026-11-20_snowflake-key-pair-auth.md`.

### 1.3 Snowflake objects (first time, or after changing `sql/`)

```powershell
ci-scraper sf-setup                # applies sql/01_raw.sql ... 05_mart.sql in order
ci-scraper sf-setup --only 02      # re-apply a single file
```

Cortex AI must be available in the account's region. A trial account blocked it; see `sessions/2026-11-20_phase3-ai-enrichment.md`.

The AI models are set when the SQL is applied: `CI_MODEL_FAST` (row scoring and page extraction, default `claude-haiku-4-5`) and `CI_MODEL_SMART` (market brief and SWOT, default `claude-sonnet-4-5`). To switch, set them in `.env` and run `ci-scraper sf-setup --only 03` and `--only 05`.

---

## 2. Configure what to fetch

Each client has one file: `configs/clients/<client_id>.yaml`. `_template.yaml` documents every option.

- `client.keywords` gives market-level news searches.
- `competitors[]` sets each competitor's `keywords` (news), `apps` (Play / App Store ids), `website` (new-page discovery), `pricing_urls`, `search_term` (Google Trends) and `review_keywords` (see 6.3).
- `auto_sources` turns each signal on or off and sets look-back windows (`review_days`, `news_max_age_days`, ...).
- `sources[]` adds hand-written extras: a single page, an RSS feed, the archive history of a page.

Options any source can set:

| Field | Meaning |
|---|---|
| `frequency` | tag used by `--frequency` (`daily`, `weekly`, ...) |
| `enabled: false` | switch off without deleting |
| `rate_limit_seconds` | minimum gap between requests to the same host (default 2) |
| `timeout_seconds` | for slow sites (default 30) |
| `respect_robots` | leave `true`; a source whose page robots.txt disallows is *skipped*, not failed |

Generate a config for a new client:

```powershell
ci-scraper init-client --name "Acme Bank" --domain banking --country in --currency INR `
  --market-keyword "digital banking India" `
  --competitor "Rival Bank:Rival Bank,RivalPay|https://rivalbank.example/pricing"
ci-scraper validate --client acme_bank
```

Then add app ids, `website` and so on by hand, and run `validate` again.

---

## 3. Fetch data

### 3.1 Smoke test (writes nothing)

```powershell
ci-scraper run --client dishtv --dry-run                         # every source, nothing saved
ci-scraper run --client dishtv --limit 5                         # at most 5 records per source; state not advanced
ci-scraper run --client dishtv --dry-run --source web_tata_play_packs --source trends_search
```

The per-source summary at the end is the thing to read:

```
  ok      play_reviews_tata_play              2170 records    30.2s
  warn    news_sun_direct_sun_direct_go          0 records     4.2s  source returned nothing
  skipped web_rival_offers                       0 records     0.0s  robots.txt disallows ...
  failed  web_trai_performance_reports           0 records   109.1s  ConnectionError: ... Read timed out.
  total: 29197 records, 1 failed source(s), 9 warning(s)
```

| Status | Meaning | Action |
|---|---|---|
| `ok` | fetched; 0 records just means nothing new since the last run | none |
| `warn` | fetched, but the data looks incomplete (empty, far below usual volume, page needs a browser, hit `review_max`) | read the note |
| `skipped` | robots.txt disallows the address, or the site's robots.txt could not be read this run (server error or unreachable; retried next run) | find another source; do not override |
| `failed` | error; other sources still ran. Records collected before the error are kept, and the source retries from its old watermark next run | see section 7 |

### 3.2 Real fetch, local files only

```powershell
ci-scraper run --client dishtv                       # all sources
ci-scraper run --client dishtv --frequency daily     # only sources tagged daily
ci-scraper run --all --frequency weekly              # every client, weekly sources
```

Writes:

- `data/out/<client>/<run_id>.jsonl`: one record per line (client, source, competitor, record_type, payload, url, content_hash, ...)
- `data/out/<client>/_runs.jsonl`: one summary line per run
- `data/state/<client>.json`: watermarks, so the next run fetches only new items

Which sources are daily and which weekly (dishtv):

| Daily | Weekly |
|---|---|
| news (Bing), Play/App Store reviews and listing stats, pricing pages, TRAI RSS and press releases | Google Trends, sitemap new-page discovery, Internet Archive price history, home pages, TRAI reports |

Leaving out `--frequency` runs both.

### 3.3 Load into Snowflake

```powershell
ci-scraper sf-load --client dishtv        # loads every file in data/out/dishtv not yet loaded
```

Files already loaded are skipped, so re-running is safe, and a Snowflake outage never loses scraped data: load later. If a run of the client is still going, the load waits for it to finish, so it never loads a half-written file. Also syncs the competitor list and the client's taxonomy.

Alternatively, `ci-scraper run --client dishtv --snowflake` writes to Snowflake during the run.

### 3.4 AI enrichment and checks

```powershell
ci-scraper sf-enrich                      # Cortex: sentiment, topics, price extraction, weekly summaries, brief + SWOT
ci-scraper sf-enrich --max-rows 5000      # raise the per-step cap when catching up on a backlog
ci-scraper sf-enrich --no-insights        # skip the market brief / SWOT
ci-scraper sf-check                       # 22 checks: PASS / WARN / FAIL / ERROR
```

A check that cannot run (`ERROR`, e.g. a view it reads is missing) counts as failed when its severity is `error`.

`--max-rows` (default 2000 per step per run) is the cost guard. A large backfill is enriched over several runs.

### 3.5 Everything in one command

```powershell
ci-scraper pipeline --client dishtv                       # validate -> run -> sf-load -> sf-enrich -> sf-check
ci-scraper pipeline --client dishtv --frequency daily
ci-scraper pipeline --all --skip-enrich                    # fetch + load + check, no Cortex spend
ci-scraper pipeline --client dishtv --dry-run              # fetch only, no Snowflake steps
```

Exit code `0` means everything is OK. `1` means a source failed or a check failed. `2` means a config or setup error, including a `--frequency` that no source uses.

---

## 4. Run it on a schedule

`automation/run_scrape.ps1` runs fetch -> sf-load -> sf-enrich -> sf-check and appends everything to `data/logs/<date>.log`:

```powershell
.\automation\run_scrape.ps1 -Frequency daily
.\automation\run_scrape.ps1 -Frequency weekly -Client dishtv
.\automation\run_scrape.ps1 -LocalOnly        # fetch only
.\automation\run_scrape.ps1 -NoEnrich         # no Cortex
```

Register Windows Task Scheduler jobs (daily 07:00, weekly Monday 07:30):

```powershell
.\automation\register_tasks.ps1
.\automation\register_tasks.ps1 -DailyAt 06:00
.\automation\register_tasks.ps1 -Remove
```

These tasks only run while you are logged on. Missed runs (laptop off) start when the machine is next available.

---

## 5. Verify the data arrived

```powershell
Get-Content data\logs\$(Get-Date -Format yyyy-MM-dd).log -Tail 40
ci-scraper sf-check
```

In Snowflake:

```sql
-- latest runs and their per-source results
SELECT * FROM COMPETITIVE_INTEL.RAW.RUNS ORDER BY started_at DESC LIMIT 5;

-- what landed today, by type and competitor
SELECT record_type, competitor, COUNT(*) AS n
FROM COMPETITIVE_INTEL.RAW.RECORDS
WHERE scraped_at >= CURRENT_DATE
GROUP BY 1, 2 ORDER BY 1, 2;
```

The dashboard is `COMPETITIVE_INTEL.APP.CI_DASHBOARD` (redeploy with `ci-scraper sf-deploy-app`). Its **Data health** tab shows the same checks.

---

## 6. What each source fetches

| Connector | Record type | Source | Incremental by |
|---|---|---|---|
| `bing_news` / `gdelt_news` | news | keyword search (+ article text when robots.txt allows) | URLs already seen |
| `rss_feed` | news | any RSS/Atom feed, keyword-filtered | entry ids already seen |
| `google_play_reviews` | review | Play reviews per language, newest first | `last_review_at` watermark + look-back window |
| `google_play_app`, `app_store_app` | app_stats | rating, rating counts, installs, version | one snapshot per day |
| `app_store_reviews` | review | Apple customer-reviews feed | review ids already seen |
| `web_page` | web_page | a page's main text and published prices | emits only when the text changes |
| `sitemap` | site_page | new pricing, offer and product pages in the site's sitemap | page ids already seen |
| `web_archive` | page_snapshot | monthly past copies of a pricing page (Internet Archive) | last month collected |
| `google_trends` | trend | search interest, all competitors on one scale | full window each run |

List them with their parameters: `ci-scraper connectors`.

### 6.1 Known limitations (dry run of 2026-12-07)

- **No App Store reviews.** Apple's robots.txt disallows the reviews feed, so `auto_sources` no longer generates `ios_reviews_*` sources (`app_store_reviews: true` brings them back; with `respect_robots` on they are skipped). iOS listing stats still arrive. Google Play is the customer-voice source: its reviews are always collected, although Play's robots.txt disallows `/_`, where they are read from.
- **JS-only pages** (Tata Play packs, Sun Direct home) need Playwright and Chromium (1.1). Without them the source shows `warn ... this page needs a browser`.
  News articles built with JavaScript (e.g. ptinews.com) also use it; without it they keep their title and summary but get no `article_text`. A bot check (Cloudflare, Sucuri) is never opened in the browser.
- **Some news keywords return nothing** ("Sun Direct DTH", "Sun Direct GO", "Prasar Bharati DTH"). Rephrase or remove them in the YAML.
- **trai.gov.in is slow.** Its reports page has `timeout_seconds: 90`.

### 6.2 First run of a source = backfill

- Play reviews with `review_days: 183` walk back 6 months on their first run, or when their state predates the window setting. Airtel alone is about 23,000 reviews and takes about 5 minutes. Later runs fetch only new reviews.
- `web_archive` collects up to 3 years of monthly copies on its first run.
- `sitemap` records the site's current pages as a baseline (`is_new: false`). Only later additions are flagged `is_new: true`.

Expect the first full run to take about 15–20 minutes, and a normal daily run about 3–5 minutes.

### 6.3 Apps that sell more than the tracked market

The Airtel Thanks app covers mobile, broadband and DTH. To keep only DTH reviews (title or text must name one of the words; whole-word, case-insensitive):

```yaml
  - id: airtel_dth
    review_keywords: [DTH, dish, set top box, set-top box, channel, channels, Xstream]
```

This is currently **off** for Airtel. Turning it on makes Airtel's review numbers incomparable with the unfiltered history already loaded.

---

## 7. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `error: Pass --client <id> or --all` | add `--client dishtv` or `--all` |
| `Unknown source ids` | `--source` takes ids from the config; see `ci-scraper validate` and the run summary |
| `No module named ...` / `ci-scraper` not found | venv not activated or extras missing; redo 1.1 |
| `Private key not found` | `SNOWFLAKE_PRIVATE_KEY_PATH` is relative to the folder you run from; run from the project root |
| `failed ... Read timed out` | site slow or down; add `timeout_seconds` to that source. Next run retries automatically |
| `warn source returned N items, usually about M` | the site changed layout or is rate-limiting; open the URL and compare |
| `warn stopped at max_reviews=...` | raise `auto_sources.review_max`; the window will be walked again next run |
| `failed ... returned a block or captcha page` | the site is blocking automated access; drop the source or find an official feed |
| `freshness_client_data` WARN in `sf-check` | nothing loaded in 36 h: run the pipeline, check that the scheduled task exists |
| News items from one site never have `article_text` | either the site refused us (HTTP 401/403 on the article or on its robots.txt, or a bot-check page such as Cloudflare or Sucuri) and is listed under `_blocked_hosts` in `data/state/<client>.json`, retried after 30 days or sooner if you delete its entry; or its articles are built with JavaScript and Playwright/Chromium is not installed (1.1); or its robots.txt disallows us, which is respected |
| Want to re-fetch one source from scratch | remove its key from `data/state/<client>.json` and run that source with `--source <id>` |
| Nothing loaded but `run` worked | run `ci-scraper sf-load --client <id>`; `run` alone writes only local files unless `--snowflake` is given |

---

## 8. Quick reference

```powershell
.venv\Scripts\Activate.ps1
ci-scraper validate --all
ci-scraper run --client dishtv --dry-run              # what would be fetched
ci-scraper pipeline --client dishtv                   # fetch + load + enrich + check
ci-scraper sf-check                                   # health
.\automation\register_tasks.ps1                       # schedule it
```
