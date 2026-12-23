"""Snowflake sink: PUT a JSON-lines file to RAW.LANDING, then COPY INTO RAW.RECORDS.

PUT + COPY is Snowflake's bulk path and is idempotent per file name: COPY's load
history skips a file it has already loaded, so re-running a backfill is safe.
Expects RAW objects from sql/01_raw.sql in the connection's current database.
"""

from __future__ import annotations

import hashlib
import json
import logging
import tempfile
from pathlib import Path
from typing import Any, Iterator

from ci_scraper.models import Record

log = logging.getLogger(__name__)

STAGE = "RAW.LANDING"

_COPY_RECORDS = """
COPY INTO RAW.RECORDS (
    CLIENT_ID, SOURCE_ID, SOURCE_TYPE, COMPETITOR, RECORD_TYPE, RECORD_KEY,
    PAYLOAD, URL, SCRAPED_AT, RUN_ID, CONTENT_HASH, SOURCE_FILE
)
FROM (
    SELECT
        $1:client_id::STRING, $1:source_id::STRING, $1:source_type::STRING,
        $1:competitor::STRING, $1:record_type::STRING, $1:record_key::STRING,
        $1:payload, $1:url::STRING, $1:scraped_at::TIMESTAMP_TZ,
        $1:run_id::STRING, $1:content_hash::STRING, METADATA$FILENAME
    FROM @{stage}/{prefix}
)
FILES = ('{name}')
FILE_FORMAT = (FORMAT_NAME = 'RAW.JSONL_FORMAT')
ON_ERROR = 'ABORT_STATEMENT'
"""

_MERGE_RUN = """
MERGE INTO RAW.RUNS t
USING (SELECT PARSE_JSON(%s) AS s) src
ON t.RUN_ID = src.s:run_id::STRING AND t.CLIENT_ID = src.s:client_id::STRING
WHEN NOT MATCHED THEN INSERT (
    RUN_ID, CLIENT_ID, STARTED_AT, FINISHED_AT, FREQUENCY, DRY_RUN,
    TOTAL_RECORDS, FAILED_SOURCES, SUMMARY
) VALUES (
    src.s:run_id::STRING, src.s:client_id::STRING, src.s:started_at::TIMESTAMP_TZ,
    src.s:finished_at::TIMESTAMP_TZ, src.s:frequency::STRING, src.s:dry_run::BOOLEAN,
    src.s:total_records::NUMBER, src.s:failed_sources::NUMBER, src.s
)
"""


def _file_uri(path: Path) -> str:
    # PUT wants forward slashes, also on Windows; quoting allows spaces in the path.
    return "file://" + path.resolve().as_posix().replace("'", "\\'")


def _json_lines(path: Path) -> Iterator[str]:
    """The non-empty lines of a JSON-lines file, without their line ends.

    Not str.splitlines(): it also splits at characters such as U+2028 and U+0085, which JSON
    allows inside a string and which people do paste into reviews.
    """
    with path.open(encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield line.rstrip("\n")


class SnowflakeSink:
    def __init__(self, conn, *, owns_conn: bool = True):
        """owns_conn=False: the caller keeps using ``conn`` after the sink, and closes it."""
        self.conn = conn
        self.owns_conn = owns_conn
        self._tmp = tempfile.TemporaryDirectory(prefix="ci_scraper_sf_")

    # -- low-level: load one local JSON-lines file -----------------------------------
    def load_file(self, path: Path, client_id: str) -> int:
        """PUT ``path`` to the stage and COPY it into RAW.RECORDS. Returns rows loaded."""
        prefix = f"records/{client_id}/"
        cur = self.conn.cursor()
        try:
            cur.execute(f"PUT '{_file_uri(path)}' @{STAGE}/{prefix} AUTO_COMPRESS=TRUE OVERWRITE=FALSE")
            put = cur.fetchone()
            staged_name = put[1]  # target name, e.g. <file>.jsonl.gz
            cur.execute(_COPY_RECORDS.format(stage=STAGE, prefix=prefix, name=staged_name))
            loaded = 0
            for row in cur.fetchall():
                # Columns: file, status, rows_parsed, rows_loaded, ... ; or a single
                # "Copy executed with 0 files processed." row when already loaded.
                if len(row) > 3 and isinstance(row[3], int):
                    loaded += row[3]
            if loaded == 0:
                log.info("%s: nothing new loaded (already in RAW.RECORDS)", staged_name)
            return loaded
        finally:
            cur.close()

    # -- Sink protocol ---------------------------------------------------------------
    def write(self, records: list[Record]) -> int:
        if not records:
            return 0
        first = records[0]
        path = Path(self._tmp.name) / f"{first.run_id}__{first.source_id}.jsonl"
        with path.open("w", encoding="utf-8") as f:
            for r in records:
                f.write(r.to_json() + "\n")
        try:
            return self.load_file(path, first.client_id)
        finally:
            path.unlink(missing_ok=True)

    def log_run(self, summary: dict[str, Any]) -> None:
        cur = self.conn.cursor()
        try:
            cur.execute(_MERGE_RUN, (json.dumps(summary, default=str, ensure_ascii=False),))
        finally:
            cur.close()

    def close(self) -> None:
        self._tmp.cleanup()
        if self.owns_conn:
            self.conn.close()

    def logged_runs(self, client_id: str) -> set[str]:
        cur = self.conn.cursor()
        try:
            cur.execute("SELECT RUN_ID FROM RAW.RUNS WHERE CLIENT_ID = %s", (client_id,))
            return {row[0] for row in cur.fetchall()}
        finally:
            cur.close()

    def loaded_sources(self, client_id: str) -> dict[str, set[str]]:
        """{run_id: the source ids of that run already in RAW.RECORDS}."""
        cur = self.conn.cursor()
        try:
            cur.execute("SELECT DISTINCT RUN_ID, SOURCE_ID FROM RAW.RECORDS WHERE CLIENT_ID = %s",
                        (client_id,))
            loaded: dict[str, set[str]] = {}
            for run_id, source_id in cur.fetchall():
                loaded.setdefault(run_id, set()).add(source_id)
            return loaded
        finally:
            cur.close()

    def load_missing(self, path: Path, client_id: str, loaded: set[str]) -> int:
        """Load only the lines of a run file whose source is not in RAW.RECORDS yet.

        For a run loaded live by ``run --snowflake`` in which some sources' loads failed:
        their records are only in the local file. The file holding the missing lines is
        named after its content, so COPY's load history still makes a retry safe.
        """
        lines = [line for line in _json_lines(path) if json.loads(line).get("source_id") not in loaded]
        if not lines:
            return 0
        body = "\n".join(lines) + "\n"
        digest = hashlib.sha256(body.encode("utf-8")).hexdigest()[:12]
        part = Path(self._tmp.name) / f"{path.stem}__missing_{digest}.jsonl"
        part.write_text(body, encoding="utf-8")
        try:
            return self.load_file(part, client_id)
        finally:
            part.unlink(missing_ok=True)


def backfill_client_dir(sink: SnowflakeSink, client_dir: Path) -> tuple[int, int, int]:
    """Load every run file under data/out/<client_id>/ plus its _runs.jsonl.

    Callers hold the client's state lock (cli._load_client_dir), so no run is still writing
    one of the files.

    Sources already in RAW.RECORDS for a run are not loaded again: they were loaded by an
    earlier backfill or live by ``run --snowflake`` (which stages per-source files under
    different names, so COPY's load history alone would not catch them). A run with some
    of its sources loaded gets the others; a run with none is loaded file by file.
    Returns (files_loaded, rows_loaded, runs_logged); runs already in RAW.RUNS are not
    sent again. Safe to re-run.
    """
    client_id = client_dir.name
    loaded = sink.loaded_sources(client_id)
    files, rows = 0, 0
    for path in sorted(p for p in client_dir.glob("*.jsonl") if not p.name.startswith("_")):
        if path.stem in loaded:
            n = sink.load_missing(path, client_id, loaded[path.stem])
            if not n:
                continue
        else:
            n = sink.load_file(path, client_id)
        log.info("%s: %d rows", path.name, n)
        files += 1
        rows += n
    runs = 0
    runs_file = client_dir / "_runs.jsonl"
    if runs_file.exists():
        logged = sink.logged_runs(client_id)
        for line in _json_lines(runs_file):
            summary = json.loads(line)
            if summary.get("run_id") in logged:
                continue
            sink.log_run(summary)
            runs += 1
    return files, rows, runs


_MERGE_COMPETITORS = """
MERGE INTO RAW.COMPETITORS t
USING (SELECT column1::STRING AS CLIENT_ID, column2::STRING AS COMPETITOR_ID, column3::STRING AS NAME,
              column4::STRING AS COMPETITOR_GROUP, column5::BOOLEAN AS IS_CLIENT,
              column6::STRING AS WEBSITE, column7::NUMBER AS SORT_ORDER
       FROM VALUES {rows}) s
ON t.CLIENT_ID = s.CLIENT_ID AND t.COMPETITOR_ID = s.COMPETITOR_ID
WHEN MATCHED THEN UPDATE SET NAME = s.NAME, COMPETITOR_GROUP = s.COMPETITOR_GROUP,
    IS_CLIENT = s.IS_CLIENT, WEBSITE = s.WEBSITE, SORT_ORDER = s.SORT_ORDER,
    UPDATED_AT = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (CLIENT_ID, COMPETITOR_ID, NAME, COMPETITOR_GROUP, IS_CLIENT, WEBSITE, SORT_ORDER)
    VALUES (s.CLIENT_ID, s.COMPETITOR_ID, s.NAME, s.COMPETITOR_GROUP, s.IS_CLIENT, s.WEBSITE, s.SORT_ORDER)
"""


def sync_competitors(conn, cfg) -> int:
    """Upsert the client's configured competitors (plus the 'market' pseudo-competitor)."""
    from ci_scraper.config import MARKET

    rows = [
        (cfg.client.id, c.id, c.name, c.group, c.is_client, c.website, i)
        for i, c in enumerate(cfg.competitors, start=1)
    ]
    known = {r[1] for r in rows}
    for b in cfg.client.own_brands:   # the client's own brands, for naming and benchmarking
        if b.id not in known:
            rows.append((cfg.client.id, b.id, b.name, "client", True, None, len(rows) + 1))
    rows.append((cfg.client.id, MARKET, "Market (industry)", "market", False, None, len(rows) + 1))
    values = ", ".join(["(%s, %s, %s, %s, %s, %s, %s)"] * len(rows))
    cur = conn.cursor()
    try:
        cur.execute(_MERGE_COMPETITORS.format(rows=values), [v for row in rows for v in row])
    finally:
        cur.close()
    return len(rows)


_MERGE_TAXONOMY = """
MERGE INTO ENRICHED.TAXONOMY t
USING (SELECT %s AS CLIENT_ID, %s AS RECORD_TYPE, %s AS KIND, PARSE_JSON(%s)::ARRAY AS LABELS) s
ON t.CLIENT_ID = s.CLIENT_ID AND t.RECORD_TYPE = s.RECORD_TYPE AND t.KIND = s.KIND
WHEN MATCHED THEN UPDATE SET LABELS = s.LABELS, UPDATED_AT = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (CLIENT_ID, RECORD_TYPE, KIND, LABELS)
    VALUES (s.CLIENT_ID, s.RECORD_TYPE, s.KIND, s.LABELS)
"""


def sync_taxonomy(conn, cfg) -> int:
    """Upsert per-client AI taxonomy and industry context from config into ENRICHED.TAXONOMY."""
    tax = cfg.taxonomy
    entries: list[tuple[str, str, str, list[str]]] = []
    if tax.review_topics:
        entries.append((cfg.client.id, "review", "topics", tax.review_topics))
    if tax.review_aspects:
        entries.append((cfg.client.id, "review", "aspects", tax.review_aspects))
    if tax.news_topics:
        entries.append((cfg.client.id, "news", "topics", tax.news_topics))
    if tax.industry_context:
        entries.append((cfg.client.id, "news", "context", [tax.industry_context]))
    if not entries:
        return 0
    cur = conn.cursor()
    try:
        for cid, rtype, kind, labels in entries:
            cur.execute(_MERGE_TAXONOMY, (cid, rtype, kind, json.dumps(labels, ensure_ascii=False)))
    finally:
        cur.close()
    return len(entries)
