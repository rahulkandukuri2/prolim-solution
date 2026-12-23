-- Core layer: typed, de-duplicated views over RAW.RECORDS, plus version and change history.
-- Run inside the target database (`ci-scraper sf-setup` does this). Idempotent.
--
-- Views, not tables: always consistent with RAW, no refresh jobs, no storage. When
-- volume grows (or Phase 3 needs incremental enrichment), the same SELECTs can become
-- dynamic tables without changing their consumers.
--
-- Version model
--   RAW.RECORDS is append-only: the same review/article/app snapshot is collected by
--   many runs. A *version* is one distinct (client, source, record_key, content_hash).
--   The *latest* version of a key is the one seen most recently.

CREATE SCHEMA IF NOT EXISTS CORE
  COMMENT = 'Typed, de-duplicated views and change history over RAW';

-- Scraper timestamps -> TIMESTAMP_TZ in UTC.
-- Strings with an offset (or Z) are parsed as-is. Strings without one are legacy Google
-- Play values written before 2026-11-20: google-play-scraper returned naive *local* time
-- and the scraper ran in India (+05:30). The connector now writes UTC with an offset.
CREATE OR REPLACE FUNCTION CORE.TO_UTC(S STRING)
  RETURNS TIMESTAMP_TZ
  COMMENT = 'Parse a scraper ISO timestamp to UTC; offset-less legacy values are +05:30'
AS $$
  CONVERT_TIMEZONE('UTC',
    CASE
      WHEN S IS NULL OR TRIM(S) = '' THEN NULL
      WHEN REGEXP_LIKE(S, '.*(Z|[+-][0-9]{2}:?[0-9]{2})$') THEN TRY_TO_TIMESTAMP_TZ(S)
      ELSE TRY_TO_TIMESTAMP_TZ(S || '+05:30')
    END)
$$;

-- One row per distinct version of every record.
CREATE OR REPLACE VIEW CORE.RECORD_VERSIONS
  COMMENT = 'One row per (client, source, record_key, content_hash) with first/last seen'
AS
WITH v AS (
    SELECT
        CLIENT_ID, SOURCE_ID, SOURCE_TYPE, COMPETITOR, RECORD_TYPE, RECORD_KEY, CONTENT_HASH,
        MIN(SCRAPED_AT)                 AS FIRST_SEEN_AT,
        MAX(SCRAPED_AT)                 AS LAST_SEEN_AT,
        COUNT(*)                        AS TIMES_SEEN,
        MIN_BY(PAYLOAD, SCRAPED_AT)     AS PAYLOAD,
        MIN_BY(URL, SCRAPED_AT)         AS URL,
        MIN_BY(RUN_ID, SCRAPED_AT)      AS FIRST_RUN_ID
    FROM RAW.RECORDS
    GROUP BY ALL
)
SELECT
    v.*,
    ROW_NUMBER() OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY
                       ORDER BY FIRST_SEEN_AT, CONTENT_HASH)            AS VERSION_NO,
    COUNT(*)     OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY)   AS VERSION_COUNT,
    ROW_NUMBER() OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY
                       ORDER BY LAST_SEEN_AT DESC, FIRST_SEEN_AT DESC) = 1 AS IS_LATEST,
    MIN(FIRST_SEEN_AT) OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY) AS KEY_FIRST_SEEN_AT,
    MAX(LAST_SEEN_AT)  OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY) AS KEY_LAST_SEEN_AT
FROM v;

-- Store reviews (Google Play, App Store): current state of each review.
-- REVIEWED_AT is the time of the reviewer's latest edit (both stores report it that way),
-- so on Play it can be later than REPLIED_AT when the user edits after the developer replied.
CREATE OR REPLACE VIEW CORE.REVIEWS
  COMMENT = 'One row per review (latest version). Grain: client_id, source_id, review_id'
AS
SELECT
    CLIENT_ID,
    COMPETITOR,
    SOURCE_ID,
    PAYLOAD:store::STRING                           AS STORE,
    PAYLOAD:app_id::STRING                          AS APP_ID,
    RECORD_KEY                                      AS REVIEW_ID,
    PAYLOAD:rating::NUMBER(1,0)                     AS RATING,
    NULLIF(TRIM(PAYLOAD:title::STRING), '')         AS TITLE,
    PAYLOAD:text::STRING                            AS REVIEW_TEXT,
    LENGTH(PAYLOAD:text::STRING)                    AS REVIEW_LENGTH,
    PAYLOAD:thumbs_up::NUMBER                       AS THUMBS_UP,
    PAYLOAD:app_version::STRING                     AS APP_VERSION,
    CORE.TO_UTC(PAYLOAD:reviewed_at::STRING)        AS REVIEWED_AT,
    PAYLOAD:reply_text::STRING                      AS REPLY_TEXT,
    CORE.TO_UTC(PAYLOAD:replied_at::STRING)         AS REPLIED_AT,
    PAYLOAD:reply_text IS NOT NULL
        AND NOT IS_NULL_VALUE(PAYLOAD:reply_text)   AS HAS_REPLY,
    DATEDIFF('hour', CORE.TO_UTC(PAYLOAD:reviewed_at::STRING),
                     CORE.TO_UTC(PAYLOAD:replied_at::STRING)) AS REPLY_HOURS,
    URL,
    KEY_FIRST_SEEN_AT                               AS FIRST_SEEN_AT,
    KEY_LAST_SEEN_AT                                AS LAST_SEEN_AT,
    VERSION_COUNT,
    CONTENT_HASH
FROM CORE.RECORD_VERSIONS
WHERE RECORD_TYPE = 'review' AND IS_LATEST;

-- News: one row per article per competitor, merged across the keyword searches that found it.
CREATE OR REPLACE VIEW CORE.NEWS
  COMMENT = 'One row per article per competitor. Grain: client_id, competitor, article_url'
AS
SELECT
    CLIENT_ID,
    COMPETITOR,
    RECORD_KEY                                              AS ARTICLE_URL,
    MAX_BY(PAYLOAD:title::STRING, LAST_SEEN_AT)             AS TITLE,
    MAX_BY(PAYLOAD:summary::STRING, LAST_SEEN_AT)           AS SUMMARY,
    MAX_BY(PAYLOAD:publisher::STRING, LAST_SEEN_AT)         AS PUBLISHER,
    MIN(CORE.TO_UTC(PAYLOAD:published_at::STRING))          AS PUBLISHED_AT,
    ARRAY_SORT(ARRAY_UNIQUE_AGG(PAYLOAD:keyword::STRING))   AS KEYWORDS,
    ARRAY_SORT(ARRAY_UNIQUE_AGG(SOURCE_ID))                 AS SOURCE_IDS,
    ANY_VALUE(SOURCE_TYPE)                                  AS SOURCE_TYPE,
    MIN(FIRST_SEEN_AT)                                      AS FIRST_SEEN_AT,
    MAX(LAST_SEEN_AT)                                       AS LAST_SEEN_AT,
    MAX(PAYLOAD:article_text::STRING)                       AS ARTICLE_TEXT,
    -- The publisher's own address, which differs from ARTICLE_URL when the search linked to a copy (MSN).
    COALESCE(MAX(PAYLOAD:original_url::STRING), RECORD_KEY) AS ORIGINAL_URL
FROM CORE.RECORD_VERSIONS
WHERE RECORD_TYPE = 'news' AND IS_LATEST
GROUP BY CLIENT_ID, COMPETITOR, RECORD_KEY;

-- App listing stats: one snapshot per app per day (the last one taken that day).
CREATE OR REPLACE VIEW CORE.APP_STATS
  COMMENT = 'Daily app listing snapshot. Grain: client_id, store, app_id, snapshot_date'
AS
SELECT
    CLIENT_ID,
    COMPETITOR,
    SOURCE_ID,
    PAYLOAD:store::STRING                           AS STORE,
    PAYLOAD:app_id::STRING                          AS APP_ID,
    PAYLOAD:snapshot_date::DATE                     AS SNAPSHOT_DATE,
    PAYLOAD:title::STRING                           AS APP_TITLE,
    PAYLOAD:developer::STRING                       AS DEVELOPER,
    PAYLOAD:version::STRING                         AS APP_VERSION,
    TRY_TO_DATE(PAYLOAD:last_updated::STRING, 'MON DD, YYYY') AS LAST_UPDATED,
    PAYLOAD:rating::NUMBER(6,4)                     AS RATING,
    PAYLOAD:ratings_count::NUMBER                   AS RATINGS_COUNT,
    PAYLOAD:reviews_count::NUMBER                   AS REVIEWS_COUNT,
    PAYLOAD:real_installs::NUMBER                   AS INSTALLS,
    PAYLOAD:installs::STRING                        AS INSTALLS_BUCKET,
    PAYLOAD:histogram[0]::NUMBER                    AS STARS_1,
    PAYLOAD:histogram[1]::NUMBER                    AS STARS_2,
    PAYLOAD:histogram[2]::NUMBER                    AS STARS_3,
    PAYLOAD:histogram[3]::NUMBER                    AS STARS_4,
    PAYLOAD:histogram[4]::NUMBER                    AS STARS_5,
    PAYLOAD:genre::STRING                           AS GENRE,
    PAYLOAD:free::BOOLEAN                           AS IS_FREE,
    PAYLOAD:price::NUMBER(10,2)                     AS PRICE,
    URL,
    LAST_SEEN_AT                                    AS SCRAPED_AT,
    VERSION_COUNT                                   AS SNAPSHOTS_THAT_DAY
FROM CORE.RECORD_VERSIONS
WHERE RECORD_TYPE = 'app_stats' AND IS_LATEST;

-- Web pages: every distinct version of every tracked page (SCD type 2).
CREATE OR REPLACE VIEW CORE.WEB_PAGES
  COMMENT = 'One row per page version. Grain: client_id, source_id, page_url, version_no'
AS
SELECT
    CLIENT_ID,
    COMPETITOR,
    SOURCE_ID,
    RECORD_KEY                                      AS PAGE_URL,
    PAYLOAD:title::STRING                           AS PAGE_TITLE,
    PAYLOAD:meta_description::STRING                AS META_DESCRIPTION,
    PAYLOAD:text::STRING                            AS PAGE_TEXT,
    PAYLOAD:text_length::NUMBER                     AS TEXT_LENGTH,
    COALESCE(PAYLOAD:text_hash::STRING, CONTENT_HASH) AS TEXT_HASH,
    VERSION_NO,
    FIRST_SEEN_AT                                   AS VALID_FROM,
    LEAD(FIRST_SEEN_AT) OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY
                              ORDER BY VERSION_NO)  AS VALID_TO,
    IS_LATEST                                       AS IS_CURRENT
FROM CORE.RECORD_VERSIONS
WHERE RECORD_TYPE = 'web_page';

-- Past price lists of tracked pages, from monthly Internet Archive copies. One row per stretch
-- of time with the same prices. Live tracking (CORE.WEB_PAGES) takes over once it starts, and a
-- price list is not assumed to have lasted more than 92 days after the last copy showing it.
CREATE OR REPLACE VIEW CORE.PAGE_HISTORY
  COMMENT = 'Archived price lists before live tracking. Grain: client_id, source_id, page_url, valid_from'
AS
WITH copies AS (
    SELECT CLIENT_ID, COMPETITOR, SOURCE_ID,
           PAYLOAD:page_url::STRING                   AS PAGE_URL,
           PAYLOAD:title::STRING                      AS PAGE_TITLE,
           PAYLOAD:text::STRING                       AS PAGE_TEXT,
           PAYLOAD:text_length::NUMBER                AS TEXT_LENGTH,
           PAYLOAD:text_hash::STRING                  AS TEXT_HASH,
           CORE.TO_UTC(PAYLOAD:captured_at::STRING)   AS CAPTURED_AT,
           URL                                        AS ARCHIVE_URL
    FROM CORE.RECORD_VERSIONS
    WHERE RECORD_TYPE = 'page_snapshot' AND IS_LATEST
),
marked AS (
    SELECT c.*,
           IFF(TEXT_HASH = LAG(TEXT_HASH) OVER (PARTITION BY CLIENT_ID, SOURCE_ID, PAGE_URL
                                                ORDER BY CAPTURED_AT), 0, 1) AS IS_CHANGE
    FROM copies c
),
numbered AS (
    SELECT m.*, SUM(IS_CHANGE) OVER (PARTITION BY CLIENT_ID, SOURCE_ID, PAGE_URL ORDER BY CAPTURED_AT
                                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS STRETCH
    FROM marked m
),
stretches AS (
    SELECT CLIENT_ID, COMPETITOR, SOURCE_ID, PAGE_URL, TEXT_HASH, STRETCH,
           MIN_BY(PAGE_TITLE, CAPTURED_AT)  AS PAGE_TITLE,
           MIN_BY(PAGE_TEXT, CAPTURED_AT)   AS PAGE_TEXT,
           MIN_BY(TEXT_LENGTH, CAPTURED_AT) AS TEXT_LENGTH,
           MIN_BY(ARCHIVE_URL, CAPTURED_AT) AS ARCHIVE_URL,
           MIN(CAPTURED_AT)                 AS VALID_FROM,
           MAX(CAPTURED_AT)                 AS LAST_CAPTURED_AT
    FROM numbered
    GROUP BY CLIENT_ID, COMPETITOR, SOURCE_ID, PAGE_URL, TEXT_HASH, STRETCH
),
live AS (
    SELECT CLIENT_ID, PAGE_URL, MIN(VALID_FROM) AS LIVE_FROM
    FROM CORE.WEB_PAGES
    GROUP BY CLIENT_ID, PAGE_URL
),
dated AS (
    SELECT s.*, l.LIVE_FROM,
           LEAD(s.VALID_FROM) OVER (PARTITION BY s.CLIENT_ID, s.SOURCE_ID, s.PAGE_URL
                                    ORDER BY s.VALID_FROM) AS NEXT_FROM
    FROM stretches s
    LEFT JOIN live l ON l.CLIENT_ID = s.CLIENT_ID AND l.PAGE_URL = s.PAGE_URL
)
SELECT CLIENT_ID, COMPETITOR, SOURCE_ID, PAGE_URL, PAGE_TITLE, PAGE_TEXT, TEXT_LENGTH, TEXT_HASH, ARCHIVE_URL,
       VALID_FROM,
       LEAST(DATEADD('day', 92, LAST_CAPTURED_AT),
             COALESCE(NEXT_FROM, DATEADD('day', 92, LAST_CAPTURED_AT)),
             COALESCE(LIVE_FROM, DATEADD('day', 92, LAST_CAPTURED_AT))) AS VALID_TO
FROM dated
WHERE LIVE_FROM IS NULL OR VALID_FROM < LIVE_FROM;

-- Pricing, offer and product pages listed in competitors' sitemaps. IS_NEW is false for pages
-- that already existed when tracking started.
CREATE OR REPLACE VIEW CORE.SITE_PAGES
  COMMENT = 'Pricing, offer and product pages on competitor websites. Grain: client_id, source_id, page_url'
AS
SELECT CLIENT_ID, COMPETITOR, SOURCE_ID,
       RECORD_KEY                       AS PAGE_URL,
       PAYLOAD:kind::STRING             AS PAGE_KIND,
       PAYLOAD:is_new::BOOLEAN          AS IS_NEW,
       PAYLOAD:title::STRING            AS PAGE_TITLE,
       PAYLOAD:description::STRING      AS PAGE_DESCRIPTION,
       PAYLOAD:text::STRING             AS PAGE_TEXT,
       FIRST_SEEN_AT
FROM CORE.RECORD_VERSIONS
WHERE RECORD_TYPE = 'site_page' AND VERSION_NO = 1;

-- Search interest (Google Trends): one value per competitor per day, latest fetch wins
-- (Trends re-estimates recent days, so the newest scrape of a date is the best one).
-- INTEREST is on one scale across the competitors in the same comparison.
CREATE OR REPLACE VIEW CORE.TRENDS
  COMMENT = 'Daily search interest per competitor. Grain: client_id, competitor, date'
AS
SELECT
    CLIENT_ID,
    COMPETITOR,
    PAYLOAD:term::STRING            AS SEARCH_TERM,
    PAYLOAD:date::DATE              AS DATE,
    PAYLOAD:interest::FLOAT         AS INTEREST,
    PAYLOAD:is_partial::BOOLEAN     AS IS_PARTIAL,
    PAYLOAD:geo::STRING             AS GEO,
    PAYLOAD:timeframe::STRING       AS TIMEFRAME,
    PAYLOAD:comparison_terms::ARRAY AS COMPARISON_TERMS,
    LAST_SEEN_AT                    AS SCRAPED_AT
FROM CORE.RECORD_VERSIONS
WHERE RECORD_TYPE = 'trend'
QUALIFY ROW_NUMBER() OVER (PARTITION BY CLIENT_ID, COMPETITOR, PAYLOAD:date::DATE
                           ORDER BY LAST_SEEN_AT DESC, FIRST_SEEN_AT DESC) = 1;

-- Change log: dated events whenever something tracked changes.
CREATE OR REPLACE VIEW CORE.CHANGE_LOG
  COMMENT = 'Detected changes: web page edits, new pages, app releases and rating moves, review edits and replies'
AS
WITH pages AS (
    SELECT p.*,
        LAG(TEXT_LENGTH) OVER (PARTITION BY CLIENT_ID, SOURCE_ID, PAGE_URL ORDER BY VERSION_NO) AS PREV_TEXT_LENGTH,
        LAG(PAGE_TITLE)  OVER (PARTITION BY CLIENT_ID, SOURCE_ID, PAGE_URL ORDER BY VERSION_NO) AS PREV_TITLE,
        LAG(TEXT_HASH)   OVER (PARTITION BY CLIENT_ID, SOURCE_ID, PAGE_URL ORDER BY VERSION_NO) AS PREV_HASH
    FROM CORE.WEB_PAGES p
),
apps AS (
    SELECT a.*,
        LAG(APP_VERSION) OVER (PARTITION BY CLIENT_ID, STORE, APP_ID ORDER BY SNAPSHOT_DATE) AS PREV_VERSION,
        LAG(RATING)      OVER (PARTITION BY CLIENT_ID, STORE, APP_ID ORDER BY SNAPSHOT_DATE) AS PREV_RATING
    FROM CORE.APP_STATS a
),
reviews AS (
    SELECT v.*,
        LAG(PAYLOAD:rating)     OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY ORDER BY VERSION_NO) AS PREV_RATING,
        LAG(PAYLOAD:text)       OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY ORDER BY VERSION_NO) AS PREV_TEXT,
        LAG(PAYLOAD:reply_text) OVER (PARTITION BY CLIENT_ID, SOURCE_ID, RECORD_KEY ORDER BY VERSION_NO) AS PREV_REPLY
    FROM CORE.RECORD_VERSIONS v
    WHERE RECORD_TYPE = 'review'
)
-- A tracked web page's text changed.
SELECT
    CLIENT_ID, COMPETITOR,
    'web_page_changed'              AS EVENT_TYPE,
    'web_page'                      AS ENTITY_TYPE,
    PAGE_URL                        AS ENTITY_KEY,
    VALID_FROM                      AS DETECTED_AT,
    TO_VARIANT(PREV_TEXT_LENGTH)    AS OLD_VALUE,
    TO_VARIANT(TEXT_LENGTH)         AS NEW_VALUE,
    OBJECT_CONSTRUCT('old_title', PREV_TITLE, 'new_title', PAGE_TITLE,
                     'old_hash', PREV_HASH, 'new_hash', TEXT_HASH,
                     'version_no', VERSION_NO) AS DETAILS
FROM pages
WHERE VERSION_NO > 1

UNION ALL
-- New pages on the competitor's website: one event per kind per day, however many pages.
SELECT
    CLIENT_ID, COMPETITOR, 'new_pages_found', 'website', PAGE_KIND || ' pages', MIN(FIRST_SEEN_AT),
    NULL::VARIANT,
    TO_VARIANT(COUNT(*) || ' new: ' || ARRAY_TO_STRING(ARRAY_SLICE(
        ARRAY_AGG(COALESCE(PAGE_TITLE, PAGE_URL)) WITHIN GROUP (ORDER BY PAGE_URL), 0, 5), '; ')),
    OBJECT_CONSTRUCT('pages', ARRAY_SLICE(ARRAY_AGG(PAGE_URL) WITHIN GROUP (ORDER BY PAGE_URL), 0, 50))
FROM CORE.SITE_PAGES
WHERE IS_NEW
GROUP BY CLIENT_ID, COMPETITOR, PAGE_KIND, FIRST_SEEN_AT::DATE

UNION ALL
-- New app version published on the store (day-over-day).
SELECT
    CLIENT_ID, COMPETITOR, 'app_version_released', 'app', STORE || ':' || APP_ID, SCRAPED_AT,
    TO_VARIANT(PREV_VERSION), TO_VARIANT(APP_VERSION),
    OBJECT_CONSTRUCT('app_title', APP_TITLE, 'last_updated', LAST_UPDATED,
                     'snapshot_date', SNAPSHOT_DATE)
FROM apps
WHERE PREV_VERSION IS NOT NULL AND PREV_VERSION IS DISTINCT FROM APP_VERSION

UNION ALL
-- Displayed store rating (1 decimal) moved day-over-day.
SELECT
    CLIENT_ID, COMPETITOR, 'app_rating_changed', 'app', STORE || ':' || APP_ID, SCRAPED_AT,
    TO_VARIANT(ROUND(PREV_RATING, 2)), TO_VARIANT(ROUND(RATING, 2)),
    OBJECT_CONSTRUCT('app_title', APP_TITLE, 'delta', ROUND(RATING - PREV_RATING, 4),
                     'ratings_count', RATINGS_COUNT, 'snapshot_date', SNAPSHOT_DATE)
FROM apps
WHERE ROUND(PREV_RATING, 1) <> ROUND(RATING, 1)

UNION ALL
-- An existing review changed: developer replied, or the reviewer edited rating/text.
SELECT
    CLIENT_ID, COMPETITOR,
    CASE
        WHEN (PREV_REPLY IS NULL OR IS_NULL_VALUE(PREV_REPLY))
             AND PAYLOAD:reply_text IS NOT NULL AND NOT IS_NULL_VALUE(PAYLOAD:reply_text)
                                          THEN 'review_reply_added'
        WHEN PREV_RATING <> PAYLOAD:rating THEN 'review_rating_changed'
        WHEN PREV_TEXT <> PAYLOAD:text     THEN 'review_text_edited'
        ELSE 'review_updated'
    END,
    'review', SOURCE_ID || ':' || RECORD_KEY, FIRST_SEEN_AT,
    PREV_RATING, PAYLOAD:rating,
    OBJECT_CONSTRUCT('store', PAYLOAD:store, 'app_id', PAYLOAD:app_id,
                     'reply_text', PAYLOAD:reply_text, 'version_no', VERSION_NO)
FROM reviews
WHERE VERSION_NO > 1;
