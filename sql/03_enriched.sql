-- Phase 3: AI enrichment with Snowflake Cortex AI functions. Idempotent.
--
-- How it works
--   * *_AI tables hold AI output, keyed on the exact version that was scored
--     (content_hash / text_hash). Each version is scored once; an edited review or a
--     changed page is a new version and gets scored again.
--   * ENRICHED.REFRESH() scores only what is missing, newest first, capped per run.
--     ci-scraper sf-enrich (and the scheduled run) calls it after each load.
--   * Views ENRICHED.REVIEWS / NEWS / WEB_PAGES / ... join CORE with the AI output.
--   * Model names: &{MODEL_FAST} is filled in by `ci-scraper sf-setup` from the
--     CI_MODEL_FAST environment variable (default claude-haiku-4-5). With SnowSQL, pass
--     -D MODEL_FAST=<model> and -o variable_substitution=true instead.
--   * Topic lists, sentiment aspects and relevance context live in ENRICHED.TAXONOMY, per
--     client with a '*' default. Editing them affects newly scored rows only; to re-score,
--     delete the rows from the *_AI table and run REFRESH again.
--
-- Not views / dynamic tables on purpose: AI functions are billed per call, and a view
-- would re-run them on every query.

CREATE SCHEMA IF NOT EXISTS ENRICHED
  COMMENT = 'Cortex AI enrichment of CORE: sentiment, topics, relevance, extraction, summaries';

----------------------------------------------------------------------------------------
-- Taxonomy
----------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ENRICHED.TAXONOMY (
    CLIENT_ID    STRING NOT NULL COMMENT 'client id, or * for the default',
    RECORD_TYPE  STRING NOT NULL COMMENT 'review | news | web_page',
    KIND         STRING NOT NULL COMMENT 'topics | aspects | context',
    LABELS       ARRAY  NOT NULL,
    UPDATED_AT   TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Per-client label sets used by AI_CLASSIFY / AI_SENTIMENT / AI_FILTER';

-- Seed defaults and the dishtv taxonomy. Existing rows are never overwritten (edit freely).
MERGE INTO ENRICHED.TAXONOMY t
USING (
    SELECT $1 AS CLIENT_ID, $2 AS RECORD_TYPE, $3 AS KIND, PARSE_JSON($4)::ARRAY AS LABELS
    FROM VALUES
      ('*', 'review', 'topics',  '["pricing","billing and payments","customer service","app or website experience","product quality","delivery or installation","offers and plans","other"]'),
      ('*', 'review', 'aspects', '["price","customer service","app","product quality"]'),
      ('*', 'news',   'topics',  '["product launch","pricing and offers","customer numbers","financial results","partnership","regulation","leadership","technology","legal","other"]'),
      ('*', 'news',   'context', '["company''s industry"]'),
      ('dishtv', 'review', 'topics',  '["pricing","billing and recharge","customer service","app experience","signal and technical","channels and content","installation and hardware","offers and plans","other"]'),
      ('dishtv', 'review', 'aspects', '["price","customer service","app","channels and content","signal and technical","billing and recharge"]'),
      ('dishtv', 'news',   'topics',  '["product launch","pricing and offers","subscriber numbers","financial results","partnership","regulation","leadership","technology","legal","other"]'),
      ('dishtv', 'news',   'context', '["Indian DTH, pay-TV and TV streaming industry"]')
) s
ON t.CLIENT_ID = s.CLIENT_ID AND t.RECORD_TYPE = s.RECORD_TYPE AND t.KIND = s.KIND
WHEN NOT MATCHED THEN INSERT (CLIENT_ID, RECORD_TYPE, KIND, LABELS)
VALUES (s.CLIENT_ID, s.RECORD_TYPE, s.KIND, s.LABELS);

-- Effective taxonomy per client: the client's own row, else the '*' default.
CREATE OR REPLACE VIEW ENRICHED.CLIENT_TAXONOMY AS
WITH clients AS (SELECT DISTINCT CLIENT_ID FROM RAW.RECORDS)
SELECT c.CLIENT_ID, t.RECORD_TYPE, t.KIND, t.LABELS
FROM clients c
JOIN ENRICHED.TAXONOMY t ON t.CLIENT_ID IN (c.CLIENT_ID, '*')
QUALIFY ROW_NUMBER() OVER (PARTITION BY c.CLIENT_ID, t.RECORD_TYPE, t.KIND
                           ORDER BY IFF(t.CLIENT_ID = '*', 1, 0)) = 1;

----------------------------------------------------------------------------------------
-- AI output tables
----------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ENRICHED.REVIEW_AI (
    CLIENT_ID     STRING NOT NULL,
    SOURCE_ID     STRING NOT NULL,
    REVIEW_ID     STRING NOT NULL,
    CONTENT_HASH  STRING NOT NULL COMMENT 'version of the review that was scored',
    SENTIMENT     VARIANT COMMENT 'AI_SENTIMENT output: overall + per-aspect labels',
    TOPICS        ARRAY   COMMENT 'AI_CLASSIFY multi-label topics',
    ENRICHED_AT   TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS ENRICHED.NEWS_AI (
    CLIENT_ID     STRING NOT NULL,
    COMPETITOR    STRING NOT NULL,
    ARTICLE_URL   STRING NOT NULL,
    IS_RELEVANT   BOOLEAN COMMENT 'AI_FILTER: genuinely about this competitor / market',
    TOPICS        ARRAY,
    SENTIMENT     STRING  COMMENT 'positive | negative | neutral | mixed | unknown',
    ENRICHED_AT   TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS ENRICHED.WEB_PAGE_AI (
    CLIENT_ID       STRING NOT NULL,
    SOURCE_ID       STRING NOT NULL,
    PAGE_URL        STRING NOT NULL,
    TEXT_HASH       STRING NOT NULL,
    EXTRACTED       VARIANT COMMENT '{plans:[{name,price,currency,period,details}], offers:[], key_messages:[]}',
    CHANGE_SUMMARY  STRING  COMMENT 'What changed vs the previous version (NULL for the first version)',
    MODEL           STRING,
    ENRICHED_AT     TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS ENRICHED.WEEKLY_SUMMARY (
    CLIENT_ID     STRING NOT NULL,
    COMPETITOR    STRING NOT NULL,
    WEEK_START    DATE   NOT NULL COMMENT 'Monday',
    SUBJECT       STRING NOT NULL COMMENT 'reviews | news',
    ITEM_COUNT    NUMBER NOT NULL COMMENT 'items summarised; a change triggers re-summarising',
    SUMMARY       STRING,
    ENRICHED_AT   TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS ENRICHED.REFRESH_LOG (
    REFRESH_ID    STRING,
    STEP          STRING,
    ROWS_AFFECTED NUMBER,
    LOGGED_AT     TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

----------------------------------------------------------------------------------------
-- Refresh procedure
----------------------------------------------------------------------------------------
-- Earlier 2-argument signature (overloads would make CALLs ambiguous).
DROP PROCEDURE IF EXISTS ENRICHED.REFRESH(NUMBER, NUMBER);

CREATE OR REPLACE PROCEDURE ENRICHED.REFRESH(MAX_ROWS NUMBER DEFAULT 2000, SUMMARY_WEEKS NUMBER DEFAULT 8,
                                             MIN_REVIEWS NUMBER DEFAULT 3, MIN_NEWS NUMBER DEFAULT 1)
RETURNS VARIANT
LANGUAGE SQL
COMMENT = 'Score new/changed rows with Cortex AI (at most MAX_ROWS per step) and refresh weekly summaries'
EXECUTE AS CALLER
AS
$$
DECLARE
    refresh_id STRING DEFAULT UUID_STRING();
    n_reviews NUMBER DEFAULT 0;
    n_news NUMBER DEFAULT 0;
    n_pages NUMBER DEFAULT 0;
    n_weekly_reviews NUMBER DEFAULT 0;
    n_weekly_news NUMBER DEFAULT 0;
    n_news_removed NUMBER DEFAULT 0;
BEGIN
    -- 1. Reviews: aspect sentiment + topics.
    INSERT INTO ENRICHED.REVIEW_AI (CLIENT_ID, SOURCE_ID, REVIEW_ID, CONTENT_HASH, SENTIMENT, TOPICS)
    WITH missing AS (
        SELECT r.CLIENT_ID, r.SOURCE_ID, r.REVIEW_ID, r.CONTENT_HASH, r.REVIEWED_AT,
               COALESCE(r.TITLE || '. ', '') || r.REVIEW_TEXT AS TXT,
               ROW_NUMBER() OVER (PARTITION BY r.CLIENT_ID ORDER BY r.REVIEWED_AT DESC) AS CLIENT_RANK
        FROM CORE.REVIEWS r
        LEFT JOIN ENRICHED.REVIEW_AI e
          ON e.CLIENT_ID = r.CLIENT_ID AND e.SOURCE_ID = r.SOURCE_ID
         AND e.REVIEW_ID = r.REVIEW_ID AND e.CONTENT_HASH = r.CONTENT_HASH
        WHERE e.REVIEW_ID IS NULL AND LENGTH(TRIM(r.REVIEW_TEXT)) >= 3
    ),
    -- Newest first within each client, clients taking turns, so a client with a large
    -- backlog cannot use up the whole budget while another client's new rows wait.
    todo AS (
        SELECT * FROM missing
        QUALIFY ROW_NUMBER() OVER (ORDER BY CLIENT_RANK, REVIEWED_AT DESC) <= :MAX_ROWS
    )
    SELECT t.CLIENT_ID, t.SOURCE_ID, t.REVIEW_ID, t.CONTENT_HASH,
           AI_SENTIMENT(t.TXT, asp.LABELS),
           AI_CLASSIFY(t.TXT, top.LABELS, {'output_mode': 'multi'}):labels::ARRAY
    FROM todo t
    JOIN ENRICHED.CLIENT_TAXONOMY top
      ON top.CLIENT_ID = t.CLIENT_ID AND top.RECORD_TYPE = 'review' AND top.KIND = 'topics'
    JOIN ENRICHED.CLIENT_TAXONOMY asp
      ON asp.CLIENT_ID = t.CLIENT_ID AND asp.RECORD_TYPE = 'review' AND asp.KIND = 'aspects';
    n_reviews := SQLROWCOUNT;
    INSERT INTO ENRICHED.REFRESH_LOG (REFRESH_ID, STEP, ROWS_AFFECTED) VALUES (:refresh_id, 'review_ai', :n_reviews);

    -- 2. News: relevance filter, topics, sentiment.
    INSERT INTO ENRICHED.NEWS_AI (CLIENT_ID, COMPETITOR, ARTICLE_URL, IS_RELEVANT, TOPICS, SENTIMENT)
    WITH missing AS (
        SELECT n.CLIENT_ID, n.COMPETITOR, n.ARTICLE_URL, n.PUBLISHED_AT,
               n.TITLE || '. ' || COALESCE(LEFT(n.ARTICLE_TEXT, 2000), n.SUMMARY, '') AS TXT,
               IFF(n.COMPETITOR = 'market', 'this industry as a whole',
                   ARRAY_TO_STRING(n.KEYWORDS, ' / ')) AS SUBJECT,
               ROW_NUMBER() OVER (PARTITION BY n.CLIENT_ID ORDER BY n.PUBLISHED_AT DESC NULLS LAST) AS CLIENT_RANK
        FROM CORE.NEWS n
        LEFT JOIN ENRICHED.NEWS_AI e
          ON e.CLIENT_ID = n.CLIENT_ID AND e.COMPETITOR = n.COMPETITOR AND e.ARTICLE_URL = n.ARTICLE_URL
        WHERE e.ARTICLE_URL IS NULL
    ),
    todo AS (   -- clients take turns, as for reviews
        SELECT * FROM missing
        QUALIFY ROW_NUMBER() OVER (ORDER BY CLIENT_RANK, PUBLISHED_AT DESC NULLS LAST) <= :MAX_ROWS
    )
    SELECT t.CLIENT_ID, t.COMPETITOR, t.ARTICLE_URL,
           AI_FILTER(PROMPT('Is this news article genuinely about {0}, in the context of the {1}? '
                            || 'Answer false for passing mentions or unrelated topics. Article: {2}',
                            t.SUBJECT, ctx.LABELS[0]::STRING, t.TXT)),
           AI_CLASSIFY(t.TXT, top.LABELS, {'output_mode': 'multi'}):labels::ARRAY,
           AI_SENTIMENT(t.TXT):categories[0]:sentiment::STRING
    FROM todo t
    JOIN ENRICHED.CLIENT_TAXONOMY top
      ON top.CLIENT_ID = t.CLIENT_ID AND top.RECORD_TYPE = 'news' AND top.KIND = 'topics'
    JOIN ENRICHED.CLIENT_TAXONOMY ctx
      ON ctx.CLIENT_ID = t.CLIENT_ID AND ctx.RECORD_TYPE = 'news' AND ctx.KIND = 'context';
    n_news := SQLROWCOUNT;
    INSERT INTO ENRICHED.REFRESH_LOG (REFRESH_ID, STEP, ROWS_AFFECTED) VALUES (:refresh_id, 'news_ai', :n_news);

    -- 3. Web pages: structured extraction of plans/offers + what changed vs the previous version.
    INSERT INTO ENRICHED.WEB_PAGE_AI (CLIENT_ID, SOURCE_ID, PAGE_URL, TEXT_HASH, EXTRACTED, CHANGE_SUMMARY, MODEL)
    WITH versions AS (
        SELECT p.CLIENT_ID, p.COMPETITOR, p.SOURCE_ID, p.PAGE_URL, p.PAGE_TITLE, p.PAGE_TEXT,
               p.TEXT_LENGTH, p.TEXT_HASH, p.VALID_FROM,
               LAG(p.PAGE_TEXT) OVER (PARTITION BY p.CLIENT_ID, p.SOURCE_ID, p.PAGE_URL
                                      ORDER BY p.VERSION_NO) AS PREV_TEXT
        FROM CORE.WEB_PAGES p
        UNION ALL
        -- Archived price lists: each distinct one is read once, without a change summary.
        (SELECT h.CLIENT_ID, h.COMPETITOR, h.SOURCE_ID, h.PAGE_URL, h.PAGE_TITLE, h.PAGE_TEXT,
                h.TEXT_LENGTH, h.TEXT_HASH, h.VALID_FROM, NULL
         FROM CORE.PAGE_HISTORY h
         QUALIFY ROW_NUMBER() OVER (PARTITION BY h.CLIENT_ID, h.SOURCE_ID, h.PAGE_URL, h.TEXT_HASH
                                    ORDER BY h.VALID_FROM) = 1)
    ),
    missing AS (
        SELECT v.*,
               ROW_NUMBER() OVER (PARTITION BY v.CLIENT_ID ORDER BY v.VALID_FROM DESC) AS CLIENT_RANK
        FROM versions v
        LEFT JOIN ENRICHED.WEB_PAGE_AI e
          ON e.CLIENT_ID = v.CLIENT_ID AND e.SOURCE_ID = v.SOURCE_ID
         AND e.PAGE_URL = v.PAGE_URL AND e.TEXT_HASH = v.TEXT_HASH
        WHERE e.TEXT_HASH IS NULL AND COALESCE(v.TEXT_LENGTH, 0) >= 200
    ),
    todo AS (   -- clients take turns, as for reviews
        SELECT * FROM missing
        QUALIFY ROW_NUMBER() OVER (ORDER BY CLIENT_RANK, VALID_FROM DESC) <= :MAX_ROWS
    )
    SELECT CLIENT_ID, SOURCE_ID, PAGE_URL, TEXT_HASH,
           TRY_PARSE_JSON(TO_VARCHAR(AI_COMPLETE(
               model => '&{MODEL_FAST}',
               prompt => 'From this web page of the company "' || COMPETITOR || '", extract: '
                      || '(1) products, plans, tiers, packs or bundles that have a stated price. Do NOT list '
                      || 'trivial individual add-on micro-item prices when full plans/bundles are present. '
                      || 'period = billing period as written (e.g. month, 6 months, year, one-time); put key '
                      || 'inclusions, specs, limits or tax notes in details. plan_type: base = a main/standalone '
                      || 'subscription or product tier a customer can buy on its own; add_on = an optional extra '
                      || 'bought on top of a base plan; bundle = combined with another product or partner service; '
                      || 'other = anything else. '
                      || '(2) promotional offers or discounts; (3) up to 5 key marketing messages. '
                      || 'Use only what the page states; return empty arrays when nothing is stated.'
                      || '\n\nPAGE TITLE: ' || COALESCE(PAGE_TITLE, '')
                      || '\nPAGE TEXT:\n' || LEFT(PAGE_TEXT, 20000),
               response_format => {
                   'type': 'json',
                   'schema': {
                       'type': 'object',
                       'properties': {
                           'plans': {'type': 'array', 'items': {'type': 'object', 'properties': {
                               'name': {'type': 'string'}, 'price': {'type': 'number'},
                               'currency': {'type': 'string'}, 'period': {'type': 'string'},
                               'details': {'type': 'string'},
                               'plan_type': {'type': 'string', 'enum': ['base', 'add_on', 'bundle', 'other']}},
                               'required': ['name', 'price', 'currency', 'period', 'details', 'plan_type']}},
                           'offers': {'type': 'array', 'items': {'type': 'string'}},
                           'key_messages': {'type': 'array', 'items': {'type': 'string'}}},
                       'required': ['plans', 'offers', 'key_messages']}}))),
           TO_VARCHAR(AI_COMPLETE('&{MODEL_FAST}',
               IFF(PREV_TEXT IS NULL, NULL,
                   'Two versions of the same competitor web page follow. In at most 5 short bullet '
                   || 'points, list the concrete changes (prices, plans, offers, products, messaging). '
                   || 'Ignore layout, navigation and boilerplate. If nothing meaningful changed, reply '
                   || 'exactly: No meaningful change.'
                   || '\n\nOLD VERSION:\n' || LEFT(PREV_TEXT, 8000)
                   || '\n\nNEW VERSION:\n' || LEFT(PAGE_TEXT, 8000)))),
           '&{MODEL_FAST}'
    FROM todo;
    n_pages := SQLROWCOUNT;
    INSERT INTO ENRICHED.REFRESH_LOG (REFRESH_ID, STEP, ROWS_AFFECTED) VALUES (:refresh_id, 'web_page_ai', :n_pages);

    -- 4a. Weekly review summaries per competitor (only weeks whose item count changed).
    MERGE INTO ENRICHED.WEEKLY_SUMMARY t
    USING (
        WITH items AS (
            SELECT CLIENT_ID, COMPETITOR, DATE_TRUNC('week', REVIEWED_AT)::DATE AS WEEK_START,
                   'Rating ' || RATING || '/5 (' || STORE || '): '
                       || COALESCE(TITLE || '. ', '') || LEFT(REVIEW_TEXT, 1000) AS ITEM
            FROM CORE.REVIEWS
            WHERE LENGTH(TRIM(REVIEW_TEXT)) >= 3
              AND REVIEWED_AT >= DATEADD('week', -:SUMMARY_WEEKS, DATE_TRUNC('week', CURRENT_DATE()))
        ),
        stale AS (
            SELECT c.CLIENT_ID, c.COMPETITOR, c.WEEK_START
            FROM (SELECT CLIENT_ID, COMPETITOR, WEEK_START, COUNT(*) AS N FROM items GROUP BY ALL
                  HAVING COUNT(*) >= :MIN_REVIEWS) c
            LEFT JOIN ENRICHED.WEEKLY_SUMMARY w
              ON w.CLIENT_ID = c.CLIENT_ID AND w.COMPETITOR = c.COMPETITOR
             AND w.WEEK_START = c.WEEK_START AND w.SUBJECT = 'reviews'
            WHERE w.ITEM_COUNT IS DISTINCT FROM c.N
        )
        SELECT i.CLIENT_ID, i.COMPETITOR, i.WEEK_START, COUNT(*) AS ITEM_COUNT,
               AI_AGG(i.ITEM, 'These are one week of customer app-store reviews of one company. '
                   || 'Summarise in at most 4 short bullet points: the main complaints, any praise, '
                   || 'and anything new or unusual this week. Be specific (features, prices, issues). '
                   || 'Write in English. No preamble. If there is nothing substantive, reply exactly: Nothing notable.') AS SUMMARY
        FROM items i
        JOIN stale s ON s.CLIENT_ID = i.CLIENT_ID AND s.COMPETITOR = i.COMPETITOR AND s.WEEK_START = i.WEEK_START
        GROUP BY i.CLIENT_ID, i.COMPETITOR, i.WEEK_START
    ) s
    ON t.CLIENT_ID = s.CLIENT_ID AND t.COMPETITOR = s.COMPETITOR
       AND t.WEEK_START = s.WEEK_START AND t.SUBJECT = 'reviews'
    WHEN MATCHED THEN UPDATE SET ITEM_COUNT = s.ITEM_COUNT, SUMMARY = s.SUMMARY, ENRICHED_AT = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (CLIENT_ID, COMPETITOR, WEEK_START, SUBJECT, ITEM_COUNT, SUMMARY)
        VALUES (s.CLIENT_ID, s.COMPETITOR, s.WEEK_START, 'reviews', s.ITEM_COUNT, s.SUMMARY);
    n_weekly_reviews := SQLROWCOUNT;
    INSERT INTO ENRICHED.REFRESH_LOG (REFRESH_ID, STEP, ROWS_AFFECTED) VALUES (:refresh_id, 'weekly_reviews', :n_weekly_reviews);

    -- 4b. Weekly news summaries per competitor / market (relevant articles only).
    MERGE INTO ENRICHED.WEEKLY_SUMMARY t
    USING (
        WITH items AS (
            SELECT n.CLIENT_ID, n.COMPETITOR, DATE_TRUNC('week', n.PUBLISHED_AT)::DATE AS WEEK_START,
                   COALESCE(n.PUBLISHER || ': ', '') || n.TITLE || '. ' || COALESCE(LEFT(n.ARTICLE_TEXT, 1000), n.SUMMARY, '') AS ITEM
            FROM CORE.NEWS n
            LEFT JOIN ENRICHED.NEWS_AI a
              ON a.CLIENT_ID = n.CLIENT_ID AND a.COMPETITOR = n.COMPETITOR AND a.ARTICLE_URL = n.ARTICLE_URL
            WHERE COALESCE(a.IS_RELEVANT, TRUE)
              AND n.PUBLISHED_AT >= DATEADD('week', -:SUMMARY_WEEKS, DATE_TRUNC('week', CURRENT_DATE()))
        ),
        stale AS (
            SELECT c.CLIENT_ID, c.COMPETITOR, c.WEEK_START
            FROM (SELECT CLIENT_ID, COMPETITOR, WEEK_START, COUNT(*) AS N FROM items GROUP BY ALL
                  HAVING COUNT(*) >= :MIN_NEWS) c
            LEFT JOIN ENRICHED.WEEKLY_SUMMARY w
              ON w.CLIENT_ID = c.CLIENT_ID AND w.COMPETITOR = c.COMPETITOR
             AND w.WEEK_START = c.WEEK_START AND w.SUBJECT = 'news'
            WHERE w.ITEM_COUNT IS DISTINCT FROM c.N
        )
        SELECT i.CLIENT_ID, i.COMPETITOR, i.WEEK_START, COUNT(*) AS ITEM_COUNT,
               AI_AGG(i.ITEM, 'These are one week of news headlines and snippets about one company '
                   || '(or its market). Summarise in at most 4 short bullet points the concrete '
                   || 'developments: launches, prices and offers, partnerships, regulation, numbers. '
                   || 'Write in English. No preamble. If there are no concrete developments, reply exactly: Nothing notable.') AS SUMMARY
        FROM items i
        JOIN stale s ON s.CLIENT_ID = i.CLIENT_ID AND s.COMPETITOR = i.COMPETITOR AND s.WEEK_START = i.WEEK_START
        GROUP BY i.CLIENT_ID, i.COMPETITOR, i.WEEK_START
    ) s
    ON t.CLIENT_ID = s.CLIENT_ID AND t.COMPETITOR = s.COMPETITOR
       AND t.WEEK_START = s.WEEK_START AND t.SUBJECT = 'news'
    WHEN MATCHED THEN UPDATE SET ITEM_COUNT = s.ITEM_COUNT, SUMMARY = s.SUMMARY, ENRICHED_AT = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (CLIENT_ID, COMPETITOR, WEEK_START, SUBJECT, ITEM_COUNT, SUMMARY)
        VALUES (s.CLIENT_ID, s.COMPETITOR, s.WEEK_START, 'news', s.ITEM_COUNT, s.SUMMARY);
    n_weekly_news := SQLROWCOUNT;

    DELETE FROM ENRICHED.WEEKLY_SUMMARY w
    WHERE w.SUBJECT = 'news'
      AND w.WEEK_START >= DATEADD('week', -:SUMMARY_WEEKS, DATE_TRUNC('week', CURRENT_DATE()))
      AND :MIN_NEWS > (
          SELECT COUNT(*)
          FROM CORE.NEWS n
          LEFT JOIN ENRICHED.NEWS_AI a
            ON a.CLIENT_ID = n.CLIENT_ID AND a.COMPETITOR = n.COMPETITOR AND a.ARTICLE_URL = n.ARTICLE_URL
          WHERE n.CLIENT_ID = w.CLIENT_ID AND n.COMPETITOR = w.COMPETITOR
            AND DATE_TRUNC('week', n.PUBLISHED_AT)::DATE = w.WEEK_START
            AND COALESCE(a.IS_RELEVANT, TRUE));
    n_news_removed := SQLROWCOUNT;
    INSERT INTO ENRICHED.REFRESH_LOG (REFRESH_ID, STEP, ROWS_AFFECTED) VALUES (:refresh_id, 'weekly_news_removed', :n_news_removed);
    INSERT INTO ENRICHED.REFRESH_LOG (REFRESH_ID, STEP, ROWS_AFFECTED) VALUES (:refresh_id, 'weekly_news', :n_weekly_news);

    RETURN OBJECT_CONSTRUCT('refresh_id', refresh_id, 'review_ai', n_reviews, 'news_ai', n_news,
                            'web_page_ai', n_pages, 'weekly_reviews', n_weekly_reviews,
                            'weekly_news', n_weekly_news,
                            'weekly_news_removed', n_news_removed);
END;
$$;

----------------------------------------------------------------------------------------
-- Consumer views: CORE + AI output
----------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW ENRICHED.REVIEWS
  COMMENT = 'CORE.REVIEWS + sentiment (overall, per aspect, score) and topics'
AS
WITH aspects AS (
    SELECT CLIENT_ID, SOURCE_ID, REVIEW_ID, CONTENT_HASH, ANY_VALUE(TOPICS) AS TOPICS,
           ANY_VALUE(ENRICHED_AT) AS ENRICHED_AT,
           OBJECT_AGG(f.value:name::STRING, f.value:sentiment) AS ASP
    FROM ENRICHED.REVIEW_AI, LATERAL FLATTEN(SENTIMENT:categories) f
    GROUP BY CLIENT_ID, SOURCE_ID, REVIEW_ID, CONTENT_HASH
)
SELECT
    r.*,
    a.ASP:overall::STRING                                    AS SENTIMENT,
    DECODE(a.ASP:overall::STRING, 'positive', 1, 'negative', -1, 'neutral', 0, 'mixed', 0) AS SENTIMENT_SCORE,
    OBJECT_DELETE(a.ASP, 'overall')                          AS ASPECT_SENTIMENT,
    a.TOPICS,
    a.ENRICHED_AT,
    a.ASP IS NOT NULL                                        AS IS_ENRICHED
FROM CORE.REVIEWS r
LEFT JOIN aspects a
  ON a.CLIENT_ID = r.CLIENT_ID AND a.SOURCE_ID = r.SOURCE_ID
 AND a.REVIEW_ID = r.REVIEW_ID AND a.CONTENT_HASH = r.CONTENT_HASH;

-- One row per review per topic, with the sentiment toward that review overall.
CREATE OR REPLACE VIEW ENRICHED.REVIEW_TOPICS
  COMMENT = 'One row per (review, topic) for theme analysis'
AS
SELECT r.CLIENT_ID, r.COMPETITOR, r.STORE, r.REVIEW_ID, r.RATING, r.REVIEWED_AT,
       r.SENTIMENT, r.SENTIMENT_SCORE, t.value::STRING AS TOPIC
FROM ENRICHED.REVIEWS r, LATERAL FLATTEN(r.TOPICS) t;

-- One row per review per sentiment aspect that the review actually mentions.
CREATE OR REPLACE VIEW ENRICHED.REVIEW_ASPECTS
  COMMENT = 'One row per (review, aspect) where the aspect sentiment is known'
AS
SELECT r.CLIENT_ID, r.COMPETITOR, r.STORE, r.REVIEW_ID, r.RATING, r.REVIEWED_AT,
       a.key AS ASPECT, a.value::STRING AS ASPECT_SENTIMENT,
       DECODE(a.value::STRING, 'positive', 1, 'negative', -1, 'neutral', 0, 'mixed', 0) AS ASPECT_SCORE
FROM ENRICHED.REVIEWS r, LATERAL FLATTEN(r.ASPECT_SENTIMENT) a
WHERE a.value::STRING <> 'unknown';

CREATE OR REPLACE VIEW ENRICHED.NEWS
  COMMENT = 'CORE.NEWS + relevance, topics, sentiment'
AS
SELECT n.*, a.IS_RELEVANT, a.TOPICS, a.SENTIMENT,
       DECODE(a.SENTIMENT, 'positive', 1, 'negative', -1, 'neutral', 0, 'mixed', 0) AS SENTIMENT_SCORE,
       a.ENRICHED_AT, a.ARTICLE_URL IS NOT NULL AS IS_ENRICHED
FROM CORE.NEWS n
LEFT JOIN ENRICHED.NEWS_AI a
  ON a.CLIENT_ID = n.CLIENT_ID AND a.COMPETITOR = n.COMPETITOR AND a.ARTICLE_URL = n.ARTICLE_URL;

CREATE OR REPLACE VIEW ENRICHED.WEB_PAGES
  COMMENT = 'CORE.WEB_PAGES + extracted plans/offers/messages and change summaries'
AS
SELECT p.CLIENT_ID, p.COMPETITOR, p.SOURCE_ID, p.PAGE_URL, p.PAGE_TITLE, p.TEXT_LENGTH, p.TEXT_HASH,
       p.VERSION_NO, p.VALID_FROM, p.VALID_TO, p.IS_CURRENT,
       a.EXTRACTED:plans::ARRAY        AS PLANS,
       a.EXTRACTED:offers::ARRAY       AS OFFERS,
       a.EXTRACTED:key_messages::ARRAY AS KEY_MESSAGES,
       a.CHANGE_SUMMARY, a.MODEL, a.ENRICHED_AT, a.TEXT_HASH IS NOT NULL AS IS_ENRICHED
FROM CORE.WEB_PAGES p
LEFT JOIN ENRICHED.WEB_PAGE_AI a
  ON a.CLIENT_ID = p.CLIENT_ID AND a.SOURCE_ID = p.SOURCE_ID
 AND a.PAGE_URL = p.PAGE_URL AND a.TEXT_HASH = p.TEXT_HASH;

-- Price points: one row per extracted plan per page version (pricing history).
-- Includes archived price lists from before live tracking (CORE.PAGE_HISTORY).
-- CURRENCY and PERIOD_MONTHS are normalised so plans compare across competitors:
-- "₹"/"Rs"/"INR" -> INR; "month", "6 Months", "1 Year", "half-yearly", "quarter" -> 1, 6, 12, 6, 3.
-- A number with its unit wins over other words: "12 months (1 year)" -> 12.
-- PLAN_TYPE (base | add_on | bundle | other) keeps like-for-like price comparisons possible.
CREATE OR REPLACE VIEW ENRICHED.PRICE_POINTS
  COMMENT = 'Plans with prices extracted from competitor web pages, per page version'
AS
WITH pages AS (
    SELECT CLIENT_ID, COMPETITOR, PAGE_URL, VALID_FROM, VALID_TO, IS_CURRENT, PLANS
    FROM ENRICHED.WEB_PAGES
    UNION ALL
    SELECT h.CLIENT_ID, h.COMPETITOR, h.PAGE_URL, h.VALID_FROM, h.VALID_TO, FALSE, a.EXTRACTED:plans::ARRAY
    FROM CORE.PAGE_HISTORY h
    JOIN ENRICHED.WEB_PAGE_AI a
      ON a.CLIENT_ID = h.CLIENT_ID AND a.SOURCE_ID = h.SOURCE_ID
     AND a.PAGE_URL = h.PAGE_URL AND a.TEXT_HASH = h.TEXT_HASH
),
p AS (
    SELECT w.CLIENT_ID, w.COMPETITOR, w.PAGE_URL, w.VALID_FROM, w.VALID_TO, w.IS_CURRENT,
           f.value:name::STRING        AS PLAN_NAME,
           f.value:price::NUMBER(12,2) AS PRICE,
           f.value:currency::STRING    AS CURRENCY_RAW,
           f.value:period::STRING      AS PERIOD,
           f.value:details::STRING     AS DETAILS,
           COALESCE(f.value:plan_type::STRING, 'other') AS PLAN_TYPE,
           LOWER(TRIM(f.value:period::STRING)) AS PERIOD_LC,
           REGEXP_SUBSTR(LOWER(f.value:period::STRING), '[0-9]+[ -]*(year|month|week|day)') AS COUNTED
    FROM pages w, LATERAL FLATTEN(w.PLANS) f
),
n AS (
    SELECT p.*,
        CASE
            WHEN UPPER(TRIM(CURRENCY_RAW)) IN ('₹', 'RS', 'RS.', 'INR', 'RUPEES') THEN 'INR'
            WHEN UPPER(TRIM(CURRENCY_RAW)) IN ('$', 'US$', 'USD', 'DOLLAR', 'DOLLARS') THEN 'USD'
            WHEN UPPER(TRIM(CURRENCY_RAW)) IN ('€', 'EUR', 'EURO', 'EUROS') THEN 'EUR'
            WHEN UPPER(TRIM(CURRENCY_RAW)) IN ('£', 'GBP', 'POUND', 'POUNDS') THEN 'GBP'
            ELSE UPPER(TRIM(CURRENCY_RAW))
        END AS CURRENCY,
        COALESCE(TRY_TO_NUMBER(REGEXP_SUBSTR(COUNTED, '[0-9]+')), 1)
          * CASE
                WHEN COUNTED LIKE '%year' THEN 12
                WHEN COUNTED LIKE '%month' THEN 1
                WHEN COUNTED LIKE '%week' THEN 0.25
                WHEN COUNTED LIKE '%day' THEN 1 / 30
                WHEN PERIOD_LC LIKE '%half%year%' OR PERIOD_LC LIKE '%semi%annual%' THEN 6
                WHEN PERIOD_LC LIKE '%quarter%' THEN 3
                WHEN PERIOD_LC LIKE '%year%' OR PERIOD_LC LIKE '%annual%' THEN 12
                WHEN PERIOD_LC LIKE '%month%' THEN 1
                WHEN PERIOD_LC LIKE '%week%' THEN 0.25
                WHEN PERIOD_LC LIKE '%day%' OR PERIOD_LC LIKE '%daily%' THEN 1 / 30
            END AS PERIOD_MONTHS
    FROM p
)
SELECT CLIENT_ID, COMPETITOR, PAGE_URL, VALID_FROM, VALID_TO, IS_CURRENT,
       PLAN_NAME, PLAN_TYPE, PRICE, CURRENCY, PERIOD, PERIOD_MONTHS,
       ROUND(PRICE / NULLIF(PERIOD_MONTHS, 0), 2) AS PRICE_PER_MONTH,
       DETAILS
FROM n;
