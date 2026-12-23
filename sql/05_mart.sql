-- Market analysis layer: generic, client-agnostic market metrics + AI market brief and SWOT.
-- Idempotent. Works for any client/industry: it only uses record types and the taxonomy.
--
--   MART.COMPETITOR_WEEKLY   per competitor per week: additive measures + shares/indices
--   MART.COMPETITOR_POSITION last 4 weeks vs the 4 before (shares recomputed from sums)
--   MART.MARKET_BRIEF        AI market brief per client (regenerated when inputs change)
--   MART.COMPETITOR_SWOT     AI SWOT per competitor (regenerated when inputs change)
--   MART.REFRESH_INSIGHTS()  builds the AI tables; `ci-scraper sf-enrich` calls it
--   &{MODEL_SMART}          the model writing them, filled in by `ci-scraper sf-setup` from
--                            CI_MODEL_SMART (default claude-sonnet-4-5)
--
-- Metric definitions (all per client, per period, across competitors - 'market' excluded):
--   SHARE_OF_VOICE   relevant news articles about the competitor / all relevant competitor news
--   SHARE_OF_SEARCH  avg Google Trends interest / sum over competitors (same comparison scale)
--   CX_INDEX         0-100: mean of rating scaled (1..5 -> 0..100) and sentiment scaled (-1..1 -> 0..100);
--                    needs >= 5 scored reviews
--   PRICE_INDEX      competitor's median monthly price of base/bundle plans / market average x 100
--   INSTALL_GROWTH   % change in Play installs between the first and last snapshot in the period
--   MOVES            relevant news tagged launch / pricing / partnership + detected page/app changes

CREATE SCHEMA IF NOT EXISTS MART
  COMMENT = 'Market analysis: competitor metrics, positioning, AI market brief and SWOT';

----------------------------------------------------------------------------------------
-- Weekly metrics
----------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW MART.COMPETITOR_WEEKLY
  COMMENT = 'Market metrics per competitor per week. Grain: client_id, competitor, week_start'
AS
WITH weeks AS (
    SELECT DATEADD('week', -(ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1),
                   DATE_TRUNC('week', CURRENT_DATE()))::DATE AS WEEK_START
    FROM TABLE(GENERATOR(ROWCOUNT => 52))
),
competitors AS (
    SELECT DISTINCT CLIENT_ID, COMPETITOR FROM RAW.RECORDS WHERE COMPETITOR <> 'market'
),
news AS (
    SELECT CLIENT_ID, COMPETITOR, DATE_TRUNC('week', PUBLISHED_AT)::DATE AS WEEK_START,
           COUNT(*)                                   AS NEWS_ARTICLES,
           SUM(SENTIMENT_SCORE)                       AS NEWS_TONE_SUM,
           COUNT_IF(ARRAYS_OVERLAP(TOPICS, ARRAY_CONSTRUCT('product launch', 'pricing and offers',
                                                           'partnership'))) AS NEWS_MOVES
    FROM ENRICHED.NEWS
    WHERE IS_RELEVANT AND COMPETITOR <> 'market'
    GROUP BY ALL
),
reviews AS (
    SELECT CLIENT_ID, COMPETITOR, DATE_TRUNC('week', REVIEWED_AT)::DATE AS WEEK_START,
           COUNT(*)                          AS REVIEWS,
           SUM(RATING)                       AS RATING_SUM,
           COUNT_IF(IS_ENRICHED)             AS REVIEWS_SCORED,
           SUM(SENTIMENT_SCORE)              AS SENTIMENT_SUM,
           COUNT_IF(SENTIMENT = 'negative')  AS REVIEWS_NEGATIVE,
           COUNT_IF(HAS_REPLY)               AS REVIEWS_REPLIED
    FROM ENRICHED.REVIEWS
    GROUP BY ALL
),
search AS (
    SELECT CLIENT_ID, COMPETITOR, DATE_TRUNC('week', DATE)::DATE AS WEEK_START,
           SUM(INTEREST) AS SEARCH_INTEREST_SUM, COUNT(*) AS SEARCH_DAYS
    FROM CORE.TRENDS
    GROUP BY ALL
),
apps AS (   -- last Google Play snapshot of each week, summed over the competitor's apps
    SELECT CLIENT_ID, COMPETITOR, WEEK_START,
           SUM(INSTALLS) AS INSTALLS, SUM(RATINGS_COUNT) AS RATINGS_COUNT,
           SUM(RATING * RATINGS_COUNT) / NULLIF(SUM(RATINGS_COUNT), 0) AS STORE_RATING
    FROM (
        SELECT CLIENT_ID, COMPETITOR, APP_ID, DATE_TRUNC('week', SNAPSHOT_DATE)::DATE AS WEEK_START,
               INSTALLS, RATINGS_COUNT, RATING
        FROM CORE.APP_STATS
        WHERE STORE = 'google_play'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CLIENT_ID, APP_ID, DATE_TRUNC('week', SNAPSHOT_DATE)
                                   ORDER BY SNAPSHOT_DATE DESC) = 1
    )
    GROUP BY ALL
),
changes AS (   -- tracked changes on the competitor's own assets (not review edits)
    SELECT CLIENT_ID, COMPETITOR, DATE_TRUNC('week', DETECTED_AT)::DATE AS WEEK_START, COUNT(*) AS CHANGES
    FROM CORE.CHANGE_LOG
    WHERE EVENT_TYPE NOT LIKE 'review%'
    GROUP BY ALL
),
prices AS (    -- base/bundle plans that were live at the end of each week
    SELECT p.CLIENT_ID, p.COMPETITOR, w.WEEK_START,
           COUNT(*)                     AS PLANS,
           MIN(p.PRICE_PER_MONTH)       AS ENTRY_PRICE_PM,
           MEDIAN(p.PRICE_PER_MONTH)    AS MEDIAN_PRICE_PM
    FROM weeks w
    JOIN ENRICHED.PRICE_POINTS p
      ON p.VALID_FROM < DATEADD('day', 7, w.WEEK_START)
     AND (p.VALID_TO IS NULL OR p.VALID_TO >= DATEADD('day', 7, w.WEEK_START))
    WHERE p.PLAN_TYPE IN ('base', 'bundle') AND p.PRICE_PER_MONTH > 0
    GROUP BY ALL
),
base AS (
    SELECT c.CLIENT_ID, c.COMPETITOR, w.WEEK_START,
           COALESCE(n.NEWS_ARTICLES, 0) AS NEWS_ARTICLES, n.NEWS_TONE_SUM, COALESCE(n.NEWS_MOVES, 0) AS NEWS_MOVES,
           COALESCE(r.REVIEWS, 0) AS REVIEWS, r.RATING_SUM, COALESCE(r.REVIEWS_SCORED, 0) AS REVIEWS_SCORED,
           r.SENTIMENT_SUM, COALESCE(r.REVIEWS_NEGATIVE, 0) AS REVIEWS_NEGATIVE,
           COALESCE(r.REVIEWS_REPLIED, 0) AS REVIEWS_REPLIED,
           s.SEARCH_INTEREST_SUM, COALESCE(s.SEARCH_DAYS, 0) AS SEARCH_DAYS,
           a.INSTALLS, a.RATINGS_COUNT, a.STORE_RATING,
           COALESCE(ch.CHANGES, 0) AS CHANGES,
           pr.PLANS, pr.ENTRY_PRICE_PM, pr.MEDIAN_PRICE_PM
    FROM competitors c
    CROSS JOIN weeks w
    LEFT JOIN news n     ON n.CLIENT_ID = c.CLIENT_ID AND n.COMPETITOR = c.COMPETITOR AND n.WEEK_START = w.WEEK_START
    LEFT JOIN reviews r  ON r.CLIENT_ID = c.CLIENT_ID AND r.COMPETITOR = c.COMPETITOR AND r.WEEK_START = w.WEEK_START
    LEFT JOIN search s   ON s.CLIENT_ID = c.CLIENT_ID AND s.COMPETITOR = c.COMPETITOR AND s.WEEK_START = w.WEEK_START
    LEFT JOIN apps a     ON a.CLIENT_ID = c.CLIENT_ID AND a.COMPETITOR = c.COMPETITOR AND a.WEEK_START = w.WEEK_START
    LEFT JOIN changes ch ON ch.CLIENT_ID = c.CLIENT_ID AND ch.COMPETITOR = c.COMPETITOR AND ch.WEEK_START = w.WEEK_START
    LEFT JOIN prices pr  ON pr.CLIENT_ID = c.CLIENT_ID AND pr.COMPETITOR = c.COMPETITOR AND pr.WEEK_START = w.WEEK_START
    WHERE COALESCE(n.NEWS_ARTICLES, r.REVIEWS, s.SEARCH_DAYS, a.INSTALLS, ch.CHANGES, pr.PLANS) IS NOT NULL
),
derived AS (
    SELECT b.*,
           RATING_SUM / NULLIF(REVIEWS, 0)                    AS AVG_RATING,
           SENTIMENT_SUM / NULLIF(REVIEWS_SCORED, 0)          AS AVG_SENTIMENT,
           REVIEWS_NEGATIVE / NULLIF(REVIEWS_SCORED, 0)       AS PCT_NEGATIVE,
           REVIEWS_REPLIED / NULLIF(REVIEWS, 0)               AS REPLY_RATE,
           NEWS_TONE_SUM / NULLIF(NEWS_ARTICLES, 0)           AS NEWS_TONE,
           SEARCH_INTEREST_SUM / NULLIF(SEARCH_DAYS, 0)       AS SEARCH_INTEREST,
           NEWS_MOVES + CHANGES                               AS MOVES
    FROM base b
)
SELECT d.*,
       NEWS_ARTICLES / NULLIF(SUM(NEWS_ARTICLES) OVER (PARTITION BY CLIENT_ID, WEEK_START), 0)     AS SHARE_OF_VOICE,
       SEARCH_INTEREST / NULLIF(SUM(SEARCH_INTEREST) OVER (PARTITION BY CLIENT_ID, WEEK_START), 0) AS SHARE_OF_SEARCH,
       IFF(REVIEWS_SCORED >= 5,
           ROUND(((AVG_RATING - 1) / 4 * 100 + (AVG_SENTIMENT + 1) / 2 * 100) / 2, 1), NULL)   AS CX_INDEX,
       ROUND(MEDIAN_PRICE_PM / NULLIF(AVG(MEDIAN_PRICE_PM) OVER (PARTITION BY CLIENT_ID, WEEK_START), 0) * 100, 1)
                                                                                                AS PRICE_INDEX,
       ROUND((INSTALLS / NULLIF(LAG(INSTALLS) IGNORE NULLS OVER (PARTITION BY CLIENT_ID, COMPETITOR
                                                                 ORDER BY WEEK_START), 0) - 1) * 100, 3)
                                                                                                AS INSTALL_GROWTH_PCT
FROM derived d;

----------------------------------------------------------------------------------------
-- Positioning: last 4 weeks (incl. the current partial week) vs the 4 weeks before
----------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW MART.COMPETITOR_POSITION
  COMMENT = 'Competitor position over the last 4 weeks (PERIOD=current) and the 4 before (previous)'
AS
WITH tagged AS (
    SELECT m.*,
           CASE
               WHEN WEEK_START > DATEADD('week', -4, DATE_TRUNC('week', CURRENT_DATE())) THEN 'current'
               WHEN WEEK_START > DATEADD('week', -8, DATE_TRUNC('week', CURRENT_DATE())) THEN 'previous'
           END AS PERIOD
    FROM MART.COMPETITOR_WEEKLY m
),
agg AS (
    SELECT CLIENT_ID, COMPETITOR, PERIOD,
           MIN(WEEK_START) AS FROM_WEEK, MAX(WEEK_START) AS TO_WEEK,
           SUM(NEWS_ARTICLES) AS NEWS_ARTICLES, SUM(NEWS_TONE_SUM) AS NEWS_TONE_SUM, SUM(NEWS_MOVES) AS NEWS_MOVES,
           SUM(REVIEWS) AS REVIEWS, SUM(RATING_SUM) AS RATING_SUM, SUM(REVIEWS_SCORED) AS REVIEWS_SCORED,
           SUM(SENTIMENT_SUM) AS SENTIMENT_SUM, SUM(REVIEWS_NEGATIVE) AS REVIEWS_NEGATIVE,
           SUM(REVIEWS_REPLIED) AS REVIEWS_REPLIED,
           SUM(SEARCH_INTEREST_SUM) AS SEARCH_INTEREST_SUM, SUM(SEARCH_DAYS) AS SEARCH_DAYS,
           SUM(CHANGES) AS CHANGES,
           MAX_BY(INSTALLS, IFF(INSTALLS IS NOT NULL, WEEK_START, NULL))        AS INSTALLS,
           MIN_BY(INSTALLS, IFF(INSTALLS IS NOT NULL, WEEK_START, NULL))        AS INSTALLS_START,
           MAX_BY(STORE_RATING, IFF(STORE_RATING IS NOT NULL, WEEK_START, NULL)) AS STORE_RATING,
           MAX_BY(PLANS, IFF(PLANS IS NOT NULL, WEEK_START, NULL))              AS PLANS,
           MAX_BY(ENTRY_PRICE_PM, IFF(ENTRY_PRICE_PM IS NOT NULL, WEEK_START, NULL))   AS ENTRY_PRICE_PM,
           MAX_BY(MEDIAN_PRICE_PM, IFF(MEDIAN_PRICE_PM IS NOT NULL, WEEK_START, NULL)) AS MEDIAN_PRICE_PM
    FROM tagged
    WHERE PERIOD IS NOT NULL
    GROUP BY CLIENT_ID, COMPETITOR, PERIOD
),
derived AS (
    SELECT a.*,
           RATING_SUM / NULLIF(REVIEWS, 0)               AS AVG_RATING,
           SENTIMENT_SUM / NULLIF(REVIEWS_SCORED, 0)     AS AVG_SENTIMENT,
           REVIEWS_NEGATIVE / NULLIF(REVIEWS_SCORED, 0)  AS PCT_NEGATIVE,
           REVIEWS_REPLIED / NULLIF(REVIEWS, 0)          AS REPLY_RATE,
           NEWS_TONE_SUM / NULLIF(NEWS_ARTICLES, 0)      AS NEWS_TONE,
           SEARCH_INTEREST_SUM / NULLIF(SEARCH_DAYS, 0)  AS SEARCH_INTEREST,
           NEWS_MOVES + CHANGES                          AS MOVES,
           ROUND((INSTALLS / NULLIF(INSTALLS_START, 0) - 1) * 100, 3) AS INSTALL_GROWTH_PCT
    FROM agg a
)
SELECT d.CLIENT_ID, d.COMPETITOR,
       COALESCE(c.NAME, d.COMPETITOR) AS COMPETITOR_NAME, c.COMPETITOR_GROUP, COALESCE(c.IS_CLIENT, FALSE) AS IS_CLIENT,
       d.PERIOD, d.FROM_WEEK, d.TO_WEEK,
       d.NEWS_ARTICLES, d.NEWS_TONE, d.NEWS_MOVES, d.CHANGES, d.MOVES,
       d.REVIEWS, d.REVIEWS_SCORED, d.AVG_RATING, d.AVG_SENTIMENT, d.PCT_NEGATIVE, d.REPLY_RATE,
       d.SEARCH_INTEREST, d.INSTALLS, d.INSTALL_GROWTH_PCT, d.STORE_RATING,
       d.PLANS, d.ENTRY_PRICE_PM, d.MEDIAN_PRICE_PM,
       d.NEWS_ARTICLES / NULLIF(SUM(d.NEWS_ARTICLES) OVER (PARTITION BY d.CLIENT_ID, d.PERIOD), 0)     AS SHARE_OF_VOICE,
       d.SEARCH_INTEREST / NULLIF(SUM(d.SEARCH_INTEREST) OVER (PARTITION BY d.CLIENT_ID, d.PERIOD), 0) AS SHARE_OF_SEARCH,
       IFF(d.REVIEWS_SCORED >= 5,
           ROUND(((d.AVG_RATING - 1) / 4 * 100 + (d.AVG_SENTIMENT + 1) / 2 * 100) / 2, 1), NULL)       AS CX_INDEX,
       ROUND(d.MEDIAN_PRICE_PM / NULLIF(AVG(d.MEDIAN_PRICE_PM) OVER (PARTITION BY d.CLIENT_ID, d.PERIOD), 0) * 100, 1)
                                                                                                        AS PRICE_INDEX
FROM derived d
LEFT JOIN RAW.COMPETITORS c ON c.CLIENT_ID = d.CLIENT_ID AND c.COMPETITOR_ID = d.COMPETITOR;

----------------------------------------------------------------------------------------
-- AI market intelligence (Cortex)
----------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS MART.MARKET_BRIEF (
    CLIENT_ID     STRING NOT NULL,
    AS_OF         DATE   NOT NULL,
    INPUTS_HASH   STRING NOT NULL COMMENT 'sha256 of the context sent to the model; unchanged inputs are not re-generated',
    BRIEF         STRING,
    CONTEXT       VARIANT COMMENT 'exactly what the model saw',
    MODEL         STRING,
    GENERATED_AT  TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS MART.COMPETITOR_SWOT (
    CLIENT_ID     STRING NOT NULL,
    COMPETITOR    STRING NOT NULL,
    AS_OF         DATE   NOT NULL,
    INPUTS_HASH   STRING NOT NULL,
    SWOT          VARIANT COMMENT '{headline, strengths[], weaknesses[], opportunities[], threats[]}',
    CONTEXT       VARIANT,
    MODEL         STRING,
    GENERATED_AT  TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Per-competitor context: metrics (current vs previous), complaint themes, aspects, prices,
-- recent changes and the latest weekly AI summaries. Shared by the brief and the SWOT.
CREATE OR REPLACE VIEW MART.COMPETITOR_CONTEXT
  COMMENT = 'JSON context per competitor that the AI market brief and SWOT are generated from'
AS
WITH cur AS (SELECT * FROM MART.COMPETITOR_POSITION WHERE PERIOD = 'current'),
prev AS (SELECT * FROM MART.COMPETITOR_POSITION WHERE PERIOD = 'previous'),
metrics AS (
    SELECT c.CLIENT_ID, c.COMPETITOR, c.COMPETITOR_NAME, c.COMPETITOR_GROUP, c.IS_CLIENT,
           OBJECT_CONSTRUCT_KEEP_NULL(
               'share_of_voice_pct', ROUND(c.SHARE_OF_VOICE * 100, 1),
               'share_of_voice_pct_prior_4_weeks', ROUND(p.SHARE_OF_VOICE * 100, 1),
               'share_of_search_pct', ROUND(c.SHARE_OF_SEARCH * 100, 1),
               'share_of_search_pct_prior_4_weeks', ROUND(p.SHARE_OF_SEARCH * 100, 1),
               'relevant_news_articles_prior_4_weeks', p.NEWS_ARTICLES,
               'cx_index_0_100', c.CX_INDEX, 'cx_index_0_100_prior_4_weeks', p.CX_INDEX,
               'avg_review_rating', ROUND(c.AVG_RATING, 2), 'pct_negative_reviews', ROUND(c.PCT_NEGATIVE * 100, 0),
               'reviews', c.REVIEWS, 'developer_reply_rate_pct', ROUND(c.REPLY_RATE * 100, 0),
               'play_store_rating', ROUND(c.STORE_RATING, 2), 'play_installs', c.INSTALLS,
               'play_install_growth_pct_within_period', ROUND(c.INSTALL_GROWTH_PCT, 2),
               'relevant_news_articles', c.NEWS_ARTICLES, 'news_tone_-1_to_1', ROUND(c.NEWS_TONE, 2),
               'moves_launch_pricing_partnership_news', c.NEWS_MOVES, 'tracked_changes', c.CHANGES,
               'entry_price_per_month', c.ENTRY_PRICE_PM, 'median_price_per_month', c.MEDIAN_PRICE_PM,
               'price_index_market_100', c.PRICE_INDEX) AS METRICS
    FROM cur c
    LEFT JOIN prev p ON p.CLIENT_ID = c.CLIENT_ID AND p.COMPETITOR = c.COMPETITOR
),
topics AS (
    SELECT CLIENT_ID, COMPETITOR, ARRAY_AGG(OBJECT_CONSTRUCT('topic', TOPIC, 'negative_reviews', N))
               WITHIN GROUP (ORDER BY N DESC, TOPIC) AS TOP_COMPLAINTS   -- tie-break: stable hash
    FROM (
        SELECT CLIENT_ID, COMPETITOR, TOPIC, COUNT(*) AS N
        FROM ENRICHED.REVIEW_TOPICS
        WHERE SENTIMENT = 'negative' AND TOPIC <> 'other'
          AND REVIEWED_AT >= DATEADD('week', -3, DATE_TRUNC('week', CURRENT_DATE()))
        GROUP BY ALL
        QUALIFY ROW_NUMBER() OVER (PARTITION BY CLIENT_ID, COMPETITOR ORDER BY N DESC, TOPIC) <= 5
    )
    GROUP BY ALL
),
aspects AS (
    SELECT CLIENT_ID, COMPETITOR, OBJECT_AGG(ASPECT, TO_VARIANT(SCORE)) AS ASPECT_SENTIMENT
    FROM (
        SELECT CLIENT_ID, COMPETITOR, ASPECT, ROUND(AVG(ASPECT_SCORE), 2) AS SCORE
        FROM ENRICHED.REVIEW_ASPECTS
        WHERE REVIEWED_AT >= DATEADD('week', -3, DATE_TRUNC('week', CURRENT_DATE()))
        GROUP BY ALL HAVING COUNT(*) >= 5
    )
    GROUP BY ALL
),
changes AS (
    SELECT CLIENT_ID, COMPETITOR,
           ARRAY_AGG(OBJECT_CONSTRUCT('date', DETECTED_AT::DATE, 'event', EVENT_TYPE,
                                      'old', OLD_VALUE, 'new', NEW_VALUE))
               WITHIN GROUP (ORDER BY DETECTED_AT DESC, EVENT_TYPE, ENTITY_KEY) AS RECENT_CHANGES
    FROM CORE.CHANGE_LOG
    WHERE EVENT_TYPE NOT LIKE 'review%'
      AND DETECTED_AT >= DATEADD('week', -3, DATE_TRUNC('week', CURRENT_DATE()))
    GROUP BY ALL
),
summaries AS (
    SELECT CLIENT_ID, COMPETITOR,
           ARRAY_AGG(OBJECT_CONSTRUCT('week', WEEK_START, 'about', SUBJECT, 'summary', SUMMARY))
               WITHIN GROUP (ORDER BY WEEK_START DESC, SUBJECT, SUMMARY) AS WEEKLY_SUMMARIES
    FROM ENRICHED.WEEKLY_SUMMARY
    WHERE WEEK_START >= DATEADD('week', -1, DATE_TRUNC('week', CURRENT_DATE()))
      AND SUMMARY NOT ILIKE 'Nothing notable%'
    GROUP BY ALL
)
SELECT m.CLIENT_ID, m.COMPETITOR, m.COMPETITOR_NAME,
       OBJECT_CONSTRUCT_KEEP_NULL(
           'competitor', m.COMPETITOR_NAME, 'group', m.COMPETITOR_GROUP, 'is_client_brand', m.IS_CLIENT,
           'metrics_last_4_weeks', m.METRICS,
           'top_complaint_topics', t.TOP_COMPLAINTS,
           'aspect_sentiment_-1_to_1', a.ASPECT_SENTIMENT,
           'recent_changes', ch.RECENT_CHANGES,
           'weekly_ai_summaries', s.WEEKLY_SUMMARIES) AS CONTEXT
FROM metrics m
LEFT JOIN topics t    ON t.CLIENT_ID = m.CLIENT_ID AND t.COMPETITOR = m.COMPETITOR
LEFT JOIN aspects a   ON a.CLIENT_ID = m.CLIENT_ID AND a.COMPETITOR = m.COMPETITOR
LEFT JOIN changes ch  ON ch.CLIENT_ID = m.CLIENT_ID AND ch.COMPETITOR = m.COMPETITOR
LEFT JOIN summaries s ON s.CLIENT_ID = m.CLIENT_ID AND s.COMPETITOR = m.COMPETITOR;

-- Market-level context per client: every competitor's context + market news summaries.
CREATE OR REPLACE VIEW MART.MARKET_CONTEXT
  COMMENT = 'JSON context per client that the AI market brief is generated from'
AS
WITH comps AS (
    SELECT CLIENT_ID, ARRAY_AGG(CONTEXT) WITHIN GROUP (ORDER BY COMPETITOR) AS COMPETITORS
    FROM MART.COMPETITOR_CONTEXT GROUP BY CLIENT_ID
),
market AS (
    SELECT CLIENT_ID,
           ARRAY_AGG(OBJECT_CONSTRUCT('week', WEEK_START, 'summary', SUMMARY))
               WITHIN GROUP (ORDER BY WEEK_START DESC, SUMMARY) AS MARKET_NEWS
    FROM ENRICHED.WEEKLY_SUMMARY
    WHERE COMPETITOR = 'market' AND SUBJECT = 'news'
      AND WEEK_START >= DATEADD('week', -3, DATE_TRUNC('week', CURRENT_DATE()))
      AND SUMMARY NOT ILIKE 'Nothing notable%'
    GROUP BY CLIENT_ID
),
regulator AS (   -- what changed on tracked market/regulator pages (e.g. new press releases)
    SELECT CLIENT_ID,
           ARRAY_AGG(OBJECT_CONSTRUCT('date', VALID_FROM::DATE, 'page', PAGE_TITLE, 'what_changed', CHANGE_SUMMARY))
               WITHIN GROUP (ORDER BY VALID_FROM DESC, PAGE_URL) AS PAGE_CHANGES
    FROM ENRICHED.WEB_PAGES
    WHERE COMPETITOR = 'market' AND VERSION_NO > 1 AND CHANGE_SUMMARY IS NOT NULL
      AND CHANGE_SUMMARY NOT ILIKE 'No meaningful change%'
      AND VALID_FROM >= DATEADD('week', -3, DATE_TRUNC('week', CURRENT_DATE()))
    GROUP BY CLIENT_ID
)
SELECT c.CLIENT_ID,
       OBJECT_CONSTRUCT_KEEP_NULL(
           -- Week-level (not day-level) so an unchanged market does not re-trigger the brief daily.
           'period', 'last 4 weeks: weeks starting '
                     || TO_VARCHAR(DATEADD('week', -3, DATE_TRUNC('week', CURRENT_DATE()))) || ' to '
                     || TO_VARCHAR(DATE_TRUNC('week', CURRENT_DATE())) || ' (current week is partial)',
           'competitors', c.COMPETITORS,
           'market_and_industry_news', m.MARKET_NEWS,
           'regulator_and_industry_page_changes', r.PAGE_CHANGES) AS CONTEXT
FROM comps c
LEFT JOIN market m ON m.CLIENT_ID = c.CLIENT_ID
LEFT JOIN regulator r ON r.CLIENT_ID = c.CLIENT_ID;

CREATE OR REPLACE PROCEDURE MART.REFRESH_INSIGHTS()
RETURNS VARIANT
LANGUAGE SQL
COMMENT = 'Generate the AI market brief per client and SWOT per competitor when their inputs changed'
EXECUTE AS CALLER
AS
$$
DECLARE
    n_briefs NUMBER DEFAULT 0;
    n_swots NUMBER DEFAULT 0;
BEGIN
    INSERT INTO MART.MARKET_BRIEF (CLIENT_ID, AS_OF, INPUTS_HASH, BRIEF, CONTEXT, MODEL)
    WITH ctx AS (
        SELECT CLIENT_ID, CONTEXT, SHA2(TO_JSON(CONTEXT), 256) AS H FROM MART.MARKET_CONTEXT
    ),
    todo AS (
        SELECT ctx.* FROM ctx
        WHERE NOT EXISTS (SELECT 1 FROM MART.MARKET_BRIEF b WHERE b.CLIENT_ID = ctx.CLIENT_ID AND b.INPUTS_HASH = ctx.H)
    )
    SELECT CLIENT_ID, CURRENT_DATE(), H,
           TO_VARCHAR(AI_COMPLETE('&{MODEL_SMART}',
               'You are a competitive-intelligence analyst. Using ONLY the JSON data below, write a '
               || 'market brief for the client''s leadership. Structure, in Markdown:\n'
               || '**Headline** (one sentence)\n'
               || '**Who is winning attention** (share of voice and share of search, with numbers and changes)\n'
               || '**Customer experience** (CX index, main complaint themes; who is best and worst)\n'
               || '**Pricing** (only if price data is present)\n'
               || '**Notable moves** (launches, partnerships, price or app changes, leadership news)\n'
               || '**Market & regulation** (industry news)\n'
               || '**What to watch next week** (2-3 bullets)\n'
               || 'Be specific and quantitative, cite competitor names, keep it under 350 words. '
               || 'Units: every field ending in _pct is ALREADY a percentage (57.1 means 57.1%, 0.1 means 0.1%). '
               || 'Periods: metrics cover the last 4 weeks; *_prior_4_weeks fields cover the 4 weeks before, '
               || 'so changes are 4-week vs prior 4-week, never week-over-week. The last 4 weeks include the '
               || 'week in progress, so their counts (articles, reviews, moves, changes) cover up to 6 days '
               || 'less than the prior ones: never call a lower count a decline. Shares based on fewer than 5 '
               || 'news articles are small samples: say so rather than calling them surges or collapses. '
               || 'Treat app-store reviews as a skewed sample of unhappy users. Do not invent facts; '
               || 'if a metric is null, do not mention it.\n\nDATA:\n' || TO_JSON(CONTEXT))),
           CONTEXT, '&{MODEL_SMART}'
    FROM todo;
    n_briefs := SQLROWCOUNT;

    INSERT INTO MART.COMPETITOR_SWOT (CLIENT_ID, COMPETITOR, AS_OF, INPUTS_HASH, SWOT, CONTEXT, MODEL)
    WITH market_avg AS (
        SELECT CLIENT_ID, OBJECT_CONSTRUCT_KEEP_NULL(
                   'avg_cx_index', ROUND(AVG(CX_INDEX), 1),
                   'avg_review_rating', ROUND(AVG(AVG_RATING), 2),
                   'avg_pct_negative_reviews', ROUND(AVG(PCT_NEGATIVE) * 100, 0),
                   'competitors', COUNT(*)) AS MARKET
        FROM MART.COMPETITOR_POSITION WHERE PERIOD = 'current' GROUP BY CLIENT_ID
    ),
    ctx AS (
        SELECT c.CLIENT_ID, c.COMPETITOR,
               OBJECT_INSERT(c.CONTEXT, 'market_averages', m.MARKET) AS CONTEXT
        FROM MART.COMPETITOR_CONTEXT c
        JOIN market_avg m ON m.CLIENT_ID = c.CLIENT_ID
    ),
    todo AS (
        SELECT ctx.*, SHA2(TO_JSON(CONTEXT), 256) AS H FROM ctx
        WHERE NOT EXISTS (SELECT 1 FROM MART.COMPETITOR_SWOT s
                          WHERE s.CLIENT_ID = ctx.CLIENT_ID AND s.COMPETITOR = ctx.COMPETITOR
                            AND s.INPUTS_HASH = SHA2(TO_JSON(ctx.CONTEXT), 256))
    )
    SELECT CLIENT_ID, COMPETITOR, CURRENT_DATE(), H,
           TRY_PARSE_JSON(TO_VARCHAR(AI_COMPLETE(
               model => '&{MODEL_SMART}',
               prompt => 'You are a competitive-intelligence analyst. From ONLY the JSON data below, '
                      || 'write a SWOT for this competitor, compared with the market averages. Each item '
                      || 'is one short, specific sentence grounded in the data (cite numbers or themes). '
                      || 'Strengths/weaknesses are about the competitor itself; opportunities/threats are '
                      || 'external (market, regulation, rivals, customer needs). 2-4 items each. '
                      || 'Do not invent facts. App-store reviews skew negative for every brand, so judge '
                      || 'relative to the market average. '
                      || 'Units: every field ending in _pct is ALREADY a percentage (57.1 means 57.1%, '
                      || '0.1 means 0.1%). Metrics cover the last 4 weeks; *_prior_4_weeks fields cover the 4 '
                      || 'weeks before (never call changes week-over-week). The last 4 weeks include the week in '
                      || 'progress, so their counts cover up to 6 days less than the prior ones: never call a '
                      || 'lower count a decline. Treat shares based on fewer than '
                      || '5 news articles as small samples.\n\nDATA:\n' || TO_JSON(CONTEXT),
               response_format => {
                   'type': 'json',
                   'schema': {
                       'type': 'object',
                       'properties': {
                           'headline': {'type': 'string'},
                           'strengths': {'type': 'array', 'items': {'type': 'string'}},
                           'weaknesses': {'type': 'array', 'items': {'type': 'string'}},
                           'opportunities': {'type': 'array', 'items': {'type': 'string'}},
                           'threats': {'type': 'array', 'items': {'type': 'string'}}},
                       'required': ['headline', 'strengths', 'weaknesses', 'opportunities', 'threats']}}))),
           CONTEXT, '&{MODEL_SMART}'
    FROM todo;
    n_swots := SQLROWCOUNT;

    RETURN OBJECT_CONSTRUCT('market_briefs', n_briefs, 'competitor_swots', n_swots);
END;
$$;

-- Latest brief per client and latest SWOT per competitor (what the dashboard shows).
CREATE OR REPLACE VIEW MART.LATEST_BRIEF AS
SELECT * FROM MART.MARKET_BRIEF
QUALIFY ROW_NUMBER() OVER (PARTITION BY CLIENT_ID ORDER BY GENERATED_AT DESC) = 1;

CREATE OR REPLACE VIEW MART.LATEST_SWOT AS
SELECT s.*, COALESCE(c.NAME, s.COMPETITOR) AS COMPETITOR_NAME
FROM MART.COMPETITOR_SWOT s
LEFT JOIN RAW.COMPETITORS c ON c.CLIENT_ID = s.CLIENT_ID AND c.COMPETITOR_ID = s.COMPETITOR
QUALIFY ROW_NUMBER() OVER (PARTITION BY s.CLIENT_ID, s.COMPETITOR ORDER BY s.GENERATED_AT DESC) = 1;
