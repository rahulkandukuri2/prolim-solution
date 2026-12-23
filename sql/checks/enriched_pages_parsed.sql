-- severity: warn
-- description: the AI reading of every web page parsed as JSON (failed ones are retried by the next sf-enrich)
SELECT client_id, source_id, page_url, text_hash, enriched_at
FROM ENRICHED.WEB_PAGE_AI
WHERE extracted IS NULL
