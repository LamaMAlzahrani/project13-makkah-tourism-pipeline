-- Migration 001: keep the split between views of the canonical title and views
-- counted under redirect titles (old names). Safe to run more than once.
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\migrations\001_wiki_redirect_views.sql
ALTER TABLE silver.fact_wiki_pageviews_daily
    ADD COLUMN IF NOT EXISTS views_direct        INT CHECK (views_direct >= 0),
    ADD COLUMN IF NOT EXISTS views_via_redirects INT CHECK (views_via_redirects >= 0);
