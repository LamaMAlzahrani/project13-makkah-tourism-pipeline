-- =====================================================================
-- Gold views: does Wikipedia interest move with real Umrah arrivals?
--
-- The official Umrah series is published per HIJRI month and ends in
-- Ramadan 1447 (March 2026); bus data only starts in November 2026.
-- Wikipedia covers both periods, so it is the bridge: if monthly page views
-- track Umrah entries over the 22 overlapping months, page views can serve
-- as a current demand indicator next to bus capacity.
--
-- Months whose Umrah value carries a quality flag (outlier, previous-year
-- row, possible partial month) are kept but marked, and excluded from the
-- correlation.
--
-- Apply (Windows Command Prompt, project13 folder):
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\gold\umrah_vs_wiki_monthly.sql
-- =====================================================================

CREATE OR REPLACE VIEW gold.umrah_vs_wiki_monthly AS
SELECT
    s.hijri_year,
    s.hijri_month,
    s.period_start,
    s.period_end,
    s.period_end - s.period_start + 1                       AS days_in_month,
    s.value::bigint                                         AS umrah_entries,
    s.quality_flags,
    cardinality(s.quality_flags) = 0                        AS usable_for_correlation,
    sum(p.views)                                            AS wiki_views_total,
    sum(p.views) FILTER (WHERE a.language = 'ar')           AS wiki_views_ar,
    sum(p.views) FILTER (WHERE a.language = 'en')           AS wiki_views_en,
    sum(p.views) FILTER (WHERE a.language = 'fr')           AS wiki_views_fr,
    count(DISTINCT p.view_date)                             AS days_with_wiki_data
FROM silver.fact_official_stat s
LEFT JOIN silver.fact_wiki_pageviews_daily p
       ON p.view_date BETWEEN s.period_start AND s.period_end
LEFT JOIN silver.dim_wiki_article a ON a.article_id = p.article_id
WHERE s.measure = 'umrah_performers_entering'
GROUP BY s.hijri_year, s.hijri_month, s.period_start, s.period_end, s.value, s.quality_flags;

-- One-row summary: Pearson correlation between monthly Umrah entries and
-- monthly page views (total and per language), on clean, fully covered months.
CREATE OR REPLACE VIEW gold.umrah_vs_wiki_correlation AS
SELECT
    count(*)                                                AS months_used,
    round(corr(umrah_entries, wiki_views_total)::numeric, 3) AS r_total,
    round(corr(umrah_entries, wiki_views_ar)::numeric, 3)    AS r_arabic,
    round(corr(umrah_entries, wiki_views_en)::numeric, 3)    AS r_english,
    round(corr(umrah_entries, wiki_views_fr)::numeric, 3)    AS r_french
FROM gold.umrah_vs_wiki_monthly
WHERE usable_for_correlation
  AND days_with_wiki_data = days_in_month;
