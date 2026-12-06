-- =====================================================================
-- Gold view: Umrah per HIJRI month over ten years, from every official source we hold.
--
--   gastat_external         GASTAT bulletins 1438-1442 (source cited: Ministry of Hajj and Umrah)
--   ministry_entries        Ministry of Hajj and Umrah, open.data.gov.sa, 1445-12 .. 1447-09
--   gastat_internal_makkah  GASTAT Umrah survey, internal performers of the Makkah region, 1437-1442
--   wiki_views              Wikipedia views of the 8 tracked articles during the Hijri month
--   is_ramadan              month 9: the peak the series should show every year
--   flags                   quality flags of the official values (zero_reported, survey_estimate, ...)
--
-- Gregorian GASTAT months (2022+) are NOT converted to Hijri months here: a Gregorian
-- month split by days would smear the Ramadan peak; see gold.official_umrah_monthly.
--
-- Apply to an existing database (Windows Command Prompt, project13 folder):
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\gold\umrah_hijri_long.sql
-- =====================================================================

CREATE OR REPLACE VIEW gold.umrah_hijri_long AS
WITH s AS (
    SELECT hijri_year, hijri_month,
           min(period_start) AS period_start, max(period_end) AS period_end,
           max(value) FILTER (WHERE source_dataset = 'gastat_umrah_hijri'
                                AND measure = 'umrah_external_performers')         AS gastat_external,
           max(value) FILTER (WHERE source_dataset = 'moh_umrah_entries_by_hijri_month'
                                AND measure = 'umrah_performers_entering')        AS ministry_entries,
           max(value) FILTER (WHERE source_dataset = 'gastat_umrah_hijri'
                                AND measure = 'umrah_internal_performers')        AS gastat_internal_makkah,
           array_remove(array_agg(DISTINCT f), NULL)                              AS flags
    FROM silver.fact_official_stat
    LEFT JOIN LATERAL unnest(quality_flags) AS f ON true
    WHERE period_type = 'hijri_month'
      AND source_dataset IN ('gastat_umrah_hijri', 'moh_umrah_entries_by_hijri_month')
    GROUP BY hijri_year, hijri_month
)
SELECT s.hijri_year, s.hijri_month,
       s.hijri_year || '-' || lpad(s.hijri_month::text, 2, '0')    AS hijri_label,
       s.period_start, s.period_end,
       s.hijri_month = 9                                             AS is_ramadan,
       s.gastat_external::bigint                                     AS gastat_external,
       s.ministry_entries::bigint                                    AS ministry_entries,
       s.gastat_internal_makkah::bigint                              AS gastat_internal_makkah,
       (SELECT sum(views) FROM silver.fact_wiki_pageviews_daily w
        WHERE w.view_date BETWEEN s.period_start AND s.period_end)   AS wiki_views,
       s.flags
FROM s
ORDER BY s.hijri_year, s.hijri_month;
