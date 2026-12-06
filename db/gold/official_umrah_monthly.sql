-- =====================================================================
-- Gold view: the two official Umrah sources side by side, per Gregorian month.
--
--   gastat_external          GASTAT: external Umrah performers in the month
--   air_share / land / sea   GASTAT: share of external performers by entry type
--                            (per quarter from 2024, per year in 2023, none in 2022)
--   est_air_arrivals         external performers x air share = estimated arrivals by air
--                            (the official replacement for live aircraft data, see README)
--   gastat_internal_makkah   GASTAT: internal performers from the Makkah region
--   ministry_entries         Ministry of Hajj and Umrah entries, published per HIJRI month,
--                            spread over Gregorian months in proportion to the days of
--                            the Hijri month that fall inside each Gregorian month
--   ministry_month_complete  false when the Ministry series does not cover every day
--   ministry_flagged         true when a Hijri month used carries a quality flag
--   wiki_views               Wikipedia views of the 8 tracked articles in the month
--
-- Apply to an existing database (Windows Command Prompt, project13 folder):
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\gold\official_umrah_monthly.sql
-- =====================================================================

CREATE OR REPLACE VIEW gold.official_umrah_monthly AS
WITH g AS (
    SELECT period_start AS month_start, period_end AS month_end,
           max(value) FILTER (WHERE measure = 'umrah_external_performers') AS external,
           max(value) FILTER (WHERE measure = 'umrah_internal_performers') AS internal_makkah,
           bool_or(cardinality(quality_flags) > 0)                        AS gastat_flagged
    FROM silver.fact_official_stat
    WHERE source_dataset = 'gastat_umrah_gregorian' AND period_type = 'month'
    GROUP BY 1, 2
), q AS (                                   -- shares: per quarter, or per year (2023)
    SELECT period_start AS share_start, period_end AS share_end, period_type,
           max(value) FILTER (WHERE measure = 'umrah_external_share_air')  AS air,
           max(value) FILTER (WHERE measure = 'umrah_external_share_land') AS land,
           max(value) FILTER (WHERE measure = 'umrah_external_share_sea')  AS sea
    FROM silver.fact_official_stat
    WHERE source_dataset = 'gastat_umrah_gregorian' AND period_type IN ('quarter', 'year')
    GROUP BY 1, 2, 3
), m AS (
    SELECT g.month_start,
           sum(s.value * (LEAST(s.period_end, g.month_end) - GREATEST(s.period_start, g.month_start) + 1)
               / (s.period_end - s.period_start + 1))                              AS entries,
           sum(LEAST(s.period_end, g.month_end) - GREATEST(s.period_start, g.month_start) + 1) AS days_covered,
           bool_or(cardinality(s.quality_flags) > 0)                                AS flagged
    FROM g
    JOIN silver.fact_official_stat s
      ON s.source_dataset = 'moh_umrah_entries_by_hijri_month'
     AND s.measure = 'umrah_performers_entering'
     AND s.period_start <= g.month_end AND s.period_end >= g.month_start
    GROUP BY 1
)
SELECT g.month_start,
       to_char(g.month_start, 'YYYY-MM')                     AS month_label,
       g.external::bigint                                    AS gastat_external,
       round(g.external * q.air)::bigint                     AS est_air_arrivals,
       q.air                                                 AS air_share,
       q.land                                                AS land_share,
       q.sea                                                 AS sea_share,
       g.internal_makkah::bigint                             AS gastat_internal_makkah,
       round(m.entries)::bigint                              AS ministry_entries,
       m.days_covered = (g.month_end - g.month_start + 1)    AS ministry_month_complete,
       coalesce(m.flagged, false)                            AS ministry_flagged,
       round(m.entries / nullif(g.external, 0), 3)           AS ministry_to_gastat_ratio,
       g.gastat_flagged,
       (SELECT sum(views) FROM silver.fact_wiki_pageviews_daily w
        WHERE w.view_date BETWEEN g.month_start AND g.month_end)  AS wiki_views
FROM g
LEFT JOIN LATERAL (SELECT * FROM q WHERE g.month_start BETWEEN q.share_start AND q.share_end
                   ORDER BY (q.period_type = 'quarter') DESC LIMIT 1) q ON true
LEFT JOIN m ON m.month_start = g.month_start
ORDER BY g.month_start;
