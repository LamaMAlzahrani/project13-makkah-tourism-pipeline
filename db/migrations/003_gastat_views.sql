-- Migration 003: GASTAT Umrah statistics (2016-2026) and their Gold views.
-- New databases get all of this from db/init/01_schema.sql; this file is for a database
-- created before. Safe to run more than once.
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\migrations\003_gastat_views.sql

-- rows of an earlier test load under the old dataset name (none on most machines)
DELETE FROM silver.fact_official_stat WHERE source_dataset = 'gastat_umrah_quarterly';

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
