-- =====================================================================
-- Gold view: the Hijri bridge between official demand and live bus capacity.
--
-- Problem: the official Umrah series ends in Ramadan 1447 (March 2026) while
-- bus data starts in November 2026, so the two never overlap in Gregorian time.
-- Umrah demand repeats by HIJRI month (it peaks in Rajab/Sha'ban and stops
-- around the Hajj), so each bus day is matched to the SAME Hijri month of an
-- earlier year:
--   1. dim_date gives the Hijri month of the bus service day (Umm al-Qura).
--   2. The reference is the most recent earlier year of that Hijri month whose
--      value has no quality flag; a flagged value is used only if no clean one
--      exists, and the flags are shown.
--   3. expected_daily_umrah_entries = monthly entries / days in that Hijri month.
--
-- Capacity = scheduled departures leaving the Haramain train station
-- (stop Makkah Bus:7-77, stop_index 0) x seats per bus. Seats per bus are a
-- range: 85 (regular bus) to 125 (articulated bus) - the published fleet values,
-- because the vehicle type used on 7A/7B is not published.
--
-- A day is complete only when the collector saw service in at least 20 hours
-- (service runs about 22 hours a day, pausing roughly 02:00-04:00).
--
-- Apply (Windows Command Prompt, project13 folder):
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\gold\daily_demand_vs_capacity.sql
-- =====================================================================

CREATE OR REPLACE VIEW gold.daily_demand_vs_capacity AS
WITH departures AS (
    SELECT t.service_date,
           count(*)                                                    AS departures,
           count(*) FILTER (WHERE r.short_name = '7A')                 AS departures_7a,
           count(*) FILTER (WHERE r.short_name = '7B')                 AS departures_7b,
           count(DISTINCT date_trunc('hour', t.scheduled_departure AT TIME ZONE 'Asia/Riyadh'))
                                                                       AS hours_with_service
    FROM silver.fact_bus_stop_time t
    JOIN silver.dim_route r ON r.route_id = t.route_id
    WHERE t.stop_id = 'Makkah Bus:7-77' AND t.direction = 'from_station'
    GROUP BY t.service_date
),
arrivals AS (
    SELECT service_date,
           count(*) FILTER (WHERE is_realtime)                         AS arrivals_with_gps,
           round(avg(delay_seconds) / 60.0, 1)                         AS avg_arrival_delay_min
    FROM silver.fact_bus_stop_time
    WHERE stop_id = 'Makkah Bus:7-77' AND direction = 'to_station'
    GROUP BY service_date
),
umrah AS (
    SELECT hijri_year, hijri_month, value, quality_flags,
           period_end - period_start + 1                               AS days_in_month
    FROM silver.fact_official_stat
    WHERE measure = 'umrah_performers_entering' AND period_type = 'hijri_month'
)
SELECT
    d.service_date,
    dd.hijri_year,
    dd.hijri_month,
    dd.is_weekend_ksa,
    ref.hijri_year                                                     AS reference_hijri_year,
    ref.quality_flags                                                  AS reference_flags,
    round(ref.value / ref.days_in_month)                               AS expected_daily_umrah_entries,
    d.departures,
    d.departures_7a,
    d.departures_7b,
    d.departures * 85                                                  AS seats_low,
    d.departures * 125                                                 AS seats_high,
    d.hours_with_service,
    d.hours_with_service >= 20                                         AS is_complete_day,
    a.arrivals_with_gps,
    a.avg_arrival_delay_min
FROM departures d
JOIN silver.dim_date dd ON dd.date_key = d.service_date
LEFT JOIN arrivals a    ON a.service_date = d.service_date
LEFT JOIN LATERAL (
    SELECT u.*
    FROM umrah u
    WHERE u.hijri_month = dd.hijri_month
      AND u.hijri_year  < dd.hijri_year
    ORDER BY cardinality(u.quality_flags) = 0 DESC, u.hijri_year DESC
    LIMIT 1
) ref ON true;
