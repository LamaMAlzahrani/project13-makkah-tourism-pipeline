-- =====================================================================
-- Gold view: reliability of buses ARRIVING back at the Haramain train station.
--
-- Why a second view: GPS real-time predictions only exist for buses already
-- on the road. At the first stop (stop_index = 0, leaving the station) the
-- API always reports realtime = false, so delays can only be measured on the
-- legs coming back to the station (direction = 'to_station').
--
-- Apply to an existing database (Windows Command Prompt, project13 folder):
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\gold\station_arrival_reliability.sql
-- =====================================================================

CREATE OR REPLACE VIEW gold.station_arrival_reliability_hourly AS
SELECT
    r.short_name                                                          AS route,
    t.service_date,
    date_trunc('hour', t.scheduled_departure AT TIME ZONE 'Asia/Riyadh')  AS hour_makkah,
    count(*)                                                              AS arrivals_scheduled,
    count(*) FILTER (WHERE t.is_realtime)                                 AS arrivals_with_gps,
    round(avg(t.delay_seconds) / 60.0, 1)                                 AS avg_delay_min,
    round(max(t.delay_seconds) / 60.0, 1)                                 AS max_delay_min,
    count(*) FILTER (WHERE t.delay_seconds > 300)                         AS late_over_5_min,
    count(*) FILTER (WHERE t.delay_seconds < -120)                        AS early_over_2_min
FROM silver.fact_bus_stop_time t
JOIN silver.dim_route r ON r.route_id = t.route_id
WHERE t.stop_id = 'Makkah Bus:7-77'
  AND t.direction = 'to_station'
GROUP BY r.short_name, t.service_date, hour_makkah;
