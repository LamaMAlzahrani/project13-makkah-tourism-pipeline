-- Migration 004: second ADS-B network (adsb.fi) next to OpenSky.
-- New databases get this from db/init/01_schema.sql. Safe to run more than once.
--   docker exec -i p13_db psql -U p13 -d makkah_tourism < db\migrations\004_second_adsb_network.sql

ALTER TABLE silver.fact_opensky_snapshot
    ADD COLUMN IF NOT EXISTS network TEXT NOT NULL DEFAULT 'opensky';

DROP VIEW IF EXISTS gold.opensky_coverage_daily;
CREATE VIEW gold.opensky_coverage_daily AS          -- both ADS-B networks (name kept for history)
SELECT snapshot_date, network, bbox_name,
       count(*)                                   AS snapshots,
       count(*) FILTER (WHERE aircraft_count = 0) AS empty_snapshots,
       round(avg(aircraft_count), 1)              AS avg_aircraft
FROM silver.fact_opensky_snapshot
GROUP BY snapshot_date, network, bbox_name;

GRANT SELECT ON gold.opensky_coverage_daily TO metabase_reader;
