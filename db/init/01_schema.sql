-- =====================================================================
-- Project 13 — Makkah Religious & Cultural Tourism Flows
-- Step 2: Database schema (PostgreSQL 16)
--
-- Medallion layout:
--   bronze : raw API responses exactly as received (JSON), for audit/replay
--   silver : cleaned, typed, de-duplicated tables (dimensions + facts)
--   gold   : analysis-ready views that answer the project question
--   ops    : pipeline run log (what ran, when, how many rows, errors)
--
-- This file runs automatically the first time the PostgreSQL container
-- starts (it is mounted into /docker-entrypoint-initdb.d).
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;


-- =====================================================================
-- OPS: one row per collector run
-- =====================================================================
CREATE TABLE ops.ingestion_run (
    run_id          BIGSERIAL PRIMARY KEY,
    source          TEXT        NOT NULL,          -- 'makkah_bus', 'wikimedia', 'opensky', 'kapsarc', 'static_ws'
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ,
    status          TEXT        NOT NULL DEFAULT 'running'
                    CHECK (status IN ('running', 'success', 'partial', 'failed')),
    requests_made   INT         NOT NULL DEFAULT 0, -- to prove we respect rate limits
    rows_fetched    INT         NOT NULL DEFAULT 0,
    rows_upserted   INT         NOT NULL DEFAULT 0,
    error_message   TEXT
);


-- =====================================================================
-- BRONZE: raw responses
-- =====================================================================
CREATE TABLE bronze.raw_api_response (
    response_id     BIGSERIAL PRIMARY KEY,
    run_id          BIGINT      REFERENCES ops.ingestion_run (run_id),
    source          TEXT        NOT NULL,
    endpoint        TEXT        NOT NULL,           -- URL without the API key
    request_params  JSONB,
    http_status     INT,
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload         JSONB                           -- the response body, untouched
);
CREATE INDEX ix_raw_source_time ON bronze.raw_api_response (source, fetched_at);


-- =====================================================================
-- SILVER: dimensions
-- =====================================================================

-- Calendar. Gregorian is generated here; Hijri columns are filled by the
-- Python loader (PostgreSQL has no built-in Hijri calendar).
CREATE TABLE silver.dim_date (
    date_key        DATE PRIMARY KEY,
    year            SMALLINT NOT NULL,
    month           SMALLINT NOT NULL,
    day             SMALLINT NOT NULL,
    iso_weekday     SMALLINT NOT NULL,              -- 1 = Monday ... 7 = Sunday
    is_weekend_ksa  BOOLEAN  NOT NULL,              -- Friday + Saturday in Saudi Arabia
    hijri_year      SMALLINT,
    hijri_month     SMALLINT,                       -- 9 = Ramadan, 12 = Dhu al-Hijjah
    hijri_day       SMALLINT
);

CREATE TABLE silver.dim_city (
    city_id         SMALLINT PRIMARY KEY,
    name_en         TEXT NOT NULL UNIQUE,
    name_ar         TEXT NOT NULL,
    latitude        NUMERIC(8,5),
    longitude       NUMERIC(8,5)
);

CREATE TABLE silver.dim_airport (
    airport_code    CHAR(3) PRIMARY KEY,            -- IATA, e.g. 'JED'
    name_en         TEXT NOT NULL,
    city_id         SMALLINT NOT NULL REFERENCES silver.dim_city (city_id),
    latitude        NUMERIC(8,5),
    longitude       NUMERIC(8,5)
);

-- Makkah Bus routes. route_id is the GTFS id from the journey-planner API.
CREATE TABLE silver.dim_route (
    route_id                  TEXT PRIMARY KEY,     -- 'Makkah Bus:7A_4149_2_3'
    short_name                TEXT NOT NULL,        -- '7A'
    headsign                  TEXT,                 -- 'قطار الحرمين - الشبيكة'
    route_color               CHAR(6),
    agency                    TEXT NOT NULL DEFAULT 'Makkah Bus',
    -- ASSUMPTION: passengers per bus. The API does not publish vehicle
    -- capacity; replace with a sourced figure before final analysis.
    assumed_vehicle_capacity  SMALLINT
);

-- Bus stops. The API id is the only reliable key: names are NOT unique
-- (three different stops are called "محطة قطار الحرمين ...").
CREATE TABLE silver.dim_stop (
    stop_id         TEXT PRIMARY KEY,               -- 'Makkah Bus:7-77'
    stop_code       TEXT NOT NULL,                  -- '7-77'
    name_ar         TEXT NOT NULL,
    name_en         TEXT,
    latitude        NUMERIC(8,5) NOT NULL,
    longitude       NUMERIC(8,5) NOT NULL,
    city_id         SMALLINT NOT NULL REFERENCES silver.dim_city (city_id)
);

-- Wikipedia articles. requested_title is what we configured; canonical_title
-- is what the redirect resolver returned (Pageviews API ignores redirects).
CREATE TABLE silver.dim_wiki_article (
    article_id       SERIAL PRIMARY KEY,
    project          TEXT NOT NULL,                 -- 'ar.wikipedia'
    language         CHAR(2) NOT NULL,              -- 'ar', 'en', 'fr'
    topic            TEXT NOT NULL,                 -- 'Makkah', 'Masjid al-Haram', 'Haramain Railway'
    requested_title  TEXT NOT NULL,
    canonical_title  TEXT NOT NULL,
    UNIQUE (project, canonical_title)
);


-- =====================================================================
-- SILVER: facts
-- =====================================================================

-- One row per (trip, stop visit). The same trip appears twice at the train
-- station on loop routes: stop_index = 0 (departing) and last index
-- (returning), so tripId alone is NOT unique.
CREATE TABLE silver.fact_bus_stop_time (
    trip_id              TEXT        NOT NULL,      -- 'Makkah Bus:1924804'
    stop_id              TEXT        NOT NULL REFERENCES silver.dim_stop (stop_id),
    stop_index           SMALLINT    NOT NULL,
    service_date         DATE        NOT NULL REFERENCES silver.dim_date (date_key),
    route_id             TEXT        NOT NULL REFERENCES silver.dim_route (route_id),
    stop_count           SMALLINT    NOT NULL,
    direction            TEXT        NOT NULL
                         CHECK (direction IN ('from_station', 'to_station')),
    scheduled_departure  TIMESTAMPTZ NOT NULL,
    -- NULL unless realtime = true: the API copies the scheduled time into the
    -- realtime field when no GPS fix exists, which would fake a 0-min delay.
    realtime_departure   TIMESTAMPTZ,
    is_realtime          BOOLEAN     NOT NULL,
    delay_seconds        INT GENERATED ALWAYS AS (
                             CASE WHEN realtime_departure IS NULL THEN NULL
                                  ELSE EXTRACT(EPOCH FROM (realtime_departure - scheduled_departure))::INT
                             END) STORED,
    first_seen_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (trip_id, stop_id, stop_index, service_date)
);
CREATE INDEX ix_bus_route_time ON silver.fact_bus_stop_time (route_id, scheduled_departure);

-- Daily Wikipedia views (agent=user). is_zero_filled marks days the API
-- omitted and we inserted as 0 via the outer join on dim_date.
CREATE TABLE silver.fact_wiki_pageviews_daily (
    article_id       INT     NOT NULL REFERENCES silver.dim_wiki_article (article_id),
    view_date        DATE    NOT NULL REFERENCES silver.dim_date (date_key),
    views            INT     NOT NULL CHECK (views >= 0),
    views_direct        INT CHECK (views_direct >= 0),          -- canonical title only
    views_via_redirects INT CHECK (views_via_redirects >= 0),   -- old names / redirects
    is_zero_filled   BOOLEAN NOT NULL DEFAULT false,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (article_id, view_date)
);

-- One row per OpenSky request, EVEN WHEN it returns zero aircraft.
-- These zero rows are the evidence of the coverage gap over Western KSA.
CREATE TABLE silver.fact_opensky_snapshot (
    snapshot_id        BIGSERIAL PRIMARY KEY,
    network            TEXT        NOT NULL DEFAULT 'opensky',  -- 'opensky' or 'adsb.fi'
    bbox_name          TEXT        NOT NULL,        -- 'western_ksa', 'jeddah_100nm', control areas
    snapshot_time      TIMESTAMPTZ NOT NULL,        -- 'time' field of the response
    snapshot_date      DATE        NOT NULL REFERENCES silver.dim_date (date_key),
    aircraft_count     INT         NOT NULL,
    credits_remaining  INT,                         -- X-Rate-Limit-Remaining header
    UNIQUE (bbox_name, snapshot_time)
);

CREATE TABLE silver.fact_aircraft_state (
    snapshot_id      BIGINT  NOT NULL REFERENCES silver.fact_opensky_snapshot (snapshot_id) ON DELETE CASCADE,
    icao24           CHAR(6) NOT NULL,
    callsign         TEXT,
    origin_country   TEXT,
    latitude         NUMERIC(8,5),
    longitude        NUMERIC(8,5),
    baro_altitude_m  REAL,
    on_ground        BOOLEAN,
    velocity_ms      REAL,
    vertical_rate_ms REAL,
    PRIMARY KEY (snapshot_id, icao24)
);

-- Official statistics in one long table, because every publisher uses a
-- different layout (wide/long, yearly/quarterly). Each file is reshaped
-- ("melted") into: period + entity + measure + value.
CREATE TABLE silver.fact_official_stat (
    stat_id          BIGSERIAL PRIMARY KEY,
    source_dataset   TEXT    NOT NULL,              -- KAPSARC dataset id or file name
    publisher        TEXT    NOT NULL,              -- 'GASTAT', 'GACA', 'Ministry of Hajj'
    period_start     DATE    NOT NULL,              -- Gregorian first day of the period
    period_end       DATE,                          -- Gregorian last day of the period
    period_type      TEXT    NOT NULL CHECK (period_type IN ('year', 'quarter', 'month', 'hijri_month')),
    hijri_year       SMALLINT,                      -- filled for Hijri-based publications
    hijri_month      SMALLINT CHECK (hijri_month BETWEEN 1 AND 12),
    entity_type      TEXT    NOT NULL,              -- 'airport', 'port', 'city', 'kingdom'
    entity_name      TEXT    NOT NULL,              -- as written by the publisher
    airport_code     CHAR(3) REFERENCES silver.dim_airport (airport_code),  -- mapped when possible
    measure          TEXT    NOT NULL,              -- 'passengers', 'flights', 'foreigners_entering', 'umrah_performers'
    value            NUMERIC NOT NULL,
    unit             TEXT    NOT NULL DEFAULT 'count',
    quality_flags    TEXT[]  NOT NULL DEFAULT '{}', -- e.g. {row_from_other_year_file, suspected_outlier}
    source_file      TEXT,                          -- file the row was read from
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_dataset, period_start, period_type, entity_name, measure)
);


-- =====================================================================
-- GOLD: analysis views
-- =====================================================================

-- Scheduled capacity leaving the Haramain train station, per route and hour
-- (Makkah local time). Only stop_index = 0 counts as "leaving the station".
CREATE VIEW gold.station_bus_capacity_hourly AS
SELECT
    r.short_name                                              AS route,
    t.service_date,
    date_trunc('hour', t.scheduled_departure AT TIME ZONE 'Asia/Riyadh') AS hour_makkah,
    count(*)                                                  AS departures,
    count(*) * r.assumed_vehicle_capacity                     AS scheduled_seats,
    count(*) FILTER (WHERE t.is_realtime)                     AS departures_with_gps,
    round(avg(t.delay_seconds) / 60.0, 1)                     AS avg_delay_min
FROM silver.fact_bus_stop_time t
JOIN silver.dim_route r ON r.route_id = t.route_id
WHERE t.stop_id = 'Makkah Bus:7-77'
  AND t.direction = 'from_station'
GROUP BY r.short_name, t.service_date, hour_makkah, r.assumed_vehicle_capacity;

-- Daily interest (Wikipedia) next to daily scheduled bus capacity.
CREATE VIEW gold.daily_interest_vs_capacity AS
WITH views AS (
    SELECT p.view_date AS d,
           sum(p.views)                                         AS total_views,
           sum(p.views) FILTER (WHERE a.language = 'ar')        AS views_ar,
           sum(p.views) FILTER (WHERE a.language = 'en')        AS views_en,
           sum(p.views) FILTER (WHERE a.language = 'fr')        AS views_fr
    FROM silver.fact_wiki_pageviews_daily p
    JOIN silver.dim_wiki_article a ON a.article_id = p.article_id
    GROUP BY p.view_date
),
cap AS (
    SELECT service_date AS d,
           sum(departures)      AS departures,
           sum(scheduled_seats) AS scheduled_seats
    FROM gold.station_bus_capacity_hourly
    GROUP BY service_date
)
SELECT dd.date_key, dd.hijri_year, dd.hijri_month, dd.is_weekend_ksa,
       v.total_views, v.views_ar, v.views_en, v.views_fr,
       c.departures, c.scheduled_seats
FROM silver.dim_date dd
LEFT JOIN views v ON v.d = dd.date_key
LEFT JOIN cap   c ON c.d = dd.date_key
WHERE v.d IS NOT NULL OR c.d IS NOT NULL;

-- OpenSky coverage evidence: share of snapshots that saw zero aircraft.
CREATE VIEW gold.opensky_coverage_daily AS          -- both ADS-B networks (name kept for history)
SELECT snapshot_date, network, bbox_name,
       count(*)                                   AS snapshots,
       count(*) FILTER (WHERE aircraft_count = 0) AS empty_snapshots,
       round(avg(aircraft_count), 1)              AS avg_aircraft
FROM silver.fact_opensky_snapshot
GROUP BY snapshot_date, network, bbox_name;

-- Reliability of buses arriving back at the station (only these legs carry GPS delays).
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

-- Wikipedia interest vs official Umrah entries, per Hijri month (see db/gold/umrah_vs_wiki_monthly.sql).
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

-- Hijri bridge: official Umrah demand (same Hijri month, earlier year) vs live bus capacity.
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

-- ===================== validation layer + data quality (also: db/migrations/002) ======================
CREATE TABLE IF NOT EXISTS ops.rejected_record (
    rejected_id  BIGSERIAL PRIMARY KEY,
    run_id       BIGINT REFERENCES ops.ingestion_run (run_id),
    response_id  BIGINT REFERENCES bronze.raw_api_response (response_id),
    source       TEXT        NOT NULL,
    item_key     TEXT        NOT NULL,          -- which element of the response / stream
    error        TEXT        NOT NULL,          -- exact validation message
    raw          JSONB,                         -- the refused element as received
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_rejected_response_item
    ON ops.rejected_record (response_id, item_key) WHERE response_id IS NOT NULL;

-- A Bronze response is transformed only after it has been validated.
ALTER TABLE bronze.raw_api_response ADD COLUMN IF NOT EXISTS validated_at TIMESTAMPTZ;

-- Results of the periodic data quality checks (quality/run_checks.py).
CREATE TABLE IF NOT EXISTS ops.quality_check_result (
    result_id   BIGSERIAL PRIMARY KEY,
    run_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    check_name  TEXT    NOT NULL,
    layer       TEXT    NOT NULL,               -- bronze / silver / gold / ops
    severity    TEXT    NOT NULL CHECK (severity IN ('error', 'warning')),
    passed      BOOLEAN NOT NULL,
    observed    NUMERIC,                        -- measured value
    threshold   TEXT,                           -- rule, in words
    detail      TEXT
);
CREATE INDEX IF NOT EXISTS ix_quality_name_time ON ops.quality_check_result (check_name, run_at DESC);

-- Latest result of every check (dashboard card).
CREATE OR REPLACE VIEW gold.latest_quality_checks AS
SELECT DISTINCT ON (check_name)
       check_name, layer, severity, passed, observed, threshold, detail, run_at
FROM ops.quality_check_result
ORDER BY check_name, run_at DESC;


-- Official Umrah sources side by side (GASTAT + Ministry of Hajj and Umrah)
-- see db/gold/official_umrah_monthly.sql and db/gold/umrah_hijri_long.sql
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
