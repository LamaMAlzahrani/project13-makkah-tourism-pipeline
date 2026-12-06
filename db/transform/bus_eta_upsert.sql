-- =====================================================================
-- Bronze -> Silver: Makkah Bus ETA responses -> silver.fact_bus_stop_time
--
-- Idempotent: running it again on the same bronze rows changes nothing
-- except refreshing real-time fields (ON CONFLICT ... DO UPDATE).
--
-- Input: bronze.raw_api_response rows with source = 'makkah_bus_eta' that have
-- been VALIDATED (validated_at set by etl/load_bus_eta_files.validate_pending()).
-- Elements refused by the BusEtaItem schema are listed in ops.rejected_record
-- with item_key '<patternId>#<position>' and are skipped here.
-- Payload shape: { "<patternId>": [ {stopId, stopIndex, tripId, ...}, ... ], ... }
-- =====================================================================

INSERT INTO silver.fact_bus_stop_time (
    trip_id, stop_id, stop_index, service_date, route_id, stop_count,
    direction, scheduled_departure, realtime_departure, is_realtime
)
SELECT DISTINCT ON (trip_id, stop_id, stop_index, service_date)
       trip_id, stop_id, stop_index, service_date, route_id, stop_count,
       direction, scheduled_departure, realtime_departure, is_realtime
FROM (
    SELECT
        e->>'tripId'                                     AS trip_id,
        e->>'stopId'                                     AS stop_id,
        (e->>'stopIndex')::smallint                      AS stop_index,
        -- ETA rows carry no serviceDate; use the Makkah-local date of departure
        ((e->>'scheduledDeparture')::timestamptz AT TIME ZONE 'Asia/Riyadh')::date AS service_date,
        e->>'routeId'                                    AS route_id,
        (e->>'stopCount')::smallint                      AS stop_count,
        -- Loop routes: index 0 = leaving the station, last index = coming back
        CASE WHEN (e->>'stopIndex')::int = 0 THEN 'from_station' ELSE 'to_station' END AS direction,
        (e->>'scheduledDeparture')::timestamptz          AS scheduled_departure,
        -- Only trust the real-time field when the API says it is real-time
        CASE WHEN (e->>'realtime')::boolean
             THEN (e->>'realtimeDeparture')::timestamptz END AS realtime_departure,
        (e->>'realtime')::boolean                        AS is_realtime,
        r.fetched_at
    FROM bronze.raw_api_response r
    CROSS JOIN LATERAL jsonb_each(r.payload)            AS p(pattern_id, trips)
    CROSS JOIN LATERAL jsonb_array_elements(p.trips) WITH ORDINALITY AS t(e, pos)
    WHERE r.source = 'makkah_bus_eta'
      AND r.http_status = 200
      AND r.validated_at IS NOT NULL                     -- nothing unvalidated reaches Silver
      AND NOT EXISTS (SELECT 1 FROM ops.rejected_record x
                      WHERE x.response_id = r.response_id
                        AND x.item_key = p.pattern_id || '#' || t.pos)
      -- Optional incremental mode: the collector runs SET LOCAL p13.since = '<time>'
      -- so only fresh responses are transformed. Unset -> all responses.
      AND r.fetched_at >= COALESCE(NULLIF(current_setting('p13.since', true), '')::timestamptz,
                                   '-infinity'::timestamptz)
      AND e->>'routeId' IN (SELECT route_id FROM silver.dim_route)   -- only 7A / 7B
) rows
-- Per trip-stop: prefer a response that carries a GPS reading, then the newest one.
ORDER BY trip_id, stop_id, stop_index, service_date, is_realtime DESC, fetched_at DESC
ON CONFLICT (trip_id, stop_id, stop_index, service_date) DO UPDATE
SET realtime_departure = EXCLUDED.realtime_departure,
    is_realtime        = EXCLUDED.is_realtime,
    last_updated_at    = now()
WHERE (silver.fact_bus_stop_time.realtime_departure IS DISTINCT FROM EXCLUDED.realtime_departure
       OR silver.fact_bus_stop_time.is_realtime    IS DISTINCT FROM EXCLUDED.is_realtime)
  -- never replace a real GPS reading with a later response that has lost GPS
  AND (EXCLUDED.is_realtime OR NOT silver.fact_bus_stop_time.is_realtime);
