"""
Data quality checks, run every hour by the quality_checks container.

Every check is one SQL query returning (observed value, detail). A Python rule
decides pass/fail, and every result is stored in ops.quality_check_result, so
the dashboard shows the latest status and the history stays auditable.

Severity:
  error    the data is wrong or stale - must be fixed
  warning  worth attention, often an upstream fact (e.g. a collection gap)

Run:
    set DATABASE_URL=postgresql://p13:PASSWORD@localhost:5432/makkah_tourism
    python quality\\run_checks.py            one round
    python quality\\run_checks.py --loop     every hour
"""

import os
import sys
import time

import psycopg

CHECKS = [
    # ------------------------------------------------------------- freshness
    {"name": "bus_feed_fresh", "layer": "ops", "severity": "error",
     "rule": lambda v: v is not None and v <= 30, "threshold": "last successful bus poll <= 30 min ago",
     "sql": """SELECT round(EXTRACT(EPOCH FROM now() - max(started_at)) / 60),
                      'last success ' || to_char(max(started_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI') || ' UTC'
               FROM ops.ingestion_run WHERE source = 'makkah_bus_eta' AND status = 'success'"""},
    {"name": "wiki_feed_fresh", "layer": "silver", "severity": "error",
     "rule": lambda v: v is not None and v <= 3, "threshold": "latest Wikipedia day <= 3 days old",
     "sql": """SELECT (current_date - max(view_date)), 'latest day ' || max(view_date)
               FROM silver.fact_wiki_pageviews_daily"""},
    {"name": "umrah_stream_fresh", "layer": "ops", "severity": "warning",
     "rule": lambda v: v is not None and v <= 26, "threshold": "last WebSocket stream <= 26 h ago",
     "sql": """SELECT round(EXTRACT(EPOCH FROM now() - max(started_at)) / 3600),
                      'last stream ' || to_char(max(started_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI') || ' UTC'
               FROM ops.ingestion_run WHERE source = 'umrah_websocket' AND status IN ('success','partial')"""},
    {"name": "opensky_feed_fresh", "layer": "ops", "severity": "error",
     "rule": lambda v: v is not None and v <= 30, "threshold": "last OpenSky poll (success or partial) <= 30 min ago",
     "sql": """SELECT round(EXTRACT(EPOCH FROM now() - max(started_at)) / 60),
                      'last poll ' || to_char(max(started_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI') || ' UTC'
               FROM ops.ingestion_run WHERE source = 'opensky' AND status IN ('success', 'partial')"""},
    {"name": "adsbfi_feed_fresh", "layer": "ops", "severity": "error",
     "rule": lambda v: v is not None and v <= 30, "threshold": "last adsb.fi poll (success or partial) <= 30 min ago",
     "sql": """SELECT round(EXTRACT(EPOCH FROM now() - max(started_at)) / 60),
                      'last poll ' || to_char(max(started_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI') || ' UTC'
               FROM ops.ingestion_run WHERE source = 'adsbfi' AND status IN ('success', 'partial')"""},
    # ---------------------------------------------------------- opensky (silver)
    {"name": "opensky_control_sees_aircraft", "layer": "silver", "severity": "warning",
     "rule": lambda v: v is not None and v > 0,
     "threshold": "control box (UAE) sees aircraft in the last 24 h - proves the API works",
     "sql": """SELECT round(avg(aircraft_count), 1),
                      'western_ksa avg ' || coalesce((SELECT round(avg(aircraft_count), 1)::text
                          FROM silver.fact_opensky_snapshot WHERE bbox_name = 'western_ksa'
                            AND snapshot_time > now() - interval '24 hours'), '-')
                      || ' aircraft vs uae_control, over ' || count(*) || ' snapshots'
               FROM silver.fact_opensky_snapshot
               WHERE bbox_name = 'uae_control' AND snapshot_time > now() - interval '24 hours'"""},
    {"name": "adsbfi_control_sees_aircraft", "layer": "silver", "severity": "warning",
     "rule": lambda v: v is not None and v > 0,
     "threshold": "adsb.fi control area (Dubai) sees aircraft in the last 24 h - proves the API works",
     "sql": """SELECT round(avg(aircraft_count), 1),
                      'jeddah_100nm avg ' || coalesce((SELECT round(avg(aircraft_count), 1)::text
                          FROM silver.fact_opensky_snapshot WHERE bbox_name = 'jeddah_100nm'
                            AND snapshot_time > now() - interval '24 hours'), '-')
                      || ' aircraft vs dubai_control_100nm, over ' || count(*) || ' snapshots'
               FROM silver.fact_opensky_snapshot
               WHERE bbox_name = 'dubai_control_100nm' AND snapshot_time > now() - interval '24 hours'"""},
    # ------------------------------------------------------------ bus (silver)
    {"name": "bus_collection_gaps_24h", "layer": "ops", "severity": "warning",
     "rule": lambda v: v == 0, "threshold": "no gap > 20 min between bus polls in the last 24 h",
     "sql": """WITH p AS (SELECT started_at, lag(started_at) OVER (ORDER BY started_at) AS prev
                          FROM ops.ingestion_run
                          WHERE source = 'makkah_bus_eta' AND status = 'success'
                            AND started_at > now() - interval '24 hours')
               SELECT count(*) FILTER (WHERE started_at - prev > interval '20 minutes'),
                      'longest gap ' || coalesce(to_char(max(started_at - prev), 'HH24:MI'), '-')
               FROM p"""},
    {"name": "bus_realtime_consistency", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "no real-time value on a row without GPS",
     "sql": """SELECT count(*), 'rows with realtime_departure but is_realtime = false'
               FROM silver.fact_bus_stop_time WHERE NOT is_realtime AND realtime_departure IS NOT NULL"""},
    {"name": "bus_stop_index_valid", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "stop_index < stop_count on every row",
     "sql": """SELECT count(*), 'rows with stop_index >= stop_count'
               FROM silver.fact_bus_stop_time WHERE stop_index >= stop_count"""},
    {"name": "bus_delay_plausible", "layer": "silver", "severity": "warning",
     "rule": lambda v: v == 0, "threshold": "no GPS delay beyond +/- 60 min",
     "sql": """SELECT count(*) FILTER (WHERE abs(delay_seconds) > 3600),
                      'largest |delay| ' || coalesce(round(max(abs(delay_seconds)) / 60.0, 1), 0) || ' min, on '
                      || count(delay_seconds) || ' GPS rows'
               FROM silver.fact_bus_stop_time"""},
    {"name": "bus_bronze_no_duplicates", "layer": "bronze", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "each bus poll stored once",
     "sql": """SELECT count(*), 'duplicated fetched_at values'
               FROM (SELECT fetched_at FROM bronze.raw_api_response WHERE source = 'makkah_bus_eta'
                     GROUP BY fetched_at HAVING count(*) > 1) d"""},
    {"name": "bronze_all_validated", "layer": "bronze", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "every bus response validated before Silver",
     # Umrah and Wikipedia records are validated inline as they arrive; bus responses
     # are validated in a separate step, which this check proves never falls behind.
     "sql": """SELECT count(*), 'bus responses waiting for validation'
               FROM bronze.raw_api_response
               WHERE validated_at IS NULL AND source = 'makkah_bus_eta'
                 AND fetched_at < now() - interval '30 minutes'"""},
    # -------------------------------------------------------- wiki (silver)
    {"name": "wiki_views_add_up", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "views = views_direct + views_via_redirects",
     "sql": """SELECT count(*), 'rows where the split does not add up'
               FROM silver.fact_wiki_pageviews_daily
               WHERE views_direct IS NOT NULL AND views <> views_direct + views_via_redirects"""},
    {"name": "wiki_no_missing_days", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "every article has every day between its first and last day",
     "sql": """SELECT coalesce(sum((last_day - first_day + 1) - days), 0), 'missing article-days'
               FROM (SELECT article_id, min(view_date) first_day, max(view_date) last_day,
                            count(*) days FROM silver.fact_wiki_pageviews_daily GROUP BY article_id) a"""},
    {"name": "wiki_zero_filled_30d", "layer": "silver", "severity": "warning",
     "rule": lambda v: v is not None and v <= 10, "threshold": "<= 10% zero-filled days in the last 30 days",
     "sql": """SELECT round(100.0 * count(*) FILTER (WHERE is_zero_filled) / nullif(count(*), 0), 1),
                      '% of article-days filled with 0'
               FROM silver.fact_wiki_pageviews_daily WHERE view_date > current_date - 30"""},
    # ------------------------------------------------------- official data
    {"name": "umrah_months_continuous", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "no Hijri month missing inside the series",
     "sql": """SELECT ((max(hijri_year * 12 + hijri_month) - min(hijri_year * 12 + hijri_month) + 1)
                       - count(*)), count(*) || ' months loaded'
               FROM silver.fact_official_stat WHERE measure = 'umrah_performers_entering'"""},
    {"name": "umrah_flagged_months", "layer": "silver", "severity": "warning",
     "rule": lambda v: v is not None and v <= 4, "threshold": "known flagged months: 4",
     "sql": """SELECT count(*), string_agg(hijri_year || '-' || hijri_month || ' ' || array_to_string(quality_flags, ','), '; ')
               FROM silver.fact_official_stat
               WHERE measure = 'umrah_performers_entering' AND cardinality(quality_flags) > 0"""},
    {"name": "gastat_months_continuous", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "no month missing in the GASTAT Gregorian series (2022+)",
     "sql": """SELECT coalesce((EXTRACT(YEAR FROM age(max(period_start), min(period_start))) * 12
                        + EXTRACT(MONTH FROM age(max(period_start), min(period_start))) + 1) - count(*), 0),
                      count(*) || ' months loaded, ' || min(period_start) || ' .. ' || max(period_start)
               FROM silver.fact_official_stat
               WHERE source_dataset = 'gastat_umrah_gregorian' AND period_type = 'month'
                 AND measure = 'umrah_external_performers'"""},
    {"name": "gastat_hijri_months_continuous", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "no Hijri month missing in the GASTAT 1437-1442 internal series",
     "sql": """SELECT coalesce((max(hijri_year * 12 + hijri_month) - min(hijri_year * 12 + hijri_month) + 1)
                        - count(*), 0),
                      count(*) || ' Hijri months loaded, ' || min(hijri_year) || ' .. ' || max(hijri_year)
               FROM silver.fact_official_stat
               WHERE source_dataset = 'gastat_umrah_hijri' AND measure = 'umrah_internal_performers'"""},
    {"name": "gastat_entry_shares_sum_to_1", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "air + land + sea shares = 1 (+/- 0.01) every quarter / year",
     "sql": """SELECT count(*) FILTER (WHERE abs(total - 1) > 0.01), count(*) || ' periods checked'
               FROM (SELECT period_start, period_type, sum(value) AS total FROM silver.fact_official_stat
                     WHERE source_dataset = 'gastat_umrah_gregorian' AND measure LIKE 'umrah_external_share_%'
                     GROUP BY period_start, period_type) q"""},
    {"name": "calendar_hijri_complete", "layer": "silver", "severity": "error",
     "rule": lambda v: v == 0, "threshold": "every calendar day has a Hijri date",
     "sql": "SELECT count(*), 'days without Hijri date' FROM silver.dim_date WHERE hijri_year IS NULL"},
    # ------------------------------------------------------------ validation
    {"name": "records_rejected_24h", "layer": "ops", "severity": "warning",
     "rule": lambda v: v == 0, "threshold": "no record refused by a schema in the last 24 h",
     "sql": """SELECT count(*), coalesce(string_agg(DISTINCT source, ', '), 'none')
               FROM ops.rejected_record WHERE rejected_at > now() - interval '24 hours'"""},
    {"name": "collector_failures_24h", "layer": "ops", "severity": "warning",
     "rule": lambda v: v == 0, "threshold": "no failed or partial collector run in the last 24 h",
     "sql": """SELECT count(*), coalesce(string_agg(DISTINCT source, ', '), 'none')
               FROM ops.ingestion_run
               WHERE status IN ('failed', 'partial') AND started_at > now() - interval '24 hours'"""},
]


def run_round(conn):
    failed = []
    with conn.cursor() as cur:
        for c in CHECKS:
            try:
                cur.execute(c["sql"])
                observed, detail = cur.fetchone()
                observed = float(observed) if observed is not None else None
                passed = bool(c["rule"](observed))
            except psycopg.Error as e:
                conn.rollback()
                observed, detail, passed = None, f"check query failed: {e}"[:300], False
            cur.execute("""
                INSERT INTO ops.quality_check_result
                    (check_name, layer, severity, passed, observed, threshold, detail)
                VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                (c["name"], c["layer"], c["severity"], passed, observed, c["threshold"], detail))
            conn.commit()
            mark = "PASS" if passed else ("FAIL" if c["severity"] == "error" else "WARN")
            print(f"  {mark}  {c['name']:<26} observed={observed!s:<8} {detail}")
            if not passed:
                failed.append(c["name"])
    print(f"{len(CHECKS) - len(failed)}/{len(CHECKS)} checks passed")


def main():
    url = os.getenv("DATABASE_URL")
    if not url:
        sys.exit("Set DATABASE_URL first.")
    if "--loop" in sys.argv:
        # When the whole stack starts together, give the collectors time to finish
        # their own start-up (catch-up, validation) before the first round, otherwise
        # the checks would race them and report work that is about to be done.
        delay = int(os.getenv("QUALITY_START_DELAY_SECONDS", "300"))
        print(f"waiting {delay} s for the other services to start ...")
        time.sleep(delay)
    while True:
        print(time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()), "- data quality checks")
        with psycopg.connect(url) as conn:
            run_round(conn)
        if "--loop" not in sys.argv:
            return
        time.sleep(3600)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
