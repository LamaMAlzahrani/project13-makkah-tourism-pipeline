"""
Live source 4: adsb.fi open data API - a SECOND, independent ADS-B network.

Why a second aircraft network: OpenSky (collectors/opensky_collector.py) sees 0
aircraft over Western Saudi Arabia while it sees dozens over the UAE. That could be
an OpenSky problem or a regional one. adsb.fi is run by different volunteers with
different receivers, so polling it the same way tells the two apart:

  jeddah_100nm          100 NM around King Abdulaziz International Airport (Jeddah),
                        the main air gateway for Umrah performers
  dubai_control_100nm   100 NM around Dubai International, a well-covered control area

First manual test (20 Nov 2026, Friday ~13:40 Cairo time): Jeddah 0 aircraft,
Dubai 73 aircraft (20 on the ground) -> the gap is regional, not OpenSky's alone.

API (https://github.com/adsbfi/opendata):
  GET https://opendata.adsb.fi/api/v3/lat/{lat}/lon/{lon}/dist/{nm}   (radius <= 250 NM)
  No key. Limit: 1 request per second on public endpoints. Data for personal,
  non-commercial use; adsb.fi must be cited with a link to https://adsb.fi.
  We send 2 requests every 15 minutes, 1.5 s apart.

Units in the response (ADS-B Exchange v2 format): altitude in feet ("ground" when
on the ground), ground speed in knots, vertical rate in ft/min. They are converted
to metres and m/s so both networks share silver.fact_aircraft_state.

Stored like OpenSky, with network = 'adsb.fi':
  bronze.raw_api_response      every response exactly as received
  silver.fact_opensky_snapshot one row per area and request (aircraft_count may be 0)
  silver.fact_aircraft_state   one row per aircraft seen

Run:
    set DATABASE_URL=postgresql://p13:PASSWORD@localhost:5432/makkah_tourism
    python collectors\\adsbfi_collector.py          every 15 minutes
    python collectors\\adsbfi_collector.py --once   one round
"""

import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import requests
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from validation.schemas import AdsbfiAircraft, AdsbfiResponse, check, reject  # noqa: E402

URL = "https://opendata.adsb.fi/api/v3/lat/{lat}/lon/{lon}/dist/{dist}"
NETWORK = "adsb.fi"
AREAS = {
    "jeddah_100nm":        {"lat": 21.68, "lon": 39.16, "dist": 100},
    "dubai_control_100nm": {"lat": 25.25, "lon": 55.36, "dist": 100},
}
POLL_MINUTES = 15
PAUSE_SECONDS = 1.5                       # public limit: 1 request per second
DB_URL = os.getenv("DATABASE_URL")
CONTACT = os.getenv("CONTACT_EMAIL", "")
HEADERS = {"User-Agent": f"UQU-DataEng-Project13/0.4 (student project; contact: {CONTACT})"}

FT_TO_M = 0.3048
KNOT_TO_MS = 0.514444
FPM_TO_MS = 0.00508


def to_state(a):
    """adsb.fi aircraft (feet, knots, ft/min) -> values for silver.fact_aircraft_state."""
    on_ground = a.alt_baro == "ground"
    alt = None if on_ground or a.alt_baro is None else round(float(a.alt_baro) * FT_TO_M, 1)
    return {
        "icao24": a.hex.lstrip("~")[-6:],          # "~" marks a non-ICAO (TIS-B) address
        "callsign": (a.flight or "").strip() or None,
        "origin_country": None,                    # not published by adsb.fi
        "latitude": a.lat, "longitude": a.lon,
        "baro_altitude_m": alt, "on_ground": on_ground,
        "velocity_ms": None if a.gs is None else round(a.gs * KNOT_TO_MS, 1),
        "vertical_rate_ms": None if a.baro_rate is None else round(a.baro_rate * FPM_TO_MS, 2),
    }


def store(cur, run_id, area, params, status, payload):
    """Bronze -> validation -> Silver for one response. Returns aircraft stored."""
    cur.execute("""
        INSERT INTO bronze.raw_api_response (run_id, source, endpoint, request_params, http_status, payload)
        VALUES (%s, 'adsbfi', %s, %s, %s, %s) RETURNING response_id""",
        (run_id, URL.format(**params), Jsonb({"area": area, **params}), status, Jsonb(payload)))
    response_id = cur.fetchone()[0]

    resp, error = check(AdsbfiResponse, payload)
    cur.execute("UPDATE bronze.raw_api_response SET validated_at = now() WHERE response_id = %s",
                (response_id,))
    if error:
        reject(cur, "adsbfi", f"{area}#response", error, payload, run_id=run_id, response_id=response_id)
        raise ValueError(f"{area}: response refused ({error})")

    states, seen = [], set()
    for raw in resp.ac:
        a, err = check(AdsbfiAircraft, raw)
        if err:
            reject(cur, "adsbfi", f"{area}#{raw.get('hex', '?')}", err, raw,
                   run_id=run_id, response_id=response_id)
            continue
        s = to_state(a)
        if s["icao24"] not in seen:                  # an aircraft must appear once per snapshot
            seen.add(s["icao24"])
            states.append(s)

    snap_time = datetime.fromtimestamp(resp.now / 1000, tz=timezone.utc)   # "now" is in ms
    cur.execute("""
        INSERT INTO silver.fact_opensky_snapshot
            (network, bbox_name, snapshot_time, snapshot_date, aircraft_count, credits_remaining)
        VALUES (%s, %s, %s, %s, %s, NULL)
        ON CONFLICT (bbox_name, snapshot_time) DO UPDATE SET aircraft_count = EXCLUDED.aircraft_count
        RETURNING snapshot_id""",
        (NETWORK, area, snap_time, snap_time.date(), len(states)))
    snapshot_id = cur.fetchone()[0]
    cur.executemany("""
        INSERT INTO silver.fact_aircraft_state
            (snapshot_id, icao24, callsign, origin_country, latitude, longitude,
             baro_altitude_m, on_ground, velocity_ms, vertical_rate_ms)
        VALUES (%(snapshot_id)s, %(icao24)s, %(callsign)s, %(origin_country)s, %(latitude)s,
                %(longitude)s, %(baro_altitude_m)s, %(on_ground)s, %(velocity_ms)s, %(vertical_rate_ms)s)
        ON CONFLICT (snapshot_id, icao24) DO NOTHING""",
        [{**s, "snapshot_id": snapshot_id} for s in states])
    return len(states)


def poll_once():
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    with psycopg.connect(DB_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO ops.ingestion_run (source) VALUES ('adsbfi') RETURNING run_id")
            run_id = cur.fetchone()[0]
        conn.commit()
        requests_made, stored, errors = 0, 0, []
        for i, (area, params) in enumerate(AREAS.items()):
            if i:
                time.sleep(PAUSE_SECONDS)
            try:
                r = requests.get(URL.format(**params), headers=HEADERS, timeout=(10, 30))
                requests_made += 1
                if r.status_code == 429:
                    raise ValueError(f"{area}: rate limited (HTTP 429)")
                if r.status_code != 200:
                    raise ValueError(f"{area}: HTTP {r.status_code}")
                with conn.cursor() as cur:
                    n = store(cur, run_id, area, params, r.status_code, r.json())
                conn.commit()
                stored += n
                print(f"{stamp}  {area:<20} aircraft={n}")
            except (requests.RequestException, ValueError, psycopg.Error) as e:
                conn.rollback()
                errors.append(str(e)[:300])
                print(f"{stamp}  {area:<20} FAILED: {e}")
        status = "success" if not errors else ("partial" if len(errors) < len(AREAS) else "failed")
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE ops.ingestion_run SET finished_at = now(), status = %s, requests_made = %s,
                       rows_fetched = %s, rows_upserted = %s, error_message = %s
                WHERE run_id = %s""",
                (status, requests_made, stored, stored, "; ".join(errors) or None, run_id))
        conn.commit()


def main():
    if not DB_URL:
        sys.exit("Set DATABASE_URL first.")
    print(f"adsb.fi collector: {len(AREAS)} areas every {POLL_MINUTES} min "
          f"(data: adsb.fi, https://adsb.fi - personal, non-commercial use)")
    while True:
        started = time.monotonic()
        try:
            poll_once()
        except psycopg.Error as e:
            print(f"database not reachable ({e.__class__.__name__}); next try in {POLL_MINUTES} min")
        if "--once" in sys.argv:
            return
        time.sleep(max(0, POLL_MINUTES * 60 - (time.monotonic() - started)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
