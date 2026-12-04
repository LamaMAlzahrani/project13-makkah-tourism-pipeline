"""
Live source 3: OpenSky Network aircraft state vectors (REST API /states/all).

Idea #13 asks for live regional aircraft states over Western Saudi Arabia. During
the source study (Phase 0) OpenSky returned 0 aircraft over the region in repeated
polls, while a control box over the UAE returned many: OpenSky has almost no
receivers in Western Saudi Arabia. This collector keeps measuring that, every
15 minutes, so the coverage gap is a recorded fact and not a one-off observation:

  western_ksa   lat 20.5-25.0, lon 38.5-41.0   Jeddah, Makkah, Madinah approaches (project box)
  uae_control   lat 24.0-25.6, lon 54.0-56.0   Dubai / Abu Dhabi, a region OpenSky covers well

Every request is stored, even with zero aircraft:
  bronze.raw_api_response      the response exactly as received
  silver.fact_opensky_snapshot one row per box and request (aircraft_count may be 0)
  silver.fact_aircraft_state   one row per aircraft seen (icao24, position, altitude ...)

Rate limits (OpenSky docs): anonymous users get 400 API credits per day; a box
smaller than 25 square degrees costs 1 credit. 2 boxes x 4 per hour = 192 credits
a day, under half the limit. The remaining credits (X-Rate-Limit-Remaining header)
are stored with every snapshot. If OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET are
set, an OAuth2 token is used instead (4000 credits a day).

Provenance notes: positions come from volunteer ADS-B receivers, so coverage
depends on where receivers exist; anonymous data has 10 s time resolution; the
'time' field is Unix seconds (UTC).

Run:
    set DATABASE_URL=postgresql://p13:PASSWORD@localhost:5432/makkah_tourism
    python collectors\\opensky_collector.py          every 15 minutes
    python collectors\\opensky_collector.py --once   one round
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
from validation.schemas import OpenSkyResponse, OpenSkyState, check, reject  # noqa: E402

URL = "https://opensky-network.org/api/states/all"
TOKEN_URL = ("https://auth.opensky-network.org/auth/realms/opensky-network"
             "/protocol/openid-connect/token")
BOXES = {
    "western_ksa": {"lamin": 20.5, "lomin": 38.5, "lamax": 25.0, "lomax": 41.0},
    "uae_control": {"lamin": 24.0, "lomin": 54.0, "lamax": 25.6, "lomax": 56.0},
}
POLL_MINUTES = 15
DB_URL = os.getenv("DATABASE_URL")
CONTACT = os.getenv("CONTACT_EMAIL", "")
HEADERS = {"User-Agent": f"UQU-DataEng-Project13/0.3 (student project; contact: {CONTACT})"}
CLIENT_ID = os.getenv("OPENSKY_CLIENT_ID", "")
CLIENT_SECRET = os.getenv("OPENSKY_CLIENT_SECRET", "")

# fields of one state vector, in the order the API sends them
STATE_FIELDS = ["icao24", "callsign", "origin_country", "time_position", "last_contact",
                "longitude", "latitude", "baro_altitude", "on_ground", "velocity",
                "true_track", "vertical_rate", "sensors", "geo_altitude", "squawk", "spi",
                "position_source"]

_token = {"value": None, "expires": 0.0}


def auth_headers():
    """OAuth2 client-credentials token when an account is configured, else anonymous."""
    if not (CLIENT_ID and CLIENT_SECRET):
        return dict(HEADERS)
    if time.time() > _token["expires"] - 60:
        r = requests.post(TOKEN_URL, data={"grant_type": "client_credentials",
                                           "client_id": CLIENT_ID, "client_secret": CLIENT_SECRET},
                          timeout=30)
        r.raise_for_status()
        body = r.json()
        _token.update(value=body["access_token"], expires=time.time() + body.get("expires_in", 1800))
    return {**HEADERS, "Authorization": f"Bearer {_token['value']}"}


def state_dict(values):
    """One state vector (a list) -> dict with named fields."""
    return dict(zip(STATE_FIELDS, values))


def store(cur, run_id, box, params, status, payload, credits):
    """Bronze -> validation -> Silver for one response. Returns aircraft stored."""
    cur.execute("""
        INSERT INTO bronze.raw_api_response (run_id, source, endpoint, request_params, http_status, payload)
        VALUES (%s, 'opensky', %s, %s, %s, %s) RETURNING response_id""",
        (run_id, URL, Jsonb({"bbox": box, **params}), status, Jsonb(payload)))
    response_id = cur.fetchone()[0]

    resp, error = check(OpenSkyResponse, payload)
    if error:
        reject(cur, "opensky", f"{box}#response", error, payload, run_id=run_id, response_id=response_id)
        cur.execute("UPDATE bronze.raw_api_response SET validated_at = now() WHERE response_id = %s",
                    (response_id,))
        raise ValueError(f"{box}: response refused ({error})")

    states, seen = [], set()
    for values in resp.states or []:
        s, err = check(OpenSkyState, state_dict(values))
        if err:
            reject(cur, "opensky", f"{box}#{values[0] if values else '?'}", err,
                   {"state": values}, run_id=run_id, response_id=response_id)
            continue
        if s.icao24 not in seen:                     # an aircraft must appear once per snapshot
            seen.add(s.icao24)
            states.append(s)
    cur.execute("UPDATE bronze.raw_api_response SET validated_at = now() WHERE response_id = %s",
                (response_id,))

    snap_time = datetime.fromtimestamp(resp.time, tz=timezone.utc)
    cur.execute("""
        INSERT INTO silver.fact_opensky_snapshot
            (bbox_name, snapshot_time, snapshot_date, aircraft_count, credits_remaining)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (bbox_name, snapshot_time) DO UPDATE
            SET aircraft_count = EXCLUDED.aircraft_count, credits_remaining = EXCLUDED.credits_remaining
        RETURNING snapshot_id""",
        (box, snap_time, snap_time.date(), len(states), credits))
    snapshot_id = cur.fetchone()[0]
    cur.executemany("""
        INSERT INTO silver.fact_aircraft_state
            (snapshot_id, icao24, callsign, origin_country, latitude, longitude,
             baro_altitude_m, on_ground, velocity_ms, vertical_rate_ms)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (snapshot_id, icao24) DO NOTHING""",
        [(snapshot_id, s.icao24, (s.callsign or "").strip() or None, s.origin_country,
          s.latitude, s.longitude, s.baro_altitude, s.on_ground, s.velocity, s.vertical_rate)
         for s in states])
    return len(states)


def poll_once():
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    with psycopg.connect(DB_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO ops.ingestion_run (source) VALUES ('opensky') RETURNING run_id")
            run_id = cur.fetchone()[0]
        conn.commit()
        requests_made, stored, errors = 0, 0, []
        for box, params in BOXES.items():
            try:
                r = requests.get(URL, params=params, headers=auth_headers(), timeout=(10, 30))
                requests_made += 1
                credits = r.headers.get("X-Rate-Limit-Remaining")
                if r.status_code == 429:
                    wait = r.headers.get("X-Rate-Limit-Retry-After-Seconds", "?")
                    raise ValueError(f"{box}: daily credits used up (retry after {wait} s)")
                if r.status_code != 200:
                    raise ValueError(f"{box}: HTTP {r.status_code}")
                with conn.cursor() as cur:
                    n = store(cur, run_id, box, params, r.status_code, r.json(),
                              int(credits) if credits and credits.isdigit() else None)
                conn.commit()
                stored += n
                print(f"{stamp}  {box:<12} aircraft={n:<4} credits left={credits}")
            except (requests.RequestException, ValueError, psycopg.Error) as e:
                conn.rollback()
                errors.append(str(e)[:300])
                print(f"{stamp}  {box:<12} FAILED: {e}")
        status = "success" if not errors else ("partial" if len(errors) < len(BOXES) else "failed")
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
    print(f"OpenSky collector: {len(BOXES)} boxes every {POLL_MINUTES} min "
          f"({'OAuth2 account' if CLIENT_ID else 'anonymous, 400 credits/day'})")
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
