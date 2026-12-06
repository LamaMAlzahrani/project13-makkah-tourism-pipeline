"""
Makkah Bus ETA collector (Bronze layer, file-based).

Every POLL_MINUTES it asks makkahtransit.sa for the upcoming departures at the
Al-Haramain Train Station stop (Makkah Bus:7-77) and saves the raw response,
untouched, as a JSON file:

    data/bronze/makkah_bus_eta/2026-11-14/2026-11-14T18-30-00Z.json

Each file also records when it was fetched, the HTTP status and the URL (without
the API key), so it can later be loaded into bronze.raw_api_response exactly as
if the collector had written to the database directly.

Why files first: this API keeps no history, so every poll we miss is lost
forever. The file is the safe copy; it is written before anything else.

When DATABASE_URL is set (always the case inside Docker) the collector also:
  - at start-up, loads every saved file not yet in the database (catch-up)
  - after each poll, loads that poll into Bronze and runs the Silver transform
    on the last hour of responses, logging the run in ops.ingestion_run.

Rules we follow for this undocumented API:
  - one request per poll, every 15 minutes (96 requests per day)
  - on an error we wait and retry at most twice, then skip to the next poll
  - the API key is read from an environment variable, never stored in a file

Run (Windows Command Prompt, inside the project13 folder):
    pip install requests
    set MAKKAH_BUS_API_KEY=<key>
    set CONTACT_EMAIL=<your email>
    python collectors\\bus_eta_collector.py            (runs until Ctrl+C)
    python collectors\\bus_eta_collector.py --once     (one poll, for testing)
"""

import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import requests

DB_URL = os.getenv("DATABASE_URL")
if DB_URL:  # database loading is optional: the collector also runs without it
    import psycopg
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from etl.load_bus_eta_files import load_record, transform, validate_pending

POLL_MINUTES = 15
STOP_ID = "Makkah Bus:7-77"
MAX_RESULTS = 100           # the API applies this per route pattern
RETRIES = 2

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "data" / "bronze" / "makkah_bus_eta"
RUN_LOG = ROOT / "data" / "bronze" / "makkah_bus_eta_runs.csv"

API_KEY = os.getenv("MAKKAH_BUS_API_KEY")
CONTACT = os.getenv("CONTACT_EMAIL", "")
HEADERS = {
    "Authorization": f"ApiKey {API_KEY}",
    "App-Version": "1.6.3",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://makkahtransit.sa/mtbp/ar-sa/arrivals/",
    "User-Agent": f"UQU-DataEng-Project13/0.1 (student project; contact: {CONTACT})",
}


def build_url(now_utc):
    """Path: /eta/stop/<stop id>/<unix seconds>/<max results>?locale=ar-sa"""
    return (
        "https://makkahtransit.sa/mtbp/service/ui/eta/stop/"
        f"{quote(STOP_ID, safe='')}/{int(now_utc.timestamp())}/{MAX_RESULTS}?locale=ar-sa"
    )


def summarise(payload):
    """Count trips and real-time trips, so the console shows the poll worked."""
    trips = [t for items in payload.values() for t in items] if isinstance(payload, dict) else []
    return len(trips), sum(1 for t in trips if t.get("realtime"))


def log_run(fetched_at, status, n_trips, n_realtime, note):
    new = not RUN_LOG.exists()
    RUN_LOG.parent.mkdir(parents=True, exist_ok=True)
    with RUN_LOG.open("a", encoding="utf-8") as f:
        if new:
            f.write("fetched_at_utc,http_status,trips,realtime_trips,note\n")
        f.write(f"{fetched_at},{status},{n_trips},{n_realtime},{note}\n")


def poll_once():
    now = datetime.now(timezone.utc).replace(microsecond=0)
    url = build_url(now)
    stamp = now.strftime("%Y-%m-%dT%H-%M-%SZ")

    for attempt in range(RETRIES + 1):
        try:
            r = requests.get(url, headers=HEADERS, timeout=(10, 30))
            status = r.status_code
            payload = r.json() if r.headers.get("Content-Type", "").startswith("application/json") else None
            break
        except (requests.RequestException, ValueError) as e:
            status, payload = None, None
            if attempt < RETRIES:
                time.sleep(20 * (attempt + 1))      # wait 20 s, then 40 s
            else:
                log_run(now.isoformat(), "", 0, 0, f"error: {type(e).__name__}")
                print(f"{stamp}  FAILED after {RETRIES + 1} attempts: {e}")
                log_failed_run(now, RETRIES + 1, f"{type(e).__name__}: {e}")
                return

    record = {
        "source": "makkah_bus_eta",
        "endpoint": url,                       # contains no API key
        "request_params": {"stop_id": STOP_ID, "max_results": MAX_RESULTS},
        "http_status": status,
        "fetched_at": now.isoformat(),
        "payload": payload,
    }
    day_dir = OUT_DIR / now.strftime("%Y-%m-%d")
    day_dir.mkdir(parents=True, exist_ok=True)
    (day_dir / f"{stamp}.json").write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")

    n, n_rt = summarise(payload)
    log_run(now.isoformat(), status, n, n_rt, "ok" if status == 200 else "http error")
    print(f"{stamp}  HTTP {status}  trips={n}  realtime={n_rt}")
    load_to_db(record, now, n)


def load_to_db(record, now, n_trips):
    """Inside Docker (DATABASE_URL set): load this poll into Bronze and Silver right away.
    A database problem never loses data: the JSON file is already saved and the
    catch-up step at the next start (or etl/load_bus_eta_files.py) loads it later."""
    if not DB_URL:
        return
    try:
        with psycopg.connect(DB_URL) as conn, conn.cursor() as cur:
            cur.execute("INSERT INTO ops.ingestion_run (source, requests_made, rows_fetched) "
                        "VALUES ('makkah_bus_eta', 1, %s) RETURNING run_id", (n_trips,))
            run_id = cur.fetchone()[0]
            new = load_record(cur, record)
            _, rejected = validate_pending(cur)          # schema check before Silver
            # only responses from the last hour need transforming: older ones already were
            changed = transform(cur, since=(now - timedelta(hours=1)).isoformat())
            cur.execute("UPDATE ops.ingestion_run SET finished_at = now(), status = %s, "
                        "rows_upserted = %s WHERE run_id = %s",
                        ("success" if record["http_status"] == 200 else "failed", changed, run_id))
        print(f"{'':22}db: bronze +{new}, rejected by schema {rejected}, "
              f"silver rows inserted/updated {changed}")
    except psycopg.Error as e:
        print(f"{'':22}db load failed ({e.__class__.__name__}); file kept for catch-up")


def log_failed_run(now, attempts, error):
    """A poll that got no response at all still leaves a 'failed' row in the run log,
    so the quality check collector_failures_24h and the dashboard can see it."""
    if not DB_URL:
        return
    try:
        with psycopg.connect(DB_URL) as conn, conn.cursor() as cur:
            cur.execute("INSERT INTO ops.ingestion_run (source, started_at, finished_at, status, "
                        "requests_made, error_message) VALUES ('makkah_bus_eta', %s, now(), 'failed', %s, %s)",
                        (now, attempts, error[:500]))
    except psycopg.Error as e:
        print(f"{'':22}could not record the failed run ({e.__class__.__name__})")


def catch_up():
    """At start-up: load every saved file not yet in the database (e.g. polls
    collected before the container existed, or while the database was down)."""
    if not DB_URL:
        return
    try:
        files = sorted(OUT_DIR.rglob("*.json"))
        with psycopg.connect(DB_URL) as conn, conn.cursor() as cur:
            new = sum(load_record(cur, json.loads(p.read_text(encoding="utf-8"))) for p in files)
            validated, rejected = validate_pending(cur)  # also covers rows loaded before validation existed
            changed = transform(cur) if (new or validated) else 0
        print(f"catch-up: {len(files)} files on disk, {new} newly loaded, {validated} validated "
              f"({rejected} elements rejected), {changed} silver rows")
    except psycopg.Error as e:
        print(f"catch-up skipped: database not reachable ({e.__class__.__name__})")


def main():
    if not API_KEY:
        sys.exit("Set MAKKAH_BUS_API_KEY first (see the top of this file).")
    catch_up()
    if "--once" in sys.argv:
        poll_once()
        return
    print(f"Collecting every {POLL_MINUTES} minutes. Press Ctrl+C to stop.")
    while True:
        started = time.monotonic()
        poll_once()
        # sleep until the next 15-minute slot, whatever the request took
        time.sleep(max(0, POLL_MINUTES * 60 - (time.monotonic() - started)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
