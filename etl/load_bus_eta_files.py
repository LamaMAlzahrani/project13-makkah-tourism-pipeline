"""
Load collected Makkah Bus ETA files into the database, then run the
Bronze -> Silver transformation.

  data/bronze/makkah_bus_eta/**/*.json  ->  bronze.raw_api_response
                                         ->  db/transform/bus_eta_upsert.sql
                                         ->  silver.fact_bus_stop_time

Safe to run many times: a file already loaded (same source + fetched_at) is
skipped, and the transformation itself is an idempotent upsert.

The functions load_record() and transform() are also used by the collector
container, which loads each new poll right after saving it.

Run (backfill / catch-up of all files):
    pip install psycopg[binary]
    set DATABASE_URL=postgresql://p13:PASSWORD@localhost:5432/makkah_tourism
    python etl\\load_bus_eta_files.py
"""

import json
import os
import sys
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from validation.schemas import BusEtaItem, check  # noqa: E402

IN_DIR = ROOT / "data" / "bronze" / "makkah_bus_eta"
TRANSFORM = ROOT / "db" / "transform" / "bus_eta_upsert.sql"


def load_record(cur, rec):
    """Insert one saved poll into bronze unless already there. Returns 1 if inserted."""
    cur.execute(
        """
        INSERT INTO bronze.raw_api_response
            (source, endpoint, request_params, http_status, fetched_at, payload)
        SELECT %s, %s, %s, %s, %s, %s
        WHERE NOT EXISTS (SELECT 1 FROM bronze.raw_api_response
                          WHERE source = %s AND fetched_at = %s)
        """,
        (rec["source"], rec["endpoint"], Jsonb(rec.get("request_params")),
         rec["http_status"], rec["fetched_at"], Jsonb(rec["payload"]),
         rec["source"], rec["fetched_at"]),
    )
    return cur.rowcount


def validate_pending(cur):
    """Validate every bus response in Bronze that has not been validated yet.
    Each element is checked against the BusEtaItem schema; refused elements are
    written to ops.rejected_record (key '<patternId>#<position>') and the
    response is stamped validated_at, which the transform requires.
    Returns (responses validated, elements rejected)."""
    cur.execute("""SELECT response_id, payload FROM bronze.raw_api_response
                   WHERE source = 'makkah_bus_eta' AND validated_at IS NULL""")
    pending = cur.fetchall()
    rejected = 0
    for response_id, payload in pending:
        if isinstance(payload, dict):
            for pattern_id, items in payload.items():
                for pos, item in enumerate(items if isinstance(items, list) else [], start=1):
                    _, error = check(BusEtaItem, item)
                    if error:
                        key = f"{pattern_id}#{pos}"
                        cur.execute("""
                            INSERT INTO ops.rejected_record (response_id, source, item_key, error, raw)
                            VALUES (%s, 'makkah_bus_eta', %s, %s, %s)
                            ON CONFLICT (response_id, item_key) WHERE response_id IS NOT NULL DO NOTHING""",
                            (response_id, key, error, Jsonb(item)))
                        rejected += 1
        cur.execute("UPDATE bronze.raw_api_response SET validated_at = now() WHERE response_id = %s",
                    (response_id,))
    return len(pending), rejected


def transform(cur, since=None):
    """Bronze -> Silver. With `since`, only responses fetched at/after it are processed."""
    if since:
        cur.execute("SELECT set_config('p13.since', %s, true)", (since,))
    cur.execute(TRANSFORM.read_text(encoding="utf-8"))
    return cur.rowcount


def main():
    url = os.getenv("DATABASE_URL")
    if not url:
        sys.exit("Set DATABASE_URL first.")
    files = sorted(IN_DIR.rglob("*.json"))
    inserted = 0
    with psycopg.connect(url) as conn, conn.cursor() as cur:
        for path in files:
            inserted += load_record(cur, json.loads(path.read_text(encoding="utf-8")))
        validated, rejected = validate_pending(cur)
        upserted = transform(cur)
    print(f"files: {len(files)}  new in bronze: {inserted}  already loaded: {len(files) - inserted}  "
          f"validated: {validated} responses ({rejected} elements rejected)  "
          f"silver rows inserted/updated: {upserted}")


if __name__ == "__main__":
    main()
