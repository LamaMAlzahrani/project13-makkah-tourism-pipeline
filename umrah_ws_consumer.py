"""
WebSocket consumer: receives the official records one by one and loads them.
Two kinds of record arrive (see the producer): Ministry of Hajj and Umrah rows
(Hijri months) and GASTAT table rows 2016-2026 (messages with "dataset": "gastat").

For every record message:
  1. Bronze: stores the message exactly as received in bronze.raw_api_response.
  2. Cleans it with the same functions as the batch script (etl/umrah_monthly.py):
     text -> numbers, Arabic month name -> number, Hijri month -> Gregorian dates.
  3. Silver: upserts it into silver.fact_official_stat (idempotent).
When the stream ends, quality flags that need the whole series (outliers,
drops versus the same month last year) are recomputed.

A malformed record is logged and skipped; it never stops the stream.
After a full stream the consumer waits REPEAT_HOURS and listens again, so the
static files behave like a feed that is re-published periodically.

Environment:
  WS_URL         default ws://static_stream:8765
  DATABASE_URL   PostgreSQL connection string
  REPEAT_HOURS   default 24
"""

import asyncio
import json
import os
import sys
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb
from websockets.asyncio.client import connect

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from etl import gastat_umrah  # noqa: E402
from etl.umrah_monthly import parse_record, recompute_flags, upsert_rows  # noqa: E402
from validation.schemas import (GastatStat, GastatStreamRecord, UmrahMonth,  # noqa: E402
                                UmrahStreamRecord, check, reject)


def clean_gastat(msg):
    """GASTAT message -> (clean rows, error). Same functions as etl/gastat_umrah.py."""
    _, error = check(GastatStreamRecord, msg)
    if error:
        return None, error
    try:
        rows = gastat_umrah.parse_record(msg)
    except (KeyError, ValueError, IndexError) as e:
        return None, f"cleaning failed: {e}"
    for row in rows:
        _, error = check(GastatStat, row)
        if error:
            return None, error
    return rows, None

WS_URL = os.getenv("WS_URL", "ws://static_stream:8765")
DB_URL = os.getenv("DATABASE_URL")
REPEAT_HOURS = float(os.getenv("REPEAT_HOURS", "24"))


async def consume_once(conn):
    with conn.cursor() as cur:
        cur.execute("INSERT INTO ops.ingestion_run (source) VALUES ('umrah_websocket') RETURNING run_id")
        run_id = cur.fetchone()[0]
    conn.commit()

    received = loaded = 0
    errors = []
    async with connect(WS_URL, max_size=2**20) as ws:
        print(f"connected to {WS_URL} (run {run_id})")
        async for raw in ws:
            msg = json.loads(raw)
            if msg.get("type") == "file_start":
                if msg.get("dataset") == "gastat":
                    print(f"  file {msg['file']} (GASTAT, {msg.get('records')} records)")
                else:
                    print(f"  file {msg['file']} (Hijri year {msg['file_year']}), header {msg['header']}")
                continue
            if msg.get("type") == "end":
                break
            if msg.get("type") != "record":
                continue
            received += 1
            key = f"{msg.get('file')}#row{msg.get('row_number')}"
            # 1) Bronze first: the message is kept as received, valid or not
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO bronze.raw_api_response
                        (run_id, source, endpoint, request_params, http_status, payload)
                    VALUES (%s, 'umrah_websocket', %s, %s, NULL, %s) RETURNING response_id""",
                    (run_id, WS_URL, Jsonb({"file": msg.get("file"), "row_number": msg.get("row_number")}),
                     Jsonb(msg)))
                response_id = cur.fetchone()[0]
            conn.commit()
            # GASTAT rows: validate, clean and upsert with their own functions
            if msg.get("dataset") == "gastat":
                key = f"{msg.get('file')}#{msg.get('table')}#{msg.get('label')}"
                rows, error = clean_gastat(msg)
                with conn.cursor() as cur:
                    cur.execute("UPDATE bronze.raw_api_response SET validated_at = now() "
                                "WHERE response_id = %s", (response_id,))
                    if error:
                        reject(cur, "umrah_websocket", key, error, msg, run_id=run_id,
                               response_id=response_id)
                conn.commit()
                if error:
                    errors.append(f"{key}: {error}")
                    print(f"  REJECTED {key}: {error}")
                    continue
                try:
                    gastat_umrah.upsert_rows(conn, rows)
                    conn.commit()
                    loaded += 1
                    r = rows[0]
                    print(f"  loaded GASTAT {r['measure']} {r['period_start']}: {r['value']:,.4g}")
                except psycopg.Error as e:
                    conn.rollback()
                    errors.append(f"{key}: {e}")
                    print(f"  SKIPPED {key}: database error {e}")
                continue
            # 2) Validation: message schema, cleaning, cleaned-month schema
            error = None
            _, error = check(UmrahStreamRecord, msg)
            row = None
            if not error:
                try:
                    row = parse_record(msg["values"], msg["file"], msg["file_year"])
                except (KeyError, ValueError, IndexError) as e:
                    error = f"cleaning failed: {e}"
            if row and not error:
                _, error = check(UmrahMonth, row)
            with conn.cursor() as cur:
                cur.execute("UPDATE bronze.raw_api_response SET validated_at = now() "
                            "WHERE response_id = %s", (response_id,))
                if error:
                    reject(cur, "umrah_websocket", key, error, msg, run_id=run_id, response_id=response_id)
            if error:
                conn.commit()
                errors.append(f"{key}: {error}")
                print(f"  REJECTED {key}: {error}")
                continue
            # 3) Silver
            try:
                upsert_rows(conn, [row])
                conn.commit()
                loaded += 1
                print(f"  loaded {row['hijri_year']}-{row['hijri_month']:02d} "
                      f"({row['period_start']}..{row['period_end']}): {row['entries']:,}")
            except psycopg.Error as e:
                conn.rollback()
                errors.append(f"{key}: {e}")
                print(f"  SKIPPED {key}: database error {e}")

    flagged = recompute_flags(conn)
    status = "success" if not errors else ("partial" if loaded else "failed")
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE ops.ingestion_run SET finished_at = now(), status = %s,
                   rows_fetched = %s, rows_upserted = %s, error_message = %s
            WHERE run_id = %s""",
            (status, received, loaded, "; ".join(errors) or None, run_id))
    conn.commit()
    print(f"run {run_id}: {status}, {received} received, {loaded} loaded, "
          f"flags recomputed on {flagged} rows")


async def main():
    if not DB_URL:
        sys.exit("Set DATABASE_URL first.")
    while True:
        try:
            with psycopg.connect(DB_URL) as conn:
                await consume_once(conn)
        except OSError as e:          # producer not up yet, or connection dropped
            print(f"cannot reach {WS_URL} ({e}); retrying in 10 s")
            await asyncio.sleep(10)
            continue
        if "--once" in sys.argv:
            return
        await asyncio.sleep(REPEAT_HOURS * 3600)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped.")
