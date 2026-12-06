"""
WebSocket producer for the STATIC official files (project requirement: static/bulk
datasets must be served from a container through a local streaming endpoint
that emits records one by one, like a live feed).

Every client that connects to ws://<host>:8765 receives:
  {"type": "file_start", "file": ..., "file_year": ..., "header": [...]}
  {"type": "record", "file": ..., "file_year": ..., "row_number": n, "values": [...], "sent_at": ...}
  ... one record every STREAM_INTERVAL_SECONDS ...
  {"type": "end", "records": total}

The values are sent exactly as written in the raw CSV files (text, thousands
separators, trailing spaces): cleaning is the consumer's job, as in any pipeline.

Two official sources are packaged inside the image (data/raw/):
  1. Ministry of Hajj and Umrah CSV files (Hijri months), messages as above.
  2. GASTAT Umrah workbooks 2016-2026 (data/raw/gastat/), one message per month/share:
     {"type": "record", "dataset": "gastat", "file": ..., "year": ..., "quarter": ... | null,
      "row_number": n, "table": ..., "label": ..., "cells": [...], "sent_at": ...}
     Hijri tables (2016-2021) also carry hijri_year, hijri_month and the 12 month values
     with the printed total, so the consumer can check that the months add up.

Environment:
  STREAM_INTERVAL_SECONDS  pause between records (default 5; 900 = one per 15 min)
  WS_PORT                  default 8765
"""

import asyncio
import csv
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from websockets.asyncio.server import serve

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from etl.umrah_monthly import FILES, RAW  # noqa: E402  (file -> Hijri year it covers)
from etl.gastat_umrah import RAW as GASTAT_RAW, extract_records  # noqa: E402

INTERVAL = float(os.getenv("STREAM_INTERVAL_SECONDS", "5"))
PORT = int(os.getenv("WS_PORT", "8765"))
CSV_FILES = sorted(name for name in FILES if name.endswith(".csv"))


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


async def stream(websocket):
    peer = websocket.remote_address
    print(f"{now()}  client connected: {peer}")
    total = 0
    for name in CSV_FILES:
        with open(RAW / name, encoding="utf-8-sig", newline="") as f:
            rows = [r for r in csv.reader(f) if any(cell.strip() for cell in r)]
        header, records = rows[0], rows[1:]
        await websocket.send(json.dumps({"type": "file_start", "file": name,
                                         "file_year": FILES[name], "header": header},
                                        ensure_ascii=False))
        for i, values in enumerate(records, start=1):
            await websocket.send(json.dumps({"type": "record", "file": name,
                                             "file_year": FILES[name], "row_number": i,
                                             "values": values, "sent_at": now()},
                                            ensure_ascii=False))
            total += 1
            print(f"{now()}  sent {name} row {i}: {values}")
            await asyncio.sleep(INTERVAL)
    for path in sorted(GASTAT_RAW.glob("gastat_umrah_*.xlsx")):
        records = extract_records(path)
        await websocket.send(json.dumps({"type": "file_start", "dataset": "gastat", "file": path.name,
                                         "records": len(records)}, ensure_ascii=False))
        for i, rec in enumerate(records, start=1):
            msg = {"type": "record", "dataset": "gastat", "row_number": i, "sent_at": now(),
                   **{k: v for k, v in rec.items() if k not in ("sheet", "title")}}
            await websocket.send(json.dumps(msg, ensure_ascii=False))
            total += 1
            print(f"{now()}  sent {path.name} {rec['table']} {rec['label']}: {rec['cells']}")
            await asyncio.sleep(INTERVAL)
    await websocket.send(json.dumps({"type": "end", "records": total}))
    print(f"{now()}  stream finished: {total} records to {peer}")


async def main():
    n_gastat = len(list(GASTAT_RAW.glob("gastat_umrah_*.xlsx")))
    print(f"{now()}  WebSocket producer on port {PORT}, {len(CSV_FILES)} Ministry files + "
          f"{n_gastat} GASTAT workbooks, "
          f"one record every {INTERVAL:g}s")
    async with serve(stream, "0.0.0.0", PORT) as server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
