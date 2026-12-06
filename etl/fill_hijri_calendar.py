"""
Fill the Hijri columns of silver.dim_date (hijri_year, hijri_month, hijri_day)
using the official Saudi Umm al-Qura calendar (hijridate library).

PostgreSQL has no Hijri calendar, so this is done once in Python. Only rows that
are still empty are updated, so running it again does nothing.

Run:
    set DATABASE_URL=postgresql://p13:PASSWORD@localhost:5432/makkah_tourism
    python etl\\fill_hijri_calendar.py
"""

import os
import sys

import psycopg
from hijridate import Gregorian


def main():
    url = os.getenv("DATABASE_URL")
    if not url:
        sys.exit("Set DATABASE_URL first.")
    with psycopg.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SELECT date_key FROM silver.dim_date WHERE hijri_year IS NULL ORDER BY 1")
        days = [r[0] for r in cur.fetchall()]
        rows = []
        for d in days:
            h = Gregorian(d.year, d.month, d.day).to_hijri()
            rows.append((h.year, h.month, h.day, d))
        cur.executemany("UPDATE silver.dim_date SET hijri_year = %s, hijri_month = %s, "
                        "hijri_day = %s WHERE date_key = %s", rows)
        cur.execute("SELECT count(*) FILTER (WHERE hijri_year IS NULL), "
                    "count(*) FILTER (WHERE hijri_month = 9) FROM silver.dim_date")
        empty, ramadan_days = cur.fetchone()
    print(f"filled {len(rows)} days; still empty: {empty}; Ramadan days in calendar: {ramadan_days}")


if __name__ == "__main__":
    main()
