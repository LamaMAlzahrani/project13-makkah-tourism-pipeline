"""
Wikimedia Pageviews collector + loader (Bronze -> Silver), straight into PostgreSQL.

For every article in silver.dim_wiki_article:
  1. Re-checks the title against the MediaWiki redirect resolver. If Wikipedia
     renamed the article, the new canonical title is written back to the dimension.
  2. Lists every title that REDIRECTS to the article (old names, other spellings).
     The Pageviews API counts a view only under the exact title the reader opened
     and never follows redirects. Articles also get renamed over time: the French
     "Mosquée al-Haram" showed 411 days of zero views (1 Jun 2024 - 16 Jul 2025)
     because, before the rename, its readers were counted under the old title.
     So views of the canonical title and of all its redirects are fetched and
     summed per day (no double counting: a reader is counted under one title only).
  3. Fetches daily views (agent=user, i.e. crawlers excluded) from the day after
     the last loaded date (or BACKFILL_START on the first run / --full-refresh)
     up to yesterday. Wikimedia publishes a day some hours after it ends, so rows are
     written only up to the last day the API actually returned; zero-filled days of
     the last RECHECK_ZERO_DAYS days are fetched again, in case they were filled early.
  4. Saves the raw JSON responses in bronze.raw_api_response.
  5. Parses timestamps ("2026110100", no time zone) as UTC explicitly.
  6. Outer-joins to every calendar day up to the last published day, so days with
     no views under any title are stored as 0 with is_zero_filled = true.
  7. Upserts into silver.fact_wiki_pageviews_daily (idempotent), keeping the
     split: views_direct (canonical title) + views_via_redirects = views.
Each run is logged in ops.ingestion_run.

Run (Windows Command Prompt, project13 folder):
    set DATABASE_URL=postgresql://p13:PASSWORD@localhost:5432/makkah_tourism
    set CONTACT_EMAIL=you@example.com
    python etl\\wiki_pageviews.py                 incremental run
    python etl\\wiki_pageviews.py --full-refresh  re-fetch everything since BACKFILL_START
    python etl\\wiki_pageviews.py --loop          run now, then every hour (a check while
                                                 nothing is new sends no request at all)
"""

import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from urllib.parse import quote

import pandas as pd
import psycopg
import requests
from psycopg.types.json import Jsonb

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1]))
from validation.schemas import WikiPageviewItem, check, reject  # noqa: E402

RECHECK_ZERO_DAYS = 14          # zero-filled days this recent are fetched again every hour
BACKFILL_START = date(2015, 10, 1)       # start of Hijri 1437: covers every official Umrah series
PAUSE_SECONDS = 0.5                      # far below Wikimedia's fair-use limit
CONTACT = os.getenv("CONTACT_EMAIL", "")
HEADERS = {"User-Agent": f"UQU-DataEng-Project13/0.2 (student project; contact: {CONTACT})"}
PAGEVIEWS = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/"
             "{project}/all-access/user/{article}/daily/{start}/{end}")


RETRY_WAITS = (3, 10, 30)                # seconds to wait before retry 1, 2, 3


def get_with_retry(url, params=None):
    """GET that retries on timeouts, dropped connections, 429 and 5xx answers."""
    for attempt, wait in enumerate((0,) + RETRY_WAITS):
        if wait:
            print(f"      retry {attempt}/{len(RETRY_WAITS)} in {wait}s ...")
            time.sleep(wait)
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=(10, 60))
        except (requests.Timeout, requests.ConnectionError):
            if attempt == len(RETRY_WAITS):
                raise
            continue
        if r.status_code == 429 or r.status_code >= 500:
            if attempt == len(RETRY_WAITS):
                return r
            continue
        return r


def api(project, params):
    r = get_with_retry(f"https://{project}.org/w/api.php", {**params, "format": "json"})
    r.raise_for_status()
    return r.json()


def resolve_canonical(project, title):
    """Return the canonical title if `title` is itself a redirect, else `title`."""
    q = api(project, {"action": "query", "titles": title.replace("_", " "), "redirects": 1})["query"]
    redirects = q.get("redirects", [])
    return redirects[0]["to"].replace(" ", "_") if redirects else title


def redirect_titles(project, canonical):
    """All article-namespace titles that redirect to `canonical` (follows API paging)."""
    titles, params = [], {"action": "query", "titles": canonical.replace("_", " "),
                          "prop": "redirects", "rdlimit": "max", "rdnamespace": 0}
    while True:
        data = api(project, params)
        for page in data["query"]["pages"].values():
            titles += [r["title"].replace(" ", "_") for r in page.get("redirects", [])]
        if "continue" not in data:
            return titles
        params = {**params, **data["continue"]}


def fetch(project, title, start, end):
    url = PAGEVIEWS.format(project=project, article=quote(title, safe=""),
                           start=start.strftime("%Y%m%d00"), end=end.strftime("%Y%m%d00"))
    r = get_with_retry(url)
    payload = r.json() if r.headers.get("Content-Type", "").startswith("application/json") else None
    return url, r.status_code, payload


def items_to_series(payload):
    """API items -> {date: views}. Timestamps carry no time zone: declare UTC."""
    items = (payload or {}).get("items", [])
    if not items:
        return pd.Series(dtype="int64")
    df = pd.DataFrame(items, columns=["timestamp", "views"])
    days = pd.to_datetime(df["timestamp"], format="%Y%m%d%H").dt.tz_localize("UTC").dt.date
    return pd.Series(df["views"].astype("int64").values, index=days)


def daily_frame(direct, via_redirects, start, end):
    """Outer join on the full date range: missing days become 0 (zero-filled)."""
    days = pd.Index(pd.date_range(start, end, freq="D").date, name="day")
    out = pd.DataFrame(index=days)
    out["views_direct"] = direct.reindex(days)
    out["views_via_redirects"] = via_redirects.reindex(days)
    out["is_zero_filled"] = out["views_direct"].isna() & out["views_via_redirects"].isna()
    out = out.fillna(0).astype({"views_direct": "int64", "views_via_redirects": "int64"})
    out["views"] = out["views_direct"] + out["views_via_redirects"]
    return out.reset_index()


def run_once(conn, full_refresh=False):
    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    with conn.cursor() as cur:
        cur.execute("INSERT INTO ops.ingestion_run (source) VALUES ('wikimedia') RETURNING run_id")
        run_id = cur.fetchone()[0]
        cur.execute("""
            SELECT a.article_id, a.project, a.canonical_title, max(p.view_date),
                   bool_or(p.views_direct IS NULL)          -- loaded before redirects were counted
                   OR min(p.view_date) > %s AS needs_refresh, -- history starts after BACKFILL_START
                   min(p.view_date) FILTER (WHERE p.is_zero_filled
                                              AND p.view_date > %s) AS recent_zero
            FROM silver.dim_wiki_article a
            LEFT JOIN silver.fact_wiki_pageviews_daily p ON p.article_id = a.article_id
            GROUP BY a.article_id ORDER BY a.article_id""",
            (BACKFILL_START, yesterday - timedelta(days=RECHECK_ZERO_DAYS)))
        articles = cur.fetchall()
    conn.commit()

    requests_made = rows_fetched = rows_upserted = 0
    errors = []
    for article_id, project, title, last_day, needs_refresh, recent_zero in articles:
        # needs_refresh: old rows without the redirect split, or history shorter than
        # BACKFILL_START (e.g. after BACKFILL_START moved back to 2015) -> reload everything
        if full_refresh or not last_day or needs_refresh:
            start = BACKFILL_START
        else:
            start = last_day + timedelta(days=1)
            if recent_zero:                    # re-check recent zero days: they may have been
                start = min(start, recent_zero)  # filled before Wikimedia published the day
        if start > yesterday:
            print(f"  {project:<13} {title:<30} up to date")
            continue
        try:
            canonical = resolve_canonical(project, title)
            requests_made += 1
            if canonical != title:
                print(f"  [REDIRECT] {project}: {title} -> {canonical} (dimension updated)")
                with conn.cursor() as cur:
                    cur.execute("UPDATE silver.dim_wiki_article SET canonical_title = %s "
                                "WHERE article_id = %s", (canonical, article_id))
                title = canonical
            aliases = redirect_titles(project, title)
            requests_made += 1

            payloads, direct, via = {}, pd.Series(dtype="int64"), pd.Series(dtype="int64")
            refused = []                                   # (item_key, error, item)
            for t in [title] + aliases:
                url, status, payload = fetch(project, t, start, yesterday)
                requests_made += 1
                payloads[t] = {"http_status": status, "payload": payload}
                # 404 = the title has no views at all in the window: not an error
                if status not in (200, 404):
                    raise ValueError(f"HTTP {status} for {t}")
                # Schema check of every daily item before it is counted
                valid = []
                for item in ((payload or {}).get("items", []) if status == 200 else []):
                    _, error = check(WikiPageviewItem, item)
                    if error:
                        refused.append((f"{t}/{item.get('timestamp')}", error, item))
                    else:
                        valid.append(item)
                s = items_to_series({"items": valid})
                rows_fetched += len(s)
                if t == title:
                    direct = s
                else:
                    via = via.add(s, fill_value=0)
                time.sleep(PAUSE_SECONDS)

            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO bronze.raw_api_response
                        (run_id, source, endpoint, request_params, http_status, payload, validated_at)
                    VALUES (%s, 'wikimedia_pageviews', %s, %s, 200, %s, now())
                    RETURNING response_id""",
                    (run_id, PAGEVIEWS.split("{project}")[0] + project,
                     Jsonb({"article_id": article_id, "canonical": title, "redirects": aliases,
                            "start": str(start), "end": str(yesterday)}),
                     Jsonb(payloads)))
                response_id = cur.fetchone()[0]
                for key, error, item in refused:
                    reject(cur, "wikimedia_pageviews", key, error, item,
                           run_id=run_id, response_id=response_id)
            if refused:
                print(f"      {len(refused)} items refused by the WikiPageviewItem schema "
                      f"(see ops.rejected_record)")

            # Zero-fill only up to the last day Wikimedia has actually published.
            # A day is published some hours after it ends; filling up to "yesterday"
            # stored false zeros for every article when the check ran just after midnight.
            published = [d for d in (direct.index.max() if len(direct) else None,
                                     via.index.max() if len(via) else None) if d is not None]
            end = min(max(published), yesterday) if published else None
            # zeros stored earlier for days Wikimedia has not published yet are not facts: drop them
            with conn.cursor() as cur:
                cur.execute("""DELETE FROM silver.fact_wiki_pageviews_daily
                               WHERE article_id = %s AND is_zero_filled AND view_date > %s""",
                            (article_id, end or start - timedelta(days=1)))
            if end is None or end < start:
                print(f"  {project:<13} {title:<30} {start} not published yet")
                conn.commit()                  # keep the Bronze copy of the response
                continue
            daily = daily_frame(direct, via, start, end)
            with conn.cursor() as cur:
                cur.executemany("""
                    INSERT INTO silver.fact_wiki_pageviews_daily
                        (article_id, view_date, views, views_direct, views_via_redirects, is_zero_filled)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (article_id, view_date) DO UPDATE
                    SET views = EXCLUDED.views,
                        views_direct = EXCLUDED.views_direct,
                        views_via_redirects = EXCLUDED.views_via_redirects,
                        is_zero_filled = EXCLUDED.is_zero_filled,
                        loaded_at = now()""",
                    [(article_id, r.day, int(r.views), int(r.views_direct),
                      int(r.views_via_redirects), bool(r.is_zero_filled))
                     for r in daily.itertuples()])
            rows_upserted += len(daily)
            print(f"  {project:<13} {title:<30} {start} .. {end}: {len(daily)} days, "
                  f"{len(aliases)} redirect titles, {int(daily['is_zero_filled'].sum())} zero-filled, "
                  f"{int(daily['views'].sum()):,} views "
                  f"({int(daily['views_via_redirects'].sum()):,} via redirects)")
        except (requests.RequestException, ValueError, KeyError) as e:
            conn.rollback()
            errors.append(f"{project}/{title}: {e}")
            print(f"  {project:<13} {title:<30} ERROR {e}")
            continue
        conn.commit()

    status = "success" if not errors else ("partial" if rows_upserted else "failed")
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE ops.ingestion_run
            SET finished_at = now(), status = %s, requests_made = %s,
                rows_fetched = %s, rows_upserted = %s, error_message = %s
            WHERE run_id = %s""",
            (status, requests_made, rows_fetched, rows_upserted,
             "; ".join(errors) or None, run_id))
    conn.commit()
    print(f"run {run_id}: {status}, {requests_made} requests, {rows_upserted} rows upserted")


def main():
    url = os.getenv("DATABASE_URL")
    if not url:
        sys.exit("Set DATABASE_URL first.")
    first = True
    while True:
        with psycopg.connect(url) as conn:
            run_once(conn, full_refresh=first and "--full-refresh" in sys.argv)
        first = False
        if "--loop" not in sys.argv:
            break
        time.sleep(3600)   # hourly check; Wikimedia publishes each day once, after it ends


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
