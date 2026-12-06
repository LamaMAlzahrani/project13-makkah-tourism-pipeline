"""
Builds the Project 13 dashboard in Metabase through its REST API, so the
dashboard is reproducible (no manual clicking) and can be rebuilt at any time.

What it does (safe to run again: it updates the same questions and the same dashboard in place,
so the dashboard link never changes; anything an older run left in the trash is restored):
  1. Waits until Metabase answers on /api/health.
  2. First run: creates the admin user with POST /api/setup.
     Later runs: logs in with the same credentials.
  3. Creates a READ-ONLY PostgreSQL role (metabase_reader) and connects Metabase
     with it, so the dashboard can never modify or delete pipeline data.
  4. Creates a collection "Project 13" with native SQL questions that read the
     gold views, each with optional filters written as [[ AND ... {{tag}} ]].
  5. Creates the dashboard "Makkah last-mile: demand vs capacity" with 4 filters
     (From date, To date, Route, Language) wired to every question that uses them,
     and auto-refresh so it shows new data while the collectors run.

Environment (from .env through docker-compose):
  MB_URL              default http://metabase:3000
  MB_ADMIN_EMAIL      admin login for Metabase
  MB_ADMIN_PASSWORD   admin password (Metabase requires a strong one)
  POSTGRES_DB / POSTGRES_USER / POSTGRES_PASSWORD   owner account (only used to create the role)
  MB_DB_READER_PASSWORD   password of the read-only role metabase_reader
"""

import os
import sys
import time
import uuid

import requests

MB = os.getenv("MB_URL", "http://metabase:3000").rstrip("/")
EMAIL = os.getenv("MB_ADMIN_EMAIL")
PASSWORD = os.getenv("MB_ADMIN_PASSWORD")
OWNER = {"host": "db", "port": 5432, "dbname": os.getenv("POSTGRES_DB"),
         "user": os.getenv("POSTGRES_USER"), "password": os.getenv("POSTGRES_PASSWORD")}
READER_PASSWORD = os.getenv("MB_DB_READER_PASSWORD")
DB = {**OWNER, "user": "metabase_reader", "password": READER_PASSWORD}
DB_NAME = "Makkah Tourism (PostgreSQL)"
COLLECTION = "Project 13"
DASHBOARD = "Makkah last-mile: demand vs capacity"

S = requests.Session()


def call(method, path, retries=4, **kw):
    """One API call. Server errors (5xx) and dropped connections are retried with a
    growing pause: Metabase can answer 500 while it is still busy after a restart."""
    for attempt in range(retries + 1):
        try:
            r = S.request(method, f"{MB}{path}", timeout=120, **kw)
        except requests.RequestException as e:
            if attempt == retries:
                raise
            print(f"  .. {method} {path}: {e.__class__.__name__}, retrying")
            time.sleep(15 * (attempt + 1))
            continue
        if r.status_code >= 500 and attempt < retries:
            print(f"  .. {method} {path} -> HTTP {r.status_code}, retrying in {15 * (attempt + 1)} s")
            time.sleep(15 * (attempt + 1))
            continue
        if r.status_code >= 400:
            print(f"  !! {method} {path} -> HTTP {r.status_code}: {r.text[:400]}")
            r.raise_for_status()
        return r.json() if r.content else None


# ----------------------------------------------------------------- 1-2 login
def wait_for_metabase(minutes=15):
    print(f"waiting for Metabase at {MB} ...")
    deadline = time.time() + minutes * 60
    while time.time() < deadline:
        try:
            if S.get(f"{MB}/api/health", timeout=10).json().get("status") == "ok":
                print("  Metabase is up")
                return
        except (requests.RequestException, ValueError):
            pass
        time.sleep(10)
    sys.exit("Metabase did not start in time")


def login():
    props = call("GET", "/api/session/properties")
    token = props.get("setup-token")
    if token and not props.get("has-user-setup"):
        print("first run: creating the admin user")
        res = call("POST", "/api/setup", json={
            "token": token,
            "user": {"first_name": "Project", "last_name": "Thirteen",
                     "email": EMAIL, "password": PASSWORD, "site_name": "Project 13"},
            "prefs": {"site_name": "Project 13", "site_locale": "en",
                      "allow_tracking": False},
        })
        session = res["id"]
    else:
        print("Metabase already set up: logging in")
        session = call("POST", "/api/session", json={"username": EMAIL, "password": PASSWORD})["id"]
    S.headers["X-Metabase-Session"] = session


# ------------------------------------------------------------------ 3 database
def ensure_reader_role():
    """Read-only login: SELECT on silver, gold and ops only (no Bronze, no writes)."""
    import psycopg
    from psycopg import sql
    with psycopg.connect(**OWNER) as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'metabase_reader'")
        verb = "ALTER" if cur.fetchone() else "CREATE"
        cur.execute(sql.SQL(verb + " ROLE metabase_reader LOGIN PASSWORD {}").format(
            sql.Literal(READER_PASSWORD)))
        cur.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO metabase_reader").format(
            sql.Identifier(OWNER["dbname"])))
        for schema in ("silver", "gold", "ops"):
            cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO metabase_reader")
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO metabase_reader")
            cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} "
                        f"GRANT SELECT ON TABLES TO metabase_reader")
    print(f"read-only role metabase_reader {'updated' if verb == 'ALTER' else 'created'} "
          f"(SELECT on silver, gold, ops)")


def database_id():
    found = call("GET", "/api/database")
    items = found["data"] if isinstance(found, dict) else found
    for d in items:
        if d["name"] == DB_NAME:
            # make sure an existing connection also uses the read-only role
            call("PUT", f"/api/database/{d['id']}", json={"details": {**DB, "ssl": False}})
            print(f"database already connected (id {d['id']}), now through metabase_reader")
            return d["id"]
    d = call("POST", "/api/database", json={"name": DB_NAME, "engine": "postgres",
                                            "details": {**DB, "ssl": False}})
    print(f"database connected (id {d['id']})")
    return d["id"]


# --------------------------------------------------------------- 4 questions
def tag(name, display, kind):
    return {"id": str(uuid.uuid4()), "name": name, "display-name": display, "type": kind}


FROM = tag("from_date", "From date", "date")
TO = tag("to_date", "To date", "date")
ROUTE = tag("route", "Route", "text")
LANG = tag("language", "Language", "text")

QUESTIONS = [
    {
        "name": "1. Scheduled seats leaving the Haramain station per hour",
        "description": "Departures from stop Makkah Bus:7-77 (stop_index 0) x 85 seats. "
                       "Scheduled capacity: buses leaving the first stop carry no GPS.",
        "display": "bar",
        "sql": """SELECT hour_makkah AS "Hour (Makkah time)", route AS "Route",
       scheduled_seats AS "Scheduled seats (85 per bus)"
FROM gold.station_bus_capacity_hourly
WHERE 1 = 1
  [[AND hour_makkah::date >= {{from_date}}]]
  [[AND hour_makkah::date <= {{to_date}}]]
  [[AND route = {{route}}]]
ORDER BY 1, 2""",
        "tags": [FROM, TO, ROUTE],
        "viz": {"graph.dimensions": ["Hour (Makkah time)", "Route"],
                "graph.metrics": ["Scheduled seats (85 per bus)"],
                "stackable.stack_type": "stacked"},
        "size": (12, 6), "pos": (0, 0),
    },
    {
        "name": "2. Average arrival delay at the station (GPS), minutes",
        "description": "Buses returning to the station. Delay = last GPS-based estimate "
                       "seen 0-15 min before arrival. Negative = early.",
        "display": "line",
        "sql": """SELECT hour_makkah AS "Hour (Makkah time)", route AS "Route",
       avg_delay_min AS "Average delay (min)"
FROM gold.station_arrival_reliability_hourly
WHERE arrivals_with_gps > 0
  [[AND hour_makkah::date >= {{from_date}}]]
  [[AND hour_makkah::date <= {{to_date}}]]
  [[AND route = {{route}}]]
ORDER BY 1, 2""",
        "tags": [FROM, TO, ROUTE],
        "viz": {"graph.dimensions": ["Hour (Makkah time)", "Route"],
                "graph.metrics": ["Average delay (min)"]},
        "size": (12, 6), "pos": (0, 12),
    },
    {
        "name": "3. Hijri bridge: expected Umrah demand vs bus capacity per day",
        "description": "Expected daily Umrah entries = same Hijri month of an earlier year "
                       "(official data). Seats: 85 to 125 per bus. Only complete days are reliable.",
        "display": "table",
        "sql": """SELECT service_date AS "Date", hijri_year || '-' || lpad(hijri_month::text, 2, '0') AS "Hijri month",
       reference_hijri_year AS "Reference year",
       expected_daily_umrah_entries AS "Expected Umrah entries / day",
       departures AS "Departures 7A+7B", seats_low AS "Seats (85/bus)", seats_high AS "Seats (125/bus)",
       is_complete_day AS "Complete day", avg_arrival_delay_min AS "Avg delay (min)"
FROM gold.daily_demand_vs_capacity
WHERE 1 = 1
  [[AND service_date >= {{from_date}}]]
  [[AND service_date <= {{to_date}}]]
ORDER BY 1""",
        "tags": [FROM, TO],
        "viz": {},
        "size": (24, 5), "pos": (6, 0),
    },
    {
        "name": "4. Official Umrah entries per Hijri month",
        "description": "Ministry of Hajj and Umrah, open.data.gov.sa, streamed through the "
                       "WebSocket. Flagged months are shown separately.",
        "display": "bar",
        "sql": """SELECT hijri_year || '-' || lpad(hijri_month::text, 2, '0') AS "Hijri month",
       CASE WHEN cardinality(quality_flags) = 0 THEN 'clean' ELSE 'flagged' END AS "Quality",
       value AS "Umrah entries"
FROM silver.fact_official_stat
WHERE measure = 'umrah_performers_entering'
ORDER BY hijri_year, hijri_month""",
        "tags": [],
        "viz": {"graph.dimensions": ["Hijri month", "Quality"],
                "graph.metrics": ["Umrah entries"], "stackable.stack_type": "stacked",
                "series_settings": {"clean": {"color": "#509EE3"}, "flagged": {"color": "#EF8C8C"}}},
        "size": (12, 6), "pos": (11, 0),
    },
    {
        "name": "5. Wikipedia views per week by language (since Oct 2015)",
        "description": "Human views (agent=user), canonical title + all redirect titles, "
                       "zero days filled. Interest index only: weak correlation with Umrah entries.",
        "display": "line",
        "sql": """SELECT date_trunc('week', p.view_date)::date AS "Week", a.language AS "Language",
       sum(p.views) AS "Views per week"
FROM silver.fact_wiki_pageviews_daily p
JOIN silver.dim_wiki_article a ON a.article_id = p.article_id
WHERE 1 = 1
  [[AND p.view_date >= {{from_date}}]]
  [[AND p.view_date <= {{to_date}}]]
  [[AND a.language = {{language}}]]
GROUP BY 1, 2
HAVING count(DISTINCT p.view_date) = 7          -- complete weeks only (the current one is partial)
ORDER BY 1, 2""",
        "tags": [FROM, TO, LANG],
        "viz": {"graph.dimensions": ["Week", "Language"], "graph.metrics": ["Views per week"]},
        "size": (12, 6), "pos": (11, 12),
    },
    {
        "name": "8. Official arrivals per month: GASTAT vs Ministry of Hajj and Umrah",
        "description": "GASTAT bulletins 2022-2026 (streamed through the WebSocket): external Umrah "
                       "performers and estimated arrivals by air (x air share of the quarter or year). "
                       "Ministry entries are Hijri months spread over Gregorian days.",
        "display": "line",
        "sql": """SELECT month_start AS "Month",
       gastat_external AS "GASTAT external performers",
       est_air_arrivals AS "Estimated arrivals by air",
       ministry_entries AS "Ministry entries (Hijri months spread)"
FROM gold.official_umrah_monthly
WHERE 1 = 1
  [[AND month_start >= date_trunc('month', {{from_date}}::date)]]
  [[AND month_start <= {{to_date}}]]
ORDER BY 1""",
        "tags": [FROM, TO],
        "viz": {"graph.dimensions": ["Month"],
                "graph.metrics": ["GASTAT external performers", "Estimated arrivals by air",
                                  "Ministry entries (Hijri months spread)"]},
        "size": (12, 6), "pos": (17, 0),
    },
    {
        "name": "9. Live aircraft coverage: Makkah region vs control areas (OpenSky + adsb.fi)",
        "description": "Average aircraft per snapshot, every 15 min, from two independent ADS-B "
                       "networks. Zero over Western KSA / Jeddah while the UAE / Dubai areas are full = "
                       "receiver coverage gap, not empty skies. Data: OpenSky Network; adsb.fi (https://adsb.fi).",
        "display": "bar",
        "sql": """SELECT snapshot_date AS "Date (UTC)", network || ' / ' || bbox_name AS "Box",
       avg_aircraft AS "Average aircraft per snapshot"
FROM gold.opensky_coverage_daily
WHERE 1 = 1
  [[AND snapshot_date >= {{from_date}}]]
  [[AND snapshot_date <= {{to_date}}]]
ORDER BY 1, 2""",
        "tags": [FROM, TO],
        "viz": {"graph.dimensions": ["Date (UTC)", "Box"],
                "graph.metrics": ["Average aircraft per snapshot"]},
        "size": (12, 6), "pos": (17, 12),
    },
    {
        "name": "10. Ten years of Umrah per Hijri month (GASTAT 1437-1442 + Ministry 1445-1447)",
        "description": "External performers (GASTAT, source cited: Ministry of Hajj and Umrah) and "
                       "internal performers of the Makkah region (GASTAT survey). The Ramadan peak "
                       "every year and the COVID-19 suspension (1441-08 onwards) are visible.",
        "display": "bar",
        "sql": """SELECT hijri_label AS "Hijri month",
       gastat_external AS "External performers (GASTAT)",
       ministry_entries AS "Entries (Ministry)",
       gastat_internal_makkah AS "Internal performers, Makkah region (GASTAT)"
FROM gold.umrah_hijri_long
WHERE 1 = 1
  [[AND period_end >= {{from_date}}]]
  [[AND period_start <= {{to_date}}]]
ORDER BY hijri_year, hijri_month""",
        "tags": [FROM, TO],
        "viz": {"graph.dimensions": ["Hijri month"],
                "graph.metrics": ["External performers (GASTAT)", "Entries (Ministry)",
                                  "Internal performers, Makkah region (GASTAT)"]},
        "size": (24, 6), "pos": (23, 0),
    },
    {
        "name": "6. Pipeline health: latest runs per source",
        "description": "ops.ingestion_run: every collector run with requests made, rows loaded "
                       "and errors - evidence of rate-limit compliance and live ingestion.",
        "display": "table",
        "sql": """SELECT source AS "Source", run_id AS "Run", started_at AS "Started (UTC)", status AS "Status",
       requests_made AS "Requests", rows_upserted AS "Rows loaded", error_message AS "Error"
FROM ops.ingestion_run
ORDER BY run_id DESC
LIMIT 30""",
        "tags": [],
        "viz": {},
        "size": (24, 6), "pos": (29, 0),
    },
    {
        "name": "7. Data quality checks (latest result of each)",
        "description": "22 automated checks run every hour (quality/run_checks.py): freshness, "
                       "consistency, completeness, validation rejects. error = must fix, warning = attention.",
        "display": "table",
        "sql": """SELECT CASE WHEN passed THEN 'PASS' WHEN severity = 'error' THEN 'FAIL' ELSE 'WARN' END AS "Result",
       check_name AS "Check", layer AS "Layer", observed AS "Observed", threshold AS "Rule",
       detail AS "Detail", run_at AS "Checked (UTC)"
FROM gold.latest_quality_checks
ORDER BY passed, severity, check_name""",
        "tags": [],
        "viz": {"table.cell_column": "Result"},
        "size": (24, 7), "pos": (35, 0),
    },
]

FILTERS = [  # dashboard filter -> template tag it drives
    {"id": "from_date", "name": "From date", "slug": "from_date", "type": "date/single", "tag": "from_date"},
    {"id": "to_date", "name": "To date", "slug": "to_date", "type": "date/single", "tag": "to_date"},
    {"id": "route", "name": "Route", "slug": "route", "type": "string/=", "tag": "route",
     "values": ["7A", "7B"]},
    {"id": "language", "name": "Language", "slug": "language", "type": "string/=", "tag": "language",
     "values": ["ar", "en", "fr"]},
]


def dashboard_parameter(f):
    """Dashboard filter definition; text filters get a fixed drop-down list."""
    p = {k: f[k] for k in ("id", "name", "slug", "type")}
    if f.get("values"):
        p["values_query_type"] = "list"
        p["values_source_type"] = "static-list"
        p["values_source_config"] = {"values": f["values"]}
    return p


def collection_id():
    for c in call("GET", "/api/collection"):
        if c.get("name") == COLLECTION and not c.get("archived"):
            return c["id"]
    return call("POST", "/api/collection", json={"name": COLLECTION, "color": "#509EE3"})["id"]


def collection_items(coll, archived=False):
    """Cards and dashboards of the collection (archived=True: those in the trash)."""
    items = call("GET", f"/api/collection/{coll}/items",
                 params={"archived": "true" if archived else "false"})
    items = items["data"] if isinstance(items, dict) else items
    return [it for it in items if it.get("model") in ("card", "dashboard")
            and bool(it.get("archived", archived)) == archived]


def pick(items, model, name):
    """The newest item of this model and name, or None."""
    found = [it for it in items if it["model"] == model and it["name"] == name]
    return max(found, key=lambda it: it["id"]) if found else None


def pick_by_number(items, number):
    """The newest question whose name starts with the same number, e.g. "5."."""
    found = [it for it in items if it["model"] == "card" and it["name"].split(" ", 1)[0] == number]
    return max(found, key=lambda it: it["id"]) if found else None


def sync_cards(db_id, coll, active, trashed):
    """Update every question in place (same id, same links), restore it from the trash
    if needed, create only what is missing, and archive old questions no longer used."""
    cards, keep = [], set()
    for q in QUESTIONS:
        body = {
            "name": q["name"], "description": q["description"], "display": q["display"],
            "type": "question", "collection_id": coll, "visualization_settings": q["viz"],
            "dataset_query": {"database": db_id, "type": "native",
                              "native": {"query": q["sql"],
                                         "template-tags": {t["name"]: t for t in q["tags"]}}},
        }
        number = q["name"].split(" ", 1)[0]                     # "5." - survives a rename
        old = (pick(active, "card", q["name"]) or pick(trashed, "card", q["name"])
               or pick_by_number(active, number) or pick_by_number(trashed, number))
        if old:
            card = call("PUT", f"/api/card/{old['id']}", json={**body, "archived": False})
            print(f"  question {card['id']} updated: {q['name']}")
        else:
            card = call("POST", "/api/card", json=body)
            print(f"  question {card['id']} created: {q['name']}")
        keep.add(card["id"])
        cards.append((card["id"], q))
    for it in active:
        if it["model"] == "card" and it["id"] not in keep:
            call("PUT", f"/api/card/{it['id']}", json={"archived": True})
            print(f"  question {it['id']} archived (no longer used): {it['name']}")
    return cards


# --------------------------------------------------------------- 5 dashboard
DESCRIPTION = ("Project 13 - live pipeline: Makkah Bus (every 15 min), aircraft from OpenSky and "
               "adsb.fi (every 15 min), Wikipedia (daily), official Umrah statistics from the Ministry "
               "and GASTAT (WebSocket stream). Data in PostgreSQL (gold views).")


def find_dashboard_anywhere():
    """Our dashboard even when it sits in the trash, which recent Metabase versions keep
    outside the collection listing. Three ways, from cheapest to most thorough."""
    try:                                                     # 1) search, archived included
        res = call("GET", "/api/search", retries=0,
                   params={"q": DASHBOARD, "models": "dashboard", "archived": "true"})
        res = res["data"] if isinstance(res, dict) else res
        hit = pick([{**r, "model": "dashboard"} for r in res], "dashboard", DASHBOARD)
        if hit:
            return hit
    except requests.RequestException:
        pass
    try:                                                     # 2) the trash collection
        trash = call("GET", "/api/collection/trash", retries=0)
        items = call("GET", f"/api/collection/{trash['id']}/items", retries=0)
        items = items["data"] if isinstance(items, dict) else items
        hit = pick(items, "dashboard", DASHBOARD)
        if hit:
            return hit
    except (requests.RequestException, KeyError, TypeError):
        pass
    for i in range(1, 101):                                  # 3) look at ids one by one
        r = S.get(f"{MB}/api/dashboard/{i}", timeout=30)
        if r.status_code == 200 and r.json().get("name") == DASHBOARD:
            return {"id": i, "model": "dashboard", "name": DASHBOARD}
    return None


def sync_dashboard(coll, cards, active, trashed):
    """Keep ONE dashboard with a stable id (and so a stable link): reuse the existing one,
    restoring it from the trash if an earlier run left it there; create it only once.
    (Creating a new one can also fail when Metabase's own id counter is behind - seen as
    'Unique index or primary key violation' on REPORT_DASHBOARD - so reuse matters.)"""
    old = (pick(active, "dashboard", DASHBOARD) or pick(trashed, "dashboard", DASHBOARD)
           or find_dashboard_anywhere())
    if old:
        print(f"  reusing dashboard {old['id']}")
    if old:
        dash = call("PUT", f"/api/dashboard/{old['id']}",
                    json={"archived": False, "collection_id": coll, "description": DESCRIPTION})
    else:
        dash = call("POST", "/api/dashboard",
                    json={"name": DASHBOARD, "collection_id": coll, "description": DESCRIPTION})
    for it in active:                        # any duplicate dashboards from older runs
        if it["model"] == "dashboard" and it["id"] != dash["id"]:
            call("PUT", f"/api/dashboard/{it['id']}", json={"archived": True})
    dashcards = []
    for i, (card_id, q) in enumerate(cards, start=1):
        used = {t["name"] for t in q["tags"]}
        row, col = q["pos"]
        dashcards.append({
            "id": -i, "card_id": card_id, "row": row, "col": col,
            "size_x": q["size"][0], "size_y": q["size"][1],
            "parameter_mappings": [
                {"parameter_id": f["id"], "card_id": card_id,
                 "target": ["variable", ["template-tag", f["tag"]]]}
                for f in FILTERS if f["tag"] in used],
        })
    call("PUT", f"/api/dashboard/{dash['id']}", json={
        "parameters": [dashboard_parameter(f) for f in FILTERS],
        "dashcards": dashcards,
    })
    print(f"dashboard {dash['id']} {'updated' if old else 'created'} with {len(dashcards)} questions "
          f"and {len(FILTERS)} filters")
    return dash["id"]


def main():
    if not (EMAIL and PASSWORD and READER_PASSWORD):
        sys.exit("Set MB_ADMIN_EMAIL, MB_ADMIN_PASSWORD and MB_DB_READER_PASSWORD in .env first.")
    ensure_reader_role()
    wait_for_metabase()
    login()
    db_id = database_id()
    coll = collection_id()
    active, trashed = collection_items(coll), collection_items(coll, archived=True)
    cards = sync_cards(db_id, coll, active, trashed)
    dash_id = sync_dashboard(coll, cards, active, trashed)
    print(f"\nOPEN: http://localhost:3001/dashboard/{dash_id}#refresh=300  "
          f"(log in with {EMAIL}; the page refreshes every 5 minutes)")


if __name__ == "__main__":
    main()
