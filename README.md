# Project 13 — Makkah Religious Tourism Flows & Last-Mile Transit

An end-to-end data engineering pipeline that compares **official Umrah demand**
with the **live scheduled capacity and punctuality of Makkah Bus routes 7A and 7B**
connecting the Al-Haramain train station (stop `Makkah Bus:7-77`) to Shubaikah and
the Clock Towers, with Wikipedia readership as a global interest index.

Everything runs with one command in Docker, using only free and open-source tools.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Makkah Bus ETA API<br/>every 15 min]
        O[OpenSky Network API<br/>every 15 min]
        F[adsb.fi open data API<br/>every 15 min]
        B[Wikimedia Pageviews API<br/>checked hourly]
        C[Official Umrah files<br/>Ministry of Hajj + GASTAT]
    end
    subgraph Docker
        A --> BC[bus_collector]
        O --> OC[opensky_collector]
        F --> FC[adsbfi_collector]
        B --> WC[wiki_collector]
        C --> SP[static_stream<br/>WebSocket producer] --> SC[static_consumer]
        BC & OC & FC & WC & SC --> V{validation<br/>schemas}
        V -->|valid| DB[(PostgreSQL<br/>bronze / silver / gold / ops)]
        V -->|refused| RJ[ops.rejected_record]
        QC[quality_checks<br/>hourly] --> DB
        DB --> MB[Metabase dashboard<br/>localhost:3001]
    end
```

| Layer | Content |
|---|---|
| **bronze** | every raw response exactly as received (JSONB), for audit and replay |
| **silver** | cleaned, typed, de-duplicated dimensions and facts (11 tables, 10 foreign keys; 13 in the whole database) |
| **gold** | analysis views read by the dashboard |
| **ops** | run log, refused records, data quality results |

ER diagram: [`docs/er_diagram.png`](docs/er_diagram.png)

## Quick start

```bash
cp .env.example .env          # Windows: copy .env.example .env  — then fill in the values
docker compose up -d --build  # first build downloads Python packages (can take a while)
docker compose ps -a          # every service Up; calendar_setup and metabase_setup Exited (0)
```

Dashboard: <http://localhost:3001> (login from `MB_ADMIN_EMAIL` / `MB_ADMIN_PASSWORD`).

## Services

| Service | What it does | Schedule |
|---|---|---|
| `db` | PostgreSQL 16; schema created from `db/init` on first start | always on |
| `calendar_setup` | fills Hijri dates (Umm al-Qura) in `dim_date` | once |
| `bus_collector` | Makkah Bus ETA → JSON file → Bronze → validation → Silver | every 15 min |
| `opensky_collector` | OpenSky aircraft states over Western KSA + a UAE control box → Bronze → Silver | every 15 min |
| `adsbfi_collector` | adsb.fi aircraft within 100 NM of Jeddah + a Dubai control area (2nd, independent ADS-B network) → Bronze → Silver | every 15 min |
| `wiki_collector` | Wikimedia Pageviews (canonical + redirect titles) → Bronze → Silver | hourly check, new day once published |
| `static_stream` | WebSocket producer streaming the official files (Ministry CSVs + GASTAT workbooks) packaged **inside** its image | on connection, 1 record / 5 s |
| `static_consumer` | WebSocket consumer → Bronze → validation → Silver | stream every 24 h |
| `quality_checks` | 24 data quality checks → `ops.quality_check_result` | hourly |
| `metabase` | BI dashboard, 10 cards, 4 filters, read-only DB login | always on |
| `metabase_setup` | builds the dashboard through the Metabase API | once (re-runnable) |
| `tests` / `backup` / `restore` | on demand, see below | manual |

## Data sources

| Source | Data | Update | Our rate | Main provenance issues |
|---|---|---|---|---|
| Makkah Bus ETA (makkahtransit.sa, undocumented internal API) | scheduled + GPS departures at stop 7-77, routes 7A/7B | live | 1 request / 15 min | 4 time formats; loop routes repeat trip ids; GPS only on buses already on the road; non-unique stop names |
| Wikimedia Pageviews REST API | daily human views of 8 articles (ar/en/fr), since 1 Oct 2015 (start of Hijri 1437) | daily | 1 check / hour, requests only when a new day exists | redirects and renames split views; no time zone; zero days omitted |
| open.data.gov.sa — Ministry of Hajj and Umrah | Umrah entries per Hijri month, 1445-12 to 1447-09 | yearly | static, streamed via WebSocket | portal blocked outside KSA; header variants; numbers as text; rows from previous year; portal period metadata wrong |
| GASTAT Umrah statistics (stats.gov.sa, XLS of every bulletin) | 2016-2021 annual bulletins: external performers per Hijri month (1438-1442, source cited: Ministry of Hajj and Umrah) and internal performers of the Makkah region (survey, 1437-1442); 2022-2023 annual and 2024 Q1 – 2026 Q1 quarterly: external and internal (Makkah) per Gregorian month, entry type shares (air/land/sea) | yearly, then quarterly from 2024 | static, streamed via WebSocket | the publication changed format three times (Hijri survey → Hijri bulletin → Gregorian annual → Gregorian quarterly); table numbers and title rows move; month columns reversed in some years (checked: the 12 months must add up to the printed total); survey estimates published with decimals; label spellings vary (جوا/جوي); 2025 Q4 counts derived from shares (fractional people); a different definition from the Ministry series (Ministry entries ≈ 60–76 % of GASTAT external performers) |
| OpenSky Network REST API (/states/all) | aircraft state vectors, Western KSA box + UAE control box | live (10 s resolution anonymous) | 2 requests / 15 min = 192 of 400 daily credits | volunteer receivers: near-zero coverage over Western KSA (nearest aircraft 953 km from JED in Phase 0) while the control box is covered; every empty snapshot is stored as evidence |
| adsb.fi open data API (opendata.adsb.fi, v3 lat/lon/dist) — data: [adsb.fi](https://adsb.fi) | aircraft within 100 NM of Jeddah airport + Dubai control area | live | 2 requests / 15 min (limit 1 request/s), personal non-commercial use, must cite adsb.fi | an independent volunteer network: also 0 aircraft around Jeddah while Dubai shows dozens, so the gap is regional (no receivers), not an OpenSky defect; units differ from OpenSky (feet, knots) and are converted; non-ICAO "~" addresses |

## Commands

```bash
docker compose logs -f bus_collector          # follow one service
docker compose run --rm tests                 # unit tests
docker compose run --rm backup                # backups/p13_<UTC time>.dump
docker compose run --rm -e FILE=p13_xxx.dump restore
docker compose up metabase_setup              # rebuild the dashboard
docker compose down                           # stop (data kept)
```

## Repository layout

```
collectors/   bus_eta_collector.py, opensky_collector.py, adsbfi_collector.py   live collectors
etl/          umrah_monthly.py, gastat_umrah.py, wiki_pageviews.py, load_bus_eta_files.py, fill_hijri_calendar.py
streaming/    umrah_ws_producer.py, umrah_ws_consumer.py   (WebSocket)
validation/   schemas.py                      Pydantic validation schemas
quality/      run_checks.py                   24 data quality checks
db/           init/ (schema, seed)  transform/ (Bronze→Silver SQL)  gold/ (views)  migrations/
dashboard/    setup_metabase.py               dashboard as code
tests/        unit tests + fixtures
data/raw/     official files as downloaded: Ministry CSV/XLSX, gastat/ workbooks (data/bronze is local only, not in git)
docs/         ER diagram
```

## Known limitations

- Bus delay = last GPS estimate seen 0–15 min before arrival, measured on buses returning to the station.
- Seats per bus are a range (85 regular / 125 articulated); the type used on 7A/7B is not published.
- Expected demand is national Umrah entries for the same Hijri month of an earlier year, not riders of these routes.
- Live aircraft data cannot measure arrivals over Western KSA (receiver coverage gap, measured every 15 min on two independent networks, OpenSky and adsb.fi); arrivals by air are therefore estimated from official GASTAT figures (external performers × air share of the quarter).
- GASTAT entry shares are quarterly (yearly in 2023, absent in 2022), so the monthly air estimate assumes the same share for every month of the period.
- The official series has one gap: Hijri 1443 up to December 2021 (the bulletins switched from Hijri to Gregorian months); GASTAT external figures before 2022 have no Dhu al-Hijjah column (Umrah visas pause for Hajj).
- Wikipedia views correlate weakly with Umrah entries (r ≈ 0.13), mainly because Wikipedia traffic is falling while Umrah grows.
- Collection depends on the host being online; gaps are logged and reported by `bus_collection_gaps_24h`.

## Team

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for how the team works and records contributions.
