# Team workflow

The course requires that every member is actively involved in designing, coding,
testing, integrating and documenting, with **verifiable contributions**, and that
every member can answer questions about **any** part of the system.

## How we record contributions

1. Every change goes through Git under the author's own GitHub account.
2. Work on a branch named after the task, open a Pull Request, and ask another
   member to review it before merging. The review itself is a recorded contribution.
3. Commit messages say what changed and why, e.g.
   `quality: add check for empty Wikipedia days`.
4. The task log in the report is built from the Git history and the Pull Requests.
   It must describe what each person really did.

## Before a commit

```bash
docker compose run --rm tests        # all tests must pass
```

Never commit `.env`, `backups/` or `data/bronze/` (they are in `.gitignore`).

## Owning a module

Each member leads one module and reviews another member's module, so everyone
knows at least two parts in depth and has read the rest:

| Member | Module | Main files |
|---|---|---|
| Lama | Repository, Docker setup, validation schemas, quality checks, OpenSky live collector | `docker-compose.yml`, `Dockerfile`, `validation/`, `quality/`, `collectors/opensky_collector.py`, `README.md` |
| Maryam | Live Makkah Bus collection, Bronze→Silver transform, Gold views, dashboard | `collectors/bus_eta_collector.py`, `etl/load_bus_eta_files.py`, `db/transform/`, `db/gold/` (4 views), `dashboard/` |
| Arwa | Official Umrah data (Ministry + GASTAT 2016-2026), Hijri calendar, WebSocket stream, seed data | `data/raw/`, `etl/umrah_monthly.py`, `etl/gastat_umrah.py`, `streaming/`, `db/init/02_seed.sql` |
| Razan | Database schema, ER diagram, migrations, Wikipedia pageviews | `db/init/01_schema.sql`, `db/migrations/`, `docs/`, `etl/wiki_pageviews.py` |

The code was developed and run on one shared team machine; each member then
uploaded, reviewed and documented her module from her own account.
