# dagster_intro

A learning project combining Dagster, dlt, dbt, and Postgres into a working data pipeline ingesting GitHub data.

## Pipeline overview

```
GitHub API → dlt (raw_github.issues) → dbt staging → dbt marts
```

Orchestrated by Dagster: dlt runs on a daily schedule, dbt is triggered reactively via an asset sensor when fresh data arrives.

## Getting started

### Prerequisites

- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- [direnv](https://direnv.net/)
- Docker

### Setup

```bash
# Install dependencies
uv sync

# Allow direnv (sets DAGSTER_HOME, DBT_PROFILES_DIR, loads .env)
direnv allow

# Copy secrets template and fill in values
cp .env.example .env

# Start Postgres + pgAdmin
docker compose up -d

# Start Dagster
dg dev
```

Open http://localhost:3000. Enable the schedule (`github_ingestion_job`) and sensor (`dbt_after_ingestion_sensor`) in the UI to activate the pipeline.

### Services

| Service | URL | Credentials |
| --- | --- | --- |
| Dagster UI | http://localhost:3000 | — |
| pgAdmin | http://localhost:5050 | `admin@admin.com` / `admin` |
| Postgres | `localhost:5432` | `dagster` / see `.env` |

## Build sequence

| Phase | Status |
| --- | --- |
| 1 — Dagster basics | ✓ |
| 2 — dlt ingestion | ✓ |
| 3 — Wire dlt into Dagster | ✓ |
| 4 — dbt transforms | ✓ |
| 5 — OpenMetadata | in progress |
| 6 — Phase 4 recap and hardening | pending |
