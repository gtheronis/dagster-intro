# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

---

# Learning Project: Dagster + dlt + dbt + Postgres

## Project Goal

A hands-on learning project combining several modern data stack tools for the first time.
Intended to be used as a reference/context for development with Claude Code.

---

## Commands

```bash
# Install dependencies
uv sync

# Start Postgres + pgAdmin (Docker)
docker compose up -d

# Run Dagster UI (use `dg`, not `dagster`)
dg dev
# Open http://localhost:3000

# dbt (DBT_PROFILES_DIR set via direnv — no --profiles-dir needed)
dbt run --project-dir dbt
dbt test --project-dir dbt
dbt compile --project-dir dbt
dbt docs generate --project-dir dbt --profiles-dir dbt  # required before re-running OM dbt agent

# OpenMetadata stack (separate from main docker-compose)
docker compose -f docker-compose.openmetadata.yml up -d
docker compose -f docker-compose.openmetadata.yml down
# UI: http://localhost:8585  login: admin@open-metadata.org / admin

# Run tests
python -m pytest tests/
python -m pytest tests/path/to/test_file.py::test_name
```

The project uses **`dg`** (dagster-dg-cli), the modern Dagster CLI — not the older `dagster` CLI.

direnv is configured — run `direnv allow` once after cloning. Copy `.env.example` to `.env` and fill in secrets.

---

## Stack

| Tool | Version / Notes | Experience Level |
|---|---|---|
| **Dagster** | 1.12.17, via `uv` | New |
| **dlt** | `dlt[postgres]>=1.6`; `dagster-dlt` integrated | New |
| **dbt** | `dbt-postgres>=1.8`; `dagster-dbt` integrated | Experienced |
| **Postgres** | Docker Compose on port 5432; db=`github_data`, user/pass via `.env` | Experienced |
| **pgAdmin** | Docker Compose on port 5050; login `admin@admin.com` / `admin` | — |
| **OpenMetadata** | 1.12.0, via `docker-compose.openmetadata.yml` | Some familiarity |

---

## Architecture

### Project Layout

```
src/dagster_intro/
├── definitions.py          # Entry point — merges auto-loaded defs + dlt/dbt resources
└── defs/
    ├── github_schedule.py  # ingestion job + schedule, dbt job + asset sensor
    ├── dbt/
    │   └── assets.py       # @dbt_assets — all dbt models as Dagster assets
    └── dlt/                # Component directory (has defs.yaml)
        ├── defs.yaml       # DltLoadCollectionComponent → raw_github/issues asset
        └── loads.py        # dlt REST API source + pipeline definition

dbt/
├── dbt_project.yml
├── profiles.yml            # Uses env_var() — credentials come from .env via direnv
└── models/
    ├── sources/            # source declarations (raw_github schema)
    ├── staging/            # Silver: stg_github__issues (view)
    └── marts/              # Gold: github_issue_stats (table)
```

### How Dagster Loads Definitions

`definitions.py` auto-discovers everything under `defs/` via `load_from_defs_folder`, then merges in shared resources:

```python
@definitions
def defs():
    loaded = load_from_defs_folder(path_within_project=Path(__file__).parent)
    return Definitions.merge(
        loaded,
        Definitions(resources={
            "dlt": DagsterDltResource(),
            "dbt": DbtCliResource(project_dir=..., profiles_dir=...),
        }),
    )
```

### Asset Lineage

```
GitHub API
  → dlt (raw_github/issues)          # Bronze — DltLoadCollectionComponent
    → dbt stg_github__issues         # Silver — view
      → dbt github_issue_stats       # Gold — table
```

All three assets are in the **`github`** group.

**Orchestration:**
- `github_ingestion_job` — targets `raw_github/issues`; runs via `github_ingestion_job_schedule` (currently `*/5 * * * *` for testing — revert to `0 6 * * *` in Phase 6)
- `github_dbt_job` — targets all `github` group assets except `raw_github/issues`; triggered by `dbt_after_ingestion_sensor` when `raw_github/issues` is freshly materialized

### Environment Variables (direnv)

| Variable | Purpose |
|---|---|
| `DAGSTER_HOME` | Persistent run history across `dg dev` sessions (`.dagster_home/`) |
| `DBT_PROFILES_DIR` | Points dbt CLI to `dbt/profiles.yml` |
| `DBT_PROJECT_DIR` | Points to `dbt/` project root |
| `GITHUB_TOKEN` | GitHub API auth — optional but avoids rate limits |
| `DBT_POSTGRES_PASSWORD` | Postgres password (default `dagster` for local Docker) |

---

## Build Sequence

### Phase 1 — Dagster basics ✓
### Phase 2 — dlt ingestion ✓
### Phase 3 — Wire dlt into Dagster ✓
### Phase 4 — dbt transforms ✓
- dbt project at `dbt/`; staging + marts models on top of `raw_github.issues`
- `@dbt_assets` with `DagsterDbtTranslator` assigns all models to the `github` group
- Passing `context` to `dbt.cli()` lets Dagster select only the requested models per run
- `github_ingestion_job` runs on schedule; `dbt_after_ingestion_sensor` triggers `github_dbt_job` reactively

### Phase 5 — OpenMetadata ✓
- Separate stack in `docker-compose.openmetadata.yml` — start with `docker compose -f docker-compose.openmetadata.yml up -d`
- Services: OM server (http://localhost:8585), Airflow-based ingestion (http://localhost:8080), Elasticsearch, own Postgres
- Login: `admin@open-metadata.org` / `admin`
- **Postgres connector** — catalogs `raw_github` and `analytics` schemas with table/column metadata
- **dbt connector** — adds column-level lineage (raw → staging → marts) and picks up descriptions from `schema.yml`
  - Artifacts mounted into ingestion container at `/opt/dbt/target/`; regenerate with `dbt docs generate --project-dir dbt --profiles-dir dbt`
  - dbt execution tags (from `config(tags=...)`) appear in OM automatically; `meta.tags` mapping to OM tags is unverified in 1.12
- **Dagster connector** — ingests jobs/runs as pipeline entities (http://host.docker.internal:3000); lineage to DB tables not automatic without OpenLineage
- **Profiler Agent** — populates row counts and sample data; requires `ANALYZE` on tables first for accurate row counts; table creation date always blank in Postgres
- `host.docker.internal` — macOS Docker Desktop DNS name for reaching host machine services from within containers
- OpenLineage (`dagster-openlineage`) would provide full end-to-end runtime lineage — noted for future exploration

### Phase 6 — Phase 4 recap and hardening ← *next*
- Switch `dbt run` → `dbt build --exclude test_type:unit`
- Revert ingestion schedule from `*/5 * * * *` back to `0 6 * * *`
- Add dbt generic tests to `schema.yml`
- Add more dbt models
- Review asset graph end-to-end

---

## Key Notes

### Component directories vs plain modules

`load_from_defs_folder` treats directories differently depending on whether they contain a `defs.yaml`:

- **Component directory** (has `defs.yaml`) — only the YAML is processed; sibling `.py` files are ignored for definition discovery.
- **Plain Python module** (no `defs.yaml`) — all module-level Dagster objects are auto-discovered.

**Rule:** Jobs, schedules, and sensors must live at the `defs/` level (or in a plain subpackage), never inside a component directory.

### Asset keys vs group names

dlt asset keys are built from `dataset_name + resource name` (e.g. `AssetKey(['raw_github', 'issues'])`). The `group_name` in `defs.yaml` sets the UI group label only — it does not affect the key. Use `AssetSelection.groups("github")` for group-based job selection, not a key glob like `"github/*"`.

### dbt group assignment

**Important:** Without `GithubDbtTranslator`, dbt assets default to groups `staging` and `marts`, breaking `AssetSelection.groups("github")` in the schedule and sensor. Always keep the translator.

`@dbt_assets` does not support a `group_name` parameter. Use a `DagsterDbtTranslator` subclass:

```python
class GithubDbtTranslator(DagsterDbtTranslator):
    def get_group_name(self, _dbt_resource_props):
        return "github"

@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=GithubDbtTranslator())
def github_dbt_assets(context, dbt: DbtCliResource):
    yield from dbt.cli(["run"], context=context).stream()
```
