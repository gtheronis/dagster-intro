"""
Standalone dlt pipeline: GitHub issues -> Postgres.

Run directly to test before wiring into Dagster (Phase 3):
    python scripts/github_pipeline_manual.py

Requires:
    - GITHUB_TOKEN env var (a personal access token)
    - Postgres running: docker compose up -d
"""

import os
from typing import Iterator

import dlt
import requests


REPO = "dlt-hub/dlt"
GITHUB_API = "https://api.github.com"


@dlt.resource(
    name="issues",
    write_disposition="merge",
    primary_key="id",
)
def github_issues(
    repo: str = REPO,
    updated_at: dlt.sources.incremental[str] = dlt.sources.incremental(
        "updated_at", initial_value="2024-01-01T00:00:00Z"
    ),
) -> Iterator[dict]:
    """Yields GitHub issues incrementally, tracking state via updated_at."""
    token = os.environ.get("GITHUB_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    page = 1
    while True:
        response = requests.get(
            f"{GITHUB_API}/repos/{repo}/issues",
            headers=headers,
            params={
                "state": "all",
                "sort": "updated",
                "direction": "asc",
                "since": updated_at.last_value,
                "per_page": 100,
                "page": page,
            },
        )
        response.raise_for_status()
        items = response.json()

        if not items:
            break

        yield items
        page += 1


@dlt.source
def github_source(repo: str = REPO) -> dlt.sources.DltResource:
    return github_issues(repo=repo)


if __name__ == "__main__":
    pipeline = dlt.pipeline(
        pipeline_name="github",
        destination="postgres",
        dataset_name="raw_github",
    )

    load_info = pipeline.run(github_source())
    print(load_info)
