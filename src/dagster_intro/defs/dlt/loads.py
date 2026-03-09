import os

import dlt
from dlt.sources.rest_api import rest_api_source
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth

REPO = "dlt-hub/dlt"
GITHUB_API = "https://api.github.com"

token = os.environ.get("GITHUB_TOKEN")

github_issues_source = rest_api_source(
    {
        "client": {
            "base_url": GITHUB_API,
            "auth": BearerTokenAuth(token) if token else None,
        },
        "resource_defaults": {
            "write_disposition": "merge",
            "primary_key": "id",
        },
        "resources": [
            {
                "name": "issues",
                "endpoint": {
                    "path": f"repos/{REPO}/issues",
                    "params": {
                        "state": "all",
                        "sort": "updated",
                        "direction": "asc",
                        "per_page": 100,
                        "since": {
                            "type": "incremental",
                            "cursor_path": "updated_at",
                            "initial_value": "2024-01-01T00:00:00Z",
                        },
                    },
                    "paginator": "header_link",
                },
            }
        ],
    }
)

github_issues_pipeline = dlt.pipeline(
    pipeline_name="github_rest_api",
    destination="postgres",
    dataset_name="raw_github",
)
