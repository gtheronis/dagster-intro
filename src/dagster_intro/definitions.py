from pathlib import Path

from dagster import Definitions, definitions, load_from_defs_folder
from dagster_dbt import DbtCliResource
from dagster_dlt import DagsterDltResource

_dbt_dir = Path(__file__).parent.parent.parent / "dbt"


@definitions
def defs():
    loaded = load_from_defs_folder(path_within_project=Path(__file__).parent)
    return Definitions.merge(
        loaded,
        Definitions(
            resources={
                "dlt": DagsterDltResource(),
                "dbt": DbtCliResource(
                    project_dir=str(_dbt_dir),
                    profiles_dir=str(_dbt_dir),
                ),
            }
        ),
    )
