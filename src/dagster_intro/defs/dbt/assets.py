from pathlib import Path

from dagster import AssetExecutionContext
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

dbt_project = DbtProject(
    project_dir=Path(__file__).parent.parent.parent.parent.parent / "dbt",
    profiles_dir=Path(__file__).parent.parent.parent.parent.parent / "dbt",
)
dbt_project.prepare_if_dev()


class GithubDbtTranslator(DagsterDbtTranslator):
    def get_group_name(self, _dbt_resource_props):
        return "github"


@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=GithubDbtTranslator())
def github_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["run"], context=context).stream()
