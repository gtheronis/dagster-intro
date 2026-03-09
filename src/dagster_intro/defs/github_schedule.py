from dagster import AssetKey, AssetSelection, RunRequest, ScheduleDefinition, asset_sensor, define_asset_job

# dlt ingestion — runs on a fixed daily schedule
github_ingestion_job = define_asset_job(
    name="github_ingestion_job",
    selection=AssetSelection.keys(AssetKey(["raw_github", "issues"])),
)

github_daily_schedule = ScheduleDefinition(
    job=github_ingestion_job,
    cron_schedule="*/5 * * * *",  # every 5 minutes (testing) — change back to "0 6 * * *" for production
)

# dbt transformation — triggered when raw_github/issues is freshly materialized
github_dbt_job = define_asset_job(
    name="github_dbt_job",
    selection=AssetSelection.groups("github") - AssetSelection.keys(AssetKey(["raw_github", "issues"])),
)

@asset_sensor(asset_key=AssetKey(["raw_github", "issues"]), job=github_dbt_job)
def dbt_after_ingestion_sensor(_context, _asset_event):
    yield RunRequest()

