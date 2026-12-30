"""Run the local price pipeline from the repository root."""

import hashlib
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets
from deltalake import DeltaTable

from power_pulse.ingestion import BRONZE, ingest
from power_pulse.silver import publish

project = DbtProject(project_dir=Path.cwd(), profiles_dir=Path.cwd())
project.preparer.prepare(project)


@dg.asset(key=["bronze", "prices"])
def raw_prices() -> dg.MaterializeResult:
    end = datetime.now(ZoneInfo("America/Bogota")).date() - timedelta(days=3)
    start = end - timedelta(days=2)
    count = ingest(start, end)
    return dg.MaterializeResult(
        metadata={"start": str(start), "end": str(end), "new_responses": count}
    )


@dg.asset_check(asset=raw_prices, blocking=True)
def verify_responses() -> dg.AssetCheckResult:
    rows = DeltaTable(str(BRONZE)).to_pyarrow_table(
        columns=["response_json", "sha256"], engine="datafusion"
    )
    valid = all(
        hashlib.sha256(row["response_json"].encode()).hexdigest() == row["sha256"]
        for row in rows.to_pylist()
    )
    return dg.AssetCheckResult(passed=rows.num_rows > 0 and valid)


@dbt_assets(manifest=project.manifest_path)
def price_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dg.asset(key=["silver", "prices"], deps=[price_models])
def silver_prices() -> dg.MaterializeResult:
    return dg.MaterializeResult(metadata={"rows": publish()})


defs = dg.Definitions(
    assets=[raw_prices, price_models, silver_prices],
    asset_checks=[verify_responses],
    resources={"dbt": DbtCliResource(project_dir=project)},
    jobs=[dg.define_asset_job("daily_prices", executor_def=dg.in_process_executor)],
)
