"""Daily XM assets and per-entity freshness checks."""

from datetime import timedelta

import dagster as dg

from power_pulse.ingestion import METRICS
from power_pulse.pipeline import Lake, daily_window, ingest, today
from power_pulse.silver import compile_models


@dg.resource
def lake(_context):
    return Lake.configured()


@dg.resource
def models(_context):
    return compile_models()


def metric_asset(metric):
    @dg.asset(key=["silver", metric.key], required_resource_keys={"lake", "models"})
    def load(context: dg.AssetExecutionContext):
        start, end = daily_window(metric, today())
        runs = ingest(
            context.resources.lake, metric, start, end, context.resources.models
        )
        latest = runs[-1]["latest_day"]
        return dg.MaterializeResult(
            metadata={"start": str(start), "end": str(end), "latest_day": str(latest)}
        )

    return load


def freshness_check(metric, asset):
    @dg.asset_check(asset=asset, name="freshness", required_resource_keys={"lake"})
    def freshness(context: dg.AssetCheckExecutionContext):
        expected = today() - timedelta(days=metric.lag)
        runs = context.resources.lake.read(
            "audit/runs",
            [
                ("metric", "=", metric.name),
                ("entity", "=", metric.entity),
                ("status", "=", "success"),
            ],
        )
        latest = max((row["latest_day"] for row in runs), default=None)
        return dg.AssetCheckResult(
            passed=latest is not None and latest >= expected,
            metadata={"expected": str(expected), "latest": str(latest)},
        )

    return freshness


assets = [metric_asset(metric) for metric in METRICS]
defs = dg.Definitions(
    assets=assets,
    asset_checks=[
        freshness_check(metric, asset)
        for metric, asset in zip(METRICS, assets, strict=True)
    ],
    resources={"lake": lake, "models": models},
    jobs=[dg.define_asset_job("daily_xm", executor_def=dg.in_process_executor)],
)
