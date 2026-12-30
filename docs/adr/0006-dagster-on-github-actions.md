# 0006 — Run Dagster on GitHub Actions

## Context

A daily batch needs dependency tracking and quality gates. A hosted runner
starts with an empty filesystem and has no persistent Dagster instance.

## Decision

Run the Dagster job on demand and defer the schedule until durable storage is
available. Check bronze hashes, run dbt build with dagster-dbt, then publish
silver using delta-rs. Keep the local Dagster UI for development. In v1,
persist the lake and a separate run log with timestamps, status, counts and
freshness outside the runner.

## Consequences

The spike used dbt-duckdb 1.12.0 and DuckDB 1.5.6. An external model with
`format: delta` failed with `Copy Function with name delta does not exist`.
Loading the Delta extension and retrying COPY produced the same error.
Reading bronze with `delta_scan` worked. The tested DuckDB table was exported
to Delta in one overwrite transaction with deltalake 1.7.0. The snapshot
includes all observed versions. Full rebuilds will need review at larger volumes.

The manual workflow retains both tables as a short-lived artifact. A fresh
runner cannot recover the previous run's observations from its local disk.

## Alternatives considered

A persistent Dagster server would add hosting and maintenance costs. A custom
dbt materialization would couple publication to adapter internals. A plain
cron script would lose asset lineage and integrated quality checks.
