# 0006 — Run Dagster on GitHub Actions

## Context

A daily batch needs dependency tracking and quality gates. A hosted runner
starts with an empty filesystem and has no persistent Dagster instance.

## Decision

Run the Dagster job on demand and defer the schedule until durable storage is
available. Check bronze hashes, compile dbt models and tests once per run, then
execute the compiled SQL on each DuckDB batch before publishing silver
using delta-rs. Keep the local Dagster UI for development. In v1,
persist the lake and a separate run log with timestamps, status, counts and
freshness outside the runner.

## Consequences

The spike used dbt-duckdb 1.12.0 and DuckDB 1.5.6. An external model with
`format: delta` failed with `Copy Function with name delta does not exist`.
Loading the Delta extension and retrying COPY produced the same error.
Reading bronze with `delta_scan` worked. The tested DuckDB table was exported
to Delta in one overwrite transaction with deltalake 1.7.0. The snapshot
includes all observed versions. Full rebuilds will need review at larger volumes.

The spike retained both tables as a short-lived artifact. The daily workflow
now persists the lake and run log in R2 (ADR 0007). Each metric and entity
has a Dagster asset and freshness check. The local DuckDB database holds
only the current batch.

## Alternatives considered

A persistent Dagster server would add hosting and maintenance costs. A custom
dbt materialization would couple publication to adapter internals. A plain
cron script would lose asset lineage and integrated quality checks.
