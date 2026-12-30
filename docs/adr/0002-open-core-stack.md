# 0002 — Open core stack

## Context

The daily batch must fit a USD 0–5 monthly budget. Hourly prices since 2000
and an estimated 50–70 million generation records fit a single-machine design.

## Decision

Use Python and uv, dlt for ingestion, Delta Lake for storage, DuckDB and dbt
for transformations and tests, and Dagster on GitHub Actions for orchestration.
Generate a static Evidence dashboard from dimensional marts. Keep the local
spike self-contained and evaluate low-cost object storage for production.

## Consequences

Local execution costs USD 0 in service fees. The estimated hosted cost is
USD 0–2 per month, subject to storage, hosting and runner quotas. Delta makes
the tables portable to a Microsoft Fabric variant in v2. Monitor the quotas
before enabling a schedule.

## Alternatives considered

A Spark cluster adds operations and cost at this scale. Fabric is deferred
until v2. Plain Parquet would require a separate mechanism for atomic updates.
