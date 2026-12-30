# 0004 — Immutable bronze and bitemporal silver

## Context

XM may revise previously published prices. A forecast backtest needs the value
available at each forecast cutoff, including later corrections only after they
were observed.

## Decision

Request up to 31 days and group XM items by market day. Append each day's
untransformed items and response metadata as JSON, the original request,
SHA-256 and UTC ingestion time to bronze. Compare a second hash of sorted
items with the latest observation for that day. This excludes request dates
and row order. Retain changes, including a return to an earlier value.

In silver, use the Colombian market day and optional hour as event time and
ingestion time as knowledge time. Merge on the observation key and ingestion
time. Publish only changed values and mark removed entities explicitly.
For a backtest, restrict ingestion time to the cutoff and select the latest
eligible version for each hour, entity and metric.

## Consequences

Rebuilding silver from bronze retains the full observed history. A backfill
records when the pipeline first saw the data. Earlier knowledge requires an
independent archive of historical releases. The pipeline assumes a single writer (ADR 0007).

## Alternatives considered

Updating each hour in place would introduce look-ahead bias. Deduplicating
against every historical hash would lose reversals.
