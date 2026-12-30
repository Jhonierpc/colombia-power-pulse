# 0004 — Immutable bronze and bitemporal silver

## Context

XM may revise previously published prices. A forecast backtest needs the value
available at each forecast cutoff, including later corrections only after they
were observed.

## Decision

Append the original JSON, request parameters, SHA-256 and UTC ingestion time
to bronze. Request one market day at a time and compare its hash with the
latest observation. Skip identical responses and retain changes, including a
return to an earlier value.

In silver, use Colombian market hour as event time and ingestion time as
knowledge time. Keep a new version only when the hourly value changes.
For a backtest, restrict ingestion time to the cutoff and select the latest
eligible version for each hour, entity and metric.

## Consequences

Rebuilding silver from bronze retains the full observed history. A backfill
records when the pipeline first saw the data. Earlier knowledge requires an
independent archive of historical releases. The spike assumes a single writer.

## Alternatives considered

Updating each hour in place would introduce look-ahead bias. Deduplicating
against every historical hash would lose reversals.
