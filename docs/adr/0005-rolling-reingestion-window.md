# 0005 — Reingest a rolling window

## Context

National prices arrive around D−3. XM publishes TX1, TX2, TXR and typically TXF
around the tenth of the next month. For October 2026, TXF appeared on
November 10 and a later TX3 appeared on December 23.

## Decision

For v1, reread 45 available days daily, ending on D−3 in Colombia. Reprocess
the previous six complete calendar months monthly. Use the same loader for
backfills, splitting requests into at most 31 days. The spike uses three days
to limit requests while testing overlaps.

## Consequences

The daily window covers a full 31-day month plus the typical settlement lag.
The monthly pass catches the observed late revision and gives several extra
months of coverage. Older revisions require a targeted backfill. Track the
age of corrections and adjust the window as evidence accumulates.

## Alternatives considered

A watermark alone misses revisions. A 31-day window can miss early-month
prices at TXF. Replaying all history daily would increase API traffic.
