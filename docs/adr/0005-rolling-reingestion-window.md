# 0005 — Reingest a rolling window

## Context

XM publishes TX1, TX2, TXR and typically TXF around the tenth of the next
month. For October 2026, TXF appeared on November 10 and a later TX3 on
December 23. That revision arrived 53 days after the end of October.

## Decision

Reread 45 available days daily, ending on D−3 for market data and D−1 for
hydrology in Colombia. On the first of each month, extend the start to the
first day of the sixth preceding calendar month. This includes the six
previous months through the available cutoff. Read the undated catalogs once
per run. Split all dated reads into inclusive windows of at most 31 days.

The December 30 trial covered November 13–December 27 for market data and
November 15–December 29 for hydrology. A January 2000 sample confirmed
early coverage. A historical download shows only the current values.
It cannot establish how long ago an earlier value was revised. Keep the
45-day and six-month windows until repeated observations provide evidence
for a change.

## Consequences

The daily window covers 31 days plus the typical settlement lag. The monthly
pass catches the observed late revision. Track the interval between market
day and ingestion for revised days. Use a targeted backfill for older
corrections. A successful backfill checkpoint skips a window only when the
operator explicitly selects `--resume`.

## Alternatives considered

A watermark alone misses revisions. A 31-day window can miss early-month
prices at TXF. Replaying all history daily would increase API traffic.
