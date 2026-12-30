# 0003 — Use XM Sinergox as the primary source

## Context

XM publishes Colombian electricity market prices through Sinergox and SIMEM.
On 2026-12-30 the national hourly price was available through 2026-12-27.
Sinergox returned history from 2000-01-01. SIMEM EC6945 returned no rows for
sample dates in 2005 and 2010 and intermittently timed out or returned HTTP 502.

## Decision

Use the public [Sinergox hourly endpoint](https://servapibi.xm.com.co/hourly)
for PrecBolsNaci, entity Sistema. Use SIMEM for settlement versions and
supplementary indicators such as MOI and MOS. Credit XM when publishing.

## Consequences

Sinergox returns 24 string values per day in COP/kWh and accepts up to 31 days
per request. It replaces corrected values without providing a version label.
Keep local observation history and use SIMEM's version fields for reconciliation.

## Alternatives considered

SIMEM alone would provide explicit settlement versions but leave historical
gaps. Combining both feeds as equal sources risks counting multiple versions
of the same hour.
