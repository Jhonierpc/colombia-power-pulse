# 0001 — Record architecture decisions

## Context

The pipeline will evolve across ingestion, storage, forecasting and publication.
A reader needs to know which constraints shaped the implementation.

## Decision

Keep numbered, English-language architecture decision records (ADRs) in
`docs/adr/`. Record the context, decision, consequences and alternatives.
When a decision changes, link the old record to its successor.

## Consequences

The reasoning travels with the code and can be reviewed in the same pull
request. Each architectural change adds a small documentation obligation.

## Alternatives considered

A single design document would make it harder to trace individual decisions.
Private project notes would leave repository readers without the rationale.
