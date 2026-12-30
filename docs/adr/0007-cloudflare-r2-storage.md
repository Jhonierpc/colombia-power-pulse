# 0007 — Store Delta tables in Cloudflare R2

## Context

GitHub Actions runners start with an empty disk. Bronze observations, silver
revisions and backfill checkpoints must survive runner replacement. The project
has a USD 0–5 monthly budget and serves public data.

## Decision

Use one R2 Standard bucket with separate prefixes for bronze, silver and
audit. Use local files under `data/` when credentials are absent. Actions
requires all four R2 secrets. The service account needs bucket-scoped read
and write access. The pipeline uses the S3 endpoint, region `auto` and
`AWS_S3_CONDITIONAL_PUT=etag` with delta-rs 1.7.0.

An object store has no atomic filesystem rename. A copy followed by a delete
can race another writer. Use conditional creation of Delta log entries.
R2 evaluates `If-None-Match: *` atomically against the destination key.
A competing write to the same key fails with HTTP 412. Leave unsafe rename
disabled. Conditional writes protect individual commits. The read, compare,
append and publish sequence spans several commits and requires a single
writer. Actions serializes daily runs. Pause the schedule during manual
backfills and avoid concurrent local writers.

## Consequences

A failed silver merge leaves bronze available for replay. A successful audit
record checkpoints the completed window. A retry merges by observation key
and ingestion time. The runner keeps a disposable DuckDB staging database.

The [R2 Standard free tier](https://developers.cloudflare.com/r2/pricing/)
includes 10 GB-month, one million Class A operations and ten million
Class B operations each month. Internet egress is free. Count Delta logs,
checkpoints and obsolete files toward storage. The target is USD 0 per month
within these allowances. Review usage during the historical load.

## Alternatives considered

Runner artifacts expire and cannot provide a durable checkpoint. A managed
lakehouse would add recurring cost and operational dependencies.

## References

- [R2 S3 API and conditional writes](https://developers.cloudflare.com/r2/api/s3/api/)
- [S3 conditional PUT configuration](https://docs.rs/object_store/latest/object_store/aws/enum.S3ConditionalPut.html)
