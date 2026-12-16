# KVStore Enterprise — Persistent Telemetry Storage, Rollups & Retention

## Database Schema (Migration `0009_telemetry_alerts`)

Dual SQLite (`0009_telemetry_alerts.sqlite.sql`) and PostgreSQL (`0009_telemetry_alerts.postgres.sql`) migrations define:

- `telemetry_series`: Normalized series catalog indexed by `(org_id, cluster_id, series_hash)`, capped by `MaxSeriesPerCluster` (2000 default) to protect database storage from cardinality explosions.
- `telemetry_batches`: Deduplication ledger keyed on `(org_id, cluster_id, batch_id)`.
- `telemetry_samples`: Raw ingested observations (`ts_ms`, `value`, `sample_count`, `sample_sum`, `min_val`, `max_val`, `buckets_json`).
- `telemetry_aggregates`: Precomputed buckets at `1m`, `5m`, `1h`, and `1d` resolutions with `avg_val`, `min_val`, `max_val`, `delta_val`, and `sample_count`.
- `telemetry_retention_policies`: Per-organization raw, rollup, and alert history retention windows.
- `telemetry_ingestion_state`: Last received sequence, sample count, and timestamp per sender.

## Reset-Safe Counter Rollup & Query Downsampling

```mermaid
flowchart TD
    Raw["telemetry_samples (Raw Observations)"] --> |"Reset-Safe Delta: cur >= prev ? (cur - prev) : cur"| M1["1m Bucket Rollup (on ingest + periodic)"]
    M1 --> M5["5m Rollup"]
    M5 --> H1["1h Rollup"]
    H1 --> D1["1d Rollup"]
    Query["GET /api/v2/telemetry/query"] --> |"span <= 2h"| Raw
    Query --> |"span <= 24h"| M1
    Query --> |"span <= 7d"| M5
    Query --> |"> 7d"| H1
    Query --> |"Missing Bucket Check"| Gap["Emit missing_intervals[] + status='partial'"]
```

- **Counter Reset Safety:** Monotonic counter deltas treat backward steps (`current < previous`) across process restarts as a reset and accumulate `current` cleanly instead of producing negative spikes.
- **Query Bounds:** `Query` clamps ranges to 30 days, limits responses to 25 series and 500 points per series via deterministic stride downsampling, enforces a 5-second timeout, and reports `missing_intervals` without synthesizing zeros.
- **Bounded Cleanup:** `RunTelemetryRetentionCleanup` deletes expired rows in bounded batches per run so large purges never lock SQLite or exhaust PostgreSQL WAL.
