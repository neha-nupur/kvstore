# Operations Guide — Telemetry Retention & Cardinality

## Organization Retention Policies

Each organization maintains retention settings in `telemetry_retention_policies`:

| Window | Default Retention | Purpose |
|---|---|---|
| Raw Samples (`raw_retention_hours`) | `48` hours | High-granularity debugging & short-window queries |
| `1m` Rollups (`rollup_1m_days`) | `14` days | Medium-term incident analysis |
| `5m` Rollups (`rollup_5m_days`) | `30` days | Weekly performance trends |
| `1h` Rollups (`rollup_1h_days`) | `90` days | Quarterly capacity review |
| `1d` Rollups (`rollup_1d_days`) | `365` days | Annual baseline comparison |
| Alert History (`alert_history_days`) | `90` days | Audit & incident transition history |

Updates via `PUT /api/v2/telemetry/retention` (requires `telemetry:manage`) are recorded in the organization audit log.

## Automated Background Cleanup

`kvcontrol` executes `RunRetentionCleanupAll` on a 10-minute background ticker (`internal/controlplane/telemetry/service.go`) deleting expired rows in bounded batches (500 rows per table pass) so cleanup does not stall interactive requests.

## Cardinality Guardrails

`telemetry_series` is capped at `MaxSeriesPerCluster` (`2000` by default). Rejecting excess series returns HTTP `429 cardinality_exceeded` to the shipper so unbounded label growth cannot exhaust database disk.
