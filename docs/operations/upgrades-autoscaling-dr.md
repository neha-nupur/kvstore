# Rolling Upgrades, Autoscaling & Multi-Region Disaster Recovery

## Zero-Downtime Rolling Upgrades (`/api/v2/orgs/{orgId}/clusters/{clusterId}/upgrades`)

- **Preconditions:** Validates live Raft quorum via `dataplane.Aggregator` and requires at least one verified backup (`BackupRepository.GetBackupObservability`).
- **Serial Upgrade Order:** Learners first → Follower voters strictly one by one → Current leader last after voluntary leadership transfer (`TransferLeadership`).
- Supports pause, resume, step-by-step execution, cancel, and pre-upgrade backup rollback workflows.

## Raft-Aware Autoscaling (`/api/v2/orgs/{orgId}/clusters/{clusterId}/autoscaling/*`)

- Combines Data Plane replication lag, quorum status, and Phase 11 OLS forecasts under configured `min_nodes`/`max_nodes`, cooldown, and hysteresis bounds.
- Scale-out maps to `add_learner -> promote`; scale-in requires `lag == 0` and healthy quorum and maps to `drain -> remove_member` (voters are never scaled down on CPU alone).
- Returns `unavailable` when telemetry/forecast evidence confidence is below threshold (`< 0.4`).

## Multi-Region Placement & Disaster Recovery

- Distinguishes single-region Raft consensus groups (`internal/raft`) from independent regional clusters connected by async backups/DR replication (`regions.replication_mode`).
- **Global Placement Scheduler:** Evaluates failure domains (`required_az_spread`), replication factor, region health, latency targets, and locality rules.
- **Disaster Recovery:** Integrates Phase 7 backup observability & restore verification (`VerifyDRPlan`), measuring real `RPO` and `RTO` without modifying source-region backups.
- **CLI Automation (`cmd/kvctl`):** Supports `infra`, `upgrade`, `autoscale`, `placement`, and `dr` with `-api-key`/`-token`, `-json`, and mandatory `-yes` confirmation on disruptive operations.
