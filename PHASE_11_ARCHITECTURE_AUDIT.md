# KVStore Enterprise — Phase 11 Architecture Audit

- **Phase:** 11 — Federated Intelligence, Distributed Anomaly Detection & Root Cause Analysis
- **Branch:** `development`
- **Verified Baseline HEAD:** `ca6d6eab48565866b943cf9d9ecc8dcd35fa86db`
- **Repository:** `https://github.com/neha-nupur/kvstore.git` (upstream: `https://github.com/aditi-0901/kvstore.git`)

---

## 1. Executive Summary

KVStore Enterprise currently has a split observability and intelligence footprint:

1. **Data Plane (`internal/ai/`, `internal/metrics/`, `internal/telemetry/`, `internal/httpapi/`)** provides node-local metrics collection, an async telemetry `Shipper`, and an in-memory single-node `ai.Engine` (dual-EWMA anomaly detection, 120-point Pearson correlation, 10-point OLS forecast, leader transfer advisor, auto-tuner advisory values, regex + optional LLM NL query planner, and SSE broadcast).
2. **Control Plane (`internal/controlplane/telemetry/`, `dataplane/`, `sharding/`, `cluster/`, `backup/`, `migrations/sql/0009_*`)** persists multi-tenant raw/aggregated telemetry (`1m`, `5m`, `1h`, `1d`), batch deduplication, cardinality bounds, alert lifecycle (`alert_rules`, `alerts`, `alert_history`), cluster operations, shard migrations, and backup catalogs across both SQLite and PostgreSQL.
3. **Frontend (`web/src/`)** renders live views for `/monitoring`, `/alerts`, `/clusters`, `/nodes`, `/shards`, `/backups`, and `/data`, while `/analytics` and `/assistant` remain `PlaceholderPage` stubs marked `Phase 8`.

To realize Phase 11 without duplicating Phase 10, the Control Plane needs a persistent, tenant-isolated **Federated Intelligence Plane** (`internal/controlplane/intelligence/`) backed by migration `0010`, reading persisted multi-node/multi-shard telemetry, alert transitions, cluster operations, shard topology/migrations, backup records, and Data Plane status observations—while keeping `kvnode` / `kvgateway` completely independent of Control Plane availability.

---

## 2. Layer-by-Layer Audit

### 2.1 Data Plane (`internal/raft`, `internal/storage`, `internal/mvcc`, `internal/shard`, `internal/backup`, `internal/telemetry`)

| Capability | Existing Implementation | Reusable Signals for Phase 11 | Gaps / Constraints |
|---|---|---|---|
| **Raft Consensus & WAL** | `internal/raft`: `Node.StatusSnapshot()`, `Storage.TelemetryStats()`, `SnapshotCatalog()` | `raft_term`, `raft_is_leader`, `raft_has_leader`, `raft_commit_index`, `raft_applied_index`, `raft_commit_to_apply_lag`, `raft_log_lag`, `raft_replication_max_lag`, `raft_voters_count`, `raft_learners_count`, `raft_wal_failures_total`, `raft_elections_total`, `raft_leader_changes_total`, `raft_snapshots_total`, `raft_wal_compactions_total`, `raft_wal_bytes`, `raft_snapshot_last_duration_ms`, plus per-follower `ReplicationProgress` (`MatchIndex`, `NextIndex`) | Node-local only unless shipped via `telemetry.Shipper` or observed via `/api/v1/status`; follower nodes do not publish peer replication map |
| **Storage, MVCC & 2PC** | `internal/storage/engine.go`, `internal/mvcc/store.go` | `storage_keys_total`, `storage_live_keys`, `storage_tombstone_keys`, `storage_expired_pending_keys`, `storage_value_bytes`, `mvcc_versions_retained`, `mvcc_gc_collected_total`, `txn_pending_intents`, `txn_applied_count`, plus `op_latency_ms`, `ops_total`, `ops_errors_total` | `ops_*` latency/errors are node-level; transaction conflict counts are not exported as a standalone Prometheus counter |
| **Sharding & Migrations** | `internal/shard/topology.go`, `internal/controlplane/sharding/` | `ShardDescriptor` (`ID`, `ClusterID`, `RaftGroup`, `State`, `OwnerEpoch`, `LeaderNodeID`), Control Plane `shard_migrations` (`phase`, `state`, `source_cluster`, `target_cluster`, timestamps, failure reasons) | `kvnode` storage telemetry tags `shard_id`, while live routing topology versions live in Control Plane & `kvgateway` |
| **Backup & Restore** | `internal/backup/engine.go`, `internal/controlplane/backup/` | `backup_failure_total`, `backup_success_total`, `backup_last_duration_ms`, `backup_last_bytes`, Control Plane `backups` and `restore_jobs` tables | Historical backup failures are stored cleanly in CP DB even if Data Plane metrics restart |
| **Telemetry Transport** | `internal/telemetry/protocol.go`, `shipper.go` | `telemetry.v1` envelope, bounded queue (`64`), `4 MiB` disk spool, `MaxBatchSamples=500`, `MaxSeriesPerCluster=2000`, `MaxClockSkew=5m`, label allowlist (`shard`, `node_id`, `role`, `group`, `op`, `status`, `route`, `kind`) | Shipper is optional via flags (`-telemetry-endpoint`); partial or disconnected nodes create real telemetry gaps that intelligence must surface honestly |

### 2.2 Gateway (`cmd/kvgateway`)

- **Reusable signals:** `gateway_kv_requests_total`, `gateway_kv_latency_ms`, `gateway_xtxn_total`, `gateway_xtxn_committed_total`, `gateway_xtxn_aborted_total`, `gateway_xtxn_latency_ms`, `gateway_routing_errors_total`, `gateway_stale_topology_rejects_total`, `gateway_fenced_writes_rejected_total`, `gateway_idempotency_conflicts_total`, `gateway_duplicate_write_hits_total`, `gateway_shards_total`, `gateway_shards_available`, `gateway_shards_stale`, `gateway_xtxn_pending`.
- **Verified gap (must not fabricate):** `cmd/kvgateway` records **aggregate** latency histograms (`gateway_kv_latency_ms`, `gateway_xtxn_latency_ms`) and aggregate error counters rather than per-shard gateway latency/error series. Per-shard load and latency must be sourced from per-shard `kvnode` `sender_id`/`shard_id` telemetry where present, while explicitly documenting per-shard gateway routing latency as an unavailable signal until per-shard gateway labels are emitted.

### 2.3 Node-Local Intelligence (`internal/ai/`)

- **Existing capabilities:**
  - `AnomalyDetector`: single-node dual-EWMA detector with 120-sample in-memory history (`slowAlpha=0.05`, `fastAlpha=0.3`, `warmup=20`).
  - `CorrelatedSeries`: in-memory Pearson correlation (`minCorrelationSamples=8`) across metrics on the same node only.
  - `Forecast`: simple OLS regression (`minForecastSamples=10`) with no confidence bounds, no disk persistence, and tick-only units (`HorizonTicks`).
  - `LeaderAdvisor` / `AutoTuner`: single-node advisory structs (`nodeObs` via peer `/api/v1/status` polling).
  - `NLQueryEngine`: regex parser for `help`, `key_count`, `status`, `leader`, `anomalies`, `recommend`, `forecast`, `get`, `set`, `delete`, plus optional `AnthropicBackend`/`OpenAICompatBackend` JSON execution plans (`get`, `put`, `delete`, `status`, `keycount`).
- **Architectural weaknesses for enterprise federation:**
  1. **Ephemeral & single-node scoped:** lost on restart; cannot correlate Node A leader changes with Node B replication lag, Gateway routing errors, Backup failures, or Shard migrations.
  2. **No tenant isolation:** `internal/ai` has no `org_id`/`cluster_id`/RBAC model.
  3. **No evidence provenance or completeness tracking:** cannot represent missing vs zero values, stale nodes, alternative hypotheses, or uncertainty intervals.
  4. **Mutating NL actions in legacy path:** `internal/ai/nlp.go` executes `put`/`delete` against a single node KV store; Phase 11 Control Plane assistant must be strictly read-only, evidence-grounded, and advisory.

### 2.4 Control Plane (`internal/controlplane/`)

- **Migrations (`0001`–`0009`):** `migrations.Run` enforces ordered per-driver SQL files in `internal/controlplane/migrations/sql/` inside transactions with Postgres advisory locking (`pg_advisory_lock(748291043)`). **`0010`** is the next valid sequence number.
- **Persistence & Concurrency (`db/`):** SQLite (`modernc.org/sqlite`, `WAL`, `MaxOpenConns(1)`) and PostgreSQL (`pgx/v5/stdlib`, `LevelSerializable`, `runTxRetry`, `?` -> `$N` rewriting via `DB.q`).
- **Existing Telemetry & Alerting (`internal/controlplane/telemetry/`):** Already handles batch ingestion, dedup (`telemetry_batches`), cardinality cap (`2000`), rollups (`1m`/`5m`/`1h`/`1d`), retention, missing-interval detection, alert evaluation (`pending`/`firing`/`resolved`/`silenced`), transition history (`alert_history`), and encrypted SSRF-safe webhooks. **Phase 11 must query and compose with these tables rather than re-ingesting or duplicating raw telemetry storage.**
- **RBAC (`internal/controlplane/rbac/rbac.go`):** Already defines `PermAnalytics = "analytics:read"` and `PermAIAssistant = "ai:query"` across `org_owner`, `org_admin`, `infra_admin`, `developer`, `operator`, `analyst`. Adding granular investigation permissions (e.g., `PermIntelligenceInvestigate = "intelligence:investigate"`) ensures least-privilege separation between reading insights/asking questions vs persisting/triggering RCA evaluations.
- **API & Auth (`internal/controlplane/api/`):** `requireClusterPerm` enforces IP rate limits (`apiLimiter`), JWT session + CSRF or SHA-256 scoped API key verification, org membership resolution, and `audit_logs` recording.

### 2.5 Presentation Layer (`web/src/`)

- `/monitoring` ([MonitoringPage.tsx](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/web/src/pages/MonitoringPage.tsx)) and `/alerts` ([AlertsPage.tsx](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/web/src/pages/AlertsPage.tsx)) already implement live telemetry querying, SVG charts, rules, webhooks, and silences via `web/src/api/telemetry.ts`.
- `/analytics` and `/assistant` currently mount `<PlaceholderPage phase="Phase 8" />` in [App.tsx](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/web/src/App.tsx) and carry `phase: 'Phase 8'` tags in [AppShell.tsx](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/web/src/components/AppShell.tsx).
- `web/src/components/ui.tsx` provides `Card`, `Badge`, `LoadingSkeleton`, `ErrorBanner`, `EmptyState`, and `ConfirmDialog`.

---

## 3.Unavailable Signals & Explicit Boundaries

The following distributed signals are **not currently collected** by `kvnode` / `kvgateway` and must be surfaced honestly as unavailable (never synthesized or guessed):

1. **Host Disk Capacity / Filesystem Free Bytes:** `internal/telemetry/collector.go` collects `raft_wal_bytes` and `storage_value_bytes`, plus Go heap memory (`process_heap_alloc_bytes`), but does not read OS disk capacity/free space (platform-agnostic `syscall` disk free checks are not wired). Storage exhaustion forecasts must track `raft_wal_bytes` / `storage_value_bytes` growth rates and only project against an explicit configured/user quota or flag capacity quota as unconfigured (`UnavailableSignals`).
2. **Host CPU Utilization Percentage:** Not collected in `CollectNodeSamples` (process goroutines and GC pause ms are collected instead).
3. **Per-Shard Gateway Routing Latency / Error Breakdown:** `kvgateway` emits cluster-wide `gateway_kv_latency_ms` and `gateway_routing_errors_total` without per-shard labels. Per-shard performance comes from shard-tagged `kvnode` telemetry (`shard_id`) and gateway topology availability states.
4. **MVCC Write-Conflict Counter:** `ApplyCommit` returns `ErrConflict`, and HTTP/TCP total errors track failed ops, but there is no dedicated `mvcc_conflicts_total` metric separate from general op errors.

---

## 4. Target Schema & API Additions

### 4.1 Migration `0010_federated_intelligence.{sqlite,postgres}.sql`
Additive multi-tenant tables keyed by `(org_id, cluster_id)` with cascading deletes and bounded retention cleanup:
- `intelligence_baselines` — persisted statistical baseline snapshots (`mean`, `stddev`, `median`, `mad`, `ewma`, `sample_count`, `algo_version`, `window_label`).
- `intelligence_evaluation_runs` — evaluation audit trail (cluster/time window/status/coverage ratio/findings count/duration).
- `intelligence_findings` — explainable anomaly & risk findings (`finding_type`, `metric_name`, `node_id`, `shard_id`, `detector`, `severity`, `observed_val`, `baseline_val`, `deviation_score`, `sustained`, `suppressed_reason`, `epistemic_state`, `cooldown_until`, `evidence_json`, `algo_version`).
- `intelligence_correlations` — persisted cross-component event/signal correlations (`rule_name`, `cause_type`, `effect_type`, `node_id`, `shard_id`, `confidence`, `epistemic_state`, `skew_tolerance_ms`, `summary`, `evidence_json`, `algo_version`).
- `intelligence_investigations` — reproducible distributed RCA investigations (primary finding, suspected root cause or `"undetermined"`, confidence, `data_coverage_ratio`, `freshness_sec`, `alternatives_json`, `recommendations_json`, `affected_json`, `data_quality_json`, `algo_version`).
- `intelligence_evidence` — normalized evidence rows attached to `intelligence_investigations` (`source_type`, `source_id`, `observed_at`, `metric_name`, `observed_val`, `summary`, `weight`, `metadata_json`).
- `intelligence_forecasts` — persisted capacity/latency/lag/imbalance forecasts (`target_metric`, `scope_type`, `scope_id`, `horizon_hours`, `current_val`, `projected_val`, `lower_bound`, `upper_bound`, `slope_per_hour`, `r_squared`, `insufficient_data`, `assumptions_json`, `recommendation`, `algo_version`).
- `intelligence_query_history` — tenant-scoped audit trail of NL intelligence queries (`actor_id`, `cluster_id`, `question`, `intent`, `confidence`, `freshness_sec`, `coverage_ratio`, `status`, `answer_summary`, `evidence_refs_json`).

### 4.2 Versioned Control Plane APIs (`/api/v2/intelligence/...`)
- `GET  /api/v2/intelligence/overview`
- `GET  /api/v2/intelligence/clusters/{clusterId}/health`
- `GET  /api/v2/intelligence/clusters/{clusterId}/anomalies`
- `GET  /api/v2/intelligence/clusters/{clusterId}/correlations`
- `GET  /api/v2/intelligence/clusters/{clusterId}/investigations`
- `POST /api/v2/intelligence/clusters/{clusterId}/investigations`
- `GET  /api/v2/intelligence/investigations/{id}`
- `GET  /api/v2/intelligence/clusters/{clusterId}/forecasts`
- `POST /api/v2/intelligence/query`
- `GET  /api/v2/intelligence/history`

---

## 5. Security, Isolation & Operational Bounds

- **Non-interference invariant:** `internal/controlplane/intelligence` reads only Control Plane repositories and telemetry tables; it never connects to Raft consensus, never sends KV writes, and never initiates Raft membership changes, shard migrations, or backup restores.
- **Tenant & RBAC enforcement:** Every `/api/v2/intelligence/*` endpoint validates `requireClusterPerm` (`analytics:read` for overview/health/anomalies/correlations/forecasts/read investigations/history; `intelligence:investigate` for triggering RCA runs; `ai:query` for `/query`), verifies org ownership of `{clusterId}` and `{id}` before returning any evidence, enforces `apiLimiter`, records audit events, and redacts secret/credential patterns (`token`, `secret`, `password`, `authorization`, `key=`) before persistence or display.
- **Bounded execution:** Strict caps on clusters per overview (`25`), series (`200`), time windows (`30d` telemetry / `6h` correlation), result rows (`500`), question length (`512` chars), and DB retention cleanup (`30d` default).
