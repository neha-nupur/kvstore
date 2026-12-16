# KVStore Enterprise — Phase 6 Progress Report (Tasks 6.1–6.5)

**Branch:** `development`  
**Scope Implemented:** Phase 6 Tasks 6.1–6.5 (Phase 7 intentionally not started; external PostgreSQL & Linux `-race` CI verification pending)

---

## Task 6.1 — Data Plane Reliability

### 1. Crash-Safe WAL Compaction & Recovery (`internal/raft/storage.go`, `storage_test.go`)
- **Protocol (`CompactLogUpTo` & `OpenStorage`):**
  1. Stages compacted entries into `raftlog.tmp/` with `wal.Flush()`, `wal.Close()`, and a CRC32-protected `.compaction_complete` manifest (`LastIncludedIndex`, `EntryCount`, `WALSize`, `WALCRC32`, `ManifestCRC`).
  2. Validates `raftlog.tmp/` completely before touching active `raftlog/`.
  3. Closes `s.log` and renames `raftlog/ -> raftlog.bak/` (preserving a known-valid fallback across Windows and POSIX directory-rename semantics).
  4. Renames `raftlog.tmp/ -> raftlog/` and validates the installed `raftlog/` against `.compaction_complete` (`WALSize`, full-file `WALCRC32`, strict entry index > `LastIncludedIndex`, monotonic index order).
  5. Removes `raftlog.bak/` and `.compaction_complete` only after validation passes, then re-opens `raftlog/`.
- **Deterministic Recovery (`recoverWALDirs` on `OpenStorage`):**
  - Crash before swap (`raftlog/` + `raftlog.tmp/`): discards `raftlog.tmp/`, preserves `raftlog/`.
  - Crash after backup (`raftlog.bak/` + `raftlog.tmp/`, no `raftlog/`): validates `raftlog.tmp/` (`validateCompactedWALDir`); completes forward install if valid, or rolls back `raftlog.bak/ -> raftlog/` if incomplete/corrupt.
  - Crash after install or during cleanup (`raftlog/` + `raftlog.bak/`): validates `raftlog/` (`validateActiveWALDir`); deletes `raftlog.bak/` if valid, or rolls back `raftlog.bak/ -> raftlog/` if installed candidate fails validation.
  - Corrupt/incomplete orphaned `raftlog.tmp/` alone is deleted cleanly and never selected.

### 2. HLC Wire Propagation & Skew Validation (`internal/hlc`, `internal/raft`, `internal/storage`, `internal/transport`, `internal/client`, `cmd/kvnode`)
- Added `hlc.Timestamp.IsZero()`, `hlc.ErrInvalidTimestamp`, `Clock.MaxDrift()`, and `Clock.ObserveRemote(remote)`:
  - Zero-valued wire timestamps (`IsZero()`) are treated as legacy/omitted senders for backward compatibility (no error, no advance).
  - Non-zero timestamps with `Physical <= 0` fail cleanly with `ErrInvalidTimestamp`.
  - Forward physical skew (`remote.Physical - localPhysical > maxDrift`) fails cleanly with `ErrClockDriftExceeded` instead of silently clamping or poisoning local clocks.
- Wired HLC propagation on:
  - `transport.ClientRequest` & `transport.ClientReply` (`TCPTransport.WithClock`, `client.Client.WithClock`, `transport.Server` via `Engine.ObserveRemoteHLC` / `Engine.Clock()`).
  - `raft.AppendEntriesArgs` & `raft.AppendEntriesReply` (`Node.SetClock` wired automatically from `storage.Engine.SetNode` and `cmd/kvnode`).
- **Causal Ordering Invariant:** Every valid outgoing client RPC, RPC response, and Raft `AppendEntries` message carries the sender's causal HLC timestamp `T_send`; receivers validate physical bounds and fold `T_send` via HLC `Update` rules before assigning subsequent transaction or response timestamps (`T_recv > T_send`).

### 3. Intermittent Raft Recovery Test Correction (`test/membership_test.go`)
- Updated `TestJointConsensusRecoveryAfterLeaderCrash` so post-crash leader discovery inspects both `c.Leader()` (`nodes 1..3`) and `extra.Node` (`node 4`), while asserting `st.Term > prevTerm`, `st.Config.IsVoter(st.ID)`, `!st.Config.Joint`, `len(st.Config.Voters) == 4`, and `st.Config.IsVoter(newID)`.
- Verified 20 consecutive passes (`go test -count=20 -run TestJointConsensusRecoveryAfterLeaderCrash ./test`).

---

## Task 6.2 — Control Plane Reliability & Verification

### 1. Lease Expiry & Fencing (`internal/controlplane/db/operations.go`, `cluster/operations.go`)
- Updated `RenewOperationLease` SQL to require `AND lease_expires_at > ?` so an expired worker cannot extend its expired lease even before another worker takes over (`ErrStaleWorker`).
- Hardened `ExecuteOperation` cancellation paths so lease-renewal cancellation or `Stop()` exits without falsely marking an operation `failed` via `context.Background()`.
- Added `TestTxRetryAndConcurrentLeaseTakeover` plus before/after lease expiry assertions in `internal/controlplane/db/operations_test.go` and `TestExecuteOperationRenewalFailureCancelsExecution` in `internal/controlplane/cluster/operations_test.go`.

### 2. Background Operation Reconciliation Worker (`internal/controlplane/cluster/operations.go`, `config/config.go`, `cmd/kvcontrol/main.go`)
- Added `OperationCoordinator.StartReconciler(ctx, interval)` and `ReconcilePendingPass(ctx, baseBackoff)` (wired into `cmd/kvcontrol/main.go` using `KVCONTROL_OPERATION_RECONCILE_INTERVAL` / `5s` default and drained cleanly via `Stop()`).
- Periodically scans incomplete operations, skips active unexpired leases (`ErrClusterLocked`), prevents per-cluster overlapping sweeps (`reconcileInFlight`), bounds concurrency (`recConc = 4`), applies exponential retry backoff on transient errors, and executes read-only reconciliation under newly acquired higher fencing tokens without issuing duplicate Data Plane mutations.
- Verified with `TestStartReconcilerCrashRecoveryScenario` (crashed Worker A -> Worker B waits until lease expiry -> acquires higher fence token -> read-only reconciliation -> converges to `completed` with 0 mutating RPCs).

### 3. PostgreSQL Integration & Linux `-race` CI Gate (`.github/workflows/ci.yml`, `internal/controlplane/migrations/migrations_test.go`, `db/operations.go`)
- Added bounded `SERIALIZABLE` (`SQLSTATE 40001`) / `SQLITE_BUSY` retry helper `runTxRetry` around `CreateOrGetClusterOperation`, `TransitionClusterOperation`, `AcquireOperationLease`, and `RenewOperationLease`.
- Added migration order, idempotency, and mid-migration transaction rollback tests (`TestMigrationsOrderAndFailureRollbackSQLite` and `TestMigrationsPostgresIfConfigured`).
- Added `.github/workflows/ci.yml` configuring:
  - `linux-race-and-postgres` on `ubuntu-latest` with PostgreSQL 16 service container, `KVCONTROL_TEST_POSTGRES_DSN`, `go vet ./...`, `go test -race -count=1 ./...`, and failure log upload.
  - `windows-build-and-test` parity job.

---

## Task 6.3 — Operator UI and API Integration

- **Nodes & Operations Console (`web/src/pages/NodesPage.tsx`, `GET /api/v2/nodes`, `GET /api/v2/operations`):**
  - Lists authorized cluster nodes with registered metadata strictly separated from observed Data Plane Raft role (`leader`/`follower`), member role (`voter`/`learner`/`non_member`), `match_index`, `next_index`, `log_lag`, `peer_lag`, and staleness/reachability status. Never fabricates live node status from metadata.
  - Integrates `/api/v2/clusters/{clusterId}/operations` list/detail/reconcile/cancel with bounded active-operation polling (`2.5s`), double-submit UI guard, idempotency key support, and safe cancellation boundaries (`accepted`/`running`/`waiting_for_catchup` only).
- **Cluster Detail Integration (`web/src/pages/ClusterDetailPage.tsx`):**
  - Displays live gateway shard `members`, authoritative Raft drift report, active/historical cluster operations with Reconcile/Cancel controls, and navigation into `/nodes?cluster_id=...`.
- **API Key Scope Parity (`internal/controlplane/rbac/rbac.go`, `api/`, `IntegrationsPage.tsx`):**
  - Enforces granular scopes (`cluster:read`, `cluster:write`, `cluster:archive`, `cluster:health:read`, `cluster:health:refresh`, `cluster:quorum:validate`, `cluster:drift:read`, `cluster:operation:read`, `cluster:operation:manage`, `cluster:scale`, `node:read`, `node:write`, `node:drain`, `dataplane:cred:read`, `dataplane:cred:manage`), least-privilege UI defaults (`cluster:read`, `node:read`), and creator-membership verification.
- **UI Cleanup (`OverviewPage.tsx`, `AppShell.tsx`, `App.tsx`):** Removed stale `"Phase 1 Foundation"` and unimplemented orchestration claims while preserving Phase 7+ placeholder designations honestly.

---

## Task 6.4 — Transport Security and Authentication Parity

- **Native TLS (`internal/tlsutil/tlsutil.go`, `config/config.go`, `cmd/kvcontrol/main.go`, `cmd/kvgateway/main.go`):**
  - `tlsutil.BuildHTTPSServerTLSConfig` enforces TLS 1.2 minimum (preferring TLS 1.3 via Go negotiation, configurable `"1.3"` floor), validates leaf certificate keypairs and validity windows on startup, and supports optional mTLS client CAs.
  - Production mode rejects plaintext HTTP listeners on both `kvcontrol` and `kvgateway` (no silent fallback to plaintext or self-signed certificates).
- **Data Plane KV Client Authentication (`internal/dpauth/dpauth.go`, migration `0006_dataplane_credentials`, `api/handlers_dataplane_creds.go`, `httpapi/client_auth.go`, `cmd/kvgateway/main.go`):**
  - Signed scoped credentials (`kvc1.`) with `jti`, `kid`, `org`/`cluster` bindings, explicit expiry, and constant-time HMAC verification strictly separated from `AdminSecret` (`dpauth.ValidateDistinctSecret`).
  - Control Plane stores SHA-256 `token_hash` only in `dataplane_credentials`, audits issuance/rotation/revocation critically, and pushes CRL revocations out-of-band via Admin HMAC `POST /api/v1/cluster/revocations`.
  - Data Plane nodes and `kvgateway` validate client tokens completely **offline** (local keyring + disk-persisted `dp_revocations.json` CRL), continuing operation when `kvcontrol` is unavailable.
- **Endpoint Classification:**
  - Public: minimal health probes (`GET /api/v1/health`) and static embedded `/dashboard` HTML.
  - Authenticated Read-Only: `GET /api/v1/kv/*`, `/api/v1/keys` (`kv:read`), `/api/v1/status` (`status:read`), `/api/v1/metrics*` (`metrics:read`), `/api/v1/events` (`events:read`), read-only `/api/v1/ai/*` (`ai:read`).
  - Authenticated Read/Write: `PUT`/`DELETE /api/v1/kv/*`, `/api/v1/txn`, `/api/v1/xtxn` (`kv:write`), `POST /api/v1/ai/query` (`ai:query`).
  - Administrative (HMAC): `/api/v1/cluster/*` (including `/revocations`), `POST /api/v1/ai/transfer`.
- **Gateway Membership Visibility (`internal/transport/`, `internal/client/`, `cmd/kvgateway/`):**
  - Populates `Members` and `Details` via bounded, non-overlapping `OpStatus` polling over shard TCP/TLS clients without fabricating static config when shards are unreachable or stale.

---

## Task 6.5 — Operational Safety, Drift Detection & Production Readiness

- **Read-Only Drift Detection (`internal/controlplane/cluster/drift.go`, `GET /api/v2/clusters/{clusterId}/drift`):**
  - Classifies `in_sync`, `drifted`, `transitioning` (active op or joint consensus), `stale_telemetry`, `unreachable`, and `unknown`, never mutating Raft or DB metadata and emitting debounced `cluster.drift_detected` audit logs.
- **Graceful `kvnode` Shutdown (`cmd/kvnode/main.go`, `internal/transport/server.go`, `internal/httpapi/server.go`):**
  - Handles SIGINT/SIGTERM, optionally performs verified leadership transfer to an eligible healthy voter (`-shutdown-transfer-leadership`, `-shutdown-transfer-timeout`) before listener drain, rejects new client RPCs while draining in-flight HTTP/TCP operations (`-shutdown-grace`), stops GC/Raft cleanly, and closes WAL storage safely.
- **Production Preflight (`-preflight` on `kvcontrol`, `kvgateway`, `kvnode`):**
  - Fails closed in production on missing/weak/reused secrets, plaintext listeners, self-signed TLS certs, invalid/expired X.509 files, SQLite in `kvcontrol` production, or dev bypass flags (`KVCONTROL_INSECURE_COOKIES`, `-http-tls-allow-insecure-dev`).
  - Example pre-deployment run: `kvcontrol -preflight`, `kvgateway -preflight -env production ...`, `kvnode -preflight -env production ...`.

---

## Verification & Known Limitations
- All Windows local Go test suites, `go vet ./...`, binary builds (into temporary output), `npm.cmd run typecheck`, and `npm.cmd run build` run locally.
- On this Windows host, Docker, PostgreSQL, WSL Linux access (`Wsl/E_ACCESSDENIED`), and 64-bit MinGW `-race` support are unavailable, and commits/pushes are prohibited without authorization. Accordingly, PostgreSQL migrations `0001`–`0006` / integration tests and Linux `go test -race -count=1 ./...` in `.github/workflows/ci.yml` remain **Configured but not executed** (verification pending external CI/Linux execution).
