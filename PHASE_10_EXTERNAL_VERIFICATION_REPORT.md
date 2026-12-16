# KVStore Enterprise — Phase 10 External Verification Report

**Verdict:** `PHASE 10 PARTIALLY VERIFIED — EXTERNAL CHECKS PENDING`

- **Task A (Live PostgreSQL Migration & Runtime Verification):** **PASSED** (executed against an isolated ephemeral PostgreSQL 19.0 cluster).
- **Task B (Full Linux Race-Detector Verification):** **PENDING / BLOCKED LOCALLY** (no local Linux distro/VM with Go+GCC, Docker daemon, or Windows C compiler present; remote GitHub Actions CI run requires push, which is prohibited).

---

## 1. Repository Baseline & Preservation Confirmation

- **Workspace:** `D:\Neha\IIITV\Sem 3\SE\kvstore`
- **Remotes:** `origin` -> `https://github.com/neha-nupur/kvstore.git`, `upstream` -> `https://github.com/aditi-0901/kvstore.git`
- **Branch:** `development`
- **HEAD:** `8130236db634ad50c63719192f74d2eaf61a980a`
- **Toolchains:** `go version go1.27.5 windows/amd64`, Node.js `v26.15.0`, Git `2.56.1.windows.2`
- **Preservation Confirmed:**
  - Root binaries untouched (`kvcontrol.exe`, `kvctl.exe`, `kvgateway.exe`, `kvnode.exe` retaining original `10/12/2026` timestamps).
  - Existing data directories untouched (`data1`, `data2`, `data3` retaining `12/12/2026 22:06:29` timestamps).
  - Temporary builds placed strictly in `%TEMP%\kvstore-phase10-build`.
  - Temporary PostgreSQL 19 cluster initialized in `%TEMP%\kvstore-pg19-*`, stopped cleanly (`pg_ctl stop -m fast`), and removed after test completion.
  - Zero commits, zero pushes, zero branch switches, zero upstream modifications, and zero Phase 11 work performed.

---

## 2. Task A — PostgreSQL Environment & Server Details

- **Engine:** `PostgreSQL 19.0 on x86_64-windows, compiled by msvc-19.44.35230, 64-bit` (binaries from `C:\Program Files\PostgreSQL\19\bin`)
- **Isolation Method:** Disposable temporary data cluster initialized per run via `initdb.exe -U kvstore -A trust --encoding=UTF8 --no-locale`, bound exclusively to `127.0.0.1:55432`, dedicated database `kvcontrol_test`, configured via `KVCONTROL_TEST_POSTGRES_DSN=postgres://kvstore@127.0.0.1:55432/kvcontrol_test?sslmode=disable` (credentials excluded from app/DB logs; ephemeral process terminated and directory deleted in `finally` block).

---

## 3. Migration `0001`–`0009` Results

Executed `TestMigrationsPostgresIfConfigured` (`internal/controlplane/migrations`) and inspected `schema_migrations` + PostgreSQL tables via `psql`:

- `0001_init` through `0009_telemetry_alerts` applied sequentially without errors (9 rows recorded in `schema_migrations`).
- Confirmed existence of all telemetry & alerting tables in PostgreSQL `public` schema:
  - `telemetry_series`, `telemetry_batches`, `telemetry_samples`, `telemetry_aggregates`, `telemetry_retention_policies`, `telemetry_ingestion_state`
  - `notification_webhooks`, `alert_rules`, `alerts`, `alert_history`
- Idempotent re-execution (`migrations.Run` second call) and simulated multi-statement rollback verification (`verifyMigrationFailureRollback`) passed (`TestMigrationsPostgresIfConfigured`: `PASS` `1.70s`, package `3.288s`).

---

## 4. PostgreSQL Runtime Test Results

Executed live against PostgreSQL 19.0 (`KVCONTROL_TEST_POSTGRES_DSN` set):

| Package | Test | Duration | Result | Coverage Summary |
|---|---|---|---|---|
| `internal/controlplane/migrations` | `TestMigrationsPostgresIfConfigured` | `1.70s` | PASS | Ordered `0001`–`0009`, idempotency, DDL failure rollback |
| `internal/controlplane/db` | `TestOperationsRepositoryPostgres` | `1.02s` | PASS | Operation CRUD, idempotency, lease/fencing |
| `internal/controlplane/db` | `TestPostgresClusterRepository` | `0.33s` | PASS | Org/Project/Env/Cluster/Node CRUD & isolation |
| `internal/controlplane/db` | `TestPostgresConcurrencyInvariants` | `2.44s` | PASS | Simultaneous refresh rotation + reuse revocation, concurrent owner removal/demotion/transfer |
| `internal/controlplane/db` | `TestPostgresOpenAndMigrationsIfConfigured` | `0.14s` | PASS | DB open, migrations check, health check |
| `internal/controlplane/db` | `TestTelemetryPersistenceRollupsCardinalityAndRetentionPostgres` | `0.86s` | PASS | Ingestion, batch dedup, cardinality cap + tx rollback verification, reset-safe counter deltas, concurrent ingestion, retention purge |
| `internal/controlplane/cluster` | `TestPostgresClusterServiceAndAtomicQuotas` | `1.07s` | PASS | Concurrent node registration & atomic quota enforcement |
| `internal/controlplane/api` | `TestPostgresClustersAPIIfConfigured` | `0.91s` | PASS | Tenant isolation, RBAC, clusters API on PostgreSQL |
| `internal/controlplane/api` | `TestTelemetryAPIPostgresFullLifecycleAndRestartRecovery` | `1.74s` | PASS | Full HTTP ingest, concurrent ingest (4 goroutines), `pending -> firing -> resolved` lifecycle across simulated Control Plane DB/Service restart, SecretBox encrypted webhook + HMAC signed delivery, SSRF block, downsampled + `missing_intervals` query, cross-tenant denial, RBAC denial, `PUT /api/v2/telemetry/retention`, `alert_history` |

All PostgreSQL test counts: **9/9 targeted PostgreSQL test functions passed, 0 failed, 0 skipped.**

---

## 5. Task B — Linux Environment & Race-Detector Status

- **Local Linux Check:**
  - `wsl.exe --list --verbose` reported only `docker-desktop` (`Stopped`, WSL 2 internal storage distro); no interactive Ubuntu/Debian Linux distro is provisioned.
  - Docker Desktop CLI (`docker`), MSYS2/MinGW (`gcc`, `clang`) are absent (`False`).
  - Windows `go test -race` cannot run without a C compiler/toolchain, and Task B specifically requires Linux `go test -race -count=1 ./...`.
  - GitHub Actions workflow `.github/workflows/ci.yml` (`linux-race-and-postgres` on `ubuntu-latest`) could not be triggered remotely because committing/pushing is prohibited by preservation rules.
- **Status:** **PENDING / BLOCKED LOCALLY** until executed on Ubuntu Linux CI (`go test -race -count=1 ./...`) after the user pushes `development`.

---

## 6. Defects Uncovered & Resolved During Verification

1. **PostgreSQL `BOOLEAN` vs `INTEGER` type mismatch (`SQLSTATE 42804`) in `internal/controlplane/db/security_auth.go`:**
   - `RegisterUser`, `VerifyEmailToken`, `SetMFASecret`, and `DisableMFA` embedded SQLite integer literals (`0`/`1`) into `email_verified` and `mfa_enabled` PostgreSQL `BOOLEAN` columns.
   - **Resolution:** Parameterized boolean expressions (`false`/`true`/Go `bool`) compatible with both `modernc.org/sqlite` and `pgx` PostgreSQL.
2. **Missing `runTxRetry` on PostgreSQL `Serializable` transactions (`SQLSTATE 40001`):**
   - `CreateCluster`, `CreateClusterNode` (`internal/controlplane/db/clusters.go`), `UpdateMemberRole`, `RemoveOrgMember`, `TransferOrgOwnership` (`internal/controlplane/db/security_org.go`), and `RotateSessionRefresh` (`internal/controlplane/db/security_auth.go`) opened `sql.LevelSerializable` transactions without `runTxRetry`, failing under concurrent writes in `TestPostgresClusterServiceAndAtomicQuotas` and `TestPostgresConcurrencyInvariants`.
   - **Resolution:** Wrapped these transactional mutators in `runTxRetry` and increased `runTxRetry` `maxAttempts` from `5` to `10` with deterministic backoff jitter in `internal/controlplane/db/operations.go`.
3. **Aborted PostgreSQL transaction state (`SQLSTATE 25P02`) & concurrent series creation in `internal/controlplane/db/telemetry.go`:**
   - Swallowing `tx.ExecContext` error on `UPDATE telemetry_series SET last_seen_at` inside a `Serializable` transaction aborted the PostgreSQL transaction (`25P02`), masking retryable `40001` conflicts and failing concurrent telemetry ingestion; similarly `telemetry_series` insert needed `ON CONFLICT(org_id, cluster_id, series_hash) DO UPDATE` + re-select.
   - **Resolution:** Propagated all `tx.ExecContext` errors (`IngestTelemetryBatch` and `RotateSessionRefresh`) so `runTxRetry` cleanly rolls back and retries, and added conflict-safe `telemetry_series` upsert.
4. **Frontend <-> Backend JSON schema mismatch on Telemetry/Alert/Retention APIs:**
   - Live HTTP `PUT /api/v2/telemetry/retention` test caught `json: unknown field "rollup_1m_days"`. Backend `repository.TelemetryRetentionPolicy` exposes `agg_1m_retention_days`, `agg_1h_retention_days`, `alert_history_retention_days`; similarly `AlertRecord`/`AlertTransitionRecord` expose `observed_val`, and `TelemetryIngestionState` exposes `last_seen_at` / `samples_accepted`.
   - **Resolution:** Aligned `web/src/api/telemetry.ts`, `web/src/pages/MonitoringPage.tsx`, and `web/src/pages/AlertsPage.tsx` to exact backend JSON field names and verified via `npm.cmd run typecheck` and `npm.cmd run build`.

---

## 7. Exact Commands Executed & Exit Codes

1. Isolated PostgreSQL 19 suite (after final Go fixes):
   - `go test -v -count=1 ./internal/controlplane/migrations/... -run TestMigrationsPostgresIfConfigured` -> exit `0` (`3.288s`)
   - `go test -v -count=1 ./internal/controlplane/db/... ./internal/controlplane/cluster/... ./internal/controlplane/api/... -run "Postgres"` -> exit `0` (`db` `6.361s`, `cluster` `2.617s`, `api` `9.176s`)
2. `go vet ./...` -> exit `0`
3. Temporary binaries built in `%TEMP%\kvstore-phase10-build`:
   - `kvnode.exe` (`13973504` bytes), `kvgateway.exe` (`12860928` bytes), `kvcontrol.exe` (`28024320` bytes), `kvctl.exe` (`11603968` bytes) -> exit `0`
4. Frontend build (`web/`):
   - `npm.cmd run typecheck` (`tsc --noEmit`) -> exit `0`
   - `npm.cmd run build` (`tsc -b && vite build`, `1618 modules`, `17.28s`) -> exit `0`
5. Full uncontested local Go regression suite:
   - `go test -count=1 ./...` -> exit `0` (`2m51s`, 0 failures across all packages)
6. `git diff --check` -> exit `0`
7. `wsl.exe --list --verbose` -> exit `0` (`docker-desktop Stopped 2` only)

---

## 8. CI Workflow Status

Updated [`.github/workflows/ci.yml`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/.github/workflows/ci.yml):
- Added `timeout-minutes: 25` to `linux-race-and-postgres` (`ubuntu-latest` + `postgres:16-alpine` service + `KVCONTROL_TEST_POSTGRES_DSN`).
- Added an explicit PostgreSQL migration verification step (`go test -v -count=1 ./internal/controlplane/migrations/...`) before `go test -race -count=1 ./...`.
- Changed artifact upload to `if: always()` so `go-test-linux-race.log` is preserved on every CI run.
- Added `timeout-minutes: 20` to `windows-build-and-test`.
- **Execution status:** Remote GitHub Actions execution remains **pending** push on `development`.

---

## 9. Remaining Limitations & Blockers

- **Blocker for Task B (`PHASE 10 VERIFICATION` closure):** No Linux VM/container or C compiler is available locally on Windows, and repository rules prohibit pushing to trigger GitHub Actions. Once committed and pushed to `development`, run/verify the `linux-race-and-postgres` job in `.github/workflows/ci.yml`.

---

## 10. Files Changed in This Verification Cycle

- `.github/workflows/ci.yml`
- `internal/controlplane/db/operations.go`
- `internal/controlplane/db/security_auth.go`
- `internal/controlplane/db/security_org.go`
- `internal/controlplane/db/clusters.go`
- `internal/controlplane/db/telemetry.go`
- `internal/controlplane/db/telemetry_test.go`
- `internal/controlplane/api/telemetry_api_test.go`
- `web/src/api/telemetry.ts`
- `web/src/pages/MonitoringPage.tsx`
- `web/src/pages/AlertsPage.tsx`
- `PHASE_10_EXTERNAL_VERIFICATION_REPORT.md` (this report)

---

## 11. Acceptance Checklist

**Task A — PostgreSQL**
- [x] Isolated PostgreSQL environment provisioned (`PostgreSQL 19.0`, temporary `%TEMP%\kvstore-pg19-*`, port `55432`)
- [x] Migrations 0001–0009 applied successfully
- [x] Migration tracking verified (`schema_migrations` 9 rows + tables inspected)
- [x] PostgreSQL telemetry runtime tests passed
- [x] Alert persistence and lifecycle tests passed
- [x] Tenant isolation and RBAC tests passed
- [x] Restart/recovery tests passed

**Task B — Linux Race Detector**
- [ ] Linux environment confirmed *(blocked locally: only `docker-desktop` stopped distro present, no Docker/Ubuntu/GCC)*
- [ ] Full `go test -race -count=1 ./...` executed *(pending GitHub Actions `ubuntu-latest` CI run)*
- [ ] No unresolved race detector findings *(pending execution)*
- [ ] All relevant packages passed *(pending execution)*
- [ ] Regression tests added for any defects found *(pending execution)*

**Overall Closure**
- [ ] Both Task A and Task B passed
- [x] Final local regression checks passed
- [x] No data or running services were disturbed
- [x] No commits or pushes performed
- [x] No Phase 11 work started
