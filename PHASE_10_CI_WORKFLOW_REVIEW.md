# KVStore Enterprise — Phase 10 CI Workflow Review & Remediation

**Classification:** `CI WORKFLOW CORRECTED — READY FOR GITHUB EXECUTION`  
*(All CI structural issues, PostgreSQL version alignment, database isolation, race-detector execution, logging, and permissions have been corrected and locally simulated against live PostgreSQL 19.0; actual GitHub Actions execution on `ubuntu-latest` and `windows-latest` remains pending commit and push.)*

---

## 1. Initial Workflow Findings

Inspection of [`.github/workflows/ci.yml`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/.github/workflows/ci.yml), [`go.mod`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/go.mod), [`web/package.json`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/web/package.json), [`internal/controlplane/migrations/migrations.go`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/internal/controlplane/migrations/migrations.go), and all `KVCONTROL_TEST_POSTGRES_DSN` test callers (`migrations_test.go`, `db/db_test.go`, `db/clusters_test.go`, `db/operations_test.go`, `db/concurrency_test.go`, `db/telemetry_test.go`, `cluster/service_test.go`, `api/clusters_api_test.go`, `api/telemetry_api_test.go`) established the baseline workflow shape:
- Two jobs: `linux-race-and-postgres` (`ubuntu-latest`) and `windows-build-and-test` (`windows-latest`).
- Both jobs used `actions/checkout@v4` and `actions/setup-go@v5` with `go-version-file: go.mod` (`go 1.26.0`, `github.com/jackc/pgx/v5 v5.13.0`, `modernc.org/sqlite v1.64.0`).

---

## 2. Problems Discovered

1. **PostgreSQL major version drift (`postgres:16-alpine` vs PostgreSQL 19.0):** CI ran against `postgres:16-alpine`, whereas Task A verification was executed on `PostgreSQL 19.0`. Running CI against PostgreSQL 16 could mask PostgreSQL 19 behavior or falsely conflate 16 and 19 results.
2. **Container healthcheck mismatch:** `--health-cmd pg_isready` omitted `-U kvstore -d kvcontrol_test`, causing `pg_isready` to probe default role `root` before readiness.
3. **Parallel `go test -race -count=1 ./...` DDL collision risk on shared `kvcontrol_test`:** When `go test ./...` runs `migrations`, `db`, `cluster`, and `api` concurrently, all four packages call `migrations.Run` against the same PostgreSQL database (`CREATE TABLE IF NOT EXISTS schema_migrations` and `0001`–`0009`), risking catalog `23505` races (`pg_type_typname_nsp_index`) on an uninitialized DB.
4. **Tight timeout (`25m`) on Linux `-race`:** Full `go test -count=1 ./...` already takes ~`2m51s` without `-race`; under ThreadSanitizer on 2–4 vCPU GitHub runners, full Raft/fault integration tests require larger headroom (`45m`).
5. **Incomplete diagnostics & log capture:** PostgreSQL server version (`SELECT version();`), Linux kernel/GCC/CGO state (`uname -a`, `go env CGO_ENABLED CC`), `go vet` output, and migration logs were not captured into artifacts, and explicit `exit "$rc"` preservation was implicit.
6. **Missing workflow hardening metadata:** Missing top-level `permissions: contents: read`, `concurrency` cancellation, and npm cache settings on Windows; Windows binary build outputs wrote into repository directory (`build-out/`) instead of `${{ runner.temp }}`.

---

## 3. PostgreSQL Version Decision & Justification

- **Selected Service Image:** `postgres:19-alpine` (pinned major Alpine tag, never `latest`).
- **Justification:** Aligns Linux CI directly with the locally verified `PostgreSQL 19.0` baseline without running redundant multi-version `-race` matrices across identical ~10-minute test suites. PostgreSQL server version is explicitly queried and logged (`SELECT version();` into `ci-logs/postgres-version.txt`).

---

## 4. Test Isolation Assessment

Audited every test consuming `KVCONTROL_TEST_POSTGRES_DSN`:
- `TestMigrationsPostgresIfConfigured` runs `migrations.Run` and `verifyMigrationFailureRollback` (tx rollback probe).
- `db`, `cluster`, and `api` telemetry/concurrency/cluster suites use unique timestamp/nanosecond-suffixed orgs/users/clusters and cleanup hooks, **except** `TestPostgresClustersAPIIfConfigured` (`internal/controlplane/api/clusters_api_test.go`), which uses fixed emails (`owner-a-c44@kv.io`, `org-a44`). Because `internal/controlplane/api` runs once per fresh `kvcontrol_test`, isolating the earlier migration check into `kvcontrol_mig_test` and resetting/pre-initializing `kvcontrol_test` cleanly guarantees zero collisions and zero DDL races across parallel packages.

---

## 5. Race-Detector Configuration

- **Job:** `linux-race-and-postgres` on `ubuntu-latest` (`CGO_ENABLED: "1"`).
- **Command:** `go test -race -count=1 ./...` executed with `set -o pipefail`, piping stdout+stderr to `ci-logs/go-test-linux-race.log`, capturing `rc=$?`, logging exit code, and exiting `exit "$rc"`.
- **No exclusions/weakening:** Zero `-short`, `-skip`, or filtered package lists; every package in `./...` runs under `-race` with live PostgreSQL 19.

---

## 6. Timeout Decision

- `linux-race-and-postgres`: increased from `25` to **`45` minutes** to accommodate full Raft/fault/backup/sharding/controlplane suites under `-race`.
- `windows-build-and-test`: increased from `20` to **`30` minutes** (`go test -count=1 ./...` + 4 binary builds + `npm ci` + `tsc`/`vite build`).

---

## 7. Logging & Artifact Improvements

All diagnostics are collected under `ci-logs/` and uploaded via `actions/upload-artifact@v4` with `if: always()`, `name: linux-race-postgres-diagnostics`, `retention-days: 14`, and `if-no-files-found: warn`:
- `ci-logs/env.txt` (`uname -a`, `go version`, `go env CGO_ENABLED CC GOOS GOARCH`, `gcc --version`)
- `ci-logs/postgres-version.txt` (`SELECT version();`)
- `ci-logs/postgres-migrations.log` (isolated `kvcontrol_mig_test` migration run + `schema_migrations` query)
- `ci-logs/go-vet.log` (`go vet ./...`)
- `ci-logs/go-test-linux-race.log` (`go test -race -count=1 ./...` full output + exit code)
- Sensitive DSNs are never echoed; `psql` receives `PGPASSWORD` via step environment without logging passwords.

---

## 8. Windows Node Version Decision

- Retained `node-version: "22"` (Active LTS) with `actions/setup-node@v4`, `cache: npm`, and `cache-dependency-path: web/package-lock.json`, compatible with `web/package.json` (`vite ^5.4.11`, `typescript ^5.6.3`, `react ^18.3.1`).
- Kept `npm ci`, `npm run typecheck`, `npm run build`, and all 4 binary builds (`kvnode.exe`, `kvgateway.exe`, `kvcontrol.exe`, `kvctl.exe`) directed into `$env:RUNNER_TEMP\kvstore-build`.

---

## 9. Exact Files Changed

- [`.github/workflows/ci.yml`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/.github/workflows/ci.yml)
- [`PHASE_10_CI_WORKFLOW_REVIEW.md`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/PHASE_10_CI_WORKFLOW_REVIEW.md) *(this report)*

---

## 10. YAML Validation Results

- Checked for external YAML validators (`python` + `pyyaml`, `actionlint`, `powershell-yaml`, cached `gopkg.in/yaml.v3` zip, `node_modules/{yaml,js-yaml}`): none are installed/cached in the air-gapped Windows environment.
- Performed local structural checks (`Lines=159`, `Tabs=0`, `git diff --check -- .github/workflows/ci.yml` exited `0`) plus manual line-by-line review of all keys, expressions (`${{ ... }}`), folded scalars (`>-`), block scripts (`|`), environment bindings, and action inputs.

---

## 11. Local Checks Executed

Simulated the exact CI database isolation sequence locally against isolated ephemeral `PostgreSQL 19.0` (`127.0.0.1:55433`, `%TEMP%\kvstore-pg19-ci-*`, cleaned up on exit):
1. `kvcontrol_mig_test`: `go test -count=1 ./internal/controlplane/migrations/...` -> **PASS** (`3.936s`)
2. Clean `kvcontrol_test` pre-init: `go test -count=1 ./internal/controlplane/migrations/... -run TestMigrationsPostgresIfConfigured` -> **PASS** (`3.804s`)
3. Full parallel Control Plane suite (`go test -count=1 ./internal/controlplane/...`): **PASS** across all packages (`api` `23.517s`, `cluster` `8.042s`, `config` `4.954s`, `dataplane` `6.344s`, `db` `11.635s`, `migrations` `3.522s`, `rbac` `3.860s`, `security` `5.161s`, `sharding` `4.940s`, `telemetry` `4.053s`) in `1m39s` with zero DDL or uniqueness collisions.
4. `git diff --check -- .github/workflows/ci.yml` -> **PASS** (`0`).

---

## 12. Remaining External Verification Steps

- Commit and push `development` to GitHub (`neha-nupur/kvstore`) to trigger `.github/workflows/ci.yml`.
- Observe `linux-race-and-postgres` (`ubuntu-latest`, `postgres:19-alpine`, `go test -race -count=1 ./...`) and `windows-build-and-test` passing end-to-end and inspect uploaded `linux-race-postgres-diagnostics` artifacts before closing Phase 10 completely and starting Phase 11.

---

## 13. Final Branch, HEAD & Git Status

- **Branch:** `development`
- **HEAD:** `8130236db634ad50c63719192f74d2eaf61a980a`
- **Modified/Untracked Scope:** All Phase 5–10 uncommitted changes plus updated `.github/workflows/ci.yml` and `PHASE_10_CI_WORKFLOW_REVIEW.md`; root `data1`–`data3` and root executables untouched.

---

## 14. Confirmation of Preservation

No commits, pushes, branch switches, resets, rebases, cleans, upstream modifications, existing database alterations, live cluster changes, or Phase 11 work were performed.
