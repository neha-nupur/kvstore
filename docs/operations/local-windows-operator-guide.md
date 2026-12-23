# KVStore Enterprise — Local Windows Deployment & Operator Guide

This guide documents the verified local Windows development deployment of **KVStore Enterprise**, its isolated runtime layout, lifecycle scripts, live browser URLs, first-time operator workflow, and operational boundaries relative to Docker, Kubernetes, and systemd targets.

---

## 1. Local Deployment Topology & Isolation

The local Windows stack runs native Go binaries and the React/Vite development server while preserving all repository root artifacts and unrelated host services:

| Service | Protocol / Port | Runtime Data / Role | Health / Entry Endpoint |
|---|---|---|---|
| **Web Console (Vite SPA)** | HTTP `localhost:5173` / `127.0.0.1:5173` | React + TypeScript UI; proxies `/api/v2/*` to `127.0.0.1:8095` | `http://localhost:5173/` |
| **Control Plane (`kvcontrol.exe`)** | HTTP `127.0.0.1:8095` | SQLite (`controlplane.db`, 12 migrations), RBAC, Intelligence, Backup catalog, Phase 12/13 APIs | `http://127.0.0.1:8095/api/v2/health` |
| **Gateway (`kvgateway.exe`)** | HTTP `127.0.0.1:8090` | Shard-aware router (`shard-a` -> `9101\|9102\|9103`), cross-shard 2PC coordinator | `http://127.0.0.1:8090/api/v1/status` *(Bearer `kvc1.`)* |
| **Raft Node 1 (`kvnode.exe`)** | HTTP `127.0.0.1:8081`, Raft TCP `127.0.0.1:9101` | Isolated Raft/WAL/MVCC storage (`node1`) | `http://127.0.0.1:8081/dashboard` |
| **Raft Node 2 (`kvnode.exe`)** | HTTP `127.0.0.1:8082`, Raft TCP `127.0.0.1:9102` | Isolated Raft/WAL/MVCC storage (`node2`) | `http://127.0.0.1:8082/dashboard` |
| **Raft Node 3 (`kvnode.exe`)** | HTTP `127.0.0.1:8083`, Raft TCP `127.0.0.1:9103` | Isolated Raft/WAL/MVCC storage (`node3`) | `http://127.0.0.1:8083/dashboard` |

### Isolation Guarantees

- **Binaries:** Compiled into `%LOCALAPPDATA%\kvstore-enterprise\bin\`; repository root binaries (`kvnode.exe`, `kvgateway.exe`, `kvcontrol.exe`, `kvctl.exe`) are untouched.
- **Data & WALs:** Stored under `%LOCALAPPDATA%\kvstore-enterprise\data\{node1,node2,node3,gateway}` and `%LOCALAPPDATA%\kvstore-enterprise\backups\`; repository `data1`, `data2`, `data3` are untouched.
- **Database:** Control Plane runs against isolated SQLite `%LOCALAPPDATA%\kvstore-enterprise\controlplane.db` (`KVCONTROL_DEV_MODE=true`); any existing host PostgreSQL instance (e.g., port `5432`) is untouched.
- **Port Selection:** Raft TCP uses `127.0.0.1:9101..9103` to avoid colliding with ports `127.0.0.1:9001..9003` when occupied by local developer tools (such as Jupyter/Anaconda kernels).
- **Security Parity:** Data Plane client authentication (`KVNODE_CLIENT_AUTH_SECRET` / `kvc1.` Bearer tokens), Data Plane Admin HMAC (`KVNODE_ADMIN_SECRET`), Control Plane JWT/RBAC, MFA encryption (`KVCONTROL_MFA_ENC_KEY`), and backup AES-256-GCM encryption (`KVCONTROL_BACKUP_KEY_HEX`) remain enabled with distinct generated keys stored in `%LOCALAPPDATA%\kvstore-enterprise\dev.env`.

---

## 2. Lifecycle Scripts

All lifecycle scripts live in [`scripts/dev/`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/scripts/dev/):

- **Start full stack** (builds into `%LOCALAPPDATA%\kvstore-enterprise\bin`, checks port availability, generates `dev.env` if absent, launches nodes, gateway, Control Plane, and Vite, and verifies health):
  ```powershell
  powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\dev\start-local.ps1
  ```
  Pass `-SkipBuild` to reuse previously built binaries in `%LOCALAPPDATA%\kvstore-enterprise\bin\`.
- **Check live process and HTTP health status** (mints a short-lived `kvc1.` `status:read` token from `dev.env` to query authenticated Data Plane `/api/v1/status` endpoints):
  ```powershell
  powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\dev\status-local.ps1
  ```
- **Stop tracked local processes** (preserves all data directories, WALs, snapshots, backups, and `controlplane.db`):
  ```powershell
  powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\dev\stop-local.ps1
  ```

---

## 3. Browser URLs & Application Routes

### Primary Operator Console (`http://localhost:5173`)

**Public Routes:**
- `/login` — Sign in with Control Plane credentials (or configured SSO/OIDC flow).
- `/register` — Create the initial operator user account in the isolated SQLite database.
- `/forgot-password` — Password reset request flow.

**Authenticated Operator Routes (protected by `RequireAuth`):**
- `/` — Overview dashboard (clusters, alerts, and system summary).
- `/account` — User profile, sessions, and MFA settings.
- `/organizations` & `/organizations/:orgId` — Tenant organizations, environments, and member management.
- `/projects` — Project scoping within an organization.
- `/users` — User and RBAC role assignments.
- `/security` — API keys, secrets, and security posture.
- `/identity` — Enterprise Identity (OIDC/SAML providers, SCIM/group mappings — Phase 12).
- `/compliance` — Compliance controls, audit exports, and retention policies (Phase 12).
- `/integrations` — External webhook/SIEM/alerting integrations (Phase 12).
- `/infrastructure` — Infrastructure provisioning plans, node pools, and deployment targets (Phase 13).
- `/settings` — Platform and workspace settings.
- `/clusters` & `/clusters/:clusterId` — Cluster registry, membership operations, and reconciliation status.
- `/nodes` — Observed Raft node health, roles (leader/follower/learner), and replication progress.
- `/backups` — Cluster backup schedules, verification, and restore workflows.
- `/shards` — Multi-shard topology, placement, and live rebalancing controls.
- `/data` — Data Explorer (tenant-aware key/value, MVCC history, and TTL inspection).
- `/transactions` — Distributed transaction and 2PC coordinator inspection.
- `/analytics` — Federated Intelligence Center (distributed anomalies, RCA investigations, forecasts).
- `/assistant` — Deterministic operational assistant (read-only query planner over persisted telemetry).
- `/alerts` — Alert rules, active incidents, and notification channels.
- `/monitoring` — Telemetry charts, node/shard metrics, and historical views.

### Legacy Embedded Data Plane Dashboards

Each Raft node also serves its standalone static dashboard shell (no secrets embedded; administrative actions require HMAC signing in-memory):
- Node 1: `http://127.0.0.1:8081/dashboard`
- Node 2: `http://127.0.0.1:8082/dashboard`
- Node 3: `http://127.0.0.1:8083/dashboard`

---

## 4. First-Time Operator Onboarding

1. Open `http://localhost:5173/register` and create your first operator account (the isolated local SQLite DB starts empty on first boot).
2. Sign in at `http://localhost:5173/login`.
3. Create an **Organization** and **Project** under `/organizations` and `/projects`.
4. Register the local cluster under `/clusters` pointing to the running Data Plane HTTP endpoints (`http://127.0.0.1:8081`, `http://127.0.0.1:8082`, `http://127.0.0.1:8083`) and Gateway (`http://127.0.0.1:8090`). Control Plane authenticates to them automatically using `KVCONTROL_DATAPLANE_CLIENT_SECRET` and `KVCONTROL_DATAPLANE_ADMIN_SECRET`.

---

## 5. Operational Classification & Boundaries

- **Read-Only Inspection:** `/monitoring`, `/analytics`, `/alerts`, `/data` (read queries), `/nodes`, `/transactions`, and `/assistant` read persisted Control Plane records or query Data Plane state without mutating Raft membership or stored keys.
- **Mutating Operations:** Membership changes (`/clusters/:clusterId`), shard rebalancing (`/shards`), backup/restore (`/backups`), and data writes require authenticated RBAC permissions and, for Data Plane cluster mutations, HMAC-SHA256 administrative signatures and durable operation tracking.
- **Environment-Specific / External Targets:**
  - **PostgreSQL 19, Docker Compose, Kubernetes/Helm (`deploy/helm`), and systemd units (`deploy/systemd`)** are included in the repository for Linux/containerized environments and are **not** executed by `start-local.ps1` on Windows.
  - **External IdPs (OIDC/SAML), SIEM webhooks, and cloud infrastructure providers** require external endpoints and credentials to perform live external deliveries; in isolated local mode, configuration and validation workflows operate locally without external network calls.

---

## 6. Troubleshooting

- **Logs:** Check `%LOCALAPPDATA%\kvstore-enterprise\logs\`:
  - `node1.err.log`, `node2.err.log`, `node3.err.log`
  - `gateway.err.log`
  - `kvcontrol.err.log`
  - `web.out.log`, `web.err.log`
- **401 Unauthorized on `GET /api/v1/status`:** Expected when calling Data Plane or Gateway without a `kvc1.` Bearer token. Use `scripts/dev/status-local.ps1` or Control Plane APIs (`/api/v2/*`) instead.
- **Port Conflicts:** `start-local.ps1` fails fast if any required port (`5173`, `8095`, `8090`, `8081..8083`, `9101..9103`) is already bound. Run `scripts/dev/stop-local.ps1` first if a previous local session is still running.
