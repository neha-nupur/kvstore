# KVStore Enterprise

**KVStore Enterprise** is a distributed, transactional key-value database and multi-tenant management platform built in Go and TypeScript.

It combines a Raft-replicated, MVCC-isolated storage engine (Data Plane) with a multi-tenant Control Plane (`kvcontrol`) and React web console for managing organizations, projects, environments, role-based access, cluster metadata, and live Data Plane health.

---

## Core Capabilities

### Data Plane (`kvnode`, `kvgateway`, `kvctl`)
- **Raft Consensus (`internal/raft`):** Leader election with PreVote, log replication with fast conflict back-off, log compaction with `InstallSnapshot`, linearizable reads (`ReadIndex`), leadership transfer, non-voting learners, and joint-consensus membership changes.
- **MVCC & Transactions (`internal/mvcc`, `internal/storage`, `internal/hlc`):** Hybrid Logical Clock (HLC) ordering, snapshot isolation, first-committer-wins conflict detection at Raft apply time, and background garbage collection.
- **Durable WAL (`internal/wal`):** Checksummed, fsynced write-ahead log for Raft state, snapshots, and cross-shard coordinator recovery.
- **Multi-Shard Gateway (`cmd/kvgateway`, `internal/shard`):** Rendezvous (HRW) shard routing and WAL-backed two-phase commit (`2PC`) for atomic cross-shard transactions (`/api/v1/xtxn`).
- **Node HTTP API & Embedded Dashboard (`internal/httpapi`):** REST API for KV operations, status/metrics (JSON and Prometheus), Server-Sent Events (`/api/v1/events`), embedded node dashboard (`/dashboard`), operational anomaly/leadership advisor (`internal/ai`), and HMAC-SHA256 authenticated cluster administration (`/api/v1/cluster/*`, `POST /api/v1/ai/transfer`).
- **Transport Security (`internal/tlsutil`):** Optional TLS and mutual TLS (mTLS) for Raft/client TCP traffic.

### Control Plane & Web Console (`cmd/kvcontrol`, `web/`)
- **Multi-Tenancy:** Organizations, projects, environments (`development`, `staging`, `production`), teams, and atomic organization quota enforcement (`max_clusters`, `max_nodes`, etc.).
- **Authentication & Security:** Argon2id password hashing, JWT access tokens, server-managed rotating refresh sessions with replay detection, CSRF protection for cookie sessions, TOTP multi-factor authentication (MFA) with encrypted secrets (AES-256-GCM) and single-use recovery codes, scoped API keys, 9-role RBAC, and security audit logging.
- **Cluster Registry & Live Health Observation:** Tenant-scoped cluster and node metadata registration, SSRF-hardened read-only Data Plane health/metrics polling (`internal/controlplane/dataplane`), and fail-closed quorum precondition evaluation (`internal/controlplane/cluster`).
- **Database Support:** SQLite (local development) and PostgreSQL (enterprise) with versioned SQL migrations (`internal/controlplane/migrations/sql/`).
- **Web Console (`web/`):** React 18 + TypeScript + Vite + Tailwind CSS application for authentication, organization/project/team administration, API key/security management, cluster registration, and live cluster/node health inspection.

> **Scope Note:** Control Plane cluster/node endpoints manage tenant-scoped metadata and perform read-only health & quorum observation against running Data Plane nodes. Automated process provisioning or Control Plane–driven cluster scaling orchestration is not yet implemented in `kvcontrol`; Data Plane nodes are started independently via `kvnode` or `docker compose`.

---

## Architecture Overview

```text
+-------------------------------------------------------------------+
|  Web Console (web/ - React, TypeScript, Vite, Tailwind)           |
+---------------------------------+---------------------------------+
                                  | HTTPS / REST (/api/v2/*)
                                  v
+-------------------------------------------------------------------+
|  Control Plane (cmd/kvcontrol, internal/controlplane/*)           |
|  - Auth, Sessions, MFA, RBAC, Audit, Multi-Tenancy, Quotas        |
|  - SSRF-Protected Read-Only Data Plane Poller & Quorum Evaluator  |
|  - Metadata Store: SQLite or PostgreSQL                           |
+---------------------------------+---------------------------------+
                                  | Read-only HTTP (/api/v1/status, metrics.json)
                                  v
+-------------------------------------------------------------------+
|  Data Plane                                                       |
|  - cmd/kvgateway : Multi-shard HRW router + 2PC coordinator       |
|  - cmd/kvnode    : Raft + WAL + MVCC + HLC + HTTP/SSE + AI        |
|  - cmd/kvctl     : CLI client                                     |
+-------------------------------------------------------------------+
```

---

## Repository Structure

```text
cmd/
  kvnode/         Raft + MVCC node binary
  kvgateway/      Multi-shard HTTP router with cross-shard 2PC
  kvctl/          CLI client
  kvcontrol/      Control Plane HTTP server
internal/
  ai/             Deterministic anomaly detection, advisor, auto-tuner, NL query
  client/         Go KV client with leader discovery & retry
  controlplane/   Control Plane packages (api, cluster, config, dataplane, db, logging, migrations, rbac, repository, security, tenancy)
  fault/          In-process fault-injection network & cluster test harness
  hlc/            Hybrid Logical Clock
  httpapi/        Node HTTP API, HMAC admin auth, SSE hub, embedded dashboard
  metrics/        Counters, gauges, EWMA/Welford histograms, Prometheus export
  mvcc/           Snapshot-isolated MVCC store
  raft/           Raft consensus, learners, joint consensus, snapshots
  shard/          Rendezvous (HRW) hashing ring
  storage/        Raft state machine bridging MVCC + HLC + Raft
  tlsutil/        TLS & mTLS configuration helpers
  transport/      TCP wire protocol & client/server
  wal/            Checksummed, fsynced write-ahead log
web/              React + TypeScript + Vite Control Plane frontend
docs/             Product documentation (architecture, api, deployment, security, operations, development)
specs/            TLA+ formal specifications
test/             End-to-end linearizability, membership, and fault-injection tests
```

---

## Prerequisites

- **Go:** 1.25+
- **Node.js & npm:** Node 18+ and npm (for `web/`)
- **Optional:** Docker & Docker Compose (for containerized multi-shard clusters), PostgreSQL 14+ (for production Control Plane storage)

---

## Configuration

Copy `.env.example` to `.env` (never commit `.env`) and set appropriate secrets before running in non-development mode:

```powershell
Copy-Item .env.example .env
```

Key environment variables:
- `KVCONTROL_LISTEN` — Control Plane listen address (default `127.0.0.1:8095`)
- `KVCONTROL_DB_DRIVER` — `sqlite` or `postgres`
- `KVCONTROL_DB_DSN` — SQLite file path or PostgreSQL connection string
- `KVCONTROL_DEV_MODE` — `true` for local dev convenience; must be `false` in production
- `KVCONTROL_JWT_SECRET` — Required in production (32+ bytes)
- `KVCONTROL_MFA_ENC_KEY` — Required in production (32-byte base64 or 64-char hex AES-256-GCM key)
- `KVNODE_ADMIN_SECRET` — Shared HMAC-SHA256 secret for mutating `/api/v1/cluster/*` and `/api/v1/ai/transfer` endpoints

---

## Quick Start (Local Development)

### 1. Build Binaries

```powershell
go build -o kvnode.exe ./cmd/kvnode
go build -o kvgateway.exe ./cmd/kvgateway
go build -o kvctl.exe ./cmd/kvctl
go build -o kvcontrol.exe ./cmd/kvcontrol
```

### 2. Run a 3-Node Raft Cluster

Start three `kvnode` instances in separate terminals:

```powershell
.\kvnode.exe -id 1 -listen 127.0.0.1:9001 -peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 -data .\data1 -http-listen 127.0.0.1:8081 -peer-http 1=127.0.0.1:8081,2=127.0.0.1:8082,3=127.0.0.1:8083
.\kvnode.exe -id 2 -listen 127.0.0.1:9002 -peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 -data .\data2 -http-listen 127.0.0.1:8082 -peer-http 1=127.0.0.1:8081,2=127.0.0.1:8082,3=127.0.0.1:8083
.\kvnode.exe -id 3 -listen 127.0.0.1:9003 -peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 -data .\data3 -http-listen 127.0.0.1:8083 -peer-http 1=127.0.0.1:8081,2=127.0.0.1:8082,3=127.0.0.1:8083
```

Or launch a two-shard cluster with `kvgateway` via Docker Compose:

```powershell
docker compose up --build
```

### 3. Run the Control Plane & Web Console

```powershell
.\kvcontrol.exe -listen 127.0.0.1:8095 -db-driver sqlite -db-dsn .\controlplane.db -dev-mode=true
```

In `web/`:

```powershell
npm install
npm run dev
```

Open `http://localhost:5173` for the Control Plane UI, or `http://127.0.0.1:8081/dashboard` for the embedded node dashboard.

---

## Testing

### Go Tests & Vet

```powershell
go test -count=1 ./...
go vet ./...
```

### Frontend Typecheck & Build

```powershell
cd web
npm run typecheck
npm run build
```

---

## Documentation

- System Architecture: [docs/architecture/system-overview.md](docs/architecture/system-overview.md)
- Federated Intelligence Architecture: [docs/architecture/federated-intelligence.md](docs/architecture/federated-intelligence.md)
- Control Plane Cluster & Node API: [docs/api/clusters-v2.md](docs/api/clusters-v2.md)
- Control Plane Intelligence API: [docs/api/intelligence-v2.md](docs/api/intelligence-v2.md)
- Security Architecture: [docs/security/security-architecture.md](docs/security/security-architecture.md)
- Enterprise Identity (OIDC / SAML / SCIM): [docs/security/enterprise-identity.md](docs/security/enterprise-identity.md)
- Encryption, KMS, SMTP, SIEM & Compliance: [docs/security/encryption-kms-compliance.md](docs/security/encryption-kms-compliance.md)
- Deployment Overview: [docs/deployment/overview.md](docs/deployment/overview.md)
- Docker & Compose: [docs/deployment/docker.md](docs/deployment/docker.md)
- Kubernetes & Operator: [docs/deployment/kubernetes.md](docs/deployment/kubernetes.md)
- Linux systemd: [docs/deployment/systemd.md](docs/deployment/systemd.md)
- Rolling Upgrades, Autoscaling & DR: [docs/operations/upgrades-autoscaling-dr.md](docs/operations/upgrades-autoscaling-dr.md)
- Developer Setup: [docs/development/setup.md](docs/development/setup.md)
- Node Data Plane endpoints (`/api/v1/kv/*`, `/api/v1/txn`, `/api/v1/status`, `/api/v1/metrics.json`, `/api/v1/cluster/*`) are served by `kvnode` when `-http-listen` is configured.

---

## Security Considerations

- **Production Fail-Closed Startup:** `kvcontrol` refuses to start with `KVCONTROL_DEV_MODE=false` if `KVCONTROL_JWT_SECRET` or `KVCONTROL_MFA_ENC_KEY` are missing or invalid.
- **Data Plane Admin Auth:** Mutating `/api/v1/cluster/*` and `POST /api/v1/ai/transfer` endpoints require HMAC-SHA256 signed requests (`X-KV-Timestamp`, `X-KV-Nonce`, `X-KV-Signature`) and reject non-loopback plain HTTP unless TLS is enabled.
- **SSRF Protection:** The Control Plane Data Plane poller blocks loopback, link-local, cloud metadata, and private network ranges unless explicitly permitted by configuration.

## Known Limitations

- `go test -race ./...` requires CGO with a 64-bit C toolchain (not available on 32-bit MinGW Windows setups).
- PostgreSQL integration tests require an external PostgreSQL test instance (`KVCONTROL_TEST_POSTGRES_DSN`).
