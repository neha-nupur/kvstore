# KVStore Enterprise System Architecture

## Architectural Planes

KVStore Enterprise separates strong-consistency data serving from multi-tenant management, analytics, and presentation:

1. **Data Plane (`cmd/kvnode`, `cmd/kvgateway`, `cmd/kvctl`):**
   - **Raft Consensus (`internal/raft`):** Leader election with PreVote, log replication with fast conflict back-off, crash-safe log compaction and snapshot installation (`InstallSnapshot`), linearizable reads (`ReadIndex`), leadership transfer, non-voting learners, and joint-consensus membership changes.
   - **MVCC & Transactions (`internal/mvcc`, `internal/storage`, `internal/hlc`):** Hybrid Logical Clock ordering, snapshot isolation, first-committer-wins conflict detection at Raft apply time, garbage collection, and two-phase commit (`2PC`) intents.
   - **Durable WAL (`internal/wal`):** Checksummed, fsynced write-ahead log for Raft state, snapshots, and cross-shard coordinator recovery.
   - **Backup Engine (`internal/backup`):** Consistent snapshot + WAL chain backups with AEAD encryption and PITR validation.
   - **Sharding & Gateway (`internal/shard`, `cmd/kvgateway`):** Rendezvous (HRW) routing, topology versioning, live shard migration, and cross-shard 2PC coordinator.
   - **HTTP API & Embedded Dashboard (`internal/httpapi`):** KV operations, transactions, MVCC Explorer, Prometheus/JSON metrics, SSE streams, and HMAC-SHA256 authenticated cluster administration.

2. **Control Plane (`cmd/kvcontrol`, `internal/controlplane/*`):**
   - Multi-tenant organizations, projects, environments, teams, quotas, RBAC, API keys, authentication, MFA, and tamper-evident auditing.
   - SQLite (local development) and PostgreSQL (production) persistence with transactional SQL migrations.
   - Durable, lease-fenced Raft membership operations, cluster health polling, drift detection, backup/restore coordination, shard topology planning, telemetry ingestion/alerting, enterprise identity (SSO/SCIM/SMTP/KMS/SIEM), and infrastructure provisioning orchestration.

3. **Intelligence Plane (`internal/controlplane/intelligence`, `internal/ai`):**
   - **Node-local (`internal/ai`):** Standalone statistical anomaly advisor, leadership scoring, adaptive tuner, and optional explainer hook.
   - **Federated (`internal/controlplane/intelligence`):** Cross-node/cross-cluster telemetry aggregation, anomaly detection, event correlation, evidence-backed Root Cause Analysis (RCA), linear forecasting, and deterministic NL operations assistant.

4. **Presentation Layer (`web/`):**
   - React 18 + TypeScript + Vite + Tailwind CSS operator console communicating over `/api/v2/*`.

## Core Availability Guarantee

Ordinary Data Plane key-value reads, writes, transactions, and Raft replication remain operational even when the Control Plane, Intelligence Plane, external identity providers, SMTP servers, or SIEM destinations are temporarily unreachable.
