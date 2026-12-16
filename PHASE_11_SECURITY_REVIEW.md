# KVStore Enterprise — Phase 11 Security Review

---

## 1. Threat Model & Implemented Controls

| Control Area | Requirement | Implementation & Verification |
|---|---|---|
| **Tenant Isolation** | Zero cross-organization visibility of findings, investigations, forecasts, or NL queries | Every DB read/write in [intelligence.go](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/internal/controlplane/db/intelligence.go) and service call in [intelligence/](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/internal/controlplane/intelligence) predicates on server-resolved `org_id`. Cross-tenant cluster/investigation/query probes return `404 Not Found` (`TestIntelligenceAPI_RBACTenantIsolationAndValidation`, `TestIntelligencePersistenceSQLite`). |
| **RBAC & API Key Scope Parity** | Enforce granular permissions without privilege escalation | `GET` endpoints require `analytics:read`, `POST .../investigations` requires `intelligence:investigate`, and `POST /query` requires `ai:query`. `requireClusterPerm` verifies both API key `Scopes` AND key creator's live org role (`TestIntelligenceAPI_RBACTenantIsolationAndValidation`). |
| **Read-Only Query & SQL Safety** | Prevent SQL injection, arbitrary DB execution, or Data Plane mutations via NL queries | `Ask` rejects SQL keywords/comments (`;`, `--`, `drop table`, `delete from`, `insert into`, `update `, `alter table`, etc.) and mutating commands (`transfer leadership`, `remove node`, `migrate shard`, `restore backup`) with `status: "rejected"`, and never executes arbitrary SQL. |
| **Secret & Payload Redaction** | Prevent credentials/tokens/passwords from leaking into logs, DB evidence, or UI | `RedactSensitive` scans summaries, backup failure reasons, titles, and questions for credential markers (`secret`, `password`, `token`, `bearer `, `authorization`, `private_key`, `api_key`, `apikey`) and strips matches (`TestDistributedEdgeCasesDuplicatesOutOfOrderRedactionAndMaintenance`). |
| **Bounded Resource & Cardinality Safety** | Protect Control Plane CPU/DB from unbounded scans or query abuse | Explicit caps on `window_hours` (`1..720`), `horizon_hours` (`1..720`), `limit` (`<=500`), `offset` (`<=10000`), question length (`<=512`), `MaxClustersPerOverview=25`, `MaxSeriesPerAnalysis=200`, bounded background worker semaphore (`MaxConcurrentEvaluations=4`), and 30-day retention pruning (`PurgeIntelligenceBefore`). |
| **Data Plane Safety** | Intelligence must not disrupt consensus, KV writes, shards, or restores | `intelligence.Service` holds zero `raft.Node`, `storage.Engine`, `kvgateway`, or write handles on Data Plane nodes. |

---

## 2. Residual Limitations & Operational Notes

- **External `Explainer` Disabled by Default:** Core Phase 11 intelligence and NL answering operate 100% offline/deterministically; operators opting into an external `Explainer` must enforce secret management outside source files and monitor egress policy.
- **Unauthenticated Postgres & Linux Race Check on Windows Host:** PostgreSQL 19 migration `0010` persistence and Go `-race` verification should run in the Linux CI job (`KVCONTROL_TEST_POSTGRES_DSN`) when authorized to push, unless local Postgres 19 verification is run against an isolated temporary instance.
