# Data Explorer Architecture

The KVStore Enterprise Data Explorer provides read-only key/value, shard placement, MVCC version history, TTL metadata, and 2PC transaction visibility across the Control Plane, Gateway, and Data Plane without accessing WAL or storage files directly.

## Architecture Flow

```mermaid
flowchart LR
  UI["React UI (/data, /transactions)"] -->|JWT/Cookie + RBAC + Audit| CP["kvcontrol (/api/v2/clusters/{id}/data/*)"]
  CP -->|SSRF-Validated HTTPS + dpauth Bearer| GW["kvgateway (/api/v1/data/*)"]
  CP -->|Direct Shard Fallback (Partial Aware)| KN["kvnode (/api/v1/data/*)"]
  GW -->|TopologySnapshot + Linearizable Leader RPC| KN
  GW -->|Read-Only Coordinator WAL Inspection| WAL["2PC Coordinator State"]
  KN -->|Raft ReadIndex / WaitApplied + RLock| MVCC["mvcc.Store (Read-Only)"]
```

## Responsibilities by Layer

1. **Data Plane (`internal/mvcc`, `internal/storage`, `internal/httpapi`):**
   - Authoritative source for committed MVCC versions, TTL metadata (`ExpiresAtNs`), tombstones, migration fences, and prepared-intent booleans.
   - Exposes `/api/v1/data/*` guarded by offline `dpauth` scopes (`data:read`, `data:keys:list`, `data:history:read`, `data:transactions:read`, `data:metadata:read`, `data:export`) and per-IP rate limiting (`429`).
   - Explorer queries are strictly read-only (`GET` only; `405` on mutating methods).
2. **Gateway (`cmd/kvgateway`):**
   - Resolves exact keys against the active `TopologySnapshot` (`X-KV-Topology-Version`, rejecting stale versions with `409 routing_stale`).
   - Executes bounded multi-shard scatter-gather pagination with explicit per-shard status and `partial: true` reporting if any shard is unavailable.
   - Exposes coordinator WAL 2PC transaction state without leaking raw uncommitted values.
3. **Control Plane (`internal/controlplane`):**
   - Validates tenant/organization/cluster ownership (`scope.OrgID`), RBAC role permissions, and API key scopes before proxying via SSRF-hardened `dataplane.Client`.
   - Emits non-sensitive audit events (`data.key.read`, `data.keys.list`, `data.history.read`, `data.export.start`, `data.export.complete`) without recording key values or credentials.
4. **Why Read-Only (No Inline Edit UI):**
   - Conditional compare-and-set HTTP edits are intentionally omitted in Phase 9 to preserve Raft/MVCC write safety and keep the Explorer strictly read-only (`POST`/`PUT`/`DELETE` rejected with `405`).
