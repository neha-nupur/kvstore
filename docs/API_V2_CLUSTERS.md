# KVStore Enterprise Control Plane — Cluster Management API (`/api/v2/clusters`)

## Scope and Boundaries

- **Registration is not provisioning:** `POST /api/v2/clusters` and `POST /api/v2/clusters/{clusterId}/nodes` register tenant-scoped metadata only. They do not spawn `kvnode` or `kvgateway` processes.
- **Health inspection is not lifecycle execution:** `GET /health` and `POST /health/refresh` perform read-only Data Plane observation via `dataplane.Aggregator`.
- **Quorum validation is read-only:** `POST /quorum/validate` evaluates `cluster.EvaluateQuorum` against the latest live observation snapshot and never mutates Raft membership.

## Authentication & Tenant Resolution

- Requires `Authorization: Bearer <jwt>`, `kv_access` cookie (+ `X-CSRF-Token` for state-changing requests), or `X-API-Key: kva_...`.
- Organization scope is derived server-side from the caller's verified membership (`org_memberships`) or API key (`api_keys.org_id`). Multi-org JWT users may pass `?org_id=<id>` or `X-Org-ID: <id>` as a selector, which is verified against `GetOrgMembership`.
- Cross-tenant resource lookups return `404 Not Found`.

## Endpoints

| Method | Endpoint | Required Permission | Purpose |
|---|---|---|---|
| `POST` | `/api/v2/clusters` | `cluster:write` | Register cluster metadata (`201 Created`) |
| `GET` | `/api/v2/clusters` | `cluster:read` | List clusters (`limit` 1–100, `offset`, `project_id`, `environment_id`, `status`, `include_archived`) |
| `GET` | `/api/v2/clusters/{clusterId}` | `cluster:read` | Get cluster metadata |
| `PATCH` | `/api/v2/clusters/{clusterId}` | `cluster:write` | Update permitted metadata (`name`, `description`, `region`, `gateway_url`, `replication_factor`, `desired_state`, `config_json`) |
| `DELETE` | `/api/v2/clusters/{clusterId}` | `cluster:archive` | Archive cluster metadata (non-destructive) |
| `GET` | `/api/v2/clusters/{clusterId}/health` | `cluster:health:read` | Return cached live health + quorum status |
| `POST` | `/api/v2/clusters/{clusterId}/health/refresh` | `cluster:health:refresh` | Trigger bounded read-only Data Plane poll |
| `POST` | `/api/v2/clusters/{clusterId}/nodes` | `node:write` | Register node metadata (`201 Created`) |
| `GET` | `/api/v2/clusters/{clusterId}/nodes` | `node:read` | List registered nodes (paginated) |
| `GET` | `/api/v2/clusters/{clusterId}/nodes/{nodeId}` | `node:read` | Get node metadata |
| `PATCH` | `/api/v2/clusters/{clusterId}/nodes/{nodeId}` | `node:write` | Update permitted node metadata (`name`, `tcp_addr`, `http_addr`, `role`) |
| `POST` | `/api/v2/clusters/{clusterId}/quorum/validate` | `cluster:quorum:validate` | Evaluate fail-closed quorum safety for `stop \| restart \| pause \| delete \| scale_down` |

## Health & Quorum Semantics

- **Health states:** `healthy`, `degraded`, `unavailable`, `unknown`. Unavailable metrics are omitted (`null`), never fabricated as `0`.
- **Staleness:** Cached observations older than `StaleAfter` (default `15s`) set `"stale": true`, and `EvaluateQuorum` fails closed (`allowed: false`).
- **Gateway separation:** Gateway reachability and shard counts are reported under `gateway` separately from Raft `nodes`.

## Example: Register Cluster & Validate Quorum

```json
// POST /api/v2/clusters
{
  "project_id": "proj_...",
  "environment_id": "env_...",
  "name": "Primary Local",
  "slug": "primary-local",
  "region": "local",
  "gateway_url": "http://127.0.0.1:8090",
  "replication_factor": 3
}
```

```json
// POST /api/v2/clusters/{clusterId}/quorum/validate
{ "operation": "restart" }
```

## Frontend UI Routes (`web/`)

- `/clusters` — Clusters list (`ClustersPage.tsx`), health summary cards (`healthy`, `degraded`, `unavailable`, `unknown`), search/scope/health filters, pagination, Register Cluster modal (`cluster:write`), and Archive confirmation (`cluster:archive`).
- `/clusters/:clusterId` — Cluster overview (`ClusterDetailPage.tsx`), live health & gateway panel (`cluster:health:read`), bounded health refresh (`cluster:health:refresh`), live point-in-time snapshot metrics (unavailable values shown as `Unavailable`, no fabricated historical graphs), registered vs. live node table (`node:read` / `node:write`), and read-only quorum safety validation (`cluster:quorum:validate`).

