# KVStore Enterprise Control Plane — Federated Intelligence API (`/api/v2/intelligence`)

All Intelligence v2 routes require valid Control Plane authentication (`Authorization: Bearer ...`, `kv_access` cookie + `X-CSRF-Token` on `POST`, or scoped `X-API-Key`), enforce tenant isolation via `requireClusterPerm`, apply API rate limiting, and enforce exact RBAC/API-key permissions.

---

## Endpoints

### 1. `GET /api/v2/intelligence/overview`
- **Permission:** `analytics:read`
- **Query Params:** `org_id` (optional if single org / API key), `refresh=true|false`
- **Response (`200 OK`):** `FleetOverviewResponse` containing fleet health summary, per-cluster `ClusterOverviewItem` (`health_score`, `active_anomalies`, `critical_findings`, `forecast_risks`, `latest_root_cause`, `data_quality`), `top_findings`, and `top_forecast_risks`.

### 2. `GET /api/v2/intelligence/clusters/{clusterId}/health`
- **Permission:** `analytics:read`
- **Query Params:** `window_hours` (`1..720`, default `1`)
- **Response (`200 OK`):** `ClusterSnapshot` containing `nodes` (`NodeSignalSummary`), `gateway` (`GatewaySignals`), `shard_imbalance` (`ShardImbalanceSummary`), `data_quality`, and recent ops/migrations/backups/alert transitions.

### 3. `GET /api/v2/intelligence/clusters/{clusterId}/anomalies`
- **Permission:** `analytics:read`
- **Query Params:** `severity` (`info|warning|critical`), `window_hours` (`1..720`), `refresh=true|false`, `limit` (`1..500`), `offset` (`0..10000`)
- **Response (`200 OK`):** `{ items: IntelligenceFinding[], baselines: IntelligenceBaseline[], data_quality, algo_version }`

### 4. `GET /api/v2/intelligence/clusters/{clusterId}/correlations`
- **Permission:** `analytics:read`
- **Query Params:** `window_hours`, `refresh=true|false`, `limit`, `offset`
- **Response (`200 OK`):** `{ items: IntelligenceCorrelation[], events?: DistributedEvent[], algo_version }`

### 5. `GET /api/v2/intelligence/clusters/{clusterId}/investigations`
- **Permission:** `analytics:read`
- **Query Params:** `limit` (`1..200`), `offset`
- **Response (`200 OK`):** `{ items: IntelligenceInvestigation[], algo_version }`

### 6. `POST /api/v2/intelligence/clusters/{clusterId}/investigations`
- **Permission:** `intelligence:investigate` (plus creator RBAC check on API keys)
- **Body (optional JSON):** `{ node_id?, shard_id?, window_from?, window_to?, trigger? }`
- **Audit Event:** `intelligence.investigation.created`
- **Response (`201 Created`):** `InvestigationDetail` (`investigation`, `evidence`, `affected_components`, `alternative_hypotheses`, `recommendations`, `data_quality`).

### 7. `GET /api/v2/intelligence/investigations/{id}`
- **Permission:** `analytics:read`
- **Response (`200 OK` | `404 Not Found` cross-tenant):** `InvestigationDetail` scoped strictly to caller's `org_id`.

### 8. `GET /api/v2/intelligence/clusters/{clusterId}/forecasts`
- **Permission:** `analytics:read`
- **Query Params:** `horizon_hours` (`1..720`, default `24`), `refresh=true|false`
- **Response (`200 OK`):** `{ items: IntelligenceForecast[], algo_version }`

### 9. `POST /api/v2/intelligence/query`
- **Permission:** `ai:query`
- **Body JSON:** `{ cluster_id?, question }` (`question` `1..512` chars)
- **Audit Event:** `intelligence.query`
- **Response (`200 OK`):** `QueryResponse` (`query_id`, `intent`, `status`: `answered|insufficient_data|rejected`, `answer`, `confidence`, `freshness_sec`, `coverage_ratio`, `evidence[]`, `missing_info[]`, `algo_version`).

### 10. `GET /api/v2/intelligence/history`
- **Permission:** `analytics:read`
- **Query Params:** `cluster_id` (validated against org), `limit` (`1..200`), `offset`
- **Response (`200 OK`):** `{ items: IntelligenceQueryRecord[], algo_version }`
