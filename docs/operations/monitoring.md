# Operations Guide — Monitoring & Telemetry

## Enabling Telemetry Shipping on Data Plane Processes

### `kvnode` Flags

Start `kvnode` with optional asynchronous telemetry flags (`cmd/kvnode/main.go`):

- `-telemetry-url`: Control Plane ingestion endpoint (e.g., `https://kvcontrol.internal:8095/api/v2/telemetry/ingest`)
- `-telemetry-org`: Organization ID
- `-telemetry-cluster`: Cluster ID
- `-telemetry-shard`: Optional shard identifier
- `-telemetry-token`: Short-lived `dpauth` bearer credential with `telemetry:write` scope
- `-telemetry-interval`: Collection interval (default `15s`)
- `-telemetry-spool-dir`: Optional disk spool directory bounded at `4 MiB` FIFO

If `-telemetry-url` is unset, `kvnode` continues operating with local `/api/v1/metrics` and `/api/v1/metrics.json` endpoints only.

### `kvgateway` Flags

`kvgateway` (`cmd/kvgateway/main.go`) supports the same `-telemetry-*` flags and serves unified `/api/v1/metrics` and `/api/v1/metrics.json` endpoints protected by `dpauth` `metrics:read`.

## Issuing Scoped Ingestion Credentials

Operators with `telemetry:manage` permission can mint short-lived `telemetry:write` tokens (max 30 days) via:

- **UI:** `/monitoring` → **Retention & Collector Credentials** → **Issue telemetry:write Token**
- **API:** `POST /api/v2/clusters/{clusterId}/telemetry/credentials`

Tokens can be revoked immediately via `DELETE /api/v2/clusters/{clusterId}/client-credentials/{credId}`.

## Reading Dashboards Honestly

In `/monitoring`:

- Missing telemetry gaps inside a query window are surfaced as amber **Partial telemetry** banners rather than interpolated zeros.
- **Ingestion Senders & Liveness** flags senders silent for > 120 seconds as `Stale`.
