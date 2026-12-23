# Docker & Docker Compose Deployment Guide

## Images

- `Dockerfile`: Multi-stage `golang:1.26-bookworm` build producing non-root (`65532:65532`) distroless runtime image containing `kvnode`, `kvgateway`, and `kvctl`.
- `deploy/docker/Dockerfile.controlplane`: Multi-stage Node 22 + Go 1.26 build bundling the React Control Room UI (`web/dist`) with `kvcontrol`.

## Compose Topologies (`deploy/docker/`)

1. `compose.single-node.yml`: Single `kvnode` with persistent `/data` volume (`8081` HTTP, `9001` Raft TCP).
2. `compose.raft-3node.yml`: 3-node Raft cluster with graceful leadership-transfer shutdown (`18081–18083`).
3. `compose.enterprise-full.yml`: PostgreSQL 19 + `kvcontrol` + 3-node Raft shard + `kvgateway`. Requires explicit env secrets (`POSTGRES_PASSWORD`, `KVCONTROL_JWT_SECRET`, `KVCONTROL_MFA_ENC_KEY`) and isolates `controlplane-net` / `dataplane-net`.
4. `compose.monitoring-intelligence.yml`: Prometheus scrape configuration (`deploy/docker/prometheus.yml`) for Data Plane `/metrics` and Control Plane `/api/v2/health`.
