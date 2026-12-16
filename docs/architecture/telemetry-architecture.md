# KVStore Enterprise — Telemetry Architecture

## Overview

Phase 10 transforms KVStore Enterprise's node-local `internal/metrics` instrumentation into a persistent, multi-tenant telemetry, historical monitoring, and alerting platform without introducing a synchronous runtime dependency from the Data Plane to the Control Plane.

## Architecture Principles

1. **Zero Data Plane Blocking:** Raft consensus, MVCC reads/writes, 2PC coordination, and Gateway shard routing never block on telemetry collection, Control Plane reachability, or webhook notifications.
2. **Scoped Sender Identity:** Nodes and Gateways authenticate to `POST /api/v2/telemetry/ingest` using short-lived `dpauth` tokens carrying `telemetry:write` scope (`org`, `cid`, `sub`, `jti`, `exp`), verified offline by `dpauth.Verifier` plus DB revocation lookup and registered-sender validation.
3. **Strict Cardinality & Label Governance:** Only allowlisted infrastructure labels (`shard`, `node_id`, `role`, `group`, `op`, `status`, `route`, `kind`) are accepted; key names, values, secrets, and user IDs are rejected before persistence.
4. **Reset-Safe Rollups & Honest Missing Data:** Counter resets during node restarts are handled monotonically without emitting negative rates, and query responses report `missing_intervals` rather than interpolating zeros across outages.

## End-to-End Pipeline

```mermaid
flowchart LR
    subgraph DataPlane["Data Plane (kvnode / kvgateway)"]
        M["internal/metrics.Registry + Raft / Storage / 2PC / Backup Hooks"]
        C["telemetry.CollectNodeSamples / CollectGatewaySamples"]
        S["telemetry.Shipper (Bounded Queue + FIFO Disk Spool)"]
        M --> C --> S
    end

    subgraph ControlPlane["Control Plane (kvcontrol)"]
        I["POST /api/v2/telemetry/ingest (dpauth telemetry:write)"]
        V["Schema / Skew / Cardinality / Registered Sender Check"]
        DB["telemetry_batches + telemetry_samples + telemetry_aggregates (SQLite / PostgreSQL)"]
        R["Rollup & Retention Workers (1m / 5m / 1h / 1d)"]
        Q["Downsampled Query Engine (/api/v2/telemetry/query)"]
        A["Persistent Alert Engine + Signed SSRF-Safe Webhooks"]
        I --> V --> DB
        DB --> R --> DB
        DB --> Q
        DB --> A
    end

    UI["React Monitoring & Alerts UI (/monitoring, /alerts)"]

    S -- "Async HTTPS + Jittered Retry" --> I
    Q --> UI
    A --> UI
```
