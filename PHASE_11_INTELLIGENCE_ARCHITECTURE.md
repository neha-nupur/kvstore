# KVStore Enterprise — Phase 11 Intelligence Architecture

- **Version:** `intel.v1`
- **Package:** [internal/controlplane/intelligence](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/internal/controlplane/intelligence)

---

## 1. End-to-End Architecture

```mermaid
flowchart LR
    DP["Data Plane (kvnode / kvgateway)"] -->|telemetry.v1 batches| ING["Phase 10 Telemetry Ingest"]
    DP -->|status probes| AGG["Control Plane Aggregator"]
    ING --> TSDB[(telemetry_samples & aggregates)]
    AGG --> CPDB[(clusters / nodes / ops / shards / backups / alerts)]

    subgraph CP["Federated Intelligence Plane (internal/controlplane/intelligence)"]
        FED["Federation Service (federation.go)"]
        ANOM["Anomaly Engine (anomaly.go)"]
        CORR["Correlation Engine (correlation.go)"]
        RCA["Distributed RCA Engine (rca.go)"]
        FC["OLS Forecast Engine (forecast.go)"]
        NL["NL Assistant Planner (assistant.go)"]
    end

    TSDB --> FED
    CPDB --> FED
    FED --> ANOM --> IDB[(0010 Intelligence Tables)]
    FED --> CORR --> IDB
    ANOM --> RCA
    CORR --> RCA
    RCA --> IDB
    TSDB --> FC --> IDB
    IDB --> NL
    FED --> NL --> IDB
    CP --> API["/api/v2/intelligence/* (RBAC + Tenant Scoped)"] --> UI["React Intelligence Center (/analytics & /assistant)"]
```

---

## 2. Core Design Invariants

1. **Data Plane Independence:** `kvnode` and `kvgateway` never depend on `internal/controlplane/intelligence` during consensus, MVCC transactions, routing, or backups. Temporary Control Plane or Intelligence unavailability never stops Data Plane availability.
2. **Advisory-Only Boundary:** The Intelligence Plane never joins Raft, never issues membership changes, never migrates shards, never restores backups, and never writes KV data.
3. **Honest Completeness & Epistemic Rigor:**
   - Missing telemetry senders (`telemetry_ingestion_state` absent) and stale senders (`last_seen_at > staleAfter`) are surfaced in `DataQuality` rather than treated as `0.0`.
   - Correlations explicitly classify provenance as `observed`, `strongly_correlated`, `hypothesized`, or `confirmed` — temporal coincidence within `SkewTolerance` never claims causality.
   - RCA explicitly marks investigations `undetermined` with low capped confidence (`<= 0.35`) when reporting coverage is empty or insufficient.
   - Uncollected host/per-shard metrics (`host_disk_free_bytes`, `host_cpu_utilization_pct`, `per_shard_gateway_latency_ms`) are returned in `DataQuality.UnavailableSignals`.

---

## 3. Algorithms & Bounds

| Component | Algorithm / Method | Operational Bounds | Limitations |
|---|---|---|---|
| **Telemetry Federation** | Cross-sender sample & metadata join (`BuildClusterSnapshot`) | `MaxClustersPerOverview=25`, `MaxNodesPerCluster=64`, `MaxSeriesPerAnalysis=200`, `MaxTimeWindow=30d` | Bounded sample pull (`2000` raw samples/eval); relies on Data Plane shippers being enabled |
| **Anomaly Detection** | Rolling mean/stddev, Median/MAD modified Z-score, EWMA (`alpha=0.25`), split-window change-point, cross-node peer MAD divergence, hard safety guardrails (`raft_wal_failures_total`, `backup_failure_total`) | Per-cluster series cap (`200`), finding cooldown (`10m`), maintenance attenuation on active operations/migrations | Stationary statistical thresholds; seasonal multi-week periodicity requires multi-week rollup retention |
| **Event Correlation** | Bounded temporal window + clock-skew tolerance (`5s`) across normalized telemetry deltas, node staleness, ops, migrations, backups, and alerts | `MaxCorrelationWindow=6h` | Observational/heuristic rules; does not prove causation without additional confirmation |
| **Distributed RCA** | Evidence weighted aggregator (`finding`, `correlation`, `backup`, `node_state`), deterministic confidence = `evidenceFactor * (0.35 + 0.65 * coverageRatio)`, alternative hypothesis generator | Capped timeline (`25` events), explicit `undetermined` fallback | Rule-driven diagnostic hypotheses; custom cluster failure modes require adding rule patterns |
| **Forecasting** | Ordinary Least Squares (OLS) linear regression over elapsed hours with 95% prediction interval (`1.96 * stdErr`), damped `>= 0` clamp | `MinPoints=6`, `Horizon=1..720h`, `R^2 < 0.4` uncertainty note | Linear approximation; disk exhaustion dates intentionally omitted unless host disk capacity quota telemetry exists |
| **NL Assistant** | Deterministic regex/keyword intent planner (`8` operational intents), SQL/mutation blocker, strict evidence citation + optional `Explainer` hook | `MaxQuestionLength=512`, strictly read-only, sanitized query audit | Unrecognized phrasings route to bounded `incident_summary` rather than free-form execution |
