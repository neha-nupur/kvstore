# Shard Placement & Capacity-Aware Scheduling

## Scheduling Inputs (`internal/controlplane/sharding/planner.go`)

`Planner.PlanPlacement` evaluates nodes deterministically (sorted by `RaftNodeID`, then `NodeID`):
1. Node registration status (`removed`, `unreachable`, and `degraded` rejected).
2. Active shard placements (`shard_placements`) and unexpired capacity reservations (`shard_capacity_reservations`).
3. Resource capacity (`cpu_capacity`, `mem_capacity_mb`, `disk_capacity_mb`): missing metrics are explicitly flagged as `telemetry_status: "unknown"` (never fabricated as zero). If `min_cpu_cores`, `min_mem_mb`, or `min_disk_mb` thresholds are requested on nodes with unknown telemetry, those nodes are safely rejected.
4. Failure domains (`failure_domain`): pass 1 selects distinct failure domains across replicas before falling back (unless `require_failure_domain_diversity=true`).
5. Live Data Plane reachability probe via `FetchNodeStatus` when `HTTPAddr` is present.

## Imbalance Scoring

`Planner.AnalyzeImbalance` computes observed key ratio `maxKeys / max(minKeys, 1)` strictly when all shards report measured `ObservedKeys`. If any shard lacks telemetry, `telemetry_complete` is reported `false` and no synthetic imbalance ratio is fabricated.
