# Shard Migration Crash Recovery

## Control Plane & Worker Failure Handling

```mermaid
flowchart TD
    Boot["Control Plane / Reconciler Startup"] --> Query["List incomplete shard_migrations"]
    Query --> Lease{"Lease unexpired?"}
    Lease -->|Yes| Skip["Wait safely; do not steal active lease"]
    Lease -->|No| Cut{"cutover_started?"}
    Cut -->|No| PreState{"paused or blocked?"}
    PreState -->|Yes| WaitOp["Preserve state for operator/2PC clearance"]
    PreState -->|No| Resume["Acquire higher fence_token + Resume pre-cutover steps"]
    Cut -->|Yes| Topo{"Published topology > version_from?"}
    Topo -->|Yes| Complete["Reconcile state -> completed"]
    Topo -->|No| FailExplicit["Mark failed (cutover_interrupted); require operator fence audit"]
```

## Fencing & Lease Rules

- Cluster migrations serialize via `shard_worker_locks` (`AcquireShardLock`, `RenewShardLock` requiring `lease_expires_at > now`, monotonic `fence_token`).
- Lease renewal loss cancels the worker's execution context immediately; stale fence tokens are rejected by `UpdateMigration` (`repository.ErrStaleWorker`).
- Obsolete source keys are purged ONLY after verified completion (`cleanup_source`), while source Raft partition fences remain active so stale callers can never silently recreate pruned keys.
