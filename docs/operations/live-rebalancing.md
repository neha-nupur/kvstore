# Live Shard Rebalancing Workflow

## Migration Lifecycle

```mermaid
flowchart LR
    P["planned"] --> R["running: reserve_capacity -> prepare_destination -> export_snapshot -> import_snapshot -> replay_wal -> wait_transactions"]
    R -->|pre-cutover pause| Paused["paused"]
    Paused -->|resume| R
    R -->|pre-cutover cancel| Canc["cancelled"]
    R -->|unresolved 2PC| Blk["blocked"]
    Blk -->|2PC cleared + resume| R
    R -->|enter irreversible cutover| Cut["cutting_over: fence_source -> tail WAL -> verify_digest -> cutover_topology -> verify_gateway -> optional cleanup_source"]
    Cut -->|digest ok + topology v+1| Done["completed"]
    Cut -->|digest mismatch / error| Fail["failed (cancel rejected)"]
```

## Consistency & Safety Guarantees

1. **Snapshot + WAL Delta Sync:** Exports MVCC versions, applied dedup txns, and prepared intents at linearizable read index (`POST /api/v1/cluster/shard/export`), imports through destination Raft (`opImportPartition`), and replays post-snapshot committed WAL entries (`opImportPartition` / `ReplayMatchedEntries`).
2. **2PC Barrier:** Inspects source pending intents and `kvgateway` `GET /api/v1/cluster/xtxn/pending`. Unresolved distributed transactions block cutover cleanly (`state = blocked`, `blocked_reason`) rather than corrupting in-flight 2PC transactions.
3. **Raft Source Fencing:** Before publishing `TopologyVersion + 1`, `fence_source` commits `opSetFence` through source Raft (`mvcc.ErrRangeFenced`) and drains any post-fence WAL tail so stale owners cannot accept writes after cutover.
4. **SHA-256 Digest Verification:** Compares source and destination linearizable partition live-key counts and deterministic sorted SHA-256 digests before updating gateway routing.
5. **Cancellation Safety:** Cancellation is permitted safely before `cutover_started=true`, and rejected (`409 Conflict`) once source fencing / cutover starts.
