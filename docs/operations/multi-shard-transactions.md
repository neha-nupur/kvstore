# Multi-Shard Transactions During Topology Changes

## 2PC Coordinator Integration (`cmd/kvgateway/coordinator.go`)

- Cross-shard `/api/v1/xtxn` transactions persist `recBegin`, `recCommitDecision`/`recAbortDecision`, and `recDone` with `fsync` in `coordinator.wal`.
- When `kvgateway` reloads shard topology (`POST /api/v1/cluster/topology/reload`), `coordinator.SetClients` atomically updates participant shard Raft clients under `co.mu`.
- `GET /api/v1/cluster/xtxn/pending` (Admin-HMAC) inspects both WAL entries (`begin` without `done`) and active in-flight transactions so operators and the Phase 8 rebalancer observe undecided or pending-resolution 2PC transactions.

## Honest Consistency Guarantees & Limitations

- During `wait_transactions`, `sharding.Service` refuses to cross into `cutting_over` until source shard `pending_intents == 0` AND gateway `pending_txns == 0` (transitioning to `blocked` if unresolved after `TxnWaitTimeout`).
- Uncommitted prepared intents (`opPrepare` without `opCommitPrepared`) remain locked and invisible to MVCC readers across partition export/import (`ExportPartition` / `ImportPartition` preserve `Intents` and `KeyLocks`).
- **Known Limitation:** A brief unavailable/retry window exists between source `fence_source` (`opSetFence`) and `kvgateway` adopting `TopologyVersion + 1`; callers should treat `409 shard_fenced` / `routing_stale` by refreshing topology and retrying idempotently.
