# Shard Routing & Gateway Integration

## Deterministic Key-to-Shard Strategies

1. **Rendezvous Hashing (`hrw`)**: Uses unseeded SHA-256 scoring over `(shardID, key)` (`shard.Ring.ShardFor`), routing only across shards in routable states (`active`, `degraded`, `migrating`, `cutting_over`).
2. **Half-Open Key-Range Partitions (`range`)**: Validates strictly non-overlapping `[StartKey, EndKey)` boundaries (`EndKey == ""` denotes `+infinity`). Uncovered gaps return `ErrUnknownShard` (`404 unknown_shard`); non-routable shards return `ErrShardUnavailable`.

## Stale Topology Detection, Cache Refresh & Write Fencing

- `kvgateway` maintains a thread-safe `TopologySnapshot` (`topoMu`) initialized from `-shards` on startup and updated atomically via Admin-HMAC `POST /api/v1/cluster/topology/reload` (`ReloadTopology`) or an optional bounded pull refresher (`WithTopologyRefresher`).
- Callers may supply `X-KV-Topology-Version`:
  - If `clientVersion < gateway.Version`, `kvgateway` rejects the stale request with `409 Conflict` (`code: "routing_stale"`, `X-KV-Topology-Version: <active>`).
  - If `clientVersion > gateway.Version`, `kvgateway` triggers a bounded single refresh if a refresher is attached.
- Post-cutover writes reaching a fenced former owner are rejected at Raft commit/apply time (`mvcc.ErrRangeFenced` / `storage.ErrFenced`) and surfaced cleanly as `409 Conflict` (`code: "shard_fenced"`) without silent duplicate retries.

## Write Idempotency on Reroutes

`PUT /api/v1/kv/{key}`, `DELETE /api/v1/kv/{key}`, `POST /api/v1/txn`, and `POST /api/v1/xtxn` honor `Idempotency-Key` with a bounded TTL response cache (`4096` cap, 5-minute TTL) computing SHA-256 over method + path + request body; payload reuse conflicts return `409 idempotency_conflict`.
