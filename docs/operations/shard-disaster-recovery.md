# Shard Disaster Recovery & Backup Integration

## Topology-Aware Backup Manifests (`internal/backup`)

- Shard backup `Manifest` and `ExportBundle` records now preserve `TopologyVersion`, `RoutingStrategy`, `KeyRangeStart`, `KeyRangeEnd`, and `OwnerEpoch` (including inside `ShardRecoveryRef` for `sharded_cluster` backups).
- `ExportShardPartition` and `TakeSnapshot` capture Raft-consistent MVCC data, pending 2PC intents, and active `FencedPartitions` (so Raft snapshots carry partition fences across restarts and follower catchups).

## Cluster Identity Conflict Prevention

- `RestoreOptions.DisallowOriginClusterID` (combined with requiring `NewClusterID` or explicit `RewireToSingleNode` / `IsolatedMembership`) refuses restoring a backup onto an un-isolated node with an active live cluster identity (`ErrInvalidTarget`).
- **Consistency Note:** Multi-shard backups recover each shard to its verified snapshot + WAL boundary alongside `coordinator.wal` decisions; shards remain independently linearizable rather than sharing a cluster-wide stop-the-world barrier.
