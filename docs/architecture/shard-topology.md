# Shard Topology Architecture

## Source-of-Truth Boundaries

- **Data Plane Raft consensus is authoritative** for actual replica voters, learners, leader identity, terms, and committed log indices.
- **Control Plane shard metadata** (`shards`, `shard_placements`, `shard_topologies`) records logical partition boundaries, desired placement metadata, capacity telemetry, ownership epochs, and published topology versions. It never unilaterally declares a node to be an active Raft voter or learner without Data Plane verification.
- **Data Plane Independence:** `kvgateway` and `kvnode` operate cleanly without `kvcontrol` connectivity using locally loaded or static `-shards` topology.

## Shard Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> creating
    creating --> active
    creating --> degraded
    creating --> recovering
    creating --> offline
    creating --> failed
    active --> degraded
    active --> migrating
    active --> recovering
    active --> offline
    active --> failed
    degraded --> active
    degraded --> migrating
    degraded --> recovering
    degraded --> offline
    degraded --> failed
    migrating --> active: paused/cancelled pre-cutover
    migrating --> cutting_over
    migrating --> degraded
    migrating --> failed
    cutting_over --> active
    cutting_over --> recovering
    cutting_over --> offline
    cutting_over --> failed
    recovering --> active
    recovering --> degraded
    recovering --> offline
    recovering --> failed
    offline --> recovering
    offline --> active
    failed --> recovering
    failed --> offline
```

Illegal transitions (e.g., `creating -> cutting_over`, `failed -> migrating`) are rejected both in `shard.ValidateShardTransition` and inside Control Plane `UpsertShard` database transactions.

## Versioned Topology Snapshot

Each published `TopologySnapshot` (`internal/shard/topology.go`) contains `ClusterID`, strictly increasing `Version`, `Strategy` (`hrw` or `range`), validated `ShardDescriptor` entries (key range `[StartKey, EndKey)`, `OwnerEpoch`, `State`, TCP/HTTP endpoints), and canonical SHA-256 `Digest`.
