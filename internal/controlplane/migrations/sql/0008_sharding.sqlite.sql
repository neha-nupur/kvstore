-- 0008_sharding.sqlite.sql: Phase 8 multi-shard topology, placements, reservations, live migrations, and worker locks.

CREATE TABLE IF NOT EXISTS shard_topologies (
    cluster_id   TEXT PRIMARY KEY REFERENCES clusters(id) ON DELETE CASCADE,
    org_id       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    version      INTEGER NOT NULL DEFAULT 1,
    strategy     TEXT NOT NULL DEFAULT 'hrw',
    digest       TEXT NOT NULL DEFAULT '',
    updated_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS shard_topology_versions (
    id             TEXT PRIMARY KEY,
    cluster_id     TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    org_id         TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    version        INTEGER NOT NULL,
    strategy       TEXT NOT NULL,
    digest         TEXT NOT NULL,
    snapshot_json  TEXT NOT NULL,
    published_by   TEXT NOT NULL DEFAULT '',
    created_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(cluster_id, version)
);

CREATE TABLE IF NOT EXISTS shards (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id        TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    shard_id          TEXT NOT NULL,
    raft_group        TEXT NOT NULL DEFAULT '',
    key_range_start   TEXT NOT NULL DEFAULT '',
    key_range_end     TEXT NOT NULL DEFAULT '',
    state             TEXT NOT NULL DEFAULT 'creating',
    owner_epoch       INTEGER NOT NULL DEFAULT 1,
    topology_version  INTEGER NOT NULL DEFAULT 1,
    tcp_addrs_json    TEXT NOT NULL DEFAULT '[]',
    http_addrs_json   TEXT NOT NULL DEFAULT '[]',
    observed_keys     INTEGER,
    observed_bytes    INTEGER,
    leader_node_id    INTEGER,
    last_verified_at  DATETIME,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(cluster_id, shard_id)
);

CREATE INDEX IF NOT EXISTS idx_shards_org_cluster ON shards(org_id, cluster_id, shard_id);

CREATE TABLE IF NOT EXISTS shard_placements (
    id               TEXT PRIMARY KEY,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    shard_id         TEXT NOT NULL,
    node_id          TEXT REFERENCES nodes(id) ON DELETE SET NULL,
    raft_node_id     INTEGER NOT NULL DEFAULT 0,
    desired_role     TEXT NOT NULL DEFAULT 'voter',
    failure_domain   TEXT NOT NULL DEFAULT '',
    cpu_capacity     REAL,
    mem_capacity_mb  INTEGER,
    disk_capacity_mb INTEGER,
    status           TEXT NOT NULL DEFAULT 'placed',
    created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(cluster_id, shard_id, raft_node_id)
);

CREATE INDEX IF NOT EXISTS idx_shard_placements_cluster ON shard_placements(org_id, cluster_id, shard_id);

CREATE TABLE IF NOT EXISTS shard_ownership_history (
    id               TEXT PRIMARY KEY,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    shard_id         TEXT NOT NULL,
    key_range_start  TEXT NOT NULL DEFAULT '',
    key_range_end    TEXT NOT NULL DEFAULT '',
    owner_epoch      INTEGER NOT NULL,
    topology_version INTEGER NOT NULL,
    migration_id     TEXT NOT NULL DEFAULT '',
    event_kind       TEXT NOT NULL,
    details_json     TEXT NOT NULL DEFAULT '{}',
    recorded_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_shard_ownership_hist_cluster ON shard_ownership_history(org_id, cluster_id, recorded_at DESC);

CREATE TABLE IF NOT EXISTS shard_capacity_reservations (
    id              TEXT PRIMARY KEY,
    org_id          TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id      TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    migration_id    TEXT NOT NULL,
    target_node_id  TEXT NOT NULL DEFAULT '',
    reserved_shards INTEGER NOT NULL DEFAULT 1,
    reserved_bytes  INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL DEFAULT 'active',
    expires_at      DATETIME NOT NULL,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    released_at     DATETIME
);

CREATE INDEX IF NOT EXISTS idx_shard_cap_res_active ON shard_capacity_reservations(cluster_id, status, expires_at);

CREATE TABLE IF NOT EXISTS shard_migrations (
    id                    TEXT PRIMARY KEY,
    org_id                TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id            TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    source_shard_id       TEXT NOT NULL,
    target_shard_id       TEXT NOT NULL,
    strategy              TEXT NOT NULL DEFAULT 'hrw',
    key_range_start       TEXT NOT NULL DEFAULT '',
    key_range_end         TEXT NOT NULL DEFAULT '',
    state                 TEXT NOT NULL DEFAULT 'planned',
    current_step          TEXT NOT NULL DEFAULT 'analyze_plan',
    cutover_started       INTEGER NOT NULL DEFAULT 0,
    paused                INTEGER NOT NULL DEFAULT 0,
    cancel_requested      INTEGER NOT NULL DEFAULT 0,
    progress_pct          INTEGER NOT NULL DEFAULT 0,
    snapshot_index        INTEGER NOT NULL DEFAULT 0,
    wal_index             INTEGER NOT NULL DEFAULT 0,
    verify_digest         TEXT NOT NULL DEFAULT '',
    records_transferred   INTEGER NOT NULL DEFAULT 0,
    bytes_transferred     INTEGER NOT NULL DEFAULT 0,
    topology_version_from INTEGER NOT NULL DEFAULT 0,
    topology_version_to   INTEGER NOT NULL DEFAULT 0,
    fence_token           INTEGER NOT NULL DEFAULT 0,
    worker_id             TEXT NOT NULL DEFAULT '',
    lease_expires_at      DATETIME,
    blocked_reason        TEXT NOT NULL DEFAULT '',
    failure_code          TEXT NOT NULL DEFAULT '',
    failure_message       TEXT NOT NULL DEFAULT '',
    idempotency_key       TEXT NOT NULL DEFAULT '',
    request_hash          TEXT NOT NULL DEFAULT '',
    initiated_by_user_id  TEXT NOT NULL DEFAULT '',
    initiated_by_key_id   TEXT NOT NULL DEFAULT '',
    started_at            DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    cutover_at            DATETIME,
    completed_at          DATETIME,
    created_at            DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at            DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_shard_migrations_idempotency
    ON shard_migrations(cluster_id, idempotency_key)
    WHERE idempotency_key <> '';

CREATE INDEX IF NOT EXISTS idx_shard_migrations_org_cluster
    ON shard_migrations(org_id, cluster_id, created_at DESC);

CREATE TABLE IF NOT EXISTS shard_migration_steps (
    id           TEXT PRIMARY KEY,
    migration_id TEXT NOT NULL REFERENCES shard_migrations(id) ON DELETE CASCADE,
    step_name    TEXT NOT NULL,
    status       TEXT NOT NULL,
    detail       TEXT NOT NULL DEFAULT '',
    started_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at DATETIME
);

CREATE INDEX IF NOT EXISTS idx_shard_migration_steps_mig ON shard_migration_steps(migration_id, started_at ASC);

CREATE TABLE IF NOT EXISTS shard_worker_locks (
    lock_key         TEXT PRIMARY KEY,
    owner_worker_id  TEXT NOT NULL,
    fence_token      INTEGER NOT NULL DEFAULT 1,
    lease_expires_at DATETIME NOT NULL,
    acquired_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    renewed_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
