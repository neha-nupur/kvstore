-- 0008_sharding.postgres.sql: Phase 8 multi-shard topology, placements, reservations, live migrations, and worker locks.

CREATE TABLE IF NOT EXISTS shard_topologies (
    cluster_id   TEXT PRIMARY KEY REFERENCES clusters(id) ON DELETE CASCADE,
    org_id       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    version      BIGINT NOT NULL DEFAULT 1,
    strategy     TEXT NOT NULL DEFAULT 'hrw',
    digest       TEXT NOT NULL DEFAULT '',
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS shard_topology_versions (
    id             TEXT PRIMARY KEY,
    cluster_id     TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    org_id         TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    version        BIGINT NOT NULL,
    strategy       TEXT NOT NULL,
    digest         TEXT NOT NULL,
    snapshot_json  TEXT NOT NULL,
    published_by   TEXT NOT NULL DEFAULT '',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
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
    owner_epoch       BIGINT NOT NULL DEFAULT 1,
    topology_version  BIGINT NOT NULL DEFAULT 1,
    tcp_addrs_json    TEXT NOT NULL DEFAULT '[]',
    http_addrs_json   TEXT NOT NULL DEFAULT '[]',
    observed_keys     BIGINT,
    observed_bytes    BIGINT,
    leader_node_id    BIGINT,
    last_verified_at  TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(cluster_id, shard_id)
);

CREATE INDEX IF NOT EXISTS idx_shards_org_cluster ON shards(org_id, cluster_id, shard_id);

CREATE TABLE IF NOT EXISTS shard_placements (
    id               TEXT PRIMARY KEY,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    shard_id         TEXT NOT NULL,
    node_id          TEXT REFERENCES nodes(id) ON DELETE SET NULL,
    raft_node_id     BIGINT NOT NULL DEFAULT 0,
    desired_role     TEXT NOT NULL DEFAULT 'voter',
    failure_domain   TEXT NOT NULL DEFAULT '',
    cpu_capacity     DOUBLE PRECISION,
    mem_capacity_mb  BIGINT,
    disk_capacity_mb BIGINT,
    status           TEXT NOT NULL DEFAULT 'placed',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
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
    owner_epoch      BIGINT NOT NULL,
    topology_version BIGINT NOT NULL,
    migration_id     TEXT NOT NULL DEFAULT '',
    event_kind       TEXT NOT NULL,
    details_json     TEXT NOT NULL DEFAULT '{}',
    recorded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_shard_ownership_hist_cluster ON shard_ownership_history(org_id, cluster_id, recorded_at DESC);

CREATE TABLE IF NOT EXISTS shard_capacity_reservations (
    id              TEXT PRIMARY KEY,
    org_id          TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id      TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    migration_id    TEXT NOT NULL,
    target_node_id  TEXT NOT NULL DEFAULT '',
    reserved_shards INTEGER NOT NULL DEFAULT 1,
    reserved_bytes  BIGINT NOT NULL DEFAULT 0,
    status          TEXT NOT NULL DEFAULT 'active',
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    released_at     TIMESTAMPTZ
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
    cutover_started       BOOLEAN NOT NULL DEFAULT FALSE,
    paused                BOOLEAN NOT NULL DEFAULT FALSE,
    cancel_requested      BOOLEAN NOT NULL DEFAULT FALSE,
    progress_pct          INTEGER NOT NULL DEFAULT 0,
    snapshot_index        BIGINT NOT NULL DEFAULT 0,
    wal_index             BIGINT NOT NULL DEFAULT 0,
    verify_digest         TEXT NOT NULL DEFAULT '',
    records_transferred   BIGINT NOT NULL DEFAULT 0,
    bytes_transferred     BIGINT NOT NULL DEFAULT 0,
    topology_version_from BIGINT NOT NULL DEFAULT 0,
    topology_version_to   BIGINT NOT NULL DEFAULT 0,
    fence_token           BIGINT NOT NULL DEFAULT 0,
    worker_id             TEXT NOT NULL DEFAULT '',
    lease_expires_at      TIMESTAMPTZ,
    blocked_reason        TEXT NOT NULL DEFAULT '',
    failure_code          TEXT NOT NULL DEFAULT '',
    failure_message       TEXT NOT NULL DEFAULT '',
    idempotency_key       TEXT NOT NULL DEFAULT '',
    request_hash          TEXT NOT NULL DEFAULT '',
    initiated_by_user_id  TEXT NOT NULL DEFAULT '',
    initiated_by_key_id   TEXT NOT NULL DEFAULT '',
    started_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cutover_at            TIMESTAMPTZ,
    completed_at          TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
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
    started_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_shard_migration_steps_mig ON shard_migration_steps(migration_id, started_at ASC);

CREATE TABLE IF NOT EXISTS shard_worker_locks (
    lock_key         TEXT PRIMARY KEY,
    owner_worker_id  TEXT NOT NULL,
    fence_token      BIGINT NOT NULL DEFAULT 1,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    acquired_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    renewed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
