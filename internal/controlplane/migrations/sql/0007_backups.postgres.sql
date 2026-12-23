-- 0007_backups.postgres.sql: Phase 7 backup catalog, policies, restore workflows, and worker fencing locks.

CREATE TABLE IF NOT EXISTS backups (
    id                 TEXT PRIMARY KEY,
    org_id             TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id         TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    shard_id           TEXT NOT NULL DEFAULT '',
    backup_type        TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'pending',
    base_backup_id     TEXT NOT NULL DEFAULT '',
    parent_backup_id   TEXT NOT NULL DEFAULT '',
    sequence_num       BIGINT NOT NULL DEFAULT 0,
    format_version     INTEGER NOT NULL DEFAULT 1,
    engine_version     TEXT NOT NULL DEFAULT 'kvstore-v1',
    snapshot_index     BIGINT NOT NULL DEFAULT 0,
    snapshot_term      BIGINT NOT NULL DEFAULT 0,
    wal_start_index    BIGINT NOT NULL DEFAULT 0,
    wal_end_index      BIGINT NOT NULL DEFAULT 0,
    max_committed_hlc  TEXT NOT NULL DEFAULT '',
    storage_backend    TEXT NOT NULL DEFAULT 'local',
    manifest_key       TEXT NOT NULL DEFAULT '',
    size_bytes         BIGINT NOT NULL DEFAULT 0,
    plain_sha256       TEXT NOT NULL DEFAULT '',
    encryption_key_id  TEXT NOT NULL DEFAULT '',
    compression_algo   TEXT NOT NULL DEFAULT 'gzip',
    consistency_model  TEXT NOT NULL DEFAULT '',
    pitr_min_index     BIGINT NOT NULL DEFAULT 0,
    pitr_max_index     BIGINT NOT NULL DEFAULT 0,
    manifest_json      TEXT NOT NULL DEFAULT '{}',
    idempotency_key    TEXT NOT NULL DEFAULT '',
    request_hash       TEXT NOT NULL DEFAULT '',
    failure_reason     TEXT NOT NULL DEFAULT '',
    verified_at        TIMESTAMPTZ,
    retained_until     TIMESTAMPTZ,
    deleted_at         TIMESTAMPTZ,
    created_by_user_id TEXT NOT NULL DEFAULT '',
    created_by_key_id  TEXT NOT NULL DEFAULT '',
    started_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at       TIMESTAMPTZ,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_backups_idempotency
    ON backups(cluster_id, idempotency_key)
    WHERE idempotency_key <> '';

CREATE INDEX IF NOT EXISTS idx_backups_org_cluster_created
    ON backups(org_id, cluster_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_backups_parent
    ON backups(cluster_id, parent_backup_id, base_backup_id);

CREATE TABLE IF NOT EXISTS backup_policies (
    id                           TEXT PRIMARY KEY,
    org_id                       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id                   TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE UNIQUE,
    name                         TEXT NOT NULL DEFAULT 'default',
    enabled                      BOOLEAN NOT NULL DEFAULT TRUE,
    full_interval_minutes        INTEGER NOT NULL DEFAULT 1440,
    incremental_interval_minutes INTEGER NOT NULL DEFAULT 60,
    verify_interval_minutes      INTEGER NOT NULL DEFAULT 360,
    retention_days               INTEGER NOT NULL DEFAULT 30,
    keep_last_full               INTEGER NOT NULL DEFAULT 3,
    rpo_target_seconds           INTEGER NOT NULL DEFAULT 3600,
    rto_target_seconds           INTEGER NOT NULL DEFAULT 900,
    storage_backend              TEXT NOT NULL DEFAULT 'local',
    last_full_backup_at          TIMESTAMPTZ,
    last_incremental_at          TIMESTAMPTZ,
    last_verified_at             TIMESTAMPTZ,
    next_full_due_at             TIMESTAMPTZ,
    next_incremental_due_at      TIMESTAMPTZ,
    last_run_error               TEXT NOT NULL DEFAULT '',
    created_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS restore_operations (
    id                   TEXT PRIMARY KEY,
    org_id               TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id           TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    backup_id            TEXT NOT NULL REFERENCES backups(id) ON DELETE RESTRICT,
    mode                 TEXT NOT NULL,
    status               TEXT NOT NULL DEFAULT 'requested',
    target_dir           TEXT NOT NULL DEFAULT '',
    target_node_id       BIGINT NOT NULL DEFAULT 0,
    target_index         BIGINT NOT NULL DEFAULT 0,
    target_hlc           TEXT NOT NULL DEFAULT '',
    idempotency_key      TEXT NOT NULL DEFAULT '',
    request_hash         TEXT NOT NULL DEFAULT '',
    plan_json            TEXT NOT NULL DEFAULT '{}',
    report_json          TEXT NOT NULL DEFAULT '{}',
    failure_reason       TEXT NOT NULL DEFAULT '',
    worker_id            TEXT NOT NULL DEFAULT '',
    fence_token          BIGINT NOT NULL DEFAULT 0,
    lease_expires_at     TIMESTAMPTZ,
    initiated_by_user_id TEXT NOT NULL DEFAULT '',
    initiated_by_key_id  TEXT NOT NULL DEFAULT '',
    started_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at         TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_restore_ops_idempotency
    ON restore_operations(cluster_id, idempotency_key)
    WHERE idempotency_key <> '';

CREATE INDEX IF NOT EXISTS idx_restore_ops_org_cluster_created
    ON restore_operations(org_id, cluster_id, created_at DESC);

CREATE TABLE IF NOT EXISTS backup_worker_locks (
    lock_key         TEXT PRIMARY KEY,
    owner_worker_id  TEXT NOT NULL,
    fence_token      BIGINT NOT NULL DEFAULT 1,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    acquired_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    renewed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
