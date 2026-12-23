-- 0007_backups.sqlite.sql: Phase 7 backup catalog, policies, restore workflows, and worker fencing locks.

CREATE TABLE IF NOT EXISTS backups (
    id                 TEXT PRIMARY KEY,
    org_id             TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id         TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    shard_id           TEXT NOT NULL DEFAULT '',
    backup_type        TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'pending',
    base_backup_id     TEXT NOT NULL DEFAULT '',
    parent_backup_id   TEXT NOT NULL DEFAULT '',
    sequence_num       INTEGER NOT NULL DEFAULT 0,
    format_version     INTEGER NOT NULL DEFAULT 1,
    engine_version     TEXT NOT NULL DEFAULT 'kvstore-v1',
    snapshot_index     INTEGER NOT NULL DEFAULT 0,
    snapshot_term      INTEGER NOT NULL DEFAULT 0,
    wal_start_index    INTEGER NOT NULL DEFAULT 0,
    wal_end_index      INTEGER NOT NULL DEFAULT 0,
    max_committed_hlc  TEXT NOT NULL DEFAULT '',
    storage_backend    TEXT NOT NULL DEFAULT 'local',
    manifest_key       TEXT NOT NULL DEFAULT '',
    size_bytes         INTEGER NOT NULL DEFAULT 0,
    plain_sha256       TEXT NOT NULL DEFAULT '',
    encryption_key_id  TEXT NOT NULL DEFAULT '',
    compression_algo   TEXT NOT NULL DEFAULT 'gzip',
    consistency_model  TEXT NOT NULL DEFAULT '',
    pitr_min_index     INTEGER NOT NULL DEFAULT 0,
    pitr_max_index     INTEGER NOT NULL DEFAULT 0,
    manifest_json      TEXT NOT NULL DEFAULT '{}',
    idempotency_key    TEXT NOT NULL DEFAULT '',
    request_hash       TEXT NOT NULL DEFAULT '',
    failure_reason     TEXT NOT NULL DEFAULT '',
    verified_at        DATETIME,
    retained_until     DATETIME,
    deleted_at         DATETIME,
    created_by_user_id TEXT NOT NULL DEFAULT '',
    created_by_key_id  TEXT NOT NULL DEFAULT '',
    started_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at       DATETIME,
    created_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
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
    enabled                      INTEGER NOT NULL DEFAULT 1,
    full_interval_minutes        INTEGER NOT NULL DEFAULT 1440,
    incremental_interval_minutes INTEGER NOT NULL DEFAULT 60,
    verify_interval_minutes      INTEGER NOT NULL DEFAULT 360,
    retention_days               INTEGER NOT NULL DEFAULT 30,
    keep_last_full               INTEGER NOT NULL DEFAULT 3,
    rpo_target_seconds           INTEGER NOT NULL DEFAULT 3600,
    rto_target_seconds           INTEGER NOT NULL DEFAULT 900,
    storage_backend              TEXT NOT NULL DEFAULT 'local',
    last_full_backup_at          DATETIME,
    last_incremental_at          DATETIME,
    last_verified_at             DATETIME,
    next_full_due_at             DATETIME,
    next_incremental_due_at      DATETIME,
    last_run_error               TEXT NOT NULL DEFAULT '',
    created_at                   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at                   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS restore_operations (
    id                 TEXT PRIMARY KEY,
    org_id             TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id         TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    backup_id          TEXT NOT NULL REFERENCES backups(id) ON DELETE RESTRICT,
    mode               TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'requested',
    target_dir         TEXT NOT NULL DEFAULT '',
    target_node_id     INTEGER NOT NULL DEFAULT 0,
    target_index       INTEGER NOT NULL DEFAULT 0,
    target_hlc         TEXT NOT NULL DEFAULT '',
    idempotency_key    TEXT NOT NULL DEFAULT '',
    request_hash       TEXT NOT NULL DEFAULT '',
    plan_json          TEXT NOT NULL DEFAULT '{}',
    report_json        TEXT NOT NULL DEFAULT '{}',
    failure_reason     TEXT NOT NULL DEFAULT '',
    worker_id          TEXT NOT NULL DEFAULT '',
    fence_token        INTEGER NOT NULL DEFAULT 0,
    lease_expires_at   DATETIME,
    initiated_by_user_id TEXT NOT NULL DEFAULT '',
    initiated_by_key_id  TEXT NOT NULL DEFAULT '',
    started_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at       DATETIME,
    created_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_restore_ops_idempotency
    ON restore_operations(cluster_id, idempotency_key)
    WHERE idempotency_key <> '';

CREATE INDEX IF NOT EXISTS idx_restore_ops_org_cluster_created
    ON restore_operations(org_id, cluster_id, created_at DESC);

CREATE TABLE IF NOT EXISTS backup_worker_locks (
    lock_key         TEXT PRIMARY KEY,
    owner_worker_id  TEXT NOT NULL,
    fence_token      INTEGER NOT NULL DEFAULT 1,
    lease_expires_at DATETIME NOT NULL,
    acquired_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    renewed_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
