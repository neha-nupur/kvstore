-- 0005_cluster_operations.postgres.sql: Phase 5 Task 5.4 durable membership operations and cluster operation locks.

CREATE TABLE IF NOT EXISTS cluster_operations (
    id                      TEXT PRIMARY KEY,
    org_id                  TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    project_id              TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    environment_id          TEXT NOT NULL REFERENCES environments(id) ON DELETE CASCADE,
    cluster_id              TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    target_node_id          TEXT REFERENCES nodes(id) ON DELETE SET NULL,
    target_raft_node_id     BIGINT NOT NULL DEFAULT 0,
    op_type                 TEXT NOT NULL,
    requested_json          TEXT NOT NULL DEFAULT '{}',
    request_hash            TEXT NOT NULL,
    idempotency_key         TEXT NOT NULL,
    idempotency_expires_at  TIMESTAMPTZ NOT NULL,
    state                   TEXT NOT NULL DEFAULT 'accepted',
    attempt                 INTEGER NOT NULL DEFAULT 0,
    fence_token             BIGINT NOT NULL DEFAULT 0,
    worker_id               TEXT NOT NULL DEFAULT '',
    deadline_at             TIMESTAMPTZ NOT NULL,
    result_json             TEXT NOT NULL DEFAULT '{}',
    failure_code            TEXT NOT NULL DEFAULT '',
    failure_message         TEXT NOT NULL DEFAULT '',
    reconcile_reason        TEXT NOT NULL DEFAULT '',
    reconciled_at           TIMESTAMPTZ,
    raft_term               BIGINT NOT NULL DEFAULT 0,
    observed_config_json    TEXT NOT NULL DEFAULT '{}',
    initiated_by_user_id    TEXT NOT NULL DEFAULT '',
    initiated_by_key_id     TEXT NOT NULL DEFAULT '',
    started_at              TIMESTAMPTZ,
    completed_at            TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(cluster_id, idempotency_key)
);

-- Enforce at most one non-terminal (active or unresolved reconciliation) operation per cluster.
CREATE UNIQUE INDEX IF NOT EXISTS idx_cluster_ops_single_active
    ON cluster_operations(cluster_id)
    WHERE state IN (
        'accepted',
        'running',
        'waiting_for_catchup',
        'transferring_leadership',
        'applying_membership_change',
        'verifying',
        'pending_reconciliation'
    );

CREATE INDEX IF NOT EXISTS idx_cluster_ops_cluster_created
    ON cluster_operations(cluster_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_cluster_ops_state_updated
    ON cluster_operations(state, updated_at);

CREATE TABLE IF NOT EXISTS cluster_operation_locks (
    cluster_id       TEXT PRIMARY KEY REFERENCES clusters(id) ON DELETE CASCADE,
    operation_id     TEXT NOT NULL,
    owner_worker_id  TEXT NOT NULL,
    fence_token      BIGINT NOT NULL DEFAULT 1,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    acquired_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    renewed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
