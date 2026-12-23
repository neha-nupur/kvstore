-- 0012_infrastructure_scale.sqlite.sql: Infrastructure provisioning, upgrades, autoscaling, multi-region & DR.

CREATE TABLE IF NOT EXISTS infra_providers (
    id              TEXT PRIMARY KEY,
    org_id          TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL,
    endpoint        TEXT NOT NULL DEFAULT '',
    namespace       TEXT NOT NULL DEFAULT 'default',
    config_json     TEXT NOT NULL DEFAULT '{}',
    credentials_enc TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL DEFAULT 'configured',
    last_error      TEXT NOT NULL DEFAULT '',
    last_checked_at DATETIME,
    created_by      TEXT NOT NULL DEFAULT '',
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_infra_providers_org ON infra_providers(org_id);

CREATE TABLE IF NOT EXISTS infra_deployments (
    id               TEXT PRIMARY KEY,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    provider_id      TEXT NOT NULL REFERENCES infra_providers(id) ON DELETE CASCADE,
    provider_kind    TEXT NOT NULL,
    target_version   TEXT NOT NULL DEFAULT '1.0.0',
    desired_nodes    INTEGER NOT NULL DEFAULT 3,
    desired_replicas INTEGER NOT NULL DEFAULT 3,
    desired_state    TEXT NOT NULL DEFAULT 'running',
    observed_state   TEXT NOT NULL DEFAULT 'unknown',
    manifest_hash    TEXT NOT NULL DEFAULT '',
    spec_json        TEXT NOT NULL DEFAULT '{}',
    last_error       TEXT NOT NULL DEFAULT '',
    verified_at      DATETIME,
    created_by       TEXT NOT NULL DEFAULT '',
    created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_infra_deployments_cluster ON infra_deployments(org_id, cluster_id);

CREATE TABLE IF NOT EXISTS infra_operations (
    id              TEXT PRIMARY KEY,
    org_id          TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id      TEXT NOT NULL DEFAULT '',
    deployment_id   TEXT NOT NULL DEFAULT '',
    operation_type  TEXT NOT NULL,
    idempotency_key TEXT NOT NULL DEFAULT '',
    target_json     TEXT NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL,
    steps_json      TEXT NOT NULL DEFAULT '[]',
    last_error      TEXT NOT NULL DEFAULT '',
    actor_user_id   TEXT NOT NULL DEFAULT '',
    started_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at    DATETIME,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_infra_ops_org ON infra_operations(org_id, created_at DESC);

CREATE TABLE IF NOT EXISTS cluster_upgrade_plans (
    id               TEXT PRIMARY KEY,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    current_version  TEXT NOT NULL DEFAULT '',
    target_version   TEXT NOT NULL,
    pre_backup_id    TEXT NOT NULL DEFAULT '',
    steps_json       TEXT NOT NULL DEFAULT '[]',
    status           TEXT NOT NULL DEFAULT 'planned',
    current_step_idx INTEGER NOT NULL DEFAULT 0,
    last_error       TEXT NOT NULL DEFAULT '',
    created_by       TEXT NOT NULL DEFAULT '',
    created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_upgrade_plans_cluster ON cluster_upgrade_plans(org_id, cluster_id, created_at DESC);

CREATE TABLE IF NOT EXISTS autoscaling_policies (
    id               TEXT PRIMARY KEY,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    component        TEXT NOT NULL DEFAULT 'dataplane_node',
    mode             TEXT NOT NULL DEFAULT 'manual',
    min_nodes        INTEGER NOT NULL DEFAULT 3,
    max_nodes        INTEGER NOT NULL DEFAULT 7,
    cooldown_sec     INTEGER NOT NULL DEFAULT 300,
    hysteresis_pct   REAL NOT NULL DEFAULT 15.0,
    cpu_high_pct     REAL NOT NULL DEFAULT 80.0,
    storage_high_pct REAL NOT NULL DEFAULT 80.0,
    latency_high_ms  REAL NOT NULL DEFAULT 100.0,
    lag_high_entries INTEGER NOT NULL DEFAULT 5000,
    enabled          INTEGER NOT NULL DEFAULT 1,
    last_scaled_at   DATETIME,
    updated_by       TEXT NOT NULL DEFAULT '',
    updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(org_id, cluster_id, component)
);

CREATE TABLE IF NOT EXISTS autoscaling_events (
    id            TEXT PRIMARY KEY,
    org_id        TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id    TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    policy_id     TEXT NOT NULL REFERENCES autoscaling_policies(id) ON DELETE CASCADE,
    action        TEXT NOT NULL,
    evidence_json TEXT NOT NULL DEFAULT '[]',
    confidence    REAL NOT NULL DEFAULT 0.0,
    status        TEXT NOT NULL,
    reason        TEXT NOT NULL DEFAULT '',
    operation_id  TEXT NOT NULL DEFAULT '',
    created_by    TEXT NOT NULL DEFAULT '',
    created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at  DATETIME
);
CREATE INDEX IF NOT EXISTS idx_autoscale_events_cluster ON autoscaling_events(org_id, cluster_id, created_at DESC);

CREATE TABLE IF NOT EXISTS regions (
    id                      TEXT PRIMARY KEY,
    org_id                  TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    code                    TEXT NOT NULL,
    name                    TEXT NOT NULL,
    availability_zones_json TEXT NOT NULL DEFAULT '[]',
    health_status           TEXT NOT NULL DEFAULT 'healthy',
    capacity_json           TEXT NOT NULL DEFAULT '{}',
    latency_matrix_json     TEXT NOT NULL DEFAULT '{}',
    replication_mode        TEXT NOT NULL DEFAULT 'independent_clusters',
    updated_at              DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(org_id, code)
);

CREATE TABLE IF NOT EXISTS placement_policies (
    id                     TEXT PRIMARY KEY,
    org_id                 TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id             TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    preferred_regions_json TEXT NOT NULL DEFAULT '[]',
    required_az_spread     INTEGER NOT NULL DEFAULT 3,
    replication_factor     INTEGER NOT NULL DEFAULT 3,
    max_latency_ms         REAL NOT NULL DEFAULT 50.0,
    min_free_disk_gb       INTEGER NOT NULL DEFAULT 10,
    data_locality          TEXT NOT NULL DEFAULT 'regional',
    updated_by             TEXT NOT NULL DEFAULT '',
    updated_at             DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(org_id, cluster_id)
);

CREATE TABLE IF NOT EXISTS placement_plans (
    id                   TEXT PRIMARY KEY,
    org_id               TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id           TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    policy_id            TEXT NOT NULL DEFAULT '',
    recommendations_json TEXT NOT NULL DEFAULT '[]',
    checks_json          TEXT NOT NULL DEFAULT '[]',
    status               TEXT NOT NULL DEFAULT 'proposed',
    explanation          TEXT NOT NULL DEFAULT '',
    created_by           TEXT NOT NULL DEFAULT '',
    created_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_placement_plans_cluster ON placement_plans(org_id, cluster_id, created_at DESC);

CREATE TABLE IF NOT EXISTS dr_plans (
    id                       TEXT PRIMARY KEY,
    org_id                   TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    source_cluster_id        TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    target_region            TEXT NOT NULL,
    backup_policy_id         TEXT NOT NULL DEFAULT '',
    target_rpo_sec           INTEGER NOT NULL DEFAULT 3600,
    target_rto_sec           INTEGER NOT NULL DEFAULT 1800,
    last_rpo_sec             INTEGER NOT NULL DEFAULT 0,
    last_rto_sec             INTEGER NOT NULL DEFAULT 0,
    readiness_status         TEXT NOT NULL DEFAULT 'unverified',
    last_drill_at            DATETIME,
    last_verified_restore_id TEXT NOT NULL DEFAULT '',
    runbook_markdown         TEXT NOT NULL DEFAULT '',
    updated_by               TEXT NOT NULL DEFAULT '',
    updated_at               DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(org_id, source_cluster_id, target_region)
);
