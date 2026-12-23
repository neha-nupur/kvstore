-- 0009_telemetry_alerts.postgres.sql: Persistent multi-tenant telemetry time-series, rollups,
-- ingestion state, cardinality/dedup controls, alerting rules/lifecycle, and webhook notifications.

CREATE TABLE IF NOT EXISTS telemetry_series (
    id           TEXT PRIMARY KEY,
    org_id       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id   TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    sender_id    TEXT NOT NULL,
    shard_id     TEXT NOT NULL DEFAULT '',
    metric_name  TEXT NOT NULL,
    metric_kind  TEXT NOT NULL,
    unit         TEXT NOT NULL DEFAULT 'count',
    labels_json  TEXT NOT NULL DEFAULT '{}',
    series_hash  TEXT NOT NULL,
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, cluster_id, series_hash)
);

CREATE INDEX IF NOT EXISTS idx_telemetry_series_lookup
    ON telemetry_series(org_id, cluster_id, metric_name, shard_id, sender_id);

CREATE TABLE IF NOT EXISTS telemetry_batches (
    id               TEXT PRIMARY KEY,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    sender_id        TEXT NOT NULL,
    batch_id         TEXT NOT NULL,
    sequence_num     BIGINT NOT NULL,
    sent_at          TIMESTAMPTZ NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    samples_accepted INTEGER NOT NULL DEFAULT 0,
    samples_rejected INTEGER NOT NULL DEFAULT 0,
    UNIQUE(org_id, cluster_id, sender_id, batch_id)
);

CREATE INDEX IF NOT EXISTS idx_telemetry_batches_recent
    ON telemetry_batches(org_id, cluster_id, received_at DESC);

CREATE TABLE IF NOT EXISTS telemetry_samples (
    id           TEXT PRIMARY KEY,
    org_id       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id   TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    series_id    TEXT NOT NULL REFERENCES telemetry_series(id) ON DELETE CASCADE,
    sender_id    TEXT NOT NULL,
    shard_id     TEXT NOT NULL DEFAULT '',
    metric_name  TEXT NOT NULL,
    metric_kind  TEXT NOT NULL,
    unit         TEXT NOT NULL DEFAULT 'count',
    labels_json  TEXT NOT NULL DEFAULT '{}',
    val          DOUBLE PRECISION NOT NULL,
    sample_count BIGINT NOT NULL DEFAULT 0,
    sample_sum   DOUBLE PRECISION NOT NULL DEFAULT 0,
    min_val      DOUBLE PRECISION NOT NULL DEFAULT 0,
    max_val      DOUBLE PRECISION NOT NULL DEFAULT 0,
    buckets_json TEXT NOT NULL DEFAULT '[]',
    ts_ms        BIGINT NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_telemetry_samples_range
    ON telemetry_samples(org_id, cluster_id, metric_name, ts_ms DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_samples_series_ts
    ON telemetry_samples(series_id, ts_ms DESC);

CREATE TABLE IF NOT EXISTS telemetry_aggregates (
    id              TEXT PRIMARY KEY,
    org_id          TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id      TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    series_id       TEXT NOT NULL REFERENCES telemetry_series(id) ON DELETE CASCADE,
    resolution      TEXT NOT NULL,
    bucket_start_ms BIGINT NOT NULL,
    metric_name     TEXT NOT NULL,
    metric_kind     TEXT NOT NULL,
    unit            TEXT NOT NULL DEFAULT 'count',
    sample_count    BIGINT NOT NULL DEFAULT 0,
    avg_val         DOUBLE PRECISION NOT NULL DEFAULT 0,
    min_val         DOUBLE PRECISION NOT NULL DEFAULT 0,
    max_val         DOUBLE PRECISION NOT NULL DEFAULT 0,
    last_val        DOUBLE PRECISION NOT NULL DEFAULT 0,
    delta_val       DOUBLE PRECISION NOT NULL DEFAULT 0,
    rate_per_sec    DOUBLE PRECISION NOT NULL DEFAULT 0,
    hist_count      BIGINT NOT NULL DEFAULT 0,
    hist_sum        DOUBLE PRECISION NOT NULL DEFAULT 0,
    buckets_json    TEXT NOT NULL DEFAULT '[]',
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, cluster_id, series_id, resolution, bucket_start_ms)
);

CREATE INDEX IF NOT EXISTS idx_telemetry_agg_query
    ON telemetry_aggregates(org_id, cluster_id, resolution, metric_name, bucket_start_ms DESC);

CREATE TABLE IF NOT EXISTS telemetry_retention_policies (
    id                           TEXT PRIMARY KEY,
    org_id                       TEXT NOT NULL UNIQUE REFERENCES organizations(id) ON DELETE CASCADE,
    raw_retention_hours          INTEGER NOT NULL DEFAULT 24,
    agg_1m_retention_days        INTEGER NOT NULL DEFAULT 7,
    agg_1h_retention_days        INTEGER NOT NULL DEFAULT 30,
    alert_history_retention_days INTEGER NOT NULL DEFAULT 90,
    updated_by                   TEXT NOT NULL DEFAULT '',
    updated_at                   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS telemetry_ingestion_state (
    sender_key        TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id        TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    sender_id         TEXT NOT NULL,
    sender_role       TEXT NOT NULL,
    last_sequence     BIGINT NOT NULL DEFAULT 0,
    last_batch_id     TEXT NOT NULL DEFAULT '',
    last_seen_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    batches_accepted  BIGINT NOT NULL DEFAULT 0,
    duplicate_batches BIGINT NOT NULL DEFAULT 0,
    samples_accepted  BIGINT NOT NULL DEFAULT 0,
    samples_rejected  BIGINT NOT NULL DEFAULT 0,
    last_error        TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_telemetry_ingest_state_org
    ON telemetry_ingestion_state(org_id, cluster_id, last_seen_at DESC);

CREATE TABLE IF NOT EXISTS notification_webhooks (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    name              TEXT NOT NULL,
    target_url        TEXT NOT NULL,
    secret_ciphertext TEXT NOT NULL DEFAULT '',
    secret_hint       TEXT NOT NULL DEFAULT '',
    enabled           BOOLEAN NOT NULL DEFAULT TRUE,
    last_delivery_at  TIMESTAMPTZ,
    last_status       TEXT NOT NULL DEFAULT '',
    last_error        TEXT NOT NULL DEFAULT '',
    created_by        TEXT NOT NULL DEFAULT '',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, name)
);

CREATE TABLE IF NOT EXISTS alert_rules (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id        TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    name              TEXT NOT NULL,
    description       TEXT NOT NULL DEFAULT '',
    metric_name       TEXT NOT NULL,
    operator          TEXT NOT NULL,
    threshold         DOUBLE PRECISION NOT NULL,
    eval_interval_sec INTEGER NOT NULL DEFAULT 30,
    for_duration_sec  INTEGER NOT NULL DEFAULT 60,
    severity          TEXT NOT NULL DEFAULT 'warning',
    shard_id          TEXT NOT NULL DEFAULT '',
    node_id           TEXT NOT NULL DEFAULT '',
    cooldown_sec      INTEGER NOT NULL DEFAULT 300,
    enabled           BOOLEAN NOT NULL DEFAULT TRUE,
    webhook_id        TEXT REFERENCES notification_webhooks(id) ON DELETE SET NULL,
    created_by        TEXT NOT NULL DEFAULT '',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, cluster_id, name)
);

CREATE INDEX IF NOT EXISTS idx_alert_rules_org_cluster
    ON alert_rules(org_id, cluster_id, enabled);

CREATE TABLE IF NOT EXISTS alerts (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id        TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    rule_id           TEXT NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
    rule_name         TEXT NOT NULL,
    resource_key      TEXT NOT NULL,
    state             TEXT NOT NULL,
    severity          TEXT NOT NULL,
    metric_name       TEXT NOT NULL,
    observed_val      DOUBLE PRECISION NOT NULL DEFAULT 0,
    threshold         DOUBLE PRECISION NOT NULL DEFAULT 0,
    summary           TEXT NOT NULL DEFAULT '',
    first_seen_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    pending_since     TIMESTAMPTZ,
    fired_at          TIMESTAMPTZ,
    resolved_at       TIMESTAMPTZ,
    silenced_until    TIMESTAMPTZ,
    silence_reason    TEXT NOT NULL DEFAULT '',
    last_evaluated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_notified_at  TIMESTAMPTZ,
    notify_status     TEXT NOT NULL DEFAULT 'none',
    notify_attempts   INTEGER NOT NULL DEFAULT 0,
    last_notify_error TEXT NOT NULL DEFAULT '',
    UNIQUE(org_id, rule_id, resource_key)
);

CREATE INDEX IF NOT EXISTS idx_alerts_org_state
    ON alerts(org_id, state, last_evaluated_at DESC);

CREATE TABLE IF NOT EXISTS alert_history (
    id           TEXT PRIMARY KEY,
    alert_id     TEXT NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    org_id       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id   TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    rule_id      TEXT NOT NULL,
    from_state   TEXT NOT NULL,
    to_state     TEXT NOT NULL,
    observed_val DOUBLE PRECISION NOT NULL DEFAULT 0,
    threshold    DOUBLE PRECISION NOT NULL DEFAULT 0,
    message      TEXT NOT NULL DEFAULT '',
    actor_id     TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_alert_history_org
    ON alert_history(org_id, cluster_id, created_at DESC);
