-- 0010_federated_intelligence.postgres.sql: Persistent federated intelligence,
-- anomaly baselines & findings, cross-component correlations, reproducible RCA
-- investigations/evidence, predictive forecasts, and NL query audit history.

CREATE TABLE IF NOT EXISTS intelligence_baselines (
    id           TEXT PRIMARY KEY,
    org_id       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id   TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    sender_id    TEXT NOT NULL DEFAULT '',
    shard_id     TEXT NOT NULL DEFAULT '',
    metric_name  TEXT NOT NULL,
    window_label TEXT NOT NULL DEFAULT '1h',
    sample_count BIGINT NOT NULL DEFAULT 0,
    mean_val     DOUBLE PRECISION NOT NULL DEFAULT 0,
    stddev_val   DOUBLE PRECISION NOT NULL DEFAULT 0,
    median_val   DOUBLE PRECISION NOT NULL DEFAULT 0,
    mad_val      DOUBLE PRECISION NOT NULL DEFAULT 0,
    ewma_val     DOUBLE PRECISION NOT NULL DEFAULT 0,
    algo_version TEXT NOT NULL DEFAULT 'intel.v1',
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, cluster_id, sender_id, shard_id, metric_name, window_label)
);

CREATE INDEX IF NOT EXISTS idx_intel_baselines_lookup
    ON intelligence_baselines(org_id, cluster_id, metric_name, updated_at DESC);

CREATE TABLE IF NOT EXISTS intelligence_evaluation_runs (
    id               TEXT PRIMARY KEY,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    run_kind         TEXT NOT NULL DEFAULT 'anomaly_eval',
    status           TEXT NOT NULL DEFAULT 'completed',
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    coverage_ratio   DOUBLE PRECISION NOT NULL DEFAULT 0,
    findings_created INTEGER NOT NULL DEFAULT 0,
    correlations_new INTEGER NOT NULL DEFAULT 0,
    duration_ms      BIGINT NOT NULL DEFAULT 0,
    algo_version     TEXT NOT NULL DEFAULT 'intel.v1',
    summary          TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_intel_eval_runs_cluster
    ON intelligence_evaluation_runs(org_id, cluster_id, created_at DESC);

CREATE TABLE IF NOT EXISTS intelligence_findings (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id        TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    finding_key       TEXT NOT NULL,
    finding_type      TEXT NOT NULL,
    metric_name       TEXT NOT NULL DEFAULT '',
    node_id           TEXT NOT NULL DEFAULT '',
    shard_id          TEXT NOT NULL DEFAULT '',
    detector          TEXT NOT NULL,
    severity          TEXT NOT NULL DEFAULT 'info',
    epistemic_state   TEXT NOT NULL DEFAULT 'observed',
    observed_val      DOUBLE PRECISION NOT NULL DEFAULT 0,
    baseline_val      DOUBLE PRECISION NOT NULL DEFAULT 0,
    deviation_score   DOUBLE PRECISION NOT NULL DEFAULT 0,
    sustained         BOOLEAN NOT NULL DEFAULT FALSE,
    suppressed_reason TEXT NOT NULL DEFAULT '',
    title             TEXT NOT NULL,
    summary           TEXT NOT NULL,
    evidence_json     TEXT NOT NULL DEFAULT '{}',
    window_start      TIMESTAMPTZ NOT NULL,
    window_end        TIMESTAMPTZ NOT NULL,
    cooldown_until    TIMESTAMPTZ,
    algo_version      TEXT NOT NULL DEFAULT 'intel.v1',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, cluster_id, finding_key)
);

CREATE INDEX IF NOT EXISTS idx_intel_findings_org_cluster
    ON intelligence_findings(org_id, cluster_id, severity, updated_at DESC);

CREATE TABLE IF NOT EXISTS intelligence_correlations (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id        TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    correlation_key   TEXT NOT NULL,
    rule_name         TEXT NOT NULL,
    cause_type        TEXT NOT NULL,
    effect_type       TEXT NOT NULL,
    node_id           TEXT NOT NULL DEFAULT '',
    shard_id          TEXT NOT NULL DEFAULT '',
    epistemic_state   TEXT NOT NULL DEFAULT 'hypothesized',
    confidence        DOUBLE PRECISION NOT NULL DEFAULT 0,
    skew_tolerance_ms BIGINT NOT NULL DEFAULT 5000,
    summary           TEXT NOT NULL,
    evidence_json     TEXT NOT NULL DEFAULT '{}',
    window_start      TIMESTAMPTZ NOT NULL,
    window_end        TIMESTAMPTZ NOT NULL,
    algo_version      TEXT NOT NULL DEFAULT 'intel.v1',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, cluster_id, correlation_key)
);

CREATE INDEX IF NOT EXISTS idx_intel_correlations_org_cluster
    ON intelligence_correlations(org_id, cluster_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS intelligence_investigations (
    id                   TEXT PRIMARY KEY,
    org_id               TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id           TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    node_id              TEXT NOT NULL DEFAULT '',
    shard_id             TEXT NOT NULL DEFAULT '',
    trigger_source       TEXT NOT NULL DEFAULT 'operator',
    actor_id             TEXT NOT NULL DEFAULT '',
    status               TEXT NOT NULL DEFAULT 'completed',
    window_start         TIMESTAMPTZ NOT NULL,
    window_end           TIMESTAMPTZ NOT NULL,
    primary_finding      TEXT NOT NULL,
    suspected_root_cause TEXT NOT NULL,
    confidence           DOUBLE PRECISION NOT NULL DEFAULT 0,
    data_coverage_ratio  DOUBLE PRECISION NOT NULL DEFAULT 0,
    freshness_sec        BIGINT NOT NULL DEFAULT 0,
    affected_json        TEXT NOT NULL DEFAULT '[]',
    related_events_json  TEXT NOT NULL DEFAULT '[]',
    alternatives_json    TEXT NOT NULL DEFAULT '[]',
    recommendations_json TEXT NOT NULL DEFAULT '[]',
    data_quality_json    TEXT NOT NULL DEFAULT '{}',
    algo_version         TEXT NOT NULL DEFAULT 'intel.v1',
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_intel_investigations_org_cluster
    ON intelligence_investigations(org_id, cluster_id, created_at DESC);

CREATE TABLE IF NOT EXISTS intelligence_evidence (
    id               TEXT PRIMARY KEY,
    investigation_id TEXT NOT NULL REFERENCES intelligence_investigations(id) ON DELETE CASCADE,
    org_id           TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id       TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    source_type      TEXT NOT NULL,
    source_id        TEXT NOT NULL DEFAULT '',
    observed_at      TIMESTAMPTZ NOT NULL,
    metric_name      TEXT NOT NULL DEFAULT '',
    observed_val     DOUBLE PRECISION NOT NULL DEFAULT 0,
    weight           DOUBLE PRECISION NOT NULL DEFAULT 0,
    summary          TEXT NOT NULL,
    metadata_json    TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_intel_evidence_inv
    ON intelligence_evidence(investigation_id, observed_at ASC);

CREATE TABLE IF NOT EXISTS intelligence_forecasts (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id        TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    target_metric     TEXT NOT NULL,
    scope_type        TEXT NOT NULL DEFAULT 'cluster',
    scope_id          TEXT NOT NULL DEFAULT '',
    horizon_hours     INTEGER NOT NULL DEFAULT 24,
    current_val       DOUBLE PRECISION NOT NULL DEFAULT 0,
    projected_val     DOUBLE PRECISION NOT NULL DEFAULT 0,
    lower_bound       DOUBLE PRECISION NOT NULL DEFAULT 0,
    upper_bound       DOUBLE PRECISION NOT NULL DEFAULT 0,
    slope_per_hour    DOUBLE PRECISION NOT NULL DEFAULT 0,
    r_squared         DOUBLE PRECISION NOT NULL DEFAULT 0,
    sample_count      INTEGER NOT NULL DEFAULT 0,
    insufficient_data BOOLEAN NOT NULL DEFAULT FALSE,
    unit              TEXT NOT NULL DEFAULT 'count',
    assumptions_json  TEXT NOT NULL DEFAULT '[]',
    recommendation    TEXT NOT NULL DEFAULT '',
    algo_version      TEXT NOT NULL DEFAULT 'intel.v1',
    computed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, cluster_id, target_metric, scope_type, scope_id, horizon_hours)
);

CREATE INDEX IF NOT EXISTS idx_intel_forecasts_org_cluster
    ON intelligence_forecasts(org_id, cluster_id, computed_at DESC);

CREATE TABLE IF NOT EXISTS intelligence_query_history (
    id                 TEXT PRIMARY KEY,
    org_id             TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id         TEXT NOT NULL DEFAULT '',
    actor_id           TEXT NOT NULL DEFAULT '',
    question           TEXT NOT NULL,
    intent             TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'answered',
    confidence         DOUBLE PRECISION NOT NULL DEFAULT 0,
    freshness_sec      BIGINT NOT NULL DEFAULT 0,
    coverage_ratio     DOUBLE PRECISION NOT NULL DEFAULT 0,
    answer_summary     TEXT NOT NULL,
    evidence_refs_json TEXT NOT NULL DEFAULT '[]',
    missing_info_json  TEXT NOT NULL DEFAULT '[]',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_intel_query_history_org
    ON intelligence_query_history(org_id, created_at DESC);
