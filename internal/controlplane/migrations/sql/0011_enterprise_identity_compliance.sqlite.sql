-- 0011_enterprise_identity_compliance.sqlite.sql: OIDC/SAML SSO, SCIM 2.0, SMTP, KMS & Key Rotation, SIEM & Compliance.

CREATE TABLE IF NOT EXISTS sso_providers (
    id                      TEXT PRIMARY KEY,
    org_id                  TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    name                    TEXT NOT NULL,
    protocol                TEXT NOT NULL,
    provider_type           TEXT NOT NULL,
    enabled                 INTEGER NOT NULL DEFAULT 1,
    allow_insecure_local    INTEGER NOT NULL DEFAULT 0,
    issuer_url              TEXT NOT NULL DEFAULT '',
    client_id               TEXT NOT NULL DEFAULT '',
    client_secret_enc       TEXT NOT NULL DEFAULT '',
    discovery_url           TEXT NOT NULL DEFAULT '',
    authorization_endpoint  TEXT NOT NULL DEFAULT '',
    token_endpoint          TEXT NOT NULL DEFAULT '',
    userinfo_endpoint       TEXT NOT NULL DEFAULT '',
    jwks_uri                TEXT NOT NULL DEFAULT '',
    scopes                  TEXT NOT NULL DEFAULT 'openid profile email',
    saml_idp_entity_id      TEXT NOT NULL DEFAULT '',
    saml_sso_url            TEXT NOT NULL DEFAULT '',
    saml_slo_url            TEXT NOT NULL DEFAULT '',
    saml_idp_cert_pem       TEXT NOT NULL DEFAULT '',
    saml_idp_prev_cert_pem  TEXT NOT NULL DEFAULT '',
    saml_sp_cert_pem        TEXT NOT NULL DEFAULT '',
    saml_sp_key_enc         TEXT NOT NULL DEFAULT '',
    saml_metadata_xml       TEXT NOT NULL DEFAULT '',
    attribute_mapping_json  TEXT NOT NULL DEFAULT '{}',
    default_role            TEXT NOT NULL DEFAULT 'read_only',
    auto_provision          INTEGER NOT NULL DEFAULT 1,
    allow_account_linking   INTEGER NOT NULL DEFAULT 0,
    health_status           TEXT NOT NULL DEFAULT 'configured',
    last_error              TEXT NOT NULL DEFAULT '',
    last_checked_at         DATETIME,
    created_by              TEXT NOT NULL DEFAULT '',
    created_at              DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at              DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_sso_providers_org ON sso_providers(org_id);

CREATE TABLE IF NOT EXISTS sso_auth_states (
    id                TEXT PRIMARY KEY,
    provider_id       TEXT NOT NULL REFERENCES sso_providers(id) ON DELETE CASCADE,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    state_hash        TEXT NOT NULL UNIQUE,
    nonce             TEXT NOT NULL DEFAULT '',
    pkce_verifier_enc TEXT NOT NULL DEFAULT '',
    redirect_after    TEXT NOT NULL DEFAULT '',
    expires_at        DATETIME NOT NULL,
    used_at           DATETIME,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_sso_auth_states_exp ON sso_auth_states(expires_at);

CREATE TABLE IF NOT EXISTS sso_identities (
    id                   TEXT PRIMARY KEY,
    provider_id          TEXT NOT NULL REFERENCES sso_providers(id) ON DELETE CASCADE,
    org_id               TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    user_id              TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    external_subject     TEXT NOT NULL,
    external_email       TEXT NOT NULL DEFAULT '',
    external_groups_json TEXT NOT NULL DEFAULT '[]',
    refresh_token_enc    TEXT NOT NULL DEFAULT '',
    last_login_at        DATETIME,
    created_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(provider_id, external_subject)
);
CREATE INDEX IF NOT EXISTS idx_sso_identities_user ON sso_identities(org_id, user_id);

CREATE TABLE IF NOT EXISTS saml_assertion_replays (
    id                TEXT PRIMARY KEY,
    provider_id       TEXT NOT NULL REFERENCES sso_providers(id) ON DELETE CASCADE,
    assertion_id_hash TEXT NOT NULL,
    expires_at        DATETIME NOT NULL,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(provider_id, assertion_id_hash)
);

CREATE TABLE IF NOT EXISTS scim_tokens (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    name              TEXT NOT NULL,
    token_prefix      TEXT NOT NULL,
    token_hash        TEXT NOT NULL UNIQUE,
    role_mapping_json TEXT NOT NULL DEFAULT '{}',
    default_role      TEXT NOT NULL DEFAULT 'read_only',
    created_by        TEXT NOT NULL DEFAULT '',
    expires_at        DATETIME,
    revoked_at        DATETIME,
    last_used_at      DATETIME,
    created_at        DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_scim_tokens_org ON scim_tokens(org_id);

CREATE TABLE IF NOT EXISTS scim_identities (
    id           TEXT PRIMARY KEY,
    org_id       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    user_id      TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    external_id  TEXT NOT NULL,
    user_name    TEXT NOT NULL,
    display_name TEXT NOT NULL DEFAULT '',
    active       INTEGER NOT NULL DEFAULT 1,
    emails_json  TEXT NOT NULL DEFAULT '[]',
    groups_json  TEXT NOT NULL DEFAULT '[]',
    meta_json    TEXT NOT NULL DEFAULT '{}',
    created_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(org_id, external_id)
);
CREATE INDEX IF NOT EXISTS idx_scim_identities_user ON scim_identities(org_id, user_name);

CREATE TABLE IF NOT EXISTS scim_groups (
    id           TEXT PRIMARY KEY,
    org_id       TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    display_name TEXT NOT NULL,
    external_id  TEXT NOT NULL DEFAULT '',
    mapped_role  TEXT NOT NULL DEFAULT '',
    members_json TEXT NOT NULL DEFAULT '[]',
    created_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(org_id, display_name)
);

CREATE TABLE IF NOT EXISTS email_configurations (
    org_id               TEXT PRIMARY KEY,
    enabled              INTEGER NOT NULL DEFAULT 0,
    host                 TEXT NOT NULL DEFAULT '',
    port                 INTEGER NOT NULL DEFAULT 587,
    tls_mode             TEXT NOT NULL DEFAULT 'starttls',
    username             TEXT NOT NULL DEFAULT '',
    password_enc         TEXT NOT NULL DEFAULT '',
    from_address         TEXT NOT NULL DEFAULT '',
    from_name            TEXT NOT NULL DEFAULT 'KVStore Enterprise',
    connect_timeout_sec  INTEGER NOT NULL DEFAULT 10,
    delivery_timeout_sec INTEGER NOT NULL DEFAULT 15,
    status               TEXT NOT NULL DEFAULT 'unconfigured',
    last_error           TEXT NOT NULL DEFAULT '',
    last_tested_at       DATETIME,
    updated_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS email_deliveries (
    id         TEXT PRIMARY KEY,
    org_id     TEXT NOT NULL DEFAULT '',
    recipient  TEXT NOT NULL,
    template   TEXT NOT NULL,
    subject    TEXT NOT NULL,
    status     TEXT NOT NULL,
    attempts   INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    sent_at    DATETIME,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_email_deliveries_org ON email_deliveries(org_id, created_at DESC);

CREATE TABLE IF NOT EXISTS kms_configurations (
    org_id          TEXT PRIMARY KEY,
    provider_kind   TEXT NOT NULL DEFAULT 'local_dev',
    enabled         INTEGER NOT NULL DEFAULT 0,
    active_key_id   TEXT NOT NULL DEFAULT '',
    key_version     INTEGER NOT NULL DEFAULT 1,
    region          TEXT NOT NULL DEFAULT '',
    endpoint        TEXT NOT NULL DEFAULT '',
    key_arn_or_id   TEXT NOT NULL DEFAULT '',
    credentials_enc TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL DEFAULT 'unconfigured',
    last_error      TEXT NOT NULL DEFAULT '',
    last_rotated_at DATETIME,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS encryption_keys (
    id            TEXT PRIMARY KEY,
    org_id        TEXT NOT NULL DEFAULT '',
    key_id        TEXT NOT NULL,
    version       INTEGER NOT NULL,
    provider_kind TEXT NOT NULL,
    wrapped_dek   TEXT NOT NULL,
    algorithm     TEXT NOT NULL DEFAULT 'AES-256-GCM',
    state         TEXT NOT NULL DEFAULT 'active',
    protected     INTEGER NOT NULL DEFAULT 1,
    created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    rotated_at    DATETIME,
    UNIQUE(org_id, key_id)
);

CREATE TABLE IF NOT EXISTS encryption_rotation_jobs (
    id              TEXT PRIMARY KEY,
    org_id          TEXT NOT NULL DEFAULT '',
    from_key_id     TEXT NOT NULL,
    to_key_id       TEXT NOT NULL,
    target_scope    TEXT NOT NULL DEFAULT 'all',
    status          TEXT NOT NULL,
    total_items     INTEGER NOT NULL DEFAULT 0,
    processed_items INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT NOT NULL DEFAULT '',
    started_by      TEXT NOT NULL DEFAULT '',
    started_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at    DATETIME
);
CREATE INDEX IF NOT EXISTS idx_enc_rot_jobs_org ON encryption_rotation_jobs(org_id, started_at DESC);

CREATE TABLE IF NOT EXISTS siem_destinations (
    id                   TEXT PRIMARY KEY,
    org_id               TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    name                 TEXT NOT NULL,
    kind                 TEXT NOT NULL,
    format               TEXT NOT NULL DEFAULT 'json',
    endpoint             TEXT NOT NULL,
    auth_header_enc      TEXT NOT NULL DEFAULT '',
    syslog_network       TEXT NOT NULL DEFAULT 'tcp',
    enabled              INTEGER NOT NULL DEFAULT 1,
    allow_insecure_local INTEGER NOT NULL DEFAULT 0,
    status               TEXT NOT NULL DEFAULT 'configured',
    last_success_at      DATETIME,
    last_error           TEXT NOT NULL DEFAULT '',
    delivered_count      INTEGER NOT NULL DEFAULT 0,
    failed_count         INTEGER NOT NULL DEFAULT 0,
    dropped_count        INTEGER NOT NULL DEFAULT 0,
    created_by           TEXT NOT NULL DEFAULT '',
    created_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at           DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_siem_dest_org ON siem_destinations(org_id);

CREATE TABLE IF NOT EXISTS siem_deliveries (
    id             TEXT PRIMARY KEY,
    org_id         TEXT NOT NULL,
    destination_id TEXT NOT NULL REFERENCES siem_destinations(id) ON DELETE CASCADE,
    event_id       TEXT NOT NULL,
    dedup_key      TEXT NOT NULL,
    status         TEXT NOT NULL,
    attempts       INTEGER NOT NULL DEFAULT 1,
    last_error     TEXT NOT NULL DEFAULT '',
    delivered_at   DATETIME,
    created_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_siem_deliveries_dest ON siem_deliveries(destination_id, created_at DESC);

CREATE TABLE IF NOT EXISTS audit_chain_hashes (
    audit_id   TEXT PRIMARY KEY REFERENCES audit_logs(id) ON DELETE CASCADE,
    org_id     TEXT NOT NULL DEFAULT '',
    seq_num    INTEGER NOT NULL,
    prev_hash  TEXT NOT NULL,
    entry_hash TEXT NOT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_audit_chain_org_seq ON audit_chain_hashes(org_id, seq_num);

CREATE TABLE IF NOT EXISTS audit_retention_policies (
    org_id              TEXT PRIMARY KEY,
    retention_days      INTEGER NOT NULL DEFAULT 365,
    siem_forward_enabled INTEGER NOT NULL DEFAULT 1,
    updated_by          TEXT NOT NULL DEFAULT '',
    updated_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS audit_export_jobs (
    id            TEXT PRIMARY KEY,
    org_id        TEXT NOT NULL,
    format        TEXT NOT NULL,
    filter_json   TEXT NOT NULL DEFAULT '{}',
    status        TEXT NOT NULL,
    record_count  INTEGER NOT NULL DEFAULT 0,
    digest_sha256 TEXT NOT NULL DEFAULT '',
    payload_text  TEXT NOT NULL DEFAULT '',
    created_by    TEXT NOT NULL DEFAULT '',
    created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at  DATETIME
);
CREATE INDEX IF NOT EXISTS idx_audit_exports_org ON audit_export_jobs(org_id, created_at DESC);
