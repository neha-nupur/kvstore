-- 0006_dataplane_credentials.postgres.sql: Hash-only metadata for scoped, expiring, revocable Data Plane KV client credentials.

CREATE TABLE IF NOT EXISTS dataplane_credentials (
    id                 TEXT PRIMARY KEY,
    org_id             TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    cluster_id         TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    name               TEXT NOT NULL,
    key_prefix         TEXT NOT NULL,
    token_hash         TEXT NOT NULL UNIQUE,
    jti                TEXT NOT NULL UNIQUE,
    kid                TEXT NOT NULL,
    scopes_json        TEXT NOT NULL,
    expires_at         TIMESTAMPTZ NOT NULL,
    revoked_at         TIMESTAMPTZ,
    revoked_reason     TEXT NOT NULL DEFAULT '',
    created_by_user_id TEXT NOT NULL DEFAULT '',
    created_by_key_id  TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_dp_creds_org_cluster ON dataplane_credentials(org_id, cluster_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_dp_creds_jti ON dataplane_credentials(jti);
