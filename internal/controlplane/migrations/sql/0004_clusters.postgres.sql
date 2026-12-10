-- 0004_clusters.postgres.sql: Phase 4 Task 4.1 additive cluster and node metadata.

ALTER TABLE clusters ADD COLUMN IF NOT EXISTS slug TEXT NOT NULL DEFAULT '';
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS description TEXT NOT NULL DEFAULT '';
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS gateway_url TEXT NOT NULL DEFAULT '';
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS replication_factor INTEGER NOT NULL DEFAULT 3;
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS desired_state TEXT NOT NULL DEFAULT 'running';
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS observed_state TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS config_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS last_health_at TIMESTAMPTZ;
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS last_error TEXT NOT NULL DEFAULT '';
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS archived_at TIMESTAMPTZ;

UPDATE clusters SET slug = LOWER(id) WHERE slug = '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_clusters_project_slug_ci ON clusters(project_id, LOWER(slug));
CREATE INDEX IF NOT EXISTS idx_clusters_env_id ON clusters(environment_id);
CREATE INDEX IF NOT EXISTS idx_clusters_org_status ON clusters(org_id, status);

ALTER TABLE nodes ADD COLUMN IF NOT EXISTS role TEXT NOT NULL DEFAULT 'voter';
ALTER TABLE nodes ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMPTZ;
ALTER TABLE nodes ADD COLUMN IF NOT EXISTS last_error TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_nodes_cluster_status ON nodes(cluster_id, status);
