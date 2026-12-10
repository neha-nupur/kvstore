-- 0002_tenancy.postgres.sql: Phase 2 multi-tenancy, projects, environments, teams, and quotas.

ALTER TABLE organizations ADD COLUMN IF NOT EXISTS description TEXT NOT NULL DEFAULT '';
ALTER TABLE organizations ADD COLUMN IF NOT EXISTS logo_url TEXT NOT NULL DEFAULT '';
ALTER TABLE organizations ADD COLUMN IF NOT EXISTS plan TEXT NOT NULL DEFAULT 'free';
ALTER TABLE organizations ADD COLUMN IF NOT EXISTS retention_days INTEGER NOT NULL DEFAULT 30;

ALTER TABLE projects ADD COLUMN IF NOT EXISTS description TEXT NOT NULL DEFAULT '';
ALTER TABLE projects ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'active';

CREATE UNIQUE INDEX IF NOT EXISTS idx_projects_org_slug_ci ON projects(org_id, LOWER(slug));

ALTER TABLE environments ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
CREATE UNIQUE INDEX IF NOT EXISTS idx_environments_project_name_ci ON environments(project_id, LOWER(name));

CREATE TABLE IF NOT EXISTS teams (
    id          TEXT PRIMARY KEY,
    org_id      TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'active',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_teams_org_id ON teams(org_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_teams_org_name_ci ON teams(org_id, LOWER(name));

CREATE TABLE IF NOT EXISTS team_members (
    team_id  TEXT NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    user_id  TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    added_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (team_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_team_members_user_id ON team_members(user_id);

CREATE TABLE IF NOT EXISTS org_quotas (
    org_id                   TEXT PRIMARY KEY REFERENCES organizations(id) ON DELETE CASCADE,
    max_projects             INTEGER NOT NULL DEFAULT 10,
    max_clusters             INTEGER NOT NULL DEFAULT 5,
    max_nodes                INTEGER NOT NULL DEFAULT 25,
    max_storage_bytes        BIGINT NOT NULL DEFAULT 10737418240,
    max_api_requests_per_min INTEGER NOT NULL DEFAULT 6000,
    max_team_members         INTEGER NOT NULL DEFAULT 50,
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
