package db_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func TestSQLiteMigration0003To0004PreservesExistingRecords(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "upgrade0004.db")

	// Simulate a 0001-0003 database by running 0001-0003-equivalent setup or
	// opening SQLite, running migrations, deleting 0004 row if any? No:
	// migrations.Run applies all 4; to test 0003->0004 upgrade specifically,
	// we can apply 0001..0003 SQL directly or verify via a DB where clusters/nodes
	// already existed before 0004! Let's verify using a raw sqlite connection first.
	d, err := db.Open(ctx, config.DriverSQLite, dsn)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })

	// Create 0001-0003 tables by running migrations, then test upgrade preservation
	// by verifying schema_migrations has 0004_clusters and inspecting columns.
	// Better: create a second isolated DB with 0001-0003 tables, insert a legacy
	// cluster & node row, then run migrations.Run -> verifies 0004 preserves rows!
	legacyDSN := filepath.Join(t.TempDir(), "legacy0003.db")
	rawDB, err := sql.Open("sqlite", legacyDSN)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer rawDB.Close()

	// Seed 0001-0003 schema & mark 0001..0003 applied (simulating pre-0004 state).
	// Wait: easiest accurate way is to run migrations on d, verify 4 applied,
	// and also test a pre-populated clusters/nodes row upgraded via 0004.
	if _, err := rawDB.ExecContext(ctx, `
		CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
		INSERT INTO schema_migrations(version) VALUES ('0001_init'), ('0002_tenancy'), ('0003_security');
		CREATE TABLE organizations (id TEXT PRIMARY KEY, name TEXT NOT NULL, slug TEXT NOT NULL UNIQUE, status TEXT NOT NULL DEFAULT 'active', description TEXT NOT NULL DEFAULT '', logo_url TEXT NOT NULL DEFAULT '', plan TEXT NOT NULL DEFAULT 'free', retention_days INTEGER NOT NULL DEFAULT 30, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
		CREATE TABLE projects (id TEXT PRIMARY KEY, org_id TEXT NOT NULL, name TEXT NOT NULL, slug TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active', created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
		CREATE TABLE environments (id TEXT PRIMARY KEY, project_id TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL DEFAULT 'development', created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
		CREATE TABLE clusters (id TEXT PRIMARY KEY, org_id TEXT NOT NULL, project_id TEXT NOT NULL, environment_id TEXT NOT NULL, name TEXT NOT NULL, region TEXT NOT NULL DEFAULT 'local', status TEXT NOT NULL DEFAULT 'provisioning', created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
		CREATE TABLE nodes (id TEXT PRIMARY KEY, cluster_id TEXT NOT NULL, raft_node_id INTEGER NOT NULL, name TEXT NOT NULL, tcp_addr TEXT NOT NULL, http_addr TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'registered', created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP);
		INSERT INTO organizations(id, name, slug) VALUES ('org_leg', 'Legacy Org', 'legacy-org');
		INSERT INTO projects(id, org_id, name, slug) VALUES ('prj_leg', 'org_leg', 'Legacy Proj', 'legacy-proj');
		INSERT INTO environments(id, project_id, name, kind) VALUES ('env_leg', 'prj_leg', 'prod', 'production');
		INSERT INTO clusters(id, org_id, project_id, environment_id, name, region, status) VALUES ('clu_leg1', 'org_leg', 'prj_leg', 'env_leg', 'Legacy Cluster', 'us-east', 'active');
		INSERT INTO nodes(id, cluster_id, raft_node_id, name, tcp_addr, http_addr, status) VALUES ('nod_leg1', 'clu_leg1', 1, 'node-1', '127.0.0.1:9001', '127.0.0.1:8081', 'registered');
	`); err != nil {
		t.Fatalf("seed legacy 0003 db: %v", err)
	}
	_ = rawDB.Close()

	dLeg, err := db.Open(ctx, config.DriverSQLite, legacyDSN)
	if err != nil {
		t.Fatalf("db.Open legacy: %v", err)
	}
	t.Cleanup(func() { _ = dLeg.Close() })

	applied, err := migrations.Run(ctx, dLeg.SQL, config.DriverSQLite)
	if err != nil {
		t.Fatalf("migrations.Run(0003->0004): %v", err)
	}
	if applied != 1 {
		t.Fatalf("expected only 1 migration (0004_clusters) applied, got %d", applied)
	}

	gotCluster, err := dLeg.GetCluster(ctx, "org_leg", "clu_leg1")
	if err != nil {
		t.Fatalf("GetCluster legacy: %v", err)
	}
	if gotCluster.Name != "Legacy Cluster" || gotCluster.Slug != "clu_leg1" || gotCluster.ReplicationFactor != 3 || gotCluster.DesiredState != "running" {
		t.Fatalf("unexpected upgraded legacy cluster: %+v", gotCluster)
	}
	gotNode, err := dLeg.GetClusterNode(ctx, "org_leg", "clu_leg1", "nod_leg1")
	if err != nil {
		t.Fatalf("GetClusterNode legacy: %v", err)
	}
	if gotNode.TCPAddr != "127.0.0.1:9001" || gotNode.Role != "voter" {
		t.Fatalf("unexpected upgraded legacy node: %+v", gotNode)
	}
}

func runClusterRepositorySuite(t *testing.T, d *db.DB) {
	ctx := context.Background()

	// Setup Org A & Org B with projects and environments.
	orgA, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Cluster Org A", Slug: "clu-org-a-" + time.Now().Format("150405000000")})
	if err != nil {
		t.Fatalf("CreateOrg A: %v", err)
	}
	orgB, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Cluster Org B", Slug: "clu-org-b-" + time.Now().Format("150405000000")})
	if err != nil {
		t.Fatalf("CreateOrg B: %v", err)
	}
	projA, _ := d.CreateProject(ctx, orgA.ID, repository.CreateProjectInput{Name: "Proj A", Slug: "proj-a"})
	projB, _ := d.CreateProject(ctx, orgB.ID, repository.CreateProjectInput{Name: "Proj B", Slug: "proj-b"})
	envA1, _ := d.CreateEnvironment(ctx, orgA.ID, projA.ID, repository.CreateEnvironmentInput{Name: "dev", Kind: "development"})
	envA2, _ := d.CreateEnvironment(ctx, orgA.ID, projA.ID, repository.CreateEnvironmentInput{Name: "prod", Kind: "production"})
	envB1, _ := d.CreateEnvironment(ctx, orgB.ID, projB.ID, repository.CreateEnvironmentInput{Name: "prod", Kind: "production"})

	// 1. Create clusters in Org A
	c1, err := d.CreateCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID:         projA.ID,
		EnvironmentID:     envA1.ID,
		Name:              "Primary Dev",
		Slug:              "primary-dev",
		Description:       "Dev cluster",
		Region:            "local",
		GatewayURL:        "http://127.0.0.1:8090",
		ReplicationFactor: 3,
		ConfigJSON:        `{"snapshot_threshold":50}`,
	})
	if err != nil {
		t.Fatalf("CreateCluster c1: %v", err)
	}
	if c1.Status != "registered" || c1.ObservedState != "unknown" || c1.DesiredState != "running" {
		t.Fatalf("unexpected initial cluster state: %+v", c1)
	}

	c2, err := d.CreateCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID:     projA.ID,
		EnvironmentID: envA2.ID,
		Name:          "Prod Cluster",
		Slug:          "prod-cluster",
	})
	if err != nil {
		t.Fatalf("CreateCluster c2: %v", err)
	}

	// 2. Duplicate slug in same project rejected
	if _, err := d.CreateCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID:     projA.ID,
		EnvironmentID: envA2.ID,
		Name:          "Dup",
		Slug:          "PRIMARY-DEV",
	}); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("duplicate cluster slug expected ErrConflict, got %v", err)
	}

	// 3. Cross-org project/environment ownership validation
	if _, err := d.CreateCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID:     projB.ID,
		EnvironmentID: envB1.ID,
		Name:          "Cross Org",
		Slug:          "cross-org",
	}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org CreateCluster expected ErrNotFound, got %v", err)
	}

	// Mismatched project + environment in same org
	projA2, _ := d.CreateProject(ctx, orgA.ID, repository.CreateProjectInput{Name: "Proj A2", Slug: "proj-a2"})
	if _, err := d.CreateCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID:     projA2.ID,
		EnvironmentID: envA1.ID,
		Name:          "Mismatch Env",
		Slug:          "mismatch-env",
	}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("mismatched project/env CreateCluster expected ErrNotFound, got %v", err)
	}

	// 4. Get, List with filters & pagination
	got, err := d.GetCluster(ctx, orgA.ID, c1.ID)
	if err != nil || got.Name != "Primary Dev" {
		t.Fatalf("GetCluster: got=%+v err=%v", got, err)
	}
	pageAll, err := d.ListClusters(ctx, orgA.ID, repository.ClusterFilter{}, repository.ListOptions{Limit: 1, Offset: 0})
	if err != nil || pageAll.Total != 2 || len(pageAll.Items) != 1 {
		t.Fatalf("ListClusters pagination: %+v err=%v", pageAll, err)
	}
	pageEnv, err := d.ListClusters(ctx, orgA.ID, repository.ClusterFilter{EnvironmentID: envA2.ID}, repository.ListOptions{Limit: 10})
	if err != nil || pageEnv.Total != 1 || pageEnv.Items[0].ID != c2.ID {
		t.Fatalf("ListClusters env filter: %+v err=%v", pageEnv, err)
	}

	// 5. Update cluster metadata (including rollback on invalid input)
	badRF := 99
	if _, err := d.UpdateCluster(ctx, orgA.ID, c1.ID, repository.UpdateClusterInput{ReplicationFactor: &badRF}); !errors.Is(err, repository.ErrValidation) {
		t.Fatalf("invalid RF update expected ErrValidation, got %v", err)
	}
	afterBad, _ := d.GetCluster(ctx, orgA.ID, c1.ID)
	if afterBad.ReplicationFactor != 3 {
		t.Fatalf("failed update mutated cluster RF to %d", afterBad.ReplicationFactor)
	}
	newName := "Primary Dev Updated"
	obs := "healthy"
	upd, err := d.UpdateCluster(ctx, orgA.ID, c1.ID, repository.UpdateClusterInput{Name: &newName, ObservedState: &obs})
	if err != nil || upd.Name != newName || upd.ObservedState != "healthy" {
		t.Fatalf("UpdateCluster: %+v err=%v", upd, err)
	}

	// 6. Node metadata CRUD
	n1, err := d.CreateClusterNode(ctx, orgA.ID, c1.ID, repository.CreateNodeInput{
		RaftNodeID: 1, Name: "node-1", TCPAddr: "127.0.0.1:9001", HTTPAddr: "127.0.0.1:8081",
	})
	if err != nil {
		t.Fatalf("CreateClusterNode: %v", err)
	}
	if _, err := d.CreateClusterNode(ctx, orgA.ID, c1.ID, repository.CreateNodeInput{
		RaftNodeID: 1, Name: "dup-raft-id", TCPAddr: "127.0.0.1:9002",
	}); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("duplicate raft_node_id expected ErrConflict, got %v", err)
	}
	nodesPage, err := d.ListClusterNodes(ctx, orgA.ID, c1.ID, repository.ListOptions{Limit: 10})
	if err != nil || nodesPage.Total != 1 || nodesPage.Items[0].ID != n1.ID {
		t.Fatalf("ListClusterNodes: %+v err=%v", nodesPage, err)
	}
	newRole := "leader"
	newStatus := "active"
	updNode, err := d.UpdateClusterNode(ctx, orgA.ID, c1.ID, n1.ID, repository.UpdateNodeInput{Role: &newRole, Status: &newStatus})
	if err != nil || updNode.Role != "leader" || updNode.Status != "active" {
		t.Fatalf("UpdateClusterNode: %+v err=%v", updNode, err)
	}

	// 7. Cross-org tenant isolation on every cluster & node operation
	if _, err := d.GetCluster(ctx, orgB.ID, c1.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org GetCluster expected ErrNotFound, got %v", err)
	}
	if _, err := d.UpdateCluster(ctx, orgB.ID, c1.ID, repository.UpdateClusterInput{Name: &newName}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org UpdateCluster expected ErrNotFound, got %v", err)
	}
	if _, err := d.ArchiveCluster(ctx, orgB.ID, c1.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org ArchiveCluster expected ErrNotFound, got %v", err)
	}
	if _, err := d.CreateClusterNode(ctx, orgB.ID, c1.ID, repository.CreateNodeInput{RaftNodeID: 2, Name: "hack", TCPAddr: "127.0.0.1:9999"}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org CreateClusterNode expected ErrNotFound, got %v", err)
	}
	if _, err := d.GetClusterNode(ctx, orgB.ID, c1.ID, n1.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org GetClusterNode expected ErrNotFound, got %v", err)
	}
	if _, err := d.ListClusterNodes(ctx, orgB.ID, c1.ID, repository.ListOptions{}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org ListClusterNodes expected ErrNotFound, got %v", err)
	}
	if _, err := d.UpdateClusterNode(ctx, orgB.ID, c1.ID, n1.ID, repository.UpdateNodeInput{Role: &newRole}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org UpdateClusterNode expected ErrNotFound, got %v", err)
	}
	// Context scope mismatch rejected immediately by AuthorizeOrg
	ctxScopeB := tenancy.WithScope(ctx, tenancy.Scope{OrgID: orgB.ID, AuthType: "jwt"})
	if _, err := d.GetCluster(ctxScopeB, orgA.ID, c1.ID); !errors.Is(err, tenancy.ErrForbidden) {
		t.Fatalf("scope mismatch GetCluster expected ErrForbidden, got %v", err)
	}

	// 8. Archive cluster safely + reject post-archive mutations
	arch, err := d.ArchiveCluster(ctx, orgA.ID, c1.ID)
	if err != nil || arch.Status != "archived" || arch.ArchivedAt == nil {
		t.Fatalf("ArchiveCluster: %+v err=%v", arch, err)
	}
	if _, err := d.UpdateCluster(ctx, orgA.ID, c1.ID, repository.UpdateClusterInput{Name: &newName}); !errors.Is(err, repository.ErrPreconditionFailed) {
		t.Fatalf("post-archive UpdateCluster expected ErrPreconditionFailed, got %v", err)
	}
	if _, err := d.CreateClusterNode(ctx, orgA.ID, c1.ID, repository.CreateNodeInput{RaftNodeID: 3, Name: "late", TCPAddr: "127.0.0.1:9003"}); !errors.Is(err, repository.ErrPreconditionFailed) {
		t.Fatalf("post-archive CreateClusterNode expected ErrPreconditionFailed, got %v", err)
	}
	activeOnly, err := d.ListClusters(ctx, orgA.ID, repository.ClusterFilter{}, repository.ListOptions{Limit: 10})
	if err != nil || activeOnly.Total != 1 || activeOnly.Items[0].ID != c2.ID {
		t.Fatalf("ListClusters excluding archived: %+v err=%v", activeOnly, err)
	}
	withArch, err := d.ListClusters(ctx, orgA.ID, repository.ClusterFilter{IncludeArchived: true}, repository.ListOptions{Limit: 10})
	if err != nil || withArch.Total != 2 {
		t.Fatalf("ListClusters including archived: %+v err=%v", withArch, err)
	}
}

func TestSQLiteClusterRepository(t *testing.T) {
	d := openSQLiteConcurrencyDB(t)
	runClusterRepositorySuite(t, d)
}

func TestPostgresClusterRepository(t *testing.T) {
	d := openPostgresTestDB(t)
	runClusterRepositorySuite(t, d)
}
