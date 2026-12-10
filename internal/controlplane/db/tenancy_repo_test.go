package db_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func openTestDB(t *testing.T) *db.DB {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}
	return d
}

func TestOrgProjectEnvTeamQuotaLifecycle(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	// 1. Create Org + duplicate slug rejection
	org, err := d.CreateOrganization(ctx, repository.CreateOrgInput{
		Name: "ABC University", Slug: "abc-uni", Description: "Campus infra", Plan: "enterprise",
	})
	if err != nil {
		t.Fatalf("CreateOrganization: %v", err)
	}
	if _, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Dup", Slug: "ABC-UNI"}); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("expected ErrConflict for duplicate slug, got %v", err)
	}

	// 2. Projects + Pagination + Quota enforcement
	limit := 2
	if _, err := d.UpdateQuotas(ctx, org.ID, repository.UpdateQuotasInput{MaxProjects: &limit, MaxTeamMembers: &limit}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	p1, err := d.CreateProject(ctx, org.ID, repository.CreateProjectInput{Name: "Student Mgmt", Slug: "student-mgmt"})
	if err != nil {
		t.Fatalf("CreateProject p1: %v", err)
	}
	if _, err := d.CreateProject(ctx, org.ID, repository.CreateProjectInput{Name: "Library", Slug: "library"}); err != nil {
		t.Fatalf("CreateProject p2: %v", err)
	}
	if _, err := d.CreateProject(ctx, org.ID, repository.CreateProjectInput{Name: "Exam", Slug: "exam"}); !errors.Is(err, repository.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on 3rd project, got %v", err)
	}

	page1, err := d.ListProjects(ctx, org.ID, repository.ListOptions{Limit: 1, Offset: 0})
	if err != nil || page1.Total != 2 || len(page1.Items) != 1 {
		t.Fatalf("ListProjects page1 unexpected: %+v err=%v", page1, err)
	}

	// 3. Environments + case-insensitive uniqueness
	env1, err := d.CreateEnvironment(ctx, org.ID, p1.ID, repository.CreateEnvironmentInput{Name: "Production", Kind: "production"})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	if _, err := d.CreateEnvironment(ctx, org.ID, p1.ID, repository.CreateEnvironmentInput{Name: "production", Kind: "production"}); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("expected ErrConflict for case-insensitive env name, got %v", err)
	}
	newName := "Prod-Primary"
	if _, err := d.UpdateEnvironment(ctx, org.ID, p1.ID, env1.ID, repository.UpdateEnvironmentInput{Name: &newName}); err != nil {
		t.Fatalf("UpdateEnvironment: %v", err)
	}

	// 4. Teams & Memberships
	team, err := d.CreateTeam(ctx, org.ID, repository.CreateTeamInput{Name: "Platform Ops"})
	if err != nil {
		t.Fatalf("CreateTeam: %v", err)
	}
	m1, err := d.AddTeamMember(ctx, org.ID, team.ID, "alice@abc.edu", "Alice")
	if err != nil {
		t.Fatalf("AddTeamMember m1: %v", err)
	}
	if _, err := d.AddTeamMember(ctx, org.ID, team.ID, "bob@abc.edu", "Bob"); err != nil {
		t.Fatalf("AddTeamMember m2: %v", err)
	}
	if _, err := d.AddTeamMember(ctx, org.ID, team.ID, "carol@abc.edu", "Carol"); !errors.Is(err, repository.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded on 3rd member, got %v", err)
	}

	// 5. Quota Report distinguishes measured vs unavailable usage
	rep, err := d.GetQuotaReport(ctx, org.ID)
	if err != nil {
		t.Fatalf("GetQuotaReport: %v", err)
	}
	if rep.Usage.ProjectsCount != 2 || rep.Usage.EnvironmentsCount != 1 || rep.Usage.TeamMembersCount != 2 {
		t.Fatalf("unexpected measured usage: %+v", rep.Usage)
	}
	if rep.Usage.ClustersCount != nil || rep.Usage.NodesCount != nil || rep.Usage.StorageBytes != nil {
		t.Fatalf("expected nil for unimplemented cluster/node/storage usage, got %+v", rep.Usage)
	}

	// 6. Safe Org Deletion blocked while active projects exist
	if err := d.DeleteOrganization(ctx, org.ID, false); !errors.Is(err, repository.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed deleting org with active projects, got %v", err)
	}
	if err := d.RemoveTeamMember(ctx, org.ID, team.ID, m1.UserID); err != nil {
		t.Fatalf("RemoveTeamMember: %v", err)
	}
	if err := d.DeleteOrganization(ctx, org.ID, true); err != nil {
		t.Fatalf("DeleteOrganization(force=true): %v", err)
	}
}

func TestCrossTenantIsolationEveryResource(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	orgA, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Org A", Slug: "org-a"})
	if err != nil {
		t.Fatalf("CreateOrganization A: %v", err)
	}
	orgB, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Org B", Slug: "org-b"})
	if err != nil {
		t.Fatalf("CreateOrganization B: %v", err)
	}

	projB, err := d.CreateProject(ctx, orgB.ID, repository.CreateProjectInput{Name: "Secret B", Slug: "secret-b"})
	if err != nil {
		t.Fatalf("CreateProject B: %v", err)
	}
	envB, err := d.CreateEnvironment(ctx, orgB.ID, projB.ID, repository.CreateEnvironmentInput{Name: "prod", Kind: "production"})
	if err != nil {
		t.Fatalf("CreateEnvironment B: %v", err)
	}
	teamB, err := d.CreateTeam(ctx, orgB.ID, repository.CreateTeamInput{Name: "Team B"})
	if err != nil {
		t.Fatalf("CreateTeam B: %v", err)
	}
	memB, err := d.AddTeamMember(ctx, orgB.ID, teamB.ID, "b@orgb.com", "B User")
	if err != nil {
		t.Fatalf("AddTeamMember B: %v", err)
	}

	// 1. Accessing Org B's resources using Org A's ID must fail with ErrNotFound (no IDOR).
	if _, err := d.GetProject(ctx, orgA.ID, projB.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org GetProject expected ErrNotFound, got %v", err)
	}
	if _, err := d.UpdateProject(ctx, orgA.ID, projB.ID, repository.UpdateProjectInput{}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org UpdateProject expected ErrNotFound, got %v", err)
	}
	if err := d.DeleteProject(ctx, orgA.ID, projB.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org DeleteProject expected ErrNotFound, got %v", err)
	}
	if _, err := d.CreateEnvironment(ctx, orgA.ID, projB.ID, repository.CreateEnvironmentInput{Name: "hack", Kind: "development"}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org CreateEnvironment expected ErrNotFound, got %v", err)
	}
	if _, err := d.ListEnvironments(ctx, orgA.ID, projB.ID, repository.ListOptions{}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org ListEnvironments expected ErrNotFound, got %v", err)
	}
	if _, err := d.UpdateEnvironment(ctx, orgA.ID, projB.ID, envB.ID, repository.UpdateEnvironmentInput{}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org UpdateEnvironment expected ErrNotFound, got %v", err)
	}
	if err := d.DeleteEnvironment(ctx, orgA.ID, projB.ID, envB.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org DeleteEnvironment expected ErrNotFound, got %v", err)
	}
	if _, err := d.GetTeam(ctx, orgA.ID, teamB.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org GetTeam expected ErrNotFound, got %v", err)
	}
	if err := d.RemoveTeamMember(ctx, orgA.ID, teamB.ID, memB.UserID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org RemoveTeamMember expected ErrNotFound, got %v", err)
	}

	// 2. Scoped context for Org A must reject any direct Org B call with ErrForbidden.
	ctxA := tenancy.WithScope(ctx, tenancy.Scope{OrgID: orgA.ID, DevMode: true})
	if _, err := d.GetOrganization(ctxA, orgB.ID); !errors.Is(err, tenancy.ErrForbidden) {
		t.Fatalf("scoped GetOrganization expected ErrForbidden, got %v", err)
	}
	if _, err := d.ListProjects(ctxA, orgB.ID, repository.ListOptions{}); !errors.Is(err, tenancy.ErrForbidden) {
		t.Fatalf("scoped ListProjects expected ErrForbidden, got %v", err)
	}
	if _, err := d.GetQuotaReport(ctxA, orgB.ID); !errors.Is(err, tenancy.ErrForbidden) {
		t.Fatalf("scoped GetQuotaReport expected ErrForbidden, got %v", err)
	}
	orgsPage, err := d.ListOrganizations(ctxA, repository.ListOptions{})
	if err != nil || orgsPage.Total != 1 || orgsPage.Items[0].ID != orgA.ID {
		t.Fatalf("scoped ListOrganizations leaked other orgs: %+v err=%v", orgsPage, err)
	}
}
