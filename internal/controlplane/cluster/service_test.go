package cluster_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func openTestDB(t *testing.T, driver, dsn string) *db.DB {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, driver, dsn)
	if err != nil {
		t.Fatalf("db.Open(%s): %v", driver, err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, driver); err != nil {
		t.Fatalf("migrations.Run(%s): %v", driver, err)
	}
	return d
}

func runServiceAndQuotaSuite(t *testing.T, d *db.DB) {
	ctx := context.Background()
	svc := cluster.NewService(d, d)

	suffix := time.Now().Format("150405000000")
	orgA, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Svc Org A", Slug: "svc-a-" + suffix})
	if err != nil {
		t.Fatalf("CreateOrg A: %v", err)
	}
	orgB, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Svc Org B", Slug: "svc-b-" + suffix})
	if err != nil {
		t.Fatalf("CreateOrg B: %v", err)
	}
	projA, err := d.CreateProject(ctx, orgA.ID, repository.CreateProjectInput{Name: "Proj A", Slug: "proj-a"})
	if err != nil {
		t.Fatalf("CreateProject A: %v", err)
	}
	envA, err := d.CreateEnvironment(ctx, orgA.ID, projA.ID, repository.CreateEnvironmentInput{Name: "dev", Kind: "development"})
	if err != nil {
		t.Fatalf("CreateEnvironment A: %v", err)
	}
	projB, err := d.CreateProject(ctx, orgB.ID, repository.CreateProjectInput{Name: "Proj B", Slug: "proj-b"})
	if err != nil {
		t.Fatalf("CreateProject B: %v", err)
	}
	envB, err := d.CreateEnvironment(ctx, orgB.ID, projB.ID, repository.CreateEnvironmentInput{Name: "dev", Kind: "development"})
	if err != nil {
		t.Fatalf("CreateEnvironment B: %v", err)
	}

	// Set tight quotas: max_clusters=2, max_nodes=3
	maxC, maxN := 2, 3
	if _, err := d.UpdateQuotas(ctx, orgA.ID, repository.UpdateQuotasInput{
		MaxClusters: &maxC,
		MaxNodes:    &maxN,
	}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}

	// 1. Register first cluster within quota.
	c1, err := svc.RegisterCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID:     projA.ID,
		EnvironmentID: envA.ID,
		Name:          "Cluster 1",
		Slug:          "cluster-1",
		GatewayURL:    "http://127.0.0.1:8090",
	})
	if err != nil {
		t.Fatalf("RegisterCluster c1: %v", err)
	}

	// 2. Concurrent cluster creation at quota boundary (1 existing, max=2, 6 goroutines race -> at most 1 succeeds).
	var cluOK atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			_, err := svc.RegisterCluster(ctx, orgA.ID, repository.CreateClusterInput{
				ProjectID:     projA.ID,
				EnvironmentID: envA.ID,
				Name:          fmt.Sprintf("Race %d", idx),
				Slug:          fmt.Sprintf("race-clu-%d", idx),
			})
			if err == nil {
				cluOK.Add(1)
			} else if !errors.Is(err, repository.ErrQuotaExceeded) {
				t.Errorf("unexpected error during concurrent cluster creation: %v", err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if cluOK.Load() != 1 {
		t.Fatalf("expected exactly 1 concurrent cluster creation to succeed under max_clusters=2, got %d", cluOK.Load())
	}

	// Beyond quota must reject.
	if _, err := svc.RegisterCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID:     projA.ID,
		EnvironmentID: envA.ID,
		Name:          "Over Quota",
		Slug:          "over-quota",
	}); !errors.Is(err, repository.ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded, got %v", err)
	}

	// 3. Register 1 node within quota, then race 6 goroutines to hit max_nodes=3 (at most 2 succeed).
	if _, err := svc.RegisterNode(ctx, orgA.ID, c1.ID, repository.CreateNodeInput{
		RaftNodeID: 1, Name: "n1", TCPAddr: "127.0.0.1:9001", HTTPAddr: "http://127.0.0.1:8081",
	}); err != nil {
		t.Fatalf("RegisterNode 1: %v", err)
	}

	var nodeOK atomic.Int32
	startNodes := make(chan struct{})
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startNodes
			_, err := svc.RegisterNode(ctx, orgA.ID, c1.ID, repository.CreateNodeInput{
				RaftNodeID: int64(idx + 2),
				Name:       fmt.Sprintf("n-%d", idx+2),
				TCPAddr:    fmt.Sprintf("127.0.0.1:%d", 9002+idx),
			})
			if err == nil {
				nodeOK.Add(1)
			} else if !errors.Is(err, repository.ErrQuotaExceeded) {
				t.Errorf("unexpected error during concurrent node registration: %v", err)
			}
		}(i)
	}
	close(startNodes)
	wg.Wait()

	if nodeOK.Load() != 2 {
		t.Fatalf("expected exactly 2 concurrent node registrations to succeed under max_nodes=3, got %d", nodeOK.Load())
	}

	// Verify persisted active cluster & node counts match quota boundaries.
	cPage, err := svc.ListClusters(ctx, orgA.ID, repository.ClusterFilter{}, repository.ListOptions{Limit: 10})
	if err != nil || cPage.Total != 2 {
		t.Fatalf("expected 2 active clusters, got total=%d err=%v", cPage.Total, err)
	}
	nPage, err := svc.ListNodes(ctx, orgA.ID, c1.ID, repository.ListOptions{Limit: 10})
	if err != nil || nPage.Total != 3 {
		t.Fatalf("expected 3 active nodes, got total=%d err=%v", nPage.Total, err)
	}

	// 4. Cross-tenant access & rollback checks.
	if _, err := svc.RegisterCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID: projB.ID, EnvironmentID: envB.ID, Name: "Cross", Slug: "cross",
	}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("cross-org project/env expected ErrNotFound, got %v", err)
	}
	ctxScopeB := tenancy.WithScope(ctx, tenancy.Scope{OrgID: orgB.ID, AuthType: "jwt"})
	if _, err := svc.GetCluster(ctxScopeB, orgA.ID, c1.ID); !errors.Is(err, tenancy.ErrForbidden) {
		t.Fatalf("scope mismatch expected ErrForbidden, got %v", err)
	}

	// Metadata update cannot fabricate ObservedState.
	obs := "healthy"
	if _, err := svc.UpdateClusterMetadata(ctx, orgA.ID, c1.ID, repository.UpdateClusterInput{ObservedState: &obs}); !errors.Is(err, repository.ErrValidation) {
		t.Fatalf("fabricating ObservedState expected ErrValidation, got %v", err)
	}

	// 5. Archiving c1 frees 1 cluster slot and blocks post-archive node registration.
	if _, err := svc.ArchiveCluster(ctx, orgA.ID, c1.ID); err != nil {
		t.Fatalf("ArchiveCluster: %v", err)
	}
	if _, err := svc.RegisterNode(ctx, orgA.ID, c1.ID, repository.CreateNodeInput{
		RaftNodeID: 99, Name: "late", TCPAddr: "127.0.0.1:9099",
	}); !errors.Is(err, repository.ErrPreconditionFailed) {
		t.Fatalf("node registration on archived cluster expected ErrPreconditionFailed, got %v", err)
	}
	if _, err := svc.RegisterCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID: projA.ID, EnvironmentID: envA.ID, Name: "Replacement", Slug: "replacement",
	}); err != nil {
		t.Fatalf("expected archived cluster to free quota slot, got %v", err)
	}

	// Audit events recorded for cluster & node mutations.
	audPage, err := d.ListAuditEvents(ctx, orgA.ID, repository.ListOptions{Limit: 50})
	if err != nil || audPage.Total == 0 {
		t.Fatalf("expected audit events recorded, got total=%d err=%v", audPage.Total, err)
	}
}

func TestSQLiteClusterServiceAndAtomicQuotas(t *testing.T) {
	d := openTestDB(t, config.DriverSQLite, filepath.Join(t.TempDir(), "svc.db"))
	runServiceAndQuotaSuite(t, d)
}

func TestPostgresClusterServiceAndAtomicQuotas(t *testing.T) {
	dsn := os.Getenv("KVCONTROL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping PostgreSQL cluster service test")
	}
	d := openTestDB(t, config.DriverPostgres, dsn)
	runServiceAndQuotaSuite(t, d)
}
