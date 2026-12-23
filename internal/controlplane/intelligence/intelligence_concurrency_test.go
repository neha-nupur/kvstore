package intelligence_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/intelligence"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/fault"
	"kvstore/internal/raft"
	"kvstore/internal/telemetry"
)

func TestMultiClusterMultiShardConcurrentAndRestartRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "intel_conc.db")

	d1, err := db.Open(ctx, config.DriverSQLite, dbPath)
	if err != nil {
		t.Fatalf("open db #1: %v", err)
	}
	if _, err := migrations.Run(ctx, d1.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	orgA, err := d1.CreateOrganization(ctx, repository.CreateOrgInput{Name: "MultiA", Slug: "multi-a"})
	if err != nil {
		t.Fatalf("CreateOrganization A: %v", err)
	}
	orgB, err := d1.CreateOrganization(ctx, repository.CreateOrgInput{Name: "MultiB", Slug: "multi-b"})
	if err != nil {
		t.Fatalf("CreateOrganization B: %v", err)
	}

	makeCluster := func(orgID, name, slug string, shards []string) string {
		prj, err := d1.CreateProject(ctx, orgID, repository.CreateProjectInput{Name: "P-" + slug, Slug: "p-" + slug})
		if err != nil {
			t.Fatalf("CreateProject: %v", err)
		}
		env, err := d1.CreateEnvironment(ctx, orgID, prj.ID, repository.CreateEnvironmentInput{Name: "prod-" + slug, Kind: "production"})
		if err != nil {
			t.Fatalf("CreateEnvironment: %v", err)
		}
		cls, err := d1.CreateCluster(ctx, orgID, repository.CreateClusterInput{
			ProjectID: prj.ID, EnvironmentID: env.ID, Name: name, Slug: slug, ReplicationFactor: 3, DesiredState: "running",
		})
		if err != nil {
			t.Fatalf("CreateCluster: %v", err)
		}
		for i, sh := range shards {
			nodeName := fmt.Sprintf("node-%d", i+1)
			if _, err := d1.CreateClusterNode(ctx, orgID, cls.ID, repository.CreateNodeInput{
				RaftNodeID: int64(i + 1), Name: nodeName, TCPAddr: "127.0.0.1:9001", HTTPAddr: "https://127.0.0.1:8081", Role: "voter",
			}); err != nil {
				t.Fatalf("CreateClusterNode: %v", err)
			}
			_ = sh
		}
		return cls.ID
	}

	clsA1 := makeCluster(orgA.ID, "Cluster A1", "cluster-a1", []string{"shard-a", "shard-b", "shard-c"})
	clsA2 := makeCluster(orgA.ID, "Cluster A2", "cluster-a2", []string{"shard-x"})
	clsB1 := makeCluster(orgB.ID, "Cluster B1", "cluster-b1", []string{"shard-b1"})

	now := time.Now().UTC()
	// Seed multi-shard skew & telemetry across both clusters in OrgA and OrgB.
	for idx, val := range []float64{100, 120, 950} {
		sender := fmt.Sprintf("node-%d", idx+1)
		sh := fmt.Sprintf("shard-%c", 'a'+idx)
		ingestSeries(t, d1, orgA.ID, clsA1, sender, "kvnode", sh, "seed-keys-"+sender, 1,
			"storage_keys_total", string(telemetry.KindGauge), "count", now.Add(-15*time.Minute), []float64{val, val + 10}, 2*time.Minute)
		ingestSeries(t, d1, orgA.ID, clsA1, sender, "kvnode", sh, "seed-lag-"+sender, 2,
			"raft_replication_max_lag", string(telemetry.KindGauge), "entries", now.Add(-20*time.Minute), []float64{1, 1, 1, 1, 1, 1, 1, 1, 20, 25}, 2*time.Minute)
	}
	ingestSeries(t, d1, orgA.ID, clsA2, "node-1", "kvnode", "shard-x", "seed-a2", 1,
		"op_latency_ms", string(telemetry.KindGauge), "ms", now.Add(-15*time.Minute), []float64{3, 4, 3, 4, 3, 4, 4, 5}, 2*time.Minute)
	ingestSeries(t, d1, orgB.ID, clsB1, "node-1", "kvnode", "shard-b1", "seed-b1", 1,
		"raft_wal_bytes", string(telemetry.KindGauge), "bytes", now.Add(-15*time.Minute), []float64{500, 600, 700, 800, 900, 1000}, 2*time.Minute)

	// Simulate active shard migration during aggregation.
	if _, _, err := d1.CreateMigrationIdempotent(ctx, repository.CreateMigrationInput{
		OrgID: orgA.ID, ClusterID: clsA1, SourceShardID: "shard-c", TargetShardID: "shard-a",
		Strategy: "range_split", KeyRangeStart: "a", KeyRangeEnd: "m", TopologyVersionFrom: 1,
		IdempotencyKey: "mig-intel-1",
	}); err != nil {
		t.Fatalf("CreateMigrationIdempotent: %v", err)
	}

	svc1 := intelligence.NewService(d1, d1, d1, nil, d1, d1, d1, d1, intelligence.DefaultOptions(), nil)

	// Verify explicit invalid window fails cleanly.
	if _, err := svc1.InvestigateCluster(ctx, orgA.ID, "usr", intelligence.InvestigationRequest{
		ClusterID:  clsA1,
		WindowFrom: now,
		WindowTo:   now.Add(-time.Minute),
	}); err == nil {
		t.Fatal("expected validation error for window_from >= window_to")
	}

	// Run concurrent ingestion + baseline/anomaly evaluations + RCA investigations + forecasts + cross-tenant NL queries.
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sender := fmt.Sprintf("node-%d", (id%3)+1)
			sh := fmt.Sprintf("shard-%c", 'a'+(id%3))
			if _, ierr := d1.IngestTelemetryBatch(ctx, repository.TelemetryIngestInput{
				OrgID: orgA.ID, ClusterID: clsA1, SenderID: sender, SenderRole: "kvnode",
				BatchID: fmt.Sprintf("conc-b-%d", id), Sequence: uint64(10 + id), SentAt: now, ReceivedAt: now,
				Samples: []repository.TelemetrySampleRecord{
					{SenderID: sender, ShardID: sh, MetricName: "op_latency_ms", MetricKind: string(telemetry.KindGauge), Unit: "ms", LabelsJSON: `{}`, Value: float64(5 + id), TsMs: now.Add(time.Duration(id) * time.Second).UnixMilli()},
				},
			}); ierr != nil {
				errs <- fmt.Errorf("IngestTelemetryBatch: %w", ierr)
			}
			if _, _, err := svc1.EvaluateAnomalies(ctx, orgA.ID, clsA1, time.Hour); err != nil {
				errs <- fmt.Errorf("EvaluateAnomalies: %w", err)
			}
			if _, err := svc1.InvestigateCluster(ctx, orgA.ID, fmt.Sprintf("usr_%d", id), intelligence.InvestigationRequest{ClusterID: clsA1}); err != nil {
				errs <- fmt.Errorf("InvestigateCluster: %w", err)
			}
			if _, err := svc1.ComputeClusterForecasts(ctx, orgA.ID, clsA1, 24); err != nil {
				errs <- fmt.Errorf("ComputeClusterForecasts: %w", err)
			}
			if _, err := svc1.Ask(ctx, orgB.ID, "usr_b", intelligence.QueryRequest{ClusterID: clsB1, Question: "What are the top risks?"}); err != nil {
				errs <- fmt.Errorf("Ask orgB: %w", err)
			}
			// Cross-tenant query during concurrent traffic must always fail.
			if _, err := svc1.Ask(ctx, orgB.ID, "usr_b", intelligence.QueryRequest{ClusterID: clsA1, Question: "What are the top risks?"}); err == nil {
				errs <- fmt.Errorf("expected cross-tenant Ask rejection during concurrent load")
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	ov, err := svc1.FleetOverview(ctx, orgA.ID, false)
	if err != nil || ov.ClusterCount != 2 {
		t.Fatalf("expected OrgA FleetOverview with 2 clusters, got count=%d err=%v", ov.ClusterCount, err)
	}

	// Simulate Control Plane restart: close DB #1 and reopen DB #2 + Service #2.
	svc1.Stop()
	if err := d1.Close(); err != nil {
		t.Fatalf("close db #1: %v", err)
	}

	d2, err := db.Open(ctx, config.DriverSQLite, dbPath)
	if err != nil {
		t.Fatalf("open db #2: %v", err)
	}
	defer d2.Close()
	svc2 := intelligence.NewService(d2, d2, d2, nil, d2, d2, d2, d2, intelligence.DefaultOptions(), nil)
	defer svc2.Stop()

	invs, err := d2.ListInvestigations(ctx, orgA.ID, clsA1, 20, 0)
	if err != nil || len(invs) == 0 {
		t.Fatalf("expected persisted investigations after CP restart, got %d (%v)", len(invs), err)
	}
	detail, err := svc2.GetInvestigationDetail(ctx, orgA.ID, invs[0].ID)
	if err != nil || detail.Investigation.ID != invs[0].ID {
		t.Fatalf("GetInvestigationDetail after restart failed: %v", err)
	}
	if _, err := svc2.GetInvestigationDetail(ctx, orgB.ID, invs[0].ID); err == nil {
		t.Fatal("expected cross-tenant isolation preserved after restart")
	}

	// Verify bounded retention purge removes aged records cleanly.
	if _, err := d2.PurgeIntelligenceBefore(ctx, now.Add(-48*time.Hour)); err != nil {
		t.Fatalf("PurgeIntelligenceBefore: %v", err)
	}
}

func TestDataPlaneContinuesWhenControlPlaneUnavailable(t *testing.T) {
	// Boot an isolated 3-node Data Plane cluster with NO Control Plane running.
	optsFn := func(id raft.NodeID) raft.Options {
		return raft.Options{
			ID:                 id,
			ElectionTimeoutMin: 250 * time.Millisecond,
			ElectionTimeoutMax: 500 * time.Millisecond,
			HeartbeatInterval:  50 * time.Millisecond,
			SnapshotThreshold:  50,
			ProposalTimeout:    2 * time.Second,
		}
	}
	c, err := fault.NewCluster(t.TempDir(), []raft.NodeID{1, 2, 3}, optsFn)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	c.StartAll()
	defer c.Shutdown()

	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no Raft leader elected while Control Plane unavailable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	txn, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin without Control Plane: %v", err)
	}
	txn.Put("dp-independent", []byte("ok"))
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("Commit without Control Plane: %v", err)
	}
	rtx, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("Read Begin without Control Plane: %v", err)
	}
	defer rtx.Rollback()
	val, found := rtx.Get("dp-independent")
	if !found || string(val) != "ok" {
		t.Fatalf("expected committed KV read without Control Plane, got found=%v val=%q", found, val)
	}
}
