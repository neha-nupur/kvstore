package db_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
)

func TestIntelligencePersistenceSQLite(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "intel.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer d.Close()
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}
	runIntelligencePersistenceSuite(t, d)
}

func TestIntelligencePersistencePostgres(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("KVCONTROL_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set")
	}
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverPostgres, dsn)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	defer d.Close()
	if _, err := migrations.Run(ctx, d.SQL, config.DriverPostgres); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}
	runIntelligencePersistenceSuite(t, d)
}

func runIntelligencePersistenceSuite(t *testing.T, d *db.DB) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)

	suffix := fmt.Sprintf("%d", now.UnixNano())
	orgACreated, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Org Intel A", Slug: "org-intel-a-" + suffix})
	if err != nil {
		t.Fatalf("create orgA: %v", err)
	}
	orgA := orgACreated.ID
	orgBCreated, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Org Intel B", Slug: "org-intel-b-" + suffix})
	if err != nil {
		t.Fatalf("create orgB: %v", err)
	}
	orgB := orgBCreated.ID
	t.Cleanup(func() {
		qDel := `DELETE FROM organizations WHERE id = ?`
		if d.Driver == config.DriverPostgres {
			qDel = `DELETE FROM organizations WHERE id = $1`
		}
		_, _ = d.SQL.ExecContext(context.Background(), qDel, orgA)
		_, _ = d.SQL.ExecContext(context.Background(), qDel, orgB)
	})

	prjA, err := d.CreateProject(ctx, orgA, repository.CreateProjectInput{Name: "Proj A", Slug: "prj-a-" + suffix})
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	envA, err := d.CreateEnvironment(ctx, orgA, prjA.ID, repository.CreateEnvironmentInput{Name: "prod-" + suffix, Kind: "production"})
	if err != nil {
		t.Fatalf("create env: %v", err)
	}
	clsCreated, err := d.CreateCluster(ctx, orgA, repository.CreateClusterInput{
		ProjectID: prjA.ID, EnvironmentID: envA.ID, Name: "Cluster A", Slug: "clu-a-" + suffix, ReplicationFactor: 3, DesiredState: "running",
	})
	if err != nil {
		t.Fatalf("create cluster: %v", err)
	}
	clsA := clsCreated.ID

	// 1. Baselines
	if _, err := d.UpsertBaseline(ctx, repository.IntelligenceBaseline{
		OrgID: orgA, ClusterID: clsA, SenderID: "node-1", MetricName: "raft_replication_max_lag",
		WindowLabel: "1h", SampleCount: 40, MeanVal: 1.5, StdDevVal: 0.4, MedianVal: 1.0, MADVal: 0.5, EWMAVal: 1.6,
	}); err != nil {
		t.Fatalf("UpsertBaseline: %v", err)
	}
	bls, err := d.ListBaselines(ctx, orgA, clsA, "raft_replication_max_lag", 10)
	if err != nil || len(bls) != 1 || bls[0].SampleCount != 40 {
		t.Fatalf("ListBaselines got (%+v, %v)", bls, err)
	}

	// 2. Evaluation runs & findings deduplication
	if _, err := d.RecordEvaluationRun(ctx, repository.IntelligenceEvaluationRun{
		OrgID: orgA, ClusterID: clsA, WindowStart: now.Add(-time.Hour), WindowEnd: now,
		CoverageRatio: 1.0, FindingsCreated: 1, CorrelationsNew: 1, DurationMs: 12, Summary: "ok",
	}); err != nil {
		t.Fatalf("RecordEvaluationRun: %v", err)
	}
	cd := now.Add(5 * time.Minute)
	f1, created1, err := d.UpsertFinding(ctx, repository.IntelligenceFinding{
		OrgID: orgA, ClusterID: clsA, FindingKey: "anom:node-1:raft_replication_max_lag",
		FindingType: "anomaly", MetricName: "raft_replication_max_lag", NodeID: "node-1",
		Detector: "mad_ewma", Severity: "warning", EpistemicState: "observed",
		ObservedVal: 12, BaselineVal: 1.5, DeviationScore: 4.2, Sustained: true,
		Title: "Replication lag spike", Summary: "Lag exceeded baseline", WindowStart: now.Add(-15 * time.Minute), WindowEnd: now, CooldownUntil: &cd,
	})
	if err != nil || !created1 {
		t.Fatalf("UpsertFinding #1: created=%v err=%v", created1, err)
	}
	f2, created2, err := d.UpsertFinding(ctx, repository.IntelligenceFinding{
		OrgID: orgA, ClusterID: clsA, FindingKey: "anom:node-1:raft_replication_max_lag",
		FindingType: "anomaly", MetricName: "raft_replication_max_lag", NodeID: "node-1",
		Detector: "mad_ewma", Severity: "critical", EpistemicState: "strongly_correlated",
		ObservedVal: 18, BaselineVal: 1.5, DeviationScore: 6.1, Sustained: true,
		Title: "Replication lag spike", Summary: "Lag worsened", WindowStart: now.Add(-15 * time.Minute), WindowEnd: now, CooldownUntil: &cd,
	})
	if err != nil || created2 || f2.ID != f1.ID {
		t.Fatalf("UpsertFinding #2 expected dedup update: id=%s/%s created=%v err=%v", f1.ID, f2.ID, created2, err)
	}

	// 3. Correlations & Investigations + Tenant Isolation
	if _, _, err := d.UpsertCorrelation(ctx, repository.IntelligenceCorrelation{
		OrgID: orgA, ClusterID: clsA, CorrelationKey: "leader_change->lag",
		RuleName: "leader_change_lag", CauseType: "raft_leader_change", EffectType: "raft_replication_lag",
		EpistemicState: "strongly_correlated", Confidence: 0.78, Summary: "Lag rose 15s after leader change",
		WindowStart: now.Add(-15 * time.Minute), WindowEnd: now,
	}); err != nil {
		t.Fatalf("UpsertCorrelation: %v", err)
	}
	inv, err := d.CreateInvestigation(ctx, repository.IntelligenceInvestigation{
		OrgID: orgA, ClusterID: clsA, ActorID: "usr_1", Status: "completed",
		WindowStart: now.Add(-time.Hour), WindowEnd: now,
		PrimaryFinding: "Sustained replication lag", SuspectedRootCause: "Recent Raft leader election + follower catch-up",
		Confidence: 0.81, DataCoverageRatio: 1.0, FreshnessSec: 10,
	}, []repository.IntelligenceEvidence{
		{SourceType: "telemetry", SourceID: "node-1", ObservedAt: now, MetricName: "raft_replication_max_lag", ObservedVal: 18, Weight: 0.6, Summary: "Lag=18"},
	})
	if err != nil {
		t.Fatalf("CreateInvestigation: %v", err)
	}
	gotInv, gotEv, err := d.GetInvestigation(ctx, orgA, inv.ID)
	if err != nil || gotInv.ID != inv.ID || len(gotEv) != 1 {
		t.Fatalf("GetInvestigation: inv=%+v ev=%d err=%v", gotInv, len(gotEv), err)
	}
	// Cross-tenant isolation check!
	if _, _, err := d.GetInvestigation(ctx, orgB, inv.ID); err == nil {
		t.Fatal("expected ErrNotFound for cross-tenant GetInvestigation")
	}

	// 4. Forecasts & Query History
	if _, err := d.UpsertForecast(ctx, repository.IntelligenceForecast{
		OrgID: orgA, ClusterID: clsA, TargetMetric: "raft_wal_bytes", ScopeType: "cluster",
		HorizonHours: 24, CurrentVal: 1024, ProjectedVal: 2048, LowerBound: 1800, UpperBound: 2300,
		SlopePerHour: 42.6, RSquared: 0.88, SampleCount: 24, Unit: "bytes", Recommendation: "Monitor WAL compaction",
	}); err != nil {
		t.Fatalf("UpsertForecast: %v", err)
	}
	if _, err := d.RecordQueryHistory(ctx, repository.IntelligenceQueryRecord{
		OrgID: orgA, ClusterID: clsA, ActorID: "usr_1", Question: "Why is lag elevated?",
		Intent: "latency_lag_rca", Status: "answered", Confidence: 0.81, FreshnessSec: 10, CoverageRatio: 1.0,
		AnswerSummary: "Lag correlated with leader change.",
	}); err != nil {
		t.Fatalf("RecordQueryHistory: %v", err)
	}
	histB, err := d.ListQueryHistory(ctx, orgB, "", 20, 0)
	if err != nil || len(histB) != 0 {
		t.Fatalf("expected 0 query history rows for orgB, got %d (%v)", len(histB), err)
	}
}
