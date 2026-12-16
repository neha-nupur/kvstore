package db_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	cpdb "kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/telemetry"
)

func runTelemetryPersistenceSuite(t *testing.T, d *cpdb.DB) {
	t.Helper()
	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())

	// Seed org, project, env, cluster
	org, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Tel Org " + suffix, Slug: "tel-org-" + suffix})
	if err != nil {
		t.Fatalf("CreateOrganization: %v", err)
	}
	t.Cleanup(func() {
		qDel := `DELETE FROM organizations WHERE id = ?`
		if d.Driver == config.DriverPostgres {
			qDel = `DELETE FROM organizations WHERE id = $1`
		}
		_, _ = d.SQL.ExecContext(context.Background(), qDel, org.ID)
	})
	proj, err := d.CreateProject(ctx, org.ID, repository.CreateProjectInput{Name: "Project 1", Slug: "proj-1-" + suffix})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	env, err := d.CreateEnvironment(ctx, org.ID, proj.ID, repository.CreateEnvironmentInput{Name: "prod-" + suffix, Kind: "production"})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	cls, err := d.CreateCluster(ctx, org.ID, repository.CreateClusterInput{
		ProjectID: proj.ID, EnvironmentID: env.ID, Name: "Cluster 1", Slug: "cluster-1-" + suffix, ReplicationFactor: 1, DesiredState: "running",
	})
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}

	base := time.Now().UTC().Truncate(time.Minute)
	// Simulate counter increment then counter reset (100 -> 140 -> reset to 25)
	samples := []repository.TelemetrySampleRecord{
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "ops_total", MetricKind: "counter", Unit: "count", LabelsJSON: `{}`, Value: 100, TsMs: base.Add(10 * time.Second).UnixMilli()},
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "ops_total", MetricKind: "counter", Unit: "count", LabelsJSON: `{}`, Value: 140, TsMs: base.Add(30 * time.Second).UnixMilli()},
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "ops_total", MetricKind: "counter", Unit: "count", LabelsJSON: `{}`, Value: 25, TsMs: base.Add(50 * time.Second).UnixMilli()},
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "raft_term", MetricKind: "gauge", Unit: "count", LabelsJSON: `{}`, Value: 3, TsMs: base.Add(20 * time.Second).UnixMilli()},
	}
	in := repository.TelemetryIngestInput{
		OrgID: org.ID, ClusterID: cls.ID, SenderID: "node-1", SenderRole: "kvnode",
		BatchID: "b1-" + suffix, Sequence: 1, SentAt: base, ReceivedAt: base, MaxSeries: 2, Samples: samples,
	}
	res, err := d.IngestTelemetryBatch(ctx, in)
	if err != nil {
		t.Fatalf("IngestTelemetryBatch: %v", err)
	}
	if res.Duplicate || res.SamplesAccepted != 4 || res.SeriesCount != 2 {
		t.Fatalf("unexpected ingest outcome: %+v", res)
	}

	// Duplicate batch ID must be deduplicated cleanly
	dupRes, err := d.IngestTelemetryBatch(ctx, in)
	if err != nil || !dupRes.Duplicate {
		t.Fatalf("expected duplicate=true on replay batch, got res=%+v err=%v", dupRes, err)
	}

	// Exceeding cardinality cap (MaxSeries=2) with a new metric name rolls back transaction safely
	overCap := in
	overCap.BatchID = "b2-" + suffix
	overCap.Sequence = 2
	overCap.Samples = []repository.TelemetrySampleRecord{
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "third_series_metric", MetricKind: "gauge", Unit: "count", LabelsJSON: `{}`, Value: 1, TsMs: base.UnixMilli()},
	}
	if _, err := d.IngestTelemetryBatch(ctx, overCap); !errors.Is(err, telemetry.ErrCardinalityCap) {
		t.Fatalf("expected ErrCardinalityCap, got %v", err)
	}
	// Verify transaction rollback left zero partial samples/batches from b2
	var b2Count int
	qCnt := `SELECT COUNT(*) FROM telemetry_batches WHERE org_id = ? AND batch_id = ?`
	if d.Driver == config.DriverPostgres {
		qCnt = `SELECT COUNT(*) FROM telemetry_batches WHERE org_id = $1 AND batch_id = $2`
	}
	_ = d.SQL.QueryRowContext(ctx, qCnt, org.ID, overCap.BatchID).Scan(&b2Count)
	if b2Count != 0 {
		t.Fatalf("expected rolled-back cardinality failure batch_id %s to have 0 rows, got %d", overCap.BatchID, b2Count)
	}

	// Rollups preserve reset-safe counter delta: (140 - 100) + 25 = 65!
	nRoll, err := d.ComputeRollupsForWindow(ctx, org.ID, cls.ID, "1m", base.UnixMilli(), base.Add(time.Minute).UnixMilli())
	if err != nil || nRoll != 2 {
		t.Fatalf("ComputeRollupsForWindow got n=%d err=%v", nRoll, err)
	}
	aggs, err := d.QueryTelemetryAggregates(ctx, repository.TelemetryQueryFilter{
		OrgID: org.ID, ClusterID: cls.ID, MetricName: "ops_total", Resolution: "1m",
	})
	if err != nil || len(aggs) != 1 || aggs[0].DeltaVal != 65 {
		t.Fatalf("expected reset-safe counter delta 65, got %+v err=%v", aggs, err)
	}

	// Concurrent ingestion of multiple batches referencing same series on same cluster must serialize safely.
	var wg sync.WaitGroup
	concErrs := make(chan error, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			b := in
			b.BatchID = fmt.Sprintf("conc-%s-%d", suffix, idx)
			b.Sequence = uint64(10 + idx)
			b.Samples = []repository.TelemetrySampleRecord{
				{SenderID: "node-1", ShardID: "shard-a", MetricName: "raft_term", MetricKind: "gauge", Unit: "count", LabelsJSON: `{}`, Value: float64(4 + idx), TsMs: base.Add(time.Duration(idx+1) * time.Second).UnixMilli()},
			}
			_, cerr := d.IngestTelemetryBatch(ctx, b)
			concErrs <- cerr
		}(i)
	}
	wg.Wait()
	close(concErrs)
	for cerr := range concErrs {
		if cerr != nil {
			t.Fatalf("concurrent IngestTelemetryBatch failed: %v", cerr)
		}
	}

	// Retention cleanup removes samples older than policy without touching fresh data
	_, err = d.UpsertRetentionPolicy(ctx, repository.TelemetryRetentionPolicy{
		OrgID: org.ID, RawRetentionHours: 1, Agg1mRetentionDays: 1, Agg1hRetentionDays: 1, AlertHistoryRetentionDays: 1, UpdatedBy: "tester",
	})
	if err != nil {
		t.Fatalf("UpsertRetentionPolicy: %v", err)
	}
	oldBatch := in
	oldBatch.BatchID = "b-old-" + suffix
	oldBatch.Sequence = 3
	oldBatch.Samples = []repository.TelemetrySampleRecord{
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "raft_term", MetricKind: "gauge", Unit: "count", LabelsJSON: `{}`, Value: 2, TsMs: base.Add(-4 * time.Hour).UnixMilli()},
	}
	if _, err := d.IngestTelemetryBatch(ctx, oldBatch); err != nil {
		t.Fatalf("Ingest oldBatch: %v", err)
	}
	cleanStats, err := d.RunTelemetryRetentionCleanup(ctx, org.ID, base.Add(2*time.Minute), 100)
	if err != nil || cleanStats.RawSamplesDeleted != 1 {
		t.Fatalf("expected 1 old raw sample deleted, got %+v err=%v", cleanStats, err)
	}
}

func TestTelemetryPersistenceRollupsCardinalityAndRetention(t *testing.T) {
	ctx := context.Background()
	d, err := cpdb.Open(ctx, config.DriverSQLite, ":memory:")
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer d.Close()
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}
	runTelemetryPersistenceSuite(t, d)
}

func TestTelemetryPersistenceRollupsCardinalityAndRetentionPostgres(t *testing.T) {
	dsn := os.Getenv("KVCONTROL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping live PostgreSQL telemetry persistence test")
	}
	ctx := context.Background()
	d, err := cpdb.Open(ctx, config.DriverPostgres, dsn)
	if err != nil {
		t.Fatalf("db.Open(postgres): %v", err)
	}
	defer d.Close()
	if _, err := migrations.Run(ctx, d.SQL, config.DriverPostgres); err != nil {
		t.Fatalf("migrations.Run(postgres): %v", err)
	}
	runTelemetryPersistenceSuite(t, d)
}
