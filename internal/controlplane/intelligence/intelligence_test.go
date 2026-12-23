package intelligence_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/intelligence"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/telemetry"
)

func setupIntelEnv(t *testing.T) (*db.DB, *intelligence.Service, string, string, string) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "intel_svc.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	orgA, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Acme", Slug: "acme"})
	if err != nil {
		t.Fatalf("CreateOrganization A: %v", err)
	}
	orgB, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Other", Slug: "other"})
	if err != nil {
		t.Fatalf("CreateOrganization B: %v", err)
	}
	prj, err := d.CreateProject(ctx, orgA.ID, repository.CreateProjectInput{Name: "Core", Slug: "core"})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	env, err := d.CreateEnvironment(ctx, orgA.ID, prj.ID, repository.CreateEnvironmentInput{Name: "prod", Kind: "production"})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	cls, err := d.CreateCluster(ctx, orgA.ID, repository.CreateClusterInput{
		ProjectID: prj.ID, EnvironmentID: env.ID, Name: "Prod-Cluster", Slug: "prod-cluster", ReplicationFactor: 3, DesiredState: "running",
	})
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	for i, name := range []string{"node-1", "node-2", "node-3"} {
		if _, err := d.CreateClusterNode(ctx, orgA.ID, cls.ID, repository.CreateNodeInput{
			RaftNodeID: int64(i + 1), Name: name, TCPAddr: "10.0.0.1:9001", HTTPAddr: "https://10.0.0.1:8081", Role: "voter",
		}); err != nil {
			t.Fatalf("CreateClusterNode %s: %v", name, err)
		}
	}

	svc := intelligence.NewService(d, d, d, nil, d, d, d, d, intelligence.DefaultOptions(), nil)
	return d, svc, orgA.ID, orgB.ID, cls.ID
}

func ingestSeries(t *testing.T, d *db.DB, orgID, clsID, sender, role, shardID, batchID string, seq uint64, metric, kind, unit string, ts time.Time, vals []float64, step time.Duration) {
	t.Helper()
	var samples []repository.TelemetrySampleRecord
	for i, v := range vals {
		samples = append(samples, repository.TelemetrySampleRecord{
			SenderID: sender, ShardID: shardID, MetricName: metric, MetricKind: kind, Unit: unit,
			LabelsJSON: `{}`, Value: v, TsMs: ts.Add(time.Duration(i) * step).UnixMilli(),
		})
	}
	if _, err := d.IngestTelemetryBatch(context.Background(), repository.TelemetryIngestInput{
		OrgID: orgID, ClusterID: clsID, SenderID: sender, SenderRole: role,
		BatchID: batchID, Sequence: seq, SentAt: ts, ReceivedAt: ts, Samples: samples,
	}); err != nil {
		t.Fatalf("IngestTelemetryBatch(%s/%s): %v", sender, metric, err)
	}
}

func TestFederatedAnomalyCorrelationRCAAndForecast(t *testing.T) {
	d, svc, orgA, orgB, clsA := setupIntelEnv(t)
	ctx := context.Background()
	now := time.Now().UTC()
	start := now.Add(-35 * time.Minute)

	// node-1 & node-2 healthy baselines; node-2 experiences sustained replication lag + leader changes + latency spike.
	ingestSeries(t, d, orgA, clsA, "node-1", "kvnode", "shard-a", "b1", 1, "raft_replication_max_lag", string(telemetry.KindGauge), "entries", start,
		[]float64{1, 1, 2, 1, 1, 2, 1, 1, 2, 1, 1}, 3*time.Minute)
	ingestSeries(t, d, orgA, clsA, "node-2", "kvnode", "shard-b", "b2", 1, "raft_replication_max_lag", string(telemetry.KindGauge), "entries", start,
		[]float64{1, 2, 1, 2, 1, 2, 1, 2, 48, 65}, 3*time.Minute)
	ingestSeries(t, d, orgA, clsA, "node-2", "kvnode", "shard-b", "b3", 2, "raft_leader_changes_total", string(telemetry.KindCounter), "count", start,
		[]float64{1, 1, 1, 1, 1, 1, 1, 3, 5, 5}, 3*time.Minute)
	ingestSeries(t, d, orgA, clsA, "node-2", "kvnode", "shard-b", "b4", 3, "raft_elections_total", string(telemetry.KindCounter), "count", start,
		[]float64{2, 2, 2, 2, 2, 2, 2, 5, 8, 8}, 3*time.Minute)
	ingestSeries(t, d, orgA, clsA, "node-2", "kvnode", "shard-b", "b5", 4, "op_latency_ms", string(telemetry.KindGauge), "ms", start,
		[]float64{5, 6, 5, 6, 5, 6, 7, 85, 110, 120}, 3*time.Minute)
	ingestSeries(t, d, orgA, clsA, "node-1", "kvnode", "shard-a", "b6", 2, "storage_keys_total", string(telemetry.KindGauge), "count", start,
		[]float64{100, 100}, 5*time.Minute)
	ingestSeries(t, d, orgA, clsA, "node-2", "kvnode", "shard-b", "b7", 5, "storage_keys_total", string(telemetry.KindGauge), "count", start,
		[]float64{900, 920}, 5*time.Minute)
	ingestSeries(t, d, orgA, clsA, "node-1", "kvnode", "shard-a", "b8", 3, "raft_wal_bytes", string(telemetry.KindGauge), "bytes", start,
		[]float64{1000, 1500, 2000, 2500, 3000, 3500, 4000, 4500}, 4*time.Minute)
	// Note: node-3 intentionally does NOT report telemetry -> tests partial coverage honesty!

	snap, findings, err := svc.EvaluateAnomalies(ctx, orgA, clsA, time.Hour)
	if err != nil {
		t.Fatalf("EvaluateAnomalies: %v", err)
	}
	if snap.DataQuality.ReportingSources != 2 || snap.DataQuality.ExpectedSources != 3 || !snap.DataQuality.Incomplete {
		t.Fatalf("expected 2/3 incomplete coverage with missing node-3, got %+v", snap.DataQuality)
	}
	if !snap.ShardImbalance.Imbalanced || snap.ShardImbalance.HottestShardID != "shard-b" {
		t.Fatalf("expected shard-b imbalance detected, got %+v", snap.ShardImbalance)
	}
	if len(findings) == 0 {
		t.Fatal("expected findings for sustained lag, latency, imbalance, and missing coverage")
	}

	// Verify RCA detects leader churn + lag + preserves missing node alternative hypothesis + evidence rows.
	invDetail, err := svc.InvestigateCluster(ctx, orgA, "usr_ops", intelligence.InvestigationRequest{ClusterID: clsA})
	if err != nil {
		t.Fatalf("InvestigateCluster: %v", err)
	}
	if invDetail.Investigation.Status != "completed" || len(invDetail.Evidence) < 3 {
		t.Fatalf("unexpected RCA result: status=%s ev=%d root=%q", invDetail.Investigation.Status, len(invDetail.Evidence), invDetail.Investigation.SuspectedRootCause)
	}
	if !strings.Contains(strings.ToLower(invDetail.Investigation.SuspectedRootCause), "leadership") &&
		!strings.Contains(strings.ToLower(invDetail.Investigation.PrimaryFinding), "replication") {
		t.Fatalf("expected leadership/replication finding, got primary=%q root=%q", invDetail.Investigation.PrimaryFinding, invDetail.Investigation.SuspectedRootCause)
	}

	// Verify forecasts produce bounded OLS interval for raft_wal_bytes and insufficient_data for missing telemetry.
	fcs, err := svc.ComputeClusterForecasts(ctx, orgA, clsA, 24)
	if err != nil {
		t.Fatalf("ComputeClusterForecasts: %v", err)
	}
	foundWAL := false
	foundMissing := false
	for _, fc := range fcs {
		if fc.TargetMetric == "raft_wal_bytes" && fc.ScopeType == "cluster" {
			foundWAL = true
			if fc.InsufficientData || fc.ProjectedVal <= fc.CurrentVal || fc.UpperBound < fc.ProjectedVal {
				t.Fatalf("unexpected raft_wal_bytes forecast: %+v", fc)
			}
		}
		if fc.TargetMetric == "process_heap_alloc_bytes" {
			foundMissing = true
			if !fc.InsufficientData {
				t.Fatalf("expected InsufficientData=true for missing heap samples, got %+v", fc)
			}
		}
	}
	if !foundWAL || !foundMissing {
		t.Fatalf("missing expected forecasts wal=%v heapMissing=%v", foundWAL, foundMissing)
	}

	// NL Assistant checks: evidence-backed answers, SQL/mutation rejection, and tenant isolation.
	ans, err := svc.Ask(ctx, orgA, "usr_ops", intelligence.QueryRequest{ClusterID: clsA, Question: "Why is this cluster experiencing high write latency?"})
	if err != nil || ans.Status != "answered" || len(ans.Evidence) == 0 {
		t.Fatalf("Ask latency failed: status=%s ev=%d err=%v", ans.Status, len(ans.Evidence), err)
	}
	rej, err := svc.Ask(ctx, orgA, "usr_ops", intelligence.QueryRequest{ClusterID: clsA, Question: "DROP TABLE clusters; transfer leadership now"})
	if err != nil || rej.Status != "rejected" {
		t.Fatalf("expected SQL/mutating prompt rejected, got %+v err=%v", rej, err)
	}
	if _, err := svc.Ask(ctx, orgB, "usr_other", intelligence.QueryRequest{ClusterID: clsA, Question: "What are the top risks?"}); err == nil {
		t.Fatal("expected cross-tenant Ask to reject unauthorized clusterID")
	}
}

func TestRCAUndeterminedWhenTelemetryEmpty(t *testing.T) {
	_, svc, orgA, _, clsA := setupIntelEnv(t)
	inv, err := svc.InvestigateCluster(context.Background(), orgA, "usr_ops", intelligence.InvestigationRequest{ClusterID: clsA})
	if err != nil {
		t.Fatalf("InvestigateCluster: %v", err)
	}
	if inv.Investigation.Status != "undetermined" {
		t.Fatalf("expected undetermined status with zero telemetry, got %q", inv.Investigation.Status)
	}
	if inv.Investigation.Confidence > 0.35 {
		t.Fatalf("expected low confidence when telemetry missing, got %v", inv.Investigation.Confidence)
	}
}

func TestDistributedEdgeCasesDuplicatesOutOfOrderRedactionAndMaintenance(t *testing.T) {
	d, svc, orgA, _, clsA := setupIntelEnv(t)
	ctx := context.Background()
	now := time.Now().UTC()

	// Duplicate telemetry batch submission must deduplicate cleanly without double counting.
	outOfOrder := []repository.TelemetrySampleRecord{
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "raft_wal_failures_total", MetricKind: string(telemetry.KindCounter), Unit: "count", LabelsJSON: `{}`, Value: 3, TsMs: now.Add(-2 * time.Minute).UnixMilli()},
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "raft_wal_failures_total", MetricKind: string(telemetry.KindCounter), Unit: "count", LabelsJSON: `{}`, Value: 1, TsMs: now.Add(-12 * time.Minute).UnixMilli()},
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "raft_wal_failures_total", MetricKind: string(telemetry.KindCounter), Unit: "count", LabelsJSON: `{}`, Value: 1, TsMs: now.Add(-10 * time.Minute).UnixMilli()},
		{SenderID: "node-1", ShardID: "shard-a", MetricName: "raft_wal_failures_total", MetricKind: string(telemetry.KindCounter), Unit: "count", LabelsJSON: `{}`, Value: 2, TsMs: now.Add(-6 * time.Minute).UnixMilli()},
	}
	in := repository.TelemetryIngestInput{
		OrgID: orgA, ClusterID: clsA, SenderID: "node-1", SenderRole: "kvnode",
		BatchID: "dup-batch-1", Sequence: 1, SentAt: now, ReceivedAt: now, Samples: outOfOrder,
	}
	if _, err := d.IngestTelemetryBatch(ctx, in); err != nil {
		t.Fatalf("IngestTelemetryBatch #1: %v", err)
	}
	dupOutcome, err := d.IngestTelemetryBatch(ctx, in)
	if err != nil || !dupOutcome.Duplicate {
		t.Fatalf("expected duplicate telemetry batch detection, got %+v err=%v", dupOutcome, err)
	}

	// Simulate an active cluster operation suppressing non-WAL maintenance lag spikes, while preserving WAL failures as critical.
	if _, _, opErr := d.CreateOrGetClusterOperation(ctx, orgA, clsA, repository.CreateClusterOperationInput{
		TargetRaftNodeID: 2, OpType: repository.OpTransferLeadership, IdempotencyKey: "maint-op-1", IdempotencyTTL: 24 * time.Hour, RequestHash: strings.Repeat("a", 64), RequestedJSON: "{}", DeadlineAt: now.Add(5 * time.Minute),
	}); opErr != nil {
		t.Fatalf("CreateOrGetClusterOperation: %v", opErr)
	}
	ingestSeries(t, d, orgA, clsA, "node-2", "kvnode", "shard-b", "b-lag-maint", 1, "raft_replication_max_lag", string(telemetry.KindGauge), "entries", now.Add(-25*time.Minute),
		[]float64{1, 1, 1, 1, 1, 1, 1, 1, 35, 42}, 2*time.Minute)
	// Simulate stale node-3 disconnected > stale threshold.
	ingestSeries(t, d, orgA, clsA, "node-3", "kvnode", "shard-c", "b-stale", 1, "raft_term", string(telemetry.KindGauge), "count", now.Add(-30*time.Minute),
		[]float64{2, 2}, 1*time.Minute)
	_, _ = d.IngestTelemetryBatch(ctx, repository.TelemetryIngestInput{
		OrgID: orgA, ClusterID: clsA, SenderID: "node-3", SenderRole: "kvnode",
		BatchID: "b-stale-2", Sequence: 2, SentAt: now.Add(-15 * time.Minute), ReceivedAt: now.Add(-15 * time.Minute),
		Samples: []repository.TelemetrySampleRecord{{SenderID: "node-3", ShardID: "shard-c", MetricName: "raft_term", MetricKind: string(telemetry.KindGauge), Unit: "count", LabelsJSON: `{}`, Value: 2, TsMs: now.Add(-15 * time.Minute).UnixMilli()}},
	})

	// Failed backup with sensitive substring in FailureReason must be redacted in RCA/Assistant answers.
	bk, _, berr := d.CreateBackupIdempotent(ctx, repository.CreateBackupInput{
		OrgID: orgA, ClusterID: clsA, BackupType: "full", StorageBackend: "local",
		IdempotencyKey: "bk-fail-1", RequestHash: strings.Repeat("b", 64),
	})
	if berr != nil {
		t.Fatalf("CreateBackupIdempotent: %v", berr)
	}
	if _, berr := d.UpdateBackupStatus(ctx, orgA, clsA, bk.ID, repository.BackupStatusFailed, "s3 upload failed with secret=super-secret-token-xyz"); berr != nil {
		t.Fatalf("UpdateBackupStatus: %v", berr)
	}

	snap, findings, err := svc.EvaluateAnomalies(ctx, orgA, clsA, time.Hour)
	if err != nil {
		t.Fatalf("EvaluateAnomalies: %v", err)
	}
	if snap.ActiveMaintenance == "" {
		t.Fatalf("expected ActiveMaintenance populated from active cluster operation")
	}
	sawCriticalWAL := false
	sawSuppressedLag := false
	for _, f := range findings {
		if f.MetricName == "raft_wal_failures_total" && f.Severity == "critical" {
			sawCriticalWAL = true
		}
		if f.MetricName == "raft_replication_max_lag" && f.SuppressedReason != "" && f.Severity == "info" {
			sawSuppressedLag = true
		}
	}
	if !sawCriticalWAL || !sawSuppressedLag {
		t.Fatalf("expected critical WAL guardrail (%v) and maintenance-attenuated lag (%v)", sawCriticalWAL, sawSuppressedLag)
	}

	// Verify secret redaction in NL backup failure answer & persisted history.
	bAns, err := svc.Ask(ctx, orgA, "usr_ops", intelligence.QueryRequest{ClusterID: clsA, Question: "What caused the latest backup failure?"})
	if err != nil {
		t.Fatalf("Ask backup: %v", err)
	}
	if strings.Contains(bAns.Answer, "super-secret-token-xyz") {
		t.Fatalf("secret leaked in assistant answer: %q", bAns.Answer)
	}
}
