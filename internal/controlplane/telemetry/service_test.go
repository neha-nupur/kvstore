package telemetry_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	cpdb "kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	cptel "kvstore/internal/controlplane/telemetry"
	"kvstore/internal/dpauth"
	"kvstore/internal/telemetry"
)

func TestTelemetryAlertLifecycleWebhookSSRFAndRecovery(t *testing.T) {
	ctx := context.Background()
	d, err := cpdb.Open(ctx, config.DriverSQLite, ":memory:")
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer d.Close()
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	org, _ := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Alert Org", Slug: "alert-org"})
	otherOrg, _ := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Other Org", Slug: "other-org"})
	proj, _ := d.CreateProject(ctx, org.ID, repository.CreateProjectInput{Name: "Proj", Slug: "proj-1"})
	env, _ := d.CreateEnvironment(ctx, org.ID, proj.ID, repository.CreateEnvironmentInput{Name: "prod", Kind: "production"})
	cls, _ := d.CreateCluster(ctx, org.ID, repository.CreateClusterInput{
		ProjectID: proj.ID, EnvironmentID: env.ID, Name: "Prod", Slug: "prod-1", ReplicationFactor: 3, DesiredState: "running",
	})
	_, _ = d.CreateClusterNode(ctx, org.ID, cls.ID, repository.CreateNodeInput{
		RaftNodeID: 1, Name: "node-1", TCPAddr: "127.0.0.1:9001", HTTPAddr: "http://127.0.0.1:8081", Role: "voter",
	})

	box, _ := security.NewSecretBox([]byte(strings.Repeat("w", 32)))
	svc := cptel.NewService(d, d, d, box, cptel.Options{
		WebhookPolicy: dataplane.NetworkPolicy{AllowLoopback: true},
	})

	// SSRF metadata IP webhook MUST be rejected
	if _, err := svc.CreateNotificationWebhook(ctx, org.ID, "u1", "bad-ssrf", "http://169.254.169.254/latest", "sec"); err == nil {
		t.Fatalf("expected SSRF rejection for metadata IP webhook")
	}

	// Capture signed webhook deliveries (fail first attempt, succeed on retry!)
	var whMu sync.Mutex
	var attempts int
	var gotBodies []string
	var gotSigs []string
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		whMu.Lock()
		attempts++
		cur := attempts
		gotBodies = append(gotBodies, string(raw))
		gotSigs = append(gotSigs, r.Header.Get("X-KV-Alert-Signature"))
		whMu.Unlock()
		if cur == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	const webhookSecret = "webhook-hmac-signing-secret-v1"
	wh, err := svc.CreateNotificationWebhook(ctx, org.ID, "u1", "ops-hook", whSrv.URL, webhookSecret)
	if err != nil {
		t.Fatalf("CreateNotificationWebhook: %v", err)
	}

	rule, err := svc.CreateAlertRule(ctx, org.ID, "u1", repository.AlertRule{
		ClusterID: cls.ID, Name: "High Latency", MetricName: "op_latency_ms", Operator: "gt", Threshold: 50,
		ForDurationSec: 30, Severity: "critical", CooldownSec: 60, Enabled: true, WebhookID: wh.ID,
	})
	if err != nil {
		t.Fatalf("CreateAlertRule: %v", err)
	}

	claims := dpauth.Claims{OrgID: org.ID, ClusterID: cls.ID}
	t0 := time.Now().UTC().Add(-2 * time.Minute)
	ingestAt := func(ts time.Time, batchID string, seq uint64, val float64) {
		_, ierr := svc.Ingest(ctx, claims, telemetry.Envelope{
			SchemaVersion:     telemetry.SchemaVersionV1,
			OrgID:             org.ID,
			ClusterID:         cls.ID,
			SenderID:          "node-1",
			SenderRole:        "kvnode",
			NodeID:            1,
			ShardID:           "shard-a",
			BatchID:           batchID,
			Sequence:          seq,
			SentAtUnixNs:      ts.UnixNano(),
			CollectedAtUnixNs: ts.UnixNano(),
			Samples: []telemetry.Sample{
				{Name: "op_latency_ms", Kind: telemetry.KindGauge, Unit: "ms", Value: val, TsMs: ts.UnixMilli()},
			},
		})
		if ierr != nil {
			t.Fatalf("Ingest(%s): %v", batchID, ierr)
		}
	}

	// Unregistered sender MUST fail cleanly
	if _, err := svc.Ingest(ctx, claims, telemetry.Envelope{
		SchemaVersion: telemetry.SchemaVersionV1, OrgID: org.ID, ClusterID: cls.ID,
		SenderID: "rogue-node", SenderRole: "kvnode", BatchID: "bad1", Sequence: 1,
		SentAtUnixNs: t0.UnixNano(), CollectedAtUnixNs: t0.UnixNano(),
		Samples: []telemetry.Sample{{Name: "op_latency_ms", Kind: telemetry.KindGauge, Value: 99}},
	}); !errors.Is(err, telemetry.ErrUnauthorizedSender) {
		t.Fatalf("expected ErrUnauthorizedSender for unregistered node, got %v", err)
	}

	// Cross-tenant query MUST not leak data
	if _, err := svc.Query(ctx, otherOrg.ID, cptel.QueryOptions{ClusterID: cls.ID, MetricName: "op_latency_ms"}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on cross-org query, got %v", err)
	}

	// Step 1: First breach -> Pending (for_duration=30s)
	ingestAt(t0, "b1", 1, 75)
	if _, err := svc.EvaluateAlerts(ctx, t0); err != nil {
		t.Fatalf("eval pending: %v", err)
	}
	alerts, _ := svc.ListAlerts(ctx, org.ID, cls.ID, "", 10)
	if len(alerts) != 1 || alerts[0].State != cptel.AlertStatePending {
		t.Fatalf("expected pending alert, got %+v", alerts)
	}

	// Step 2: Sustained breach >= 30s -> Firing + signed webhook delivery (succeeds on attempt 2)
	t1 := t0.Add(40 * time.Second)
	ingestAt(t1, "b2", 2, 88)
	if _, err := svc.EvaluateAlerts(ctx, t1); err != nil {
		t.Fatalf("eval firing: %v", err)
	}
	alerts, _ = svc.ListAlerts(ctx, org.ID, cls.ID, "", 10)
	if len(alerts) != 1 || alerts[0].State != cptel.AlertStateFiring || alerts[0].NotifyStatus != "delivered" {
		t.Fatalf("expected firing + delivered alert, got %+v", alerts)
	}
	// Verify HMAC webhook signature!
	whMu.Lock()
	lastSig := gotSigs[len(gotSigs)-1]
	lastBody := gotBodies[len(gotBodies)-1]
	whMu.Unlock()
	mac := hmac.New(sha256.New, []byte(webhookSecret))
	_, _ = mac.Write([]byte(lastBody))
	if want := hex.EncodeToString(mac.Sum(nil)); lastSig != want {
		t.Fatalf("webhook signature mismatch: got %s want %s", lastSig, want)
	}

	// Step 3: Repeated evaluation must deduplicate (remain 1 alert row)
	_, _ = svc.EvaluateAlerts(ctx, t1.Add(10*time.Second))
	alerts, _ = svc.ListAlerts(ctx, org.ID, cls.ID, "", 10)
	if len(alerts) != 1 {
		t.Fatalf("expected deduplicated single alert row, got %d", len(alerts))
	}

	// Step 4: Recovery below threshold -> Resolved + transition history recorded
	t2 := t1.Add(30 * time.Second)
	ingestAt(t2, "b3", 3, 12)
	if _, err := svc.EvaluateAlerts(ctx, t2); err != nil {
		t.Fatalf("eval resolved: %v", err)
	}
	alerts, _ = svc.ListAlerts(ctx, org.ID, cls.ID, "", 10)
	if alerts[0].State != cptel.AlertStateResolved {
		t.Fatalf("expected resolved alert after recovery, got %+v", alerts[0])
	}
	hist, _ := svc.ListAlertHistory(ctx, org.ID, cls.ID, alerts[0].ID, 20)
	if len(hist) != 3 {
		t.Fatalf("expected 3 alert transitions (pending->firing->resolved), got %d: %+v", len(hist), hist)
	}
	_ = rule
}
