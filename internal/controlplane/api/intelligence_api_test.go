package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kvstore/internal/controlplane/api"
	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/intelligence"
	"kvstore/internal/controlplane/logging"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	cptel "kvstore/internal/controlplane/telemetry"
	"kvstore/internal/dpauth"
	"kvstore/internal/telemetry"
)

func newIntelligenceAPITestServer(t *testing.T) (http.Handler, *db.DB) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "intel_api.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}
	var logBuf bytes.Buffer
	logger := logging.New("error", &logBuf)

	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	dpAuth, _ := dpauth.NewAuthority(strings.Repeat("d", 32))
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout:             2 * time.Second,
		Policy:              dataplane.NetworkPolicy{AllowLoopback: true},
		ClientAuthAuthority: dpAuth,
	})
	dpAgg := dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{PollInterval: time.Second, StaleAfter: 5 * time.Second, WorkerLimit: 2})
	clSvc := cluster.NewService(d, nil)
	telSvc := cptel.NewService(d, d, d, mfaBox, cptel.Options{Logger: logger})
	t.Cleanup(telSvc.Stop)

	intelSvc := intelligence.NewService(d, d, d, dpAgg, d, d, d, d, intelligence.DefaultOptions(), logger)
	t.Cleanup(intelSvc.Stop)

	srv := api.NewServer(d, logger, nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(clSvc, dpAgg).
		WithDataPlaneClientAuth(d, dpAuth, dpClient).
		WithTelemetry(telSvc, dpAuth.AsVerifier()).
		WithIntelligence(intelSvc, d)
	return srv.Handler(), d
}

func TestIntelligenceAPI_RBACTenantIsolationAndValidation(t *testing.T) {
	h, d := newIntelligenceAPITestServer(t)
	ctx := context.Background()

	orgA, _ := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "OrgA", Slug: "orga"})
	orgB, _ := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "OrgB", Slug: "orgb"})

	// Create operator and readonly users in OrgA, plus owner in OrgB.
	uOp, _ := d.RegisterUser(ctx, "op@a.io", "Op", "x")
	uRO, _ := d.RegisterUser(ctx, "ro@a.io", "RO", "x")
	uOther, _ := d.RegisterUser(ctx, "other@b.io", "Other", "x")
	_, _ = d.UpsertOrgMembership(ctx, orgA.ID, uOp.ID, rbac.RoleOperator)
	_, _ = d.UpsertOrgMembership(ctx, orgA.ID, uRO.ID, rbac.RoleReadOnly)
	_, _ = d.UpsertOrgMembership(ctx, orgB.ID, uOther.ID, rbac.RoleOrgOwner)

	// Create API keys with distinct least-privilege scopes.
	makeKey := func(orgID, userID, name string, scopes []string) string {
		raw, hash, _ := security.RandomToken(24)
		_, err := d.CreateAPIKey(ctx, orgID, name, raw[:8], hash, scopes, userID, nil)
		if err != nil {
			t.Fatalf("CreateAPIKey %s: %v", name, err)
		}
		return raw
	}
	rawReadKey := makeKey(orgA.ID, uOp.ID, "read-only-key", []string{rbac.PermAnalytics})
	rawFullKey := makeKey(orgA.ID, uOp.ID, "full-intel-key", []string{rbac.PermAnalytics, rbac.PermIntelligenceInvestigate, rbac.PermAIAssistant})
	rawOtherKey := makeKey(orgB.ID, uOther.ID, "other-org-key", []string{rbac.PermAnalytics, rbac.PermIntelligenceInvestigate, rbac.PermAIAssistant})
	rawROEscKey := makeKey(orgA.ID, uRO.ID, "ro-key", []string{rbac.PermAnalytics, rbac.PermIntelligenceInvestigate})

	prj, err := d.CreateProject(ctx, orgA.ID, repository.CreateProjectInput{Name: "Core", Slug: "core"})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	env, err := d.CreateEnvironment(ctx, orgA.ID, prj.ID, repository.CreateEnvironmentInput{Name: "prod", Kind: "production"})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	cls, err := d.CreateCluster(ctx, orgA.ID, repository.CreateClusterInput{ProjectID: prj.ID, EnvironmentID: env.ID, Name: "C1", Slug: "cluster-1", ReplicationFactor: 3, DesiredState: "running"})
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	if _, err := d.CreateClusterNode(ctx, orgA.ID, cls.ID, repository.CreateNodeInput{RaftNodeID: 1, Name: "n1", TCPAddr: "127.0.0.1:9001", HTTPAddr: "https://127.0.0.1:8081", Role: "voter"}); err != nil {
		t.Fatalf("CreateClusterNode: %v", err)
	}

	now := time.Now().UTC().Add(-20 * time.Minute)
	var samples []repository.TelemetrySampleRecord
	for i := 0; i < 8; i++ {
		val := 1.0
		if i >= 6 {
			val = 45.0
		}
		samples = append(samples, repository.TelemetrySampleRecord{
			SenderID: "n1", ShardID: "s1", MetricName: "raft_replication_max_lag", MetricKind: string(telemetry.KindGauge), Unit: "entries",
			LabelsJSON: `{}`, Value: val, TsMs: now.Add(time.Duration(i*2) * time.Minute).UnixMilli(),
		})
	}
	_, _ = d.IngestTelemetryBatch(ctx, repository.TelemetryIngestInput{
		OrgID: orgA.ID, ClusterID: cls.ID, SenderID: "n1", SenderRole: "kvnode",
		BatchID: "batch-1", Sequence: 1, SentAt: now, ReceivedAt: now, Samples: samples,
	})

	doReq := func(method, target, apiKey string, body any) *httptest.ResponseRecorder {
		var rdr *bytes.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		} else {
			rdr = bytes.NewReader(nil)
		}
		req := httptest.NewRequest(method, target, rdr)
		if apiKey != "" {
			req.Header.Set("X-API-Key", apiKey)
		}
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Unauthenticated denied.
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/overview", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", rec.Code)
	}

	// 2. Read-only key can read overview/anomalies/forecasts, cannot trigger RCA or NL query.
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/overview?refresh=true", rawReadKey, nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 overview, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/api/v2/intelligence/clusters/"+cls.ID+"/investigations", rawReadKey, map[string]any{}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for narrow read-only API key on POST investigation, got %d", rec.Code)
	}
	if rec := doReq(http.MethodPost, "/api/v2/intelligence/query", rawReadKey, map[string]any{"question": "Why lag?"}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for narrow read-only API key on NL query, got %d", rec.Code)
	}
	// API key created by ReadOnly user cannot escalate even if scoped with investigate.
	if rec := doReq(http.MethodPost, "/api/v2/intelligence/clusters/"+cls.ID+"/investigations", rawROEscKey, map[string]any{}); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for ReadOnly creator key privilege check, got %d", rec.Code)
	}

	// 3. Operator key can trigger RCA, retrieve it, run forecasts, query assistant, and view history.
	invRec := doReq(http.MethodPost, "/api/v2/intelligence/clusters/"+cls.ID+"/investigations", rawFullKey, map[string]any{"cluster_id": cls.ID})
	if invRec.Code != http.StatusCreated {
		t.Fatalf("expected 201 create investigation, got %d (%s)", invRec.Code, invRec.Body.String())
	}
	var detail intelligence.InvestigationDetail
	if err := json.Unmarshal(invRec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode investigation: %v", err)
	}
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/investigations/"+detail.Investigation.ID, rawFullKey, nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 get investigation, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/clusters/"+cls.ID+"/forecasts?refresh=true&horizon_hours=24", rawFullKey, nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 forecasts, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/clusters/"+cls.ID+"/correlations?refresh=true", rawFullKey, nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 correlations, got %d", rec.Code)
	}
	qRec := doReq(http.MethodPost, "/api/v2/intelligence/query", rawFullKey, map[string]any{
		"cluster_id": cls.ID,
		"question":   "How has replication lag changed?",
	})
	if qRec.Code != http.StatusOK {
		t.Fatalf("expected 200 query, got %d (%s)", qRec.Code, qRec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/history?cluster_id="+cls.ID, rawFullKey, nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 history, got %d", rec.Code)
	}

	// 4. Bounds validation (oversized horizon_hours / window_hours / missing question).
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/clusters/"+cls.ID+"/forecasts?horizon_hours=9999", rawFullKey, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 oversized horizon_hours, got %d", rec.Code)
	}
	if rec := doReq(http.MethodPost, "/api/v2/intelligence/query", rawFullKey, map[string]any{"question": ""}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 empty question, got %d", rec.Code)
	}

	// 5. Cross-tenant isolation: OrgB key must NOT access OrgA's cluster or investigation.
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/clusters/"+cls.ID+"/health", rawOtherKey, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 cross-tenant cluster health, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/api/v2/intelligence/investigations/"+detail.Investigation.ID, rawOtherKey, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 cross-tenant investigation lookup, got %d", rec.Code)
	}
	if rec := doReq(http.MethodPost, "/api/v2/intelligence/query", rawOtherKey, map[string]any{"cluster_id": cls.ID, "question": "What happened?"}); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 cross-tenant NL query, got %d", rec.Code)
	}
}
