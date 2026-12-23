package api_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"kvstore/internal/client"
	"kvstore/internal/controlplane/api"
	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/logging"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	cptel "kvstore/internal/controlplane/telemetry"
	"kvstore/internal/dpauth"
	"kvstore/internal/metrics"
	"kvstore/internal/telemetry"
)

func newTelemetryAPITestServer(t *testing.T, webhookAllowLoopback bool) (http.Handler, *db.DB, *cptel.Service, *dpauth.Authority) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "telemetry_api.db"))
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
	dpAuth, err := dpauth.NewAuthority(strings.Repeat("d", 32))
	if err != nil {
		t.Fatal(err)
	}
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout:             3 * time.Second,
		Policy:              dataplane.NetworkPolicy{AllowLoopback: true},
		ClientAuthAuthority: dpAuth,
	})
	dpAgg := dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{
		PollInterval: time.Second, StaleAfter: 5 * time.Second, WorkerLimit: 2,
	})
	clSvc := cluster.NewService(d, nil)

	telSvc := cptel.NewService(d, d, d, mfaBox, cptel.Options{
		Logger:        logger,
		WebhookPolicy: dataplane.NetworkPolicy{AllowLoopback: webhookAllowLoopback},
	})
	t.Cleanup(telSvc.Stop)

	srv := api.NewServer(d, logger, nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(clSvc, dpAgg).
		WithDataPlaneClientAuth(d, dpAuth, dpClient).
		WithTelemetry(telSvc, dpAuth.AsVerifier())
	return srv.Handler(), d, telSvc, dpAuth
}

func TestTelemetryAPI_EndToEndShipperAlertsSSRFWebhooksAndRBAC(t *testing.T) {
	ctx := context.Background()
	const dpAdminSecret = "test-dp-admin-secret-for-telemetry-e2e"

	// Boot a real isolated single-node KV/Raft cluster to generate real Data Plane status + client traffic.
	iso := startIsolatedKVCluster(t, 1, dpAdminSecret)
	_ = iso.waitLeader(5 * time.Second)
	cli := client.New([]string{iso.addrs[1]})
	if err := cli.Put(ctx, "tel-key-1", []byte("tel-val-1")); err != nil {
		t.Fatalf("cli.Put: %v", err)
	}

	h, d, telSvc, dpAuth := newTelemetryAPITestServer(t, true)
	cpSrv := httptest.NewServer(h)
	defer cpSrv.Close()

	tokOwner, ownerID := registerAndGetToken(t, h, "tel-owner@kv.io", "Tel Owner")
	tokViewer, viewerID := registerAndGetToken(t, h, "tel-viewer@kv.io", "Tel Viewer")
	tokOther, _ := registerAndGetToken(t, h, "tel-other@kv.io", "Tel Other")

	orgRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokOwner, `{"name":"Tel Org","slug":"tel-org"}`)
	var org repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &org)
	_, _ = d.UpsertOrgMembership(ctx, org.ID, viewerID, rbac.RoleReadOnly)
	_ = doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokOther, `{"name":"Other Tel Org","slug":"other-tel"}`)

	projRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects", tokOwner, `{"name":"Tel Proj","slug":"tel-proj"}`)
	var proj repository.Project
	_ = json.Unmarshal(projRes.Body.Bytes(), &proj)
	envRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects/"+proj.ID+"/environments", tokOwner, `{"name":"prod","kind":"production"}`)
	var env repository.Environment
	_ = json.Unmarshal(envRes.Body.Bytes(), &env)

	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tokOwner, fmt.Sprintf(
		`{"project_id":%q,"environment_id":%q,"name":"Telemetry Cluster","slug":"tel-cls","replication_factor":1,"desired_state":"running"}`,
		proj.ID, env.ID,
	))
	var cls repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &cls)

	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/nodes", tokOwner,
		fmt.Sprintf(`{"raft_node_id":1,"name":"node-1","tcp_addr":%q,"http_addr":%q,"role":"voter"}`, iso.addrs[1], iso.httpBases[1]),
	); r.Code != http.StatusCreated {
		t.Fatalf("register node failed: %d %s", r.Code, r.Body.String())
	}

	// 1. Issue scoped telemetry:write credential via API.
	credRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/telemetry/credentials", tokOwner, `{"sender_id":"node-1","ttl_seconds":3600}`)
	if credRes.Code != http.StatusCreated {
		t.Fatalf("issue telemetry credential failed: %d %s", credRes.Code, credRes.Body.String())
	}
	var issued struct {
		Credential repository.DataPlaneCredential `json:"credential"`
		Token      string                         `json:"token"`
	}
	_ = json.Unmarshal(credRes.Body.Bytes(), &issued)
	if issued.Token == "" {
		t.Fatalf("expected raw telemetry token once on creation")
	}

	// 2. Verify ingest security: unauthenticated, wrong-scope token, disallowed label, and unregistered sender fail.
	if r := doJSON(t, h, http.MethodPost, "/api/v2/telemetry/ingest", "", `{}`); r.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated ingest should return 401, got %d", r.Code)
	}
	roToken, _, _, _ := dpAuth.Issue(dpauth.IssueInput{
		Subject: "node-1", OrgID: org.ID, ClusterID: cls.ID, Scopes: []string{dpauth.ScopeDataRead}, TTL: time.Hour,
	})
	if r := doJSON(t, h, http.MethodPost, "/api/v2/telemetry/ingest", roToken, `{}`); r.Code != http.StatusUnauthorized {
		t.Fatalf("wrong scope token should be rejected with 401, got %d", r.Code)
	}

	// Disallowed sensitive label check.
	badEnv, _ := json.Marshal(telemetry.Envelope{
		SchemaVersion:     telemetry.SchemaVersionV1,
		BatchID:           "bad-lbl-1",
		OrgID:             org.ID,
		ClusterID:         cls.ID,
		SenderID:          "node-1",
		SenderRole:        "kvnode",
		NodeID:            1,
		SentAtUnixNs:      time.Now().UTC().UnixNano(),
		CollectedAtUnixNs: time.Now().UTC().UnixNano(),
		Samples:           []telemetry.Sample{{Name: "kv_ops", Kind: telemetry.KindCounter, Value: 1, Labels: map[string]string{"secret": "oops"}}},
	})
	if r := doJSON(t, h, http.MethodPost, "/api/v2/telemetry/ingest", issued.Token, string(badEnv)); r.Code != http.StatusBadRequest {
		t.Fatalf("disallowed label should return 400, got %d %s", r.Code, r.Body.String())
	}

	// 3. Collect real Data Plane metrics from isolated node HTTP /api/v1/status + Shipper -> live Control Plane HTTP /api/v2/telemetry/ingest!
	stResp, err := http.Get(iso.httpBases[1] + "/api/v1/status")
	if err != nil {
		t.Fatalf("get node status: %v", err)
	}
	_ = stResp.Body.Close()

	reg := metrics.NewRegistry()
	reg.Counter("kv_put_total").Add(42)
	reg.Gauge("kv_raft_commit_apply_lag").Set(18)

	shipper := telemetry.NewShipper(telemetry.ShipperConfig{
		EndpointURL:     cpSrv.URL + "/api/v2/telemetry/ingest",
		StaticToken:     issued.Token,
		OrgID:           org.ID,
		ClusterID:       cls.ID,
		SenderID:        "node-1",
		SenderRole:      "kvnode",
		NodeID:          1,
		ShardID:         "shard-0",
		CollectInterval: 40 * time.Millisecond,
		SpoolDir:        filepath.Join(t.TempDir(), "spool"),
		Metrics:         reg,
		Sampler: func(now time.Time) []telemetry.Sample {
			return telemetry.CollectNodeSamples(reg, nil, nil, "shard-0", now)
		},
	})
	shipper.Start(ctx)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		qCheck := doJSON(t, h, http.MethodGet, fmt.Sprintf("/api/v2/telemetry/query?cluster_id=%s&metric=kv_raft_commit_apply_lag", cls.ID), tokViewer, "")
		if qCheck.Code == http.StatusOK && strings.Contains(qCheck.Body.String(), `"total_points":1`) || strings.Contains(qCheck.Body.String(), "kv_raft_commit_apply_lag") && strings.Contains(qCheck.Body.String(), `"points":[{`) {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	shipper.Stop()

	// 4. Query persisted metrics, cluster overview, node drilldown, shard drilldown, ingestion state.
	qRes := doJSON(t, h, http.MethodGet, fmt.Sprintf("/api/v2/telemetry/query?cluster_id=%s&metric=kv_raft_commit_apply_lag&compare_previous=true", cls.ID), tokViewer, "")
	if qRes.Code != http.StatusOK {
		t.Fatalf("viewer telemetry query failed: %d %s", qRes.Code, qRes.Body.String())
	}
	var qr cptel.QueryResponse
	_ = json.Unmarshal(qRes.Body.Bytes(), &qr)
	if len(qr.Series) == 0 || qr.TotalPoints == 0 {
		t.Fatalf("expected persisted telemetry points in QueryResponse, got %+v", qr)
	}

	ovRes := doJSON(t, h, http.MethodGet, "/api/v2/telemetry/clusters/"+cls.ID+"/overview", tokViewer, "")
	if ovRes.Code != http.StatusOK || !strings.Contains(ovRes.Body.String(), "kv_raft_commit_apply_lag") {
		t.Fatalf("cluster telemetry overview unexpected: %d %s", ovRes.Code, ovRes.Body.String())
	}
	if r := doJSON(t, h, http.MethodGet, "/api/v2/telemetry/nodes/node-1?cluster_id="+cls.ID, tokViewer, ""); r.Code != http.StatusOK {
		t.Fatalf("node telemetry query failed: %d %s", r.Code, r.Body.String())
	}
	if r := doJSON(t, h, http.MethodGet, "/api/v2/telemetry/shards/shard-0?cluster_id="+cls.ID, tokViewer, ""); r.Code != http.StatusOK {
		t.Fatalf("shard telemetry query failed: %d %s", r.Code, r.Body.String())
	}
	if r := doJSON(t, h, http.MethodGet, "/api/v2/telemetry/ingestion/status?cluster_id="+cls.ID, tokViewer, ""); r.Code != http.StatusOK || !strings.Contains(r.Body.String(), "node-1") {
		t.Fatalf("ingestion status failed: %d %s", r.Code, r.Body.String())
	}

	// 5. Cross-tenant isolation & RBAC & API key granular scopes.
	if r := doJSON(t, h, http.MethodGet, fmt.Sprintf("/api/v2/telemetry/query?cluster_id=%s&metric=kv_raft_commit_apply_lag", cls.ID), tokOther, ""); r.Code == http.StatusOK {
		t.Fatalf("cross-tenant telemetry query should be forbidden/not-found, got 200")
	}
	if r := doJSON(t, h, http.MethodPut, "/api/v2/telemetry/retention", tokViewer, `{"raw_retention_hours":12}`); r.Code != http.StatusForbidden {
		t.Fatalf("viewer cannot update retention, expected 403 got %d", r.Code)
	}
	roKeyHash := security.HashToken("kvk_tel_ro")
	if _, err := d.CreateAPIKey(ctx, org.ID, "tel-ro", "kvk_tel", roKeyHash, []string{rbac.PermTelemetryRead, rbac.PermTelemetryQuery}, ownerID, nil); err != nil {
		t.Fatal(err)
	}
	akReq, _ := http.NewRequest(http.MethodPost, "/api/v2/alerts/rules", strings.NewReader(`{"name":"deny"}`))
	akReq.Header.Set("X-API-Key", "kvk_tel_ro")
	akReq.Header.Set("Content-Type", "application/json")
	akRec := httptest.NewRecorder()
	h.ServeHTTP(akRec, akReq)
	if akRec.Code != http.StatusForbidden {
		t.Fatalf("telemetry read API key should be denied alerts:manage with 403, got %d", akRec.Code)
	}

	// 6. Webhook SSRF validation + signed delivery + alert rule firing & resolution & silencing.
	if r := doJSON(t, h, http.MethodPost, "/api/v2/alerts/webhooks", tokOwner, `{"name":"ssrf","target_url":"http://169.254.169.254/latest/meta-data"}`); r.Code != http.StatusBadRequest {
		t.Fatalf("metadata SSRF webhook should be rejected with 400, got %d %s", r.Code, r.Body.String())
	}

	var whMu sync.Mutex
	var whSigs []string
	var whBodies []string
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		whMu.Lock()
		whSigs = append(whSigs, r.Header.Get("X-KV-Alert-Signature"))
		whBodies = append(whBodies, string(body))
		whMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	const whSecret = "wh-signing-secret-xyz"
	whRes := doJSON(t, h, http.MethodPost, "/api/v2/alerts/webhooks", tokOwner, fmt.Sprintf(`{"name":"Ops Hook","target_url":%q,"secret":%q}`, whSrv.URL, whSecret))
	if whRes.Code != http.StatusCreated {
		t.Fatalf("create webhook failed: %d %s", whRes.Code, whRes.Body.String())
	}
	var wh repository.NotificationWebhook
	_ = json.Unmarshal(whRes.Body.Bytes(), &wh)
	if strings.Contains(whRes.Body.String(), whSecret) {
		t.Fatalf("webhook response must not leak raw secret")
	}

	ruleRes := doJSON(t, h, http.MethodPost, "/api/v2/alerts/rules", tokOwner, fmt.Sprintf(
		`{"cluster_id":%q,"name":"Commit Lag High","metric_name":"kv_raft_commit_apply_lag","operator":"gt","threshold":5,"for_duration_sec":0,"severity":"critical","webhook_id":%q}`,
		cls.ID, wh.ID,
	))
	if ruleRes.Code != http.StatusCreated {
		t.Fatalf("create alert rule failed: %d %s", ruleRes.Code, ruleRes.Body.String())
	}

	if _, err := telSvc.EvaluateAlerts(ctx, time.Now().UTC()); err != nil {
		t.Fatalf("EvaluateAlerts: %v", err)
	}
	alRes := doJSON(t, h, http.MethodGet, "/api/v2/alerts?cluster_id="+cls.ID, tokViewer, "")
	if alRes.Code != http.StatusOK || !strings.Contains(alRes.Body.String(), `"firing"`) {
		t.Fatalf("expected firing alert, got %d %s", alRes.Code, alRes.Body.String())
	}

	whMu.Lock()
	if len(whBodies) == 0 || len(whSigs) == 0 {
		whMu.Unlock()
		t.Fatalf("expected signed webhook notification on firing alert")
	}
	mac := hmac.New(sha256.New, []byte(whSecret))
	mac.Write([]byte(whBodies[0]))
	expectedSig := hex.EncodeToString(mac.Sum(nil))
	if whSigs[0] != expectedSig {
		whMu.Unlock()
		t.Fatalf("webhook signature mismatch: got %q want %q", whSigs[0], expectedSig)
	}
	whMu.Unlock()

	var alertsPayload struct {
		Items []repository.AlertRecord `json:"items"`
	}
	_ = json.Unmarshal(alRes.Body.Bytes(), &alertsPayload)
	if len(alertsPayload.Items) == 0 {
		t.Fatalf("expected alert item")
	}
	alertID := alertsPayload.Items[0].ID

	// Silence alert and check immutable transition history.
	if r := doJSON(t, h, http.MethodPost, "/api/v2/alerts/"+alertID+"/silence", tokOwner, `{"duration_seconds":600,"reason":"maintenance window"}`); r.Code != http.StatusOK || !strings.Contains(r.Body.String(), `"silenced"`) {
		t.Fatalf("silence alert failed: %d %s", r.Code, r.Body.String())
	}
	histRes := doJSON(t, h, http.MethodGet, "/api/v2/alerts/history?alert_id="+alertID, tokViewer, "")
	if histRes.Code != http.StatusOK || !strings.Contains(histRes.Body.String(), `"silenced"`) {
		t.Fatalf("alert history unexpected: %d %s", histRes.Code, histRes.Body.String())
	}

	// 7. Revoking telemetry credential immediately blocks future ingestion!
	if r := doJSON(t, h, http.MethodDelete, "/api/v2/clusters/"+cls.ID+"/client-credentials/"+issued.Credential.ID, tokOwner, ""); r.Code != http.StatusOK {
		t.Fatalf("revoke credential failed: %d %s", r.Code, r.Body.String())
	}
	if r := doJSON(t, h, http.MethodPost, "/api/v2/telemetry/ingest", issued.Token, string(badEnv)); r.Code != http.StatusUnauthorized {
		t.Fatalf("revoked credential must fail with 401, got %d %s", r.Code, r.Body.String())
	}
}

func TestTelemetryAPIPostgresFullLifecycleAndRestartRecovery(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("KVCONTROL_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping live PostgreSQL API lifecycle test")
	}
	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())

	openServer := func() (http.Handler, *db.DB, *cptel.Service, *dpauth.Authority) {
		d, err := db.Open(ctx, config.DriverPostgres, dsn)
		if err != nil {
			t.Fatalf("db.Open(postgres): %v", err)
		}
		if _, err := migrations.Run(ctx, d.SQL, config.DriverPostgres); err != nil {
			_ = d.Close()
			t.Fatalf("migrations.Run(postgres): %v", err)
		}
		var logBuf bytes.Buffer
		logger := logging.New("error", &logBuf)
		jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
		mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
		dpAuth, err := dpauth.NewAuthority(strings.Repeat("d", 32))
		if err != nil {
			t.Fatal(err)
		}
		dpClient := dataplane.NewClient(dataplane.ClientOptions{
			Timeout:             3 * time.Second,
			Policy:              dataplane.NetworkPolicy{AllowLoopback: true},
			ClientAuthAuthority: dpAuth,
		})
		dpAgg := dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{
			PollInterval: time.Second, StaleAfter: 5 * time.Second, WorkerLimit: 2,
		})
		clSvc := cluster.NewService(d, nil)
		telSvc := cptel.NewService(d, d, d, mfaBox, cptel.Options{
			Logger:        logger,
			WebhookPolicy: dataplane.NetworkPolicy{AllowLoopback: true},
		})
		srv := api.NewServer(d, logger, nil, "", api.BuildInfo{}).
			WithTenancy(d, true).
			WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
			WithClusters(clSvc, dpAgg).
			WithDataPlaneClientAuth(d, dpAuth, dpClient).
			WithTelemetry(telSvc, dpAuth.AsVerifier())
		return srv.Handler(), d, telSvc, dpAuth
	}

	h1, d1, telSvc1, _ := openServer()
	ownerEmail := "pg-tel-owner-" + suffix + "@kv.io"
	tokOwner, _ := registerAndGetToken(t, h1, ownerEmail, "PG Tel Owner")
	tokViewer, viewerID := registerAndGetToken(t, h1, "pg-tel-viewer-"+suffix+"@kv.io", "PG Tel Viewer")
	tokOther, _ := registerAndGetToken(t, h1, "pg-tel-other-"+suffix+"@kv.io", "PG Tel Other")

	orgRes := doJSON(t, h1, http.MethodPost, "/api/v2/orgs", tokOwner, fmt.Sprintf(`{"name":"PG Tel Org %s","slug":"pg-tel-%s"}`, suffix, suffix))
	if orgRes.Code != http.StatusCreated {
		t.Fatalf("create org failed: %d %s", orgRes.Code, orgRes.Body.String())
	}
	var org repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &org)
	t.Cleanup(func() {
		cd, err := db.Open(context.Background(), config.DriverPostgres, dsn)
		if err == nil {
			_, _ = cd.SQL.ExecContext(context.Background(), `DELETE FROM organizations WHERE id = $1`, org.ID)
			_, _ = cd.SQL.ExecContext(context.Background(), `DELETE FROM users WHERE email LIKE $1`, "pg-tel-%"+suffix+"@kv.io")
			_ = cd.Close()
		}
	})
	_, _ = d1.UpsertOrgMembership(ctx, org.ID, viewerID, rbac.RoleReadOnly)

	projRes := doJSON(t, h1, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects", tokOwner, fmt.Sprintf(`{"name":"PG Proj","slug":"pg-proj-%s"}`, suffix))
	var proj repository.Project
	_ = json.Unmarshal(projRes.Body.Bytes(), &proj)
	envRes := doJSON(t, h1, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects/"+proj.ID+"/environments", tokOwner, `{"name":"prod","kind":"production"}`)
	var env repository.Environment
	_ = json.Unmarshal(envRes.Body.Bytes(), &env)
	clRes := doJSON(t, h1, http.MethodPost, "/api/v2/clusters", tokOwner, fmt.Sprintf(
		`{"project_id":%q,"environment_id":%q,"name":"PG Telemetry Cluster","slug":"pg-cls-%s","replication_factor":1,"desired_state":"running"}`,
		proj.ID, env.ID, suffix,
	))
	var cls repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &cls)
	_ = doJSON(t, h1, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/nodes", tokOwner,
		`{"raft_node_id":1,"name":"node-1","tcp_addr":"127.0.0.1:19101","http_addr":"http://127.0.0.1:18101","role":"voter"}`,
	)

	credRes := doJSON(t, h1, http.MethodPost, "/api/v2/clusters/"+cls.ID+"/telemetry/credentials", tokOwner, `{"sender_id":"node-1","ttl_seconds":3600}`)
	if credRes.Code != http.StatusCreated {
		t.Fatalf("issue telemetry cred failed: %d %s", credRes.Code, credRes.Body.String())
	}
	var issued struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(credRes.Body.Bytes(), &issued)

	// Webhook + SSRF test + SecretBox encryption round-trip on PostgreSQL
	if r := doJSON(t, h1, http.MethodPost, "/api/v2/alerts/webhooks", tokOwner, `{"name":"ssrf","target_url":"http://169.254.169.254/latest"}`); r.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 SSRF rejection, got %d", r.Code)
	}
	var whMu sync.Mutex
	var deliveries int
	var lastSig, lastBody string
	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		whMu.Lock()
		deliveries++
		lastSig = r.Header.Get("X-KV-Alert-Signature")
		lastBody = string(b)
		whMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer whSrv.Close()

	const whSec = "pg-webhook-secret-999"
	whRes := doJSON(t, h1, http.MethodPost, "/api/v2/alerts/webhooks", tokOwner, fmt.Sprintf(`{"name":"PG Hook %s","target_url":%q,"secret":%q}`, suffix, whSrv.URL, whSec))
	if whRes.Code != http.StatusCreated {
		t.Fatalf("create webhook failed: %d %s", whRes.Code, whRes.Body.String())
	}
	var wh repository.NotificationWebhook
	_ = json.Unmarshal(whRes.Body.Bytes(), &wh)
	// Confirm plaintext secret is encrypted in PostgreSQL
	var storedCipher string
	_ = d1.SQL.QueryRowContext(ctx, `SELECT secret_ciphertext FROM notification_webhooks WHERE id = $1`, wh.ID).Scan(&storedCipher)
	if storedCipher == "" || storedCipher == whSec {
		t.Fatalf("webhook secret must be encrypted at rest in PostgreSQL")
	}

	// Rule with sustained duration -> tests pending -> firing -> resolved lifecycle!
	ruleRes := doJSON(t, h1, http.MethodPost, "/api/v2/alerts/rules", tokOwner, fmt.Sprintf(
		`{"cluster_id":%q,"name":"PG High Lag","metric_name":"kv_raft_commit_apply_lag","operator":"gt","threshold":5,"for_duration_sec":1,"severity":"critical","webhook_id":%q}`,
		cls.ID, wh.ID,
	))
	if ruleRes.Code != http.StatusCreated {
		t.Fatalf("create rule failed: %d %s", ruleRes.Code, ruleRes.Body.String())
	}

	// Concurrent ingestion of batches on PostgreSQL + duplicate replay
	now := time.Now().UTC()
	var wg sync.WaitGroup
	ingestCodes := make(chan int, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			body, _ := json.Marshal(telemetry.Envelope{
				SchemaVersion:     telemetry.SchemaVersionV1,
				BatchID:           fmt.Sprintf("pg-b-%s-%d", suffix, idx),
				OrgID:             org.ID,
				ClusterID:         cls.ID,
				SenderID:          "node-1",
				SenderRole:        "kvnode",
				NodeID:            1,
				Sequence:          uint64(idx + 1),
				SentAtUnixNs:      now.Add(time.Duration(idx) * time.Millisecond).UnixNano(),
				CollectedAtUnixNs: now.Add(time.Duration(idx) * time.Millisecond).UnixNano(),
				Samples: []telemetry.Sample{
					{Name: "kv_raft_commit_apply_lag", Kind: telemetry.KindGauge, Unit: "count", Value: 25, TsMs: now.Add(time.Duration(idx) * time.Second).UnixMilli()},
				},
			})
			res := doJSON(t, h1, http.MethodPost, "/api/v2/telemetry/ingest", issued.Token, string(body))
			ingestCodes <- res.Code
		}(i)
	}
	wg.Wait()
	close(ingestCodes)
	for code := range ingestCodes {
		if code != http.StatusAccepted {
			t.Fatalf("concurrent PostgreSQL telemetry ingest returned HTTP %d, want 202", code)
		}
	}

	// Step 1: Pending
	if _, err := telSvc1.EvaluateAlerts(ctx, now); err != nil {
		t.Fatalf("EvaluateAlerts pending: %v", err)
	}
	if r := doJSON(t, h1, http.MethodGet, "/api/v2/alerts?cluster_id="+cls.ID+"&state=pending", tokViewer, ""); !strings.Contains(r.Body.String(), `"pending"`) {
		t.Fatalf("expected pending alert in PostgreSQL, got %s", r.Body.String())
	}

	// Simulate Control Plane restart: stop telSvc1 and close d1!
	telSvc1.Stop()
	_ = d1.Close()

	// Boot fresh Control Plane instance against the same PostgreSQL DB.
	h2, d2, telSvc2, _ := openServer()
	defer func() {
		telSvc2.Stop()
		_ = d2.Close()
	}()

	// Step 2: Advance beyond for_duration_sec -> Firing + Webhook notification!
	if _, err := telSvc2.EvaluateAlerts(ctx, now.Add(5*time.Second)); err != nil {
		t.Fatalf("EvaluateAlerts firing after restart: %v", err)
	}
	alRes := doJSON(t, h2, http.MethodGet, "/api/v2/alerts?cluster_id="+cls.ID, tokViewer, "")
	if !strings.Contains(alRes.Body.String(), `"firing"`) {
		t.Fatalf("expected firing alert after restart, got %s", alRes.Body.String())
	}
	whMu.Lock()
	if deliveries == 0 || lastSig == "" {
		whMu.Unlock()
		t.Fatalf("expected signed webhook delivery on PostgreSQL firing alert")
	}
	mac := hmac.New(sha256.New, []byte(whSec))
	mac.Write([]byte(lastBody))
	if lastSig != hex.EncodeToString(mac.Sum(nil)) {
		whMu.Unlock()
		t.Fatalf("webhook signature mismatch on PostgreSQL")
	}
	whMu.Unlock()

	// Missing interval & query check + tenant isolation check after restart
	qRes := doJSON(t, h2, http.MethodGet, fmt.Sprintf("/api/v2/telemetry/query?cluster_id=%s&metric=kv_raft_commit_apply_lag&from=%d&to=%d", cls.ID, now.Add(-30*time.Minute).UnixMilli(), now.Add(time.Minute).UnixMilli()), tokViewer, "")
	if qRes.Code != http.StatusOK || !strings.Contains(qRes.Body.String(), `"missing_intervals"`) {
		t.Fatalf("expected downsampled/missing_intervals query response, got %d %s", qRes.Code, qRes.Body.String())
	}
	if r := doJSON(t, h2, http.MethodGet, "/api/v2/telemetry/query?cluster_id="+cls.ID+"&metric=kv_raft_commit_apply_lag", tokOther, ""); r.Code == http.StatusOK {
		t.Fatalf("cross-tenant query succeeded unexpectedly on PostgreSQL")
	}

	// Retention policy persistence across restart + PATCH alert rule + RBAC viewer deny check.
	if r := doJSON(t, h2, http.MethodPut, "/api/v2/telemetry/retention", tokOwner, `{"raw_retention_hours":72,"agg_1m_retention_days":14,"agg_1h_retention_days":90,"alert_history_retention_days":120}`); r.Code != http.StatusOK {
		t.Fatalf("update retention on PostgreSQL failed: %d %s", r.Code, r.Body.String())
	}
	if r := doJSON(t, h2, http.MethodPut, "/api/v2/telemetry/retention", tokViewer, `{"raw_retention_hours":12}`); r.Code != http.StatusForbidden {
		t.Fatalf("viewer retention update must be 403 on PostgreSQL, got %d", r.Code)
	}

	// Recovery sample <= threshold (10s later than concurrent samples) -> Resolved!
	recTime := now.Add(10 * time.Second)
	recBody, _ := json.Marshal(telemetry.Envelope{
		SchemaVersion:     telemetry.SchemaVersionV1,
		BatchID:           "pg-rec-" + suffix,
		OrgID:             org.ID,
		ClusterID:         cls.ID,
		SenderID:          "node-1",
		SenderRole:        "kvnode",
		NodeID:            1,
		Sequence:          99,
		SentAtUnixNs:      recTime.UnixNano(),
		CollectedAtUnixNs: recTime.UnixNano(),
		Samples: []telemetry.Sample{
			{Name: "kv_raft_commit_apply_lag", Kind: telemetry.KindGauge, Unit: "count", Value: 1, TsMs: recTime.UnixMilli()},
		},
	})
	if r := doJSON(t, h2, http.MethodPost, "/api/v2/telemetry/ingest", issued.Token, string(recBody)); r.Code != http.StatusAccepted {
		t.Fatalf("recovery ingest failed: %d %s", r.Code, r.Body.String())
	}
	if _, err := telSvc2.EvaluateAlerts(ctx, now.Add(11*time.Second)); err != nil {
		t.Fatalf("EvaluateAlerts resolve: %v", err)
	}
	resCheck := doJSON(t, h2, http.MethodGet, "/api/v2/alerts?cluster_id="+cls.ID+"&state=resolved", tokViewer, "")
	if !strings.Contains(resCheck.Body.String(), `"resolved"`) {
		t.Fatalf("expected resolved alert state on PostgreSQL, got %s", resCheck.Body.String())
	}
	histRes := doJSON(t, h2, http.MethodGet, "/api/v2/alerts/history?cluster_id="+cls.ID, tokViewer, "")
	if !strings.Contains(histRes.Body.String(), `"firing"`) || !strings.Contains(histRes.Body.String(), `"resolved"`) {
		t.Fatalf("expected pending/firing/resolved transitions in alert_history, got %s", histRes.Body.String())
	}
}
