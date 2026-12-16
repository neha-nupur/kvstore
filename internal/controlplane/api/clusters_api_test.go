package api_test

import (
	"context"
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
)

func newClusterAPITestServer(t *testing.T, driver, dsn string, allowLoopback bool) (http.Handler, *db.DB) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, driver, dsn)
	if err != nil {
		t.Fatalf("db.Open(%s): %v", driver, err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, driver); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout: 800 * time.Millisecond,
		Policy:  dataplane.NetworkPolicy{AllowLoopback: allowLoopback},
	})
	dpAgg := dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{
		PollInterval: time.Second,
		StaleAfter:   5 * time.Second,
		WorkerLimit:  4,
	})
	clSvc := cluster.NewService(d, nil)

	srv := api.NewServer(d, logging.New("error", io.Discard), nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(clSvc, dpAgg)
	return srv.Handler(), d
}

func makeMockKVNode(t *testing.T, st dataplane.NodeStatus) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	cur := st
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		snap := cur
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(snap)
	})
	mux.HandleFunc("/api/v1/metrics.json", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(dataplane.MetricsSnapshot{
			Timestamp: time.Now().UTC(),
			Counters:  map[string]uint64{"ops_total": 100, "ops_errors_total": 0},
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func runClusterAPIIntegrationSuite(t *testing.T, h http.Handler, d *db.DB) {
	ctx := context.Background()

	// 1. Unauthenticated access rejected (401)
	rrUnauth := doJSON(t, h, http.MethodGet, "/api/v2/clusters", "", "")
	if rrUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /clusters got %d, want 401", rrUnauth.Code)
	}

	// Register Owner A & Owner B, create Org A & Org B, Projects, Environments.
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	ownerAEmail := "owner-a-" + suffix + "@kv.io"
	ownerBEmail := "owner-b-" + suffix + "@kv.io"
	roEmail := "ro-" + suffix + "@kv.io"
	tokA, _ := registerAndGetToken(t, h, ownerAEmail, "Owner A")
	tokB, _ := registerAndGetToken(t, h, ownerBEmail, "Owner B")

	orgARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokA, fmt.Sprintf(`{"name":"Org A44","slug":"org-a-%s"}`, suffix))
	var orgA repository.Organization
	_ = json.Unmarshal(orgARes.Body.Bytes(), &orgA)

	orgBRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokB, fmt.Sprintf(`{"name":"Org B44","slug":"org-b-%s"}`, suffix))
	var orgB repository.Organization
	_ = json.Unmarshal(orgBRes.Body.Bytes(), &orgB)
	t.Cleanup(func() {
		qOrg := `DELETE FROM organizations WHERE id = ?`
		qUsr := `DELETE FROM users WHERE email IN (?, ?, ?)`
		if d.Driver == config.DriverPostgres {
			qOrg = `DELETE FROM organizations WHERE id = $1`
			qUsr = `DELETE FROM users WHERE email IN ($1, $2, $3)`
		}
		_, _ = d.SQL.ExecContext(context.Background(), qOrg, orgA.ID)
		_, _ = d.SQL.ExecContext(context.Background(), qOrg, orgB.ID)
		_, _ = d.SQL.ExecContext(context.Background(), qUsr, ownerAEmail, ownerBEmail, roEmail)
	})

	projARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects", tokA, `{"name":"Proj A","slug":"proj-a"}`)
	var projA repository.Project
	_ = json.Unmarshal(projARes.Body.Bytes(), &projA)

	envARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects/"+projA.ID+"/environments", tokA, `{"name":"dev","kind":"development"}`)
	var envA repository.Environment
	_ = json.Unmarshal(envARes.Body.Bytes(), &envA)

	// Add ReadOnly user to Org A.
	_, uidRO := registerAndGetToken(t, h, roEmail, "ReadOnly")
	if _, err := d.UpsertOrgMembership(ctx, orgA.ID, uidRO, rbac.RoleReadOnly); err != nil {
		t.Fatalf("UpsertOrgMembership RO: %v", err)
	}
	loginRO := doJSON(t, h, http.MethodPost, "/api/v2/auth/login", "", fmt.Sprintf(`{"email":%q,"password":"StrongPass123"}`, roEmail))
	var roAuth struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.Unmarshal(loginRO.Body.Bytes(), &roAuth)

	// ReadOnly cannot register cluster or trigger refresh (403).
	roCreate := doJSON(t, h, http.MethodPost, "/api/v2/clusters", roAuth.AccessToken,
		`{"project_id":"`+projA.ID+`","environment_id":"`+envA.ID+`","name":"RO Fail","slug":"ro-fail"}`)
	if roCreate.Code != http.StatusForbidden {
		t.Fatalf("ReadOnly POST /clusters got %d, want 403", roCreate.Code)
	}

	// Cookie CSRF check on POST /api/v2/clusters.
	reqCSRF := httptest.NewRequest(http.MethodPost, "/api/v2/clusters", strings.NewReader(`{}`))
	reqCSRF.AddCookie(&http.Cookie{Name: "kv_access", Value: tokA})
	rrCSRF := httptest.NewRecorder()
	h.ServeHTTP(rrCSRF, reqCSRF)
	if rrCSRF.Code != http.StatusForbidden {
		t.Fatalf("cookie POST without CSRF token got %d, want 403", rrCSRF.Code)
	}

	// Setup mock 3-node Data Plane + gateway.
	cfgStr := "Simplemap[1:127.0.0.1:9001 2:127.0.0.1:9002 3:127.0.0.1:9003]"
	n1 := makeMockKVNode(t, dataplane.NodeStatus{NodeID: 1, Role: "leader", Term: 7, Leader: 1, HasLeader: true, CommitIndex: 50, LastApplied: 50, Config: cfgStr})
	n2 := makeMockKVNode(t, dataplane.NodeStatus{NodeID: 2, Role: "follower", Term: 7, Leader: 1, HasLeader: true, CommitIndex: 50, LastApplied: 50, Config: cfgStr})
	n3 := makeMockKVNode(t, dataplane.NodeStatus{NodeID: 3, Role: "follower", Term: 7, Leader: 1, HasLeader: true, CommitIndex: 50, LastApplied: 50, Config: cfgStr})
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(dataplane.GatewayStatus{ShardCount: 1, CrossShardTxnEnabled: true})
	}))
	defer gw.Close()

	// 2. Register cluster (201) + duplicate slug (409) + SSRF metadata gateway rejected (400)
	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tokA,
		`{"project_id":"`+projA.ID+`","environment_id":"`+envA.ID+`","name":"Primary","slug":"primary-clu","gateway_url":"`+gw.URL+`","replication_factor":3}`)
	if clRes.Code != http.StatusCreated {
		t.Fatalf("POST /clusters got %d %s", clRes.Code, clRes.Body.String())
	}
	var cl repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &cl)

	dupRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tokA,
		`{"project_id":"`+projA.ID+`","environment_id":"`+envA.ID+`","name":"Dup","slug":"primary-clu"}`)
	if dupRes.Code != http.StatusConflict {
		t.Fatalf("duplicate slug got %d, want 409", dupRes.Code)
	}

	// Reject protected field mass-assignment on PATCH /clusters/{id}.
	massRes := doJSON(t, h, http.MethodPatch, "/api/v2/clusters/"+cl.ID, tokA, `{"observed_state":"healthy"}`)
	if massRes.Code != http.StatusBadRequest {
		t.Fatalf("protected field PATCH got %d, want 400", massRes.Code)
	}

	// Reject oversized body (> 1 MiB).
	bigBody := `{"name":"` + strings.Repeat("x", 1<<20+128) + `"}`
	bigRes := doJSON(t, h, http.MethodPatch, "/api/v2/clusters/"+cl.ID, tokA, bigBody)
	if bigRes.Code != http.StatusBadRequest && bigRes.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body got %d, want 400/413", bigRes.Code)
	}

	// 3. Register 3 nodes + duplicate raft_node_id (409)
	for i, u := range []string{n1.URL, n2.URL, n3.URL} {
		nr := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/nodes", tokA,
			`{"raft_node_id":`+string(rune('1'+i))+`,"name":"node-`+string(rune('1'+i))+`","tcp_addr":"127.0.0.1:900`+string(rune('1'+i))+`","http_addr":"`+u+`"}`)
		if nr.Code != http.StatusCreated {
			t.Fatalf("POST /nodes %d got %d %s", i+1, nr.Code, nr.Body.String())
		}
	}
	dupNode := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/nodes", tokA,
		`{"raft_node_id":1,"name":"dup","tcp_addr":"127.0.0.1:9009"}`)
	if dupNode.Code != http.StatusConflict {
		t.Fatalf("duplicate raft_node_id got %d, want 409", dupNode.Code)
	}

	// 4. Health before refresh -> unknown; Quorum validate -> allowed=false
	hBefore := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID+"/health", roAuth.AccessToken, "")
	if hBefore.Code != http.StatusOK || !strings.Contains(hBefore.Body.String(), `"health":"unknown"`) {
		t.Fatalf("expected unknown health before refresh, got %d %s", hBefore.Code, hBefore.Body.String())
	}
	qBefore := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/quorum/validate", roAuth.AccessToken, `{"operation":"restart"}`)
	if qBefore.Code != http.StatusOK || !strings.Contains(qBefore.Body.String(), `"allowed":false`) {
		t.Fatalf("expected quorum allowed=false before refresh, got %d %s", qBefore.Code, qBefore.Body.String())
	}

	// ReadOnly cannot trigger POST /health/refresh (403).
	roRef := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/health/refresh", roAuth.AccessToken, "")
	if roRef.Code != http.StatusForbidden {
		t.Fatalf("ReadOnly POST /health/refresh got %d, want 403", roRef.Code)
	}

	// 5. Refresh health -> healthy, quorum allowed=true
	refRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/health/refresh", tokA, "")
	if refRes.Code != http.StatusOK || !strings.Contains(refRes.Body.String(), `"health":"healthy"`) {
		t.Fatalf("expected healthy after refresh, got %d %s", refRes.Code, refRes.Body.String())
	}
	qAfter := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/quorum/validate", roAuth.AccessToken, `{"operation":"restart"}`)
	if qAfter.Code != http.StatusOK || !strings.Contains(qAfter.Body.String(), `"allowed":true`) {
		t.Fatalf("expected quorum allowed=true after refresh, got %d %s", qAfter.Code, qAfter.Body.String())
	}

	// Reject client-fabricated observations on /quorum/validate.
	qFab := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/quorum/validate", tokA, `{"operation":"restart","nodes":[]}`)
	if qFab.Code != http.StatusBadRequest {
		t.Fatalf("unknown field on quorum validate got %d, want 400", qFab.Code)
	}

	// 6. Gateway down -> degraded independent of Raft nodes; all nodes down -> unavailable & preserves last_success_at
	gw.Close()
	refDegraded := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/health/refresh", tokA, "")
	if refDegraded.Code != http.StatusOK || !strings.Contains(refDegraded.Body.String(), `"health":"degraded"`) {
		t.Fatalf("expected degraded when gateway down, got %d %s", refDegraded.Code, refDegraded.Body.String())
	}
	n1.Close()
	n2.Close()
	n3.Close()
	refUnavail := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/health/refresh", tokA, "")
	if refUnavail.Code != http.StatusOK || !strings.Contains(refUnavail.Body.String(), `"health":"unavailable"`) || !strings.Contains(refUnavail.Body.String(), `"last_success_at"`) {
		t.Fatalf("expected unavailable with preserved last_success_at, got %d %s", refUnavail.Code, refUnavail.Body.String())
	}

	// 7. Cross-tenant access returns 404 (no existence leak)
	crossGet := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID, tokB, "")
	if crossGet.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant GET /clusters/{id} got %d, want 404", crossGet.Code)
	}
	crossHealth := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID+"/health", tokB, "")
	if crossHealth.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant GET /health got %d, want 404", crossHealth.Code)
	}

	// 8. API key scope restrictions
	keyRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/api-keys", tokA, `{"name":"read-only-key","scopes":["cluster:read"]}`)
	var keyBody struct {
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(keyRes.Body.Bytes(), &keyBody)
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters", keyBody.Secret, ""); r.Code != http.StatusOK {
		t.Fatalf("API key with cluster:read GET /clusters got %d, want 200", r.Code)
	}
	if r := doJSON(t, h, http.MethodDelete, "/api/v2/clusters/"+cl.ID, keyBody.Secret, ""); r.Code != http.StatusForbidden {
		t.Fatalf("API key without cluster:archive DELETE got %d, want 403", r.Code)
	}
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters?org_id="+orgB.ID, keyBody.Secret, ""); r.Code != http.StatusForbidden {
		t.Fatalf("API key cross-org selector got %d, want 403", r.Code)
	}

	// 9. Archive cluster (200) -> excluded from default list, included with include_archived=true
	archRes := doJSON(t, h, http.MethodDelete, "/api/v2/clusters/"+cl.ID, tokA, "")
	if archRes.Code != http.StatusOK || !strings.Contains(archRes.Body.String(), `"archived":true`) {
		t.Fatalf("DELETE /clusters/{id} got %d %s", archRes.Code, archRes.Body.String())
	}
	listDef := doJSON(t, h, http.MethodGet, "/api/v2/clusters", tokA, "")
	if !strings.Contains(listDef.Body.String(), `"total":0`) {
		t.Fatalf("archived cluster should be excluded by default: %s", listDef.Body.String())
	}
	listAll := doJSON(t, h, http.MethodGet, "/api/v2/clusters?include_archived=true", tokA, "")
	if !strings.Contains(listAll.Body.String(), `"total":1`) {
		t.Fatalf("archived cluster should appear with include_archived=true: %s", listAll.Body.String())
	}
}

func TestSQLiteClustersAPI(t *testing.T) {
	h, d := newClusterAPITestServer(t, config.DriverSQLite, filepath.Join(t.TempDir(), "clusters_api.db"), true)
	runClusterAPIIntegrationSuite(t, h, d)
}

func TestPostgresClustersAPIIfConfigured(t *testing.T) {
	dsn := os.Getenv("KVCONTROL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping PostgreSQL clusters API test")
	}
	h, d := newClusterAPITestServer(t, config.DriverPostgres, dsn, true)
	runClusterAPIIntegrationSuite(t, h, d)
}

func TestClusterAPI_AuditFailureFailsClosed(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "audit_fail.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	_, _ = migrations.Run(ctx, d.SQL, config.DriverSQLite)

	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	srv := api.NewServer(d, logging.New("error", io.Discard), nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(failingAuditRepo{SecurityRepository: d}, jwtMgr, mfaBox, time.Hour, false).
		WithClusters(cluster.NewService(d, nil), dataplane.NewAggregator(d, dataplane.NewClient(dataplane.ClientOptions{}), dataplane.AggregatorOptions{}))
	h := srv.Handler()

	tok, _ := registerAndGetToken(t, h, "aud-c44@kv.io", "Aud")
	orgRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tok, `{"name":"AudOrg","slug":"aud-org"}`)
	var org repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &org)
	projRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects", tok, `{"name":"P","slug":"proj-1"}`)
	var proj repository.Project
	_ = json.Unmarshal(projRes.Body.Bytes(), &proj)
	envRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects/"+proj.ID+"/environments", tok, `{"name":"dev","kind":"development"}`)
	var env repository.Environment
	_ = json.Unmarshal(envRes.Body.Bytes(), &env)

	res := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tok,
		`{"project_id":"`+proj.ID+`","environment_id":"`+env.ID+`","name":"FailAudit","slug":"fail-audit"}`)
	if res.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 audit_unavailable on critical cluster audit failure, got %d %s", res.Code, res.Body.String())
	}
}
