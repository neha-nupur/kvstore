package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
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
	"kvstore/internal/controlplane/sharding"
	"kvstore/internal/dpauth"
	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
	"kvstore/internal/httpapi"
	"kvstore/internal/metrics"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

func TestControlPlaneDataExplorerRBACTenancyAuditAndDataPlaneProxy(t *testing.T) {
	ctx := context.Background()

	// 1. Boot isolated real kvnode Data Plane with strict dpauth verification
	st, err := raft.OpenStorage(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	defer st.Close()
	clk := hlc.NewClock(1, int64(500*time.Millisecond))
	eng := storage.NewEngine(clk)
	node, err := raft.NewNode(raft.Options{
		ID:                 1,
		Addr:               "127.0.0.1:0",
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 80 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
		Clock:              clk,
	}, st, eng, transport.NewTCPTransport(), raft.Configuration{
		Voters: map[raft.NodeID]string{1: "127.0.0.1:0"},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)
	node.Start()
	defer node.Stop()
	for i := 0; i < 100 && !node.IsLeader(); i++ {
		time.Sleep(15 * time.Millisecond)
	}

	txn, _ := eng.Begin(ctx)
	txn.Put("orders/1001", []byte(`{"total":250}`))
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if ok, _, err := eng.PrepareTxn(ctx, 8888, []mvcc.WriteOp{{Key: "orders/secret", Value: []byte("UNCOMMITTED_VAL")}}); err != nil || !ok {
		t.Fatalf("PrepareTxn: ok=%v err=%v", ok, err)
	}

	dpSecret := "shared-control-dp-client-secret-32chars!"
	dpAuth, _ := dpauth.NewAuthority(dpSecret)
	dpVer, _ := dpauth.NewSingleKeyVerifier(dpSecret, "")
	dpSrv := httpapi.NewServer(httpapi.Config{
		Listen:            "127.0.0.1:0",
		Node:              node,
		Engine:            eng,
		Metrics:           metrics.NewRegistry(),
		AdminSecret:       "different-admin-hmac-secret-32chars-min!",
		ClientAuth:        dpVer,
		RequireClientAuth: true,
		ShardID:           "shard-a",
	})
	if err := dpSrv.Start(); err != nil {
		t.Fatalf("dpSrv.Start: %v", err)
	}
	defer dpSrv.Stop()
	dpURL := "http://" + dpSrv.Addr()

	// 2. Control Plane SQLite + API server
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "explorer_api.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer d.Close()
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	var logBuf bytes.Buffer
	logger := logging.New("error", &logBuf)
	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", time.Hour)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout:             4 * time.Second,
		Policy:              dataplane.NetworkPolicy{AllowLoopback: true},
		AdminSecret:         "different-admin-hmac-secret-32chars-min!",
		ClientAuthAuthority: dpAuth,
	})
	dpAgg := dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{
		PollInterval: time.Second,
		StaleAfter:   5 * time.Second,
		WorkerLimit:  2,
	})
	clSvc := cluster.NewService(d, nil)
	shSvc := sharding.NewService(d, d, d, dpClient, sharding.ServiceOptions{Logger: logger})
	defer shSvc.Stop()

	srv := api.NewServer(d, logger, nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, time.Hour, false).
		WithClusters(clSvc, dpAgg).
		WithDataPlaneClientAuth(d, dpAuth, dpClient).
		WithSharding(shSvc)
	h := srv.Handler()

	tokA, _ := registerAndGetToken(t, h, "owner-a@kv.io", "Owner A")
	tokRO, roUID := registerAndGetToken(t, h, "ro-a@kv.io", "RO A")
	tokB, _ := registerAndGetToken(t, h, "attacker-b@kv.io", "Attacker B")

	orgRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokA, `{"name":"Exp Org A","slug":"exp-org-a"}`)
	var orgA repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &orgA)
	_, _ = d.UpsertOrgMembership(ctx, orgA.ID, roUID, rbac.RoleReadOnly)
	_ = doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokB, `{"name":"Exp Org B","slug":"exp-org-b"}`)

	projRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects", tokA, `{"name":"Exp Proj","slug":"exp-proj"}`)
	var projA repository.Project
	_ = json.Unmarshal(projRes.Body.Bytes(), &projA)
	envRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects/"+projA.ID+"/environments", tokA, `{"name":"prod","kind":"production"}`)
	var envA repository.Environment
	_ = json.Unmarshal(envRes.Body.Bytes(), &envA)

	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tokA, fmt.Sprintf(
		`{"project_id":%q,"environment_id":%q,"name":"Explorer Cluster","slug":"exp-cls","replication_factor":1,"desired_state":"running"}`,
		projA.ID, envA.ID,
	))
	var clsA repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &clsA)

	nRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+clsA.ID+"/nodes", tokA, fmt.Sprintf(
		`{"raft_node_id":1,"name":"n1","tcp_addr":"127.0.0.1:9001","http_addr":%q,"role":"voter"}`, dpURL,
	))
	if nRes.Code != http.StatusCreated {
		t.Fatalf("register node failed: %d %s", nRes.Code, nRes.Body.String())
	}

	callCP := func(method, path, tok, apiKey, orgSel string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		req.RemoteAddr = "127.0.0.1:50001"
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		if apiKey != "" {
			req.Header.Set("X-API-Key", apiKey)
		}
		if orgSel != "" {
			req.Header.Set("X-Org-ID", orgSel)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Cross-tenant rejection -> 404 (not revealing Org A's cluster)
	if rec := callCP(http.MethodGet, "/api/v2/clusters/"+clsA.ID+"/data/keys", tokB, "", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("expected cross-tenant rejection 404, got %d %s", rec.Code, rec.Body.String())
	}

	// ReadOnly member lacks data:keys:list -> 403 Forbidden
	if rec := callCP(http.MethodGet, "/api/v2/clusters/"+clsA.ID+"/data/keys", tokRO, "", orgA.ID); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for read_only role lacking data:keys:list, got %d %s", rec.Code, rec.Body.String())
	}

	// OrgOwner lists keys through Control Plane -> Data Plane cleanly
	rec := callCP(http.MethodGet, "/api/v2/clusters/"+clsA.ID+"/data/keys?limit=10", tokA, "", orgA.ID)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 list keys via CP, got %d %s", rec.Code, rec.Body.String())
	}
	var listRes explorer.KeyListResult
	_ = json.Unmarshal(rec.Body.Bytes(), &listRes)
	if listRes.Returned != 1 || listRes.Items[0].Key != "orders/1001" {
		t.Fatalf("unexpected CP key list: %+v", listRes)
	}

	// API Key with ONLY data:read can lookup exact key, CANNOT export (403)
	akBody, _ := json.Marshal(map[string]any{"name": "explorer-reader", "scopes": []string{rbac.PermDataRead}})
	akReq := httptest.NewRequest(http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/api-keys", bytes.NewReader(akBody))
	akReq.Header.Set("Authorization", "Bearer "+tokA)
	akReq.Header.Set("Content-Type", "application/json")
	akReq.RemoteAddr = "127.0.0.1:50001"
	akRec := httptest.NewRecorder()
	h.ServeHTTP(akRec, akReq)
	if akRec.Code != http.StatusCreated {
		t.Fatalf("create apikey failed: %d %s", akRec.Code, akRec.Body.String())
	}
	var akOut struct {
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(akRec.Body.Bytes(), &akOut)

	if rec := callCP(http.MethodGet, "/api/v2/clusters/"+clsA.ID+"/data/key?key="+url.QueryEscape("orders/1001"), "", akOut.Secret, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected API key with data:read to succeed on exact key, got %d %s", rec.Code, rec.Body.String())
	}
	if rec := callCP(http.MethodGet, "/api/v2/clusters/"+clsA.ID+"/data/export", "", akOut.Secret, ""); rec.Code != http.StatusForbidden {
		t.Fatalf("expected API key without data:export to get 403 on export, got %d", rec.Code)
	}

	// Transaction inspection & bounded export audited without leaking sensitive KV values
	if rec := callCP(http.MethodGet, "/api/v2/clusters/"+clsA.ID+"/data/transactions/8888", tokA, "", orgA.ID); rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "UNCOMMITTED_VAL") {
		t.Fatalf("unexpected txn inspection via CP: %d %s", rec.Code, rec.Body.String())
	}
	if rec := callCP(http.MethodGet, "/api/v2/clusters/"+clsA.ID+"/data/export?max_items=5", tokA, "", orgA.ID); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"orders/1001"`) {
		t.Fatalf("export via CP failed: %d %s", rec.Code, rec.Body.String())
	}

	auditPage, err := d.ListAuditEvents(ctx, orgA.ID, repository.ListOptions{Limit: 50})
	if err != nil {
		t.Fatalf("ListAuditEvents: %v", err)
	}
	seenExport := false
	for _, ev := range auditPage.Items {
		if strings.Contains(ev.MetadataJSON, "UNCOMMITTED_VAL") || strings.Contains(ev.MetadataJSON, `"total":250`) {
			t.Fatalf("audit event leaked sensitive KV value: %+v", ev)
		}
		if ev.EventType == "data.export.complete" && ev.Outcome == "success" {
			seenExport = true
		}
	}
	if !seenExport {
		t.Fatalf("expected data.export.complete audit event in org audit log")
	}
}
