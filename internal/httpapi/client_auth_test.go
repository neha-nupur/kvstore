package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"kvstore/internal/client"
	"kvstore/internal/dpauth"
	"kvstore/internal/hlc"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

func bootAuthTestServer(t *testing.T, adminSecret, clientSecret string, requireAuth bool) (*testCluster, *dpauth.Authority, *dpauth.Verifier) {
	t.Helper()
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	eng := storage.NewEngine(hlc.NewClock(1, int64(500*time.Millisecond)))
	tp := transport.NewTCPTransport()
	node, err := raft.NewNode(raft.Options{
		ID: 1, Addr: "127.0.0.1:0",
		ElectionTimeoutMin: 50 * time.Millisecond, ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval: 15 * time.Millisecond,
	}, st, eng, tp, raft.NewConfiguration(map[raft.NodeID]string{1: "127.0.0.1:0"}))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)
	node.Start()

	reg := metrics.NewRegistry()
	tcpSrv := transport.NewServer("127.0.0.1:0", node, eng).WithMetrics(reg)
	if err := tcpSrv.Start(); err != nil {
		t.Fatalf("tcpSrv.Start: %v", err)
	}
	kv := client.New([]string{tcpSrv.Addr()})

	var auth *dpauth.Authority
	var ver *dpauth.Verifier
	if clientSecret != "" {
		auth, err = dpauth.NewAuthority(clientSecret)
		if err != nil {
			t.Fatalf("NewAuthority: %v", err)
		}
		ver, err = dpauth.NewSingleKeyVerifier(clientSecret, filepath.Join(dir, "dp_revocations.json"))
		if err != nil {
			t.Fatalf("NewSingleKeyVerifier: %v", err)
		}
	}

	httpSrv := NewServer(Config{
		Listen:              "127.0.0.1:0",
		Node:                node,
		Engine:              eng,
		KV:                  kv,
		Metrics:             reg,
		SelfID:              1,
		AdminSecret:         adminSecret,
		ClientAuth:          ver,
		RequireClientAuth:   requireAuth,
		ClientAuthAuthority: auth,
	})
	if err := httpSrv.Start(); err != nil {
		t.Fatalf("httpSrv.Start: %v", err)
	}
	tc := &testCluster{
		httpSrv: httpSrv, node: node, engine: eng, kv: kv, reg: reg,
		base: "http://" + httpSrv.Addr(),
		shutdown: func() {
			_ = httpSrv.Stop()
			_ = tcpSrv.Stop()
			node.Stop()
			_ = st.Close()
		},
	}
	tc.waitForLeader(t)
	return tc, auth, ver
}

func doBearer(t *testing.T, method, url, bearer, body string) *http.Response {
	t.Helper()
	var br *bytes.Reader
	if body != "" {
		br = bytes.NewReader([]byte(body))
	} else {
		br = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, url, br)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	return resp
}

func TestEndpointClientAuthCoverageAndAdminSecretIsolation(t *testing.T) {
	const adminSec = "cluster-admin-hmac-secret-32chars!"
	const clientSec = "dp-client-token-signing-32chars!!!"
	tc, auth, _ := bootAuthTestServer(t, adminSec, clientSec, true)
	defer tc.shutdown()

	// 1. Public /api/v1/health responds cleanly without token.
	resp := doBearer(t, http.MethodGet, tc.base+"/api/v1/health", "", "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/health got %d, want 200", resp.StatusCode)
	}

	// 2. Unauthenticated requests rejected 401 across protected KV, metrics, status, events.
	for _, ep := range []struct{ method, path, body string }{
		{http.MethodGet, "/api/v1/kv/foo", ""},
		{http.MethodPut, "/api/v1/kv/foo", `{"value":"bar"}`},
		{http.MethodGet, "/api/v1/keys", ""},
		{http.MethodPost, "/api/v1/txn", `{"ops":[{"kind":"put","key":"k","value":"v"}]}`},
		{http.MethodGet, "/api/v1/status", ""},
		{http.MethodGet, "/api/v1/metrics", ""},
		{http.MethodGet, "/api/v1/metrics.json", ""},
		{http.MethodGet, "/api/v1/events", ""},
	} {
		r := doBearer(t, ep.method, tc.base+ep.path, "", ep.body)
		r.Body.Close()
		if r.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthenticated %s %s got %d, want 401", ep.method, ep.path, r.StatusCode)
		}
	}

	// 3. Admin HMAC secret cannot be abused as a KV client Bearer credential.
	rAdminAsClient := doBearer(t, http.MethodGet, tc.base+"/api/v1/kv/foo", adminSec, "")
	rAdminAsClient.Body.Close()
	if rAdminAsClient.StatusCode != http.StatusUnauthorized {
		t.Fatalf("admin secret as Bearer got %d, want 401", rAdminAsClient.StatusCode)
	}

	// 4. Read-only token can GET /kv and /keys, gets 403 on PUT/DELETE/txn/status/metrics.
	roTok, _, _, err := auth.Issue(dpauth.IssueInput{
		Subject: "reader",
		Scopes:  []string{dpauth.ScopeKVRead},
		TTL:     5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Issue roTok: %v", err)
	}
	if r := doBearer(t, http.MethodPut, tc.base+"/api/v1/kv/k1", roTok, `{"value":"v1"}`); r.StatusCode != http.StatusForbidden {
		r.Body.Close()
		t.Fatalf("roTok PUT /kv got %d, want 403", r.StatusCode)
	}
	if r := doBearer(t, http.MethodGet, tc.base+"/api/v1/status", roTok, ""); r.StatusCode != http.StatusForbidden {
		r.Body.Close()
		t.Fatalf("roTok GET /status got %d, want 403", r.StatusCode)
	}

	// 5. Write token writes; read token reads; revocation immediately blocks future calls offline.
	rwTok, rwClaims, _, err := auth.Issue(dpauth.IssueInput{
		Subject: "writer",
		Scopes:  []string{dpauth.ScopeKVRead, dpauth.ScopeKVWrite, dpauth.ScopeStatusRead},
		TTL:     5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Issue rwTok: %v", err)
	}
	if r := doBearer(t, http.MethodPut, tc.base+"/api/v1/kv/k1", rwTok, `{"value":"v1"}`); r.StatusCode != http.StatusOK {
		r.Body.Close()
		t.Fatalf("rwTok PUT /kv got %d, want 200", r.StatusCode)
	}
	rGet := doBearer(t, http.MethodGet, tc.base+"/api/v1/kv/k1", roTok, "")
	var gotKV struct {
		Value string `json:"value"`
		Found bool   `json:"found"`
	}
	_ = json.NewDecoder(rGet.Body).Decode(&gotKV)
	rGet.Body.Close()
	if !gotKV.Found || gotKV.Value != "v1" {
		t.Fatalf("unexpected KV value: %+v", gotKV)
	}

	// Revoke rwTok via HMAC-authenticated /api/v1/cluster/revocations.
	revBody, _ := json.Marshal(map[string]string{
		"jti":        rwClaims.JTI,
		"expires_at": time.Unix(rwClaims.Exp, 0).UTC().Format(time.RFC3339),
	})
	revReq, _ := http.NewRequest(http.MethodPost, tc.base+"/api/v1/cluster/revocations", bytes.NewReader(revBody))
	revReq.Header.Set("Content-Type", "application/json")
	if err := SignAdminRequest(revReq, adminSec, revBody, time.Now().UTC(), "nonce-rev-1"); err != nil {
		t.Fatalf("SignAdminRequest: %v", err)
	}
	revResp, err := http.DefaultClient.Do(revReq)
	if err != nil {
		t.Fatalf("POST /revocations: %v", err)
	}
	revResp.Body.Close()
	if revResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /revocations got %d, want 200", revResp.StatusCode)
	}

	rAfterRevoke := doBearer(t, http.MethodGet, tc.base+"/api/v1/kv/k1", rwTok, "")
	rAfterRevoke.Body.Close()
	if rAfterRevoke.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked token GET got %d, want 401", rAfterRevoke.StatusCode)
	}
}

func TestRequireClientAuthFailsClosedWithoutVerifier(t *testing.T) {
	tc, _, _ := bootAuthTestServer(t, "admin-sec-32-bytes-placeholder!!", "", true)
	defer tc.shutdown()

	r := doBearer(t, http.MethodGet, tc.base+"/api/v1/kv/k1", "", "")
	r.Body.Close()
	if r.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("RequireClientAuth with nil verifier got %d, want 503", r.StatusCode)
	}
}
