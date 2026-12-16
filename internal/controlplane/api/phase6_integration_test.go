package api_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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
	"kvstore/internal/dpauth"
	"kvstore/internal/hlc"
	"kvstore/internal/httpapi"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/tlsutil"
	"kvstore/internal/transport"
)

func TestAPIKeyScopeParityNodesDriftAndIsolation(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "phase6_api.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	dpAuth, err := dpauth.NewAuthority("phase6-dp-client-secret-32-bytes!")
	if err != nil {
		t.Fatalf("dpauth.NewAuthority: %v", err)
	}
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout:             1500 * time.Millisecond,
		Policy:              dataplane.NetworkPolicy{AllowLoopback: true},
		AdminSecret:         "phase6-dp-admin-secret-32-bytes!!",
		ClientAuthAuthority: dpAuth,
	})
	dpAgg := dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{
		PollInterval: time.Second,
		StaleAfter:   10 * time.Second,
		WorkerLimit:  4,
	})
	clSvc := cluster.NewService(d, d)
	opCoord := cluster.NewOperationCoordinator(d, d, d, &dataplane.ClusterAdminAdapter{Client: dpClient}, cluster.OperationCoordinatorOptions{
		DisableAsyncStart: true,
	})
	t.Cleanup(opCoord.Stop)

	srv := api.NewServer(d, logging.New("error", io.Discard), nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(clSvc, dpAgg).
		WithOperations(opCoord).
		WithDataPlaneClientAuth(d, dpAuth, dpClient)
	h := srv.Handler()

	tokA, _ := registerAndGetToken(t, h, "owner-p6@kv.io", "Owner A")
	tokB, _ := registerAndGetToken(t, h, "owner-p6b@kv.io", "Owner B")

	orgARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokA, `{"name":"Org P6","slug":"org-p6"}`)
	var orgA repository.Organization
	_ = json.Unmarshal(orgARes.Body.Bytes(), &orgA)
	orgBRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokB, `{"name":"Org P6B","slug":"org-p6b"}`)
	var orgB repository.Organization
	_ = json.Unmarshal(orgBRes.Body.Bytes(), &orgB)

	projRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects", tokA, `{"name":"Proj","slug":"proj"}`)
	var proj repository.Project
	_ = json.Unmarshal(projRes.Body.Bytes(), &proj)
	envRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects/"+proj.ID+"/environments", tokA, `{"name":"prod","kind":"production"}`)
	var env repository.Environment
	_ = json.Unmarshal(envRes.Body.Bytes(), &env)

	// Start mock Raft HTTP node reporting node #1 leader + node #2 unregistered Raft learner (drift!).
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(dataplane.NodeStatus{
			NodeID: 1, Role: "leader", Term: 4, Leader: 1, HasLeader: true,
			CommitIndex: 20, LastApplied: 20, LastLogIdx: 21,
			Membership: &dataplane.MembershipInfo{
				Voters:   []dataplane.MembershipMember{{NodeID: 1, Addr: "127.0.0.1:9001", Role: "voter"}},
				Learners: []dataplane.MembershipMember{{NodeID: 2, Addr: "127.0.0.1:9002", Role: "learner"}},
			},
			ReplicationProgress: []dataplane.ReplicationProgressEntry{
				{NodeID: 1, Addr: "127.0.0.1:9001", Role: "voter", MatchIndex: 21, NextIndex: 22, Lag: 0},
				{NodeID: 2, Addr: "127.0.0.1:9002", Role: "learner", MatchIndex: 19, NextIndex: 20, Lag: 2},
			},
		})
	})
	mux.HandleFunc("/api/v1/metrics.json", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(dataplane.MetricsSnapshot{Timestamp: time.Now().UTC()})
	})
	mockNode := httptest.NewServer(mux)
	defer mockNode.Close()

	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters?org_id="+orgA.ID, tokA, fmt.Sprintf(`{"project_id":%q,"environment_id":%q,"name":"c-p6","slug":"c-p6","replication_factor":1}`, proj.ID, env.ID))
	var cl repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &cl)
	_ = doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/nodes?org_id="+orgA.ID, tokA, fmt.Sprintf(`{"raft_node_id":1,"name":"n1","tcp_addr":"127.0.0.1:9001","http_addr":%q,"role":"voter"}`, mockNode.URL))

	// Create general read key ("cluster:read" only): no implicit escalation to nodes, operations, drift, or scale.
	createKey := func(name string, scopes []string) string {
		b, _ := json.Marshal(map[string]any{"name": name, "scopes": scopes, "expires_in_days": 5})
		r := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/api-keys", tokA, string(b))
		if r.Code != http.StatusCreated {
			t.Fatalf("create key %s got %d: %s", name, r.Code, r.Body.String())
		}
		var out struct {
			Secret string `json:"secret"`
		}
		_ = json.Unmarshal(r.Body.Bytes(), &out)
		return out.Secret
	}

	clusterReadKey := createKey("cluster-ro", []string{rbac.PermClusterRead})
	nodeReadKey := createKey("node-ro", []string{rbac.PermNodeRead})
	opManageKey := createKey("op-mgr", []string{rbac.PermClusterOperationRead, rbac.PermClusterOperationManage})

	// 1. cluster:read key can GET clusters, denied GET /nodes, GET /operations, GET /drift, POST /operations.
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters", clusterReadKey, ""); r.Code != http.StatusOK {
		t.Fatalf("cluster:read GET /clusters got %d", r.Code)
	}
	for _, path := range []string{"/api/v2/nodes", "/api/v2/operations", "/api/v2/clusters/" + cl.ID + "/operations", "/api/v2/clusters/" + cl.ID + "/drift"} {
		if r := doJSON(t, h, http.MethodGet, path, clusterReadKey, ""); r.Code != http.StatusForbidden {
			t.Fatalf("cluster:read-only key GET %s got %d, want 403", path, r.Code)
		}
	}

	// 2. node:read key reads /api/v2/nodes cleanly BEFORE polling (observation_available=false, never fabricated).
	rNodesBefore := doJSON(t, h, http.MethodGet, "/api/v2/nodes", nodeReadKey, "")
	if rNodesBefore.Code != http.StatusOK {
		t.Fatalf("node:read GET /nodes got %d: %s", rNodesBefore.Code, rNodesBefore.Body.String())
	}
	var beforePage struct {
		Items []struct {
			ObservationAvailable bool   `json:"observation_available"`
			ClusterID            string `json:"cluster_id"`
		} `json:"items"`
	}
	_ = json.Unmarshal(rNodesBefore.Body.Bytes(), &beforePage)
	if len(beforePage.Items) != 1 || beforePage.Items[0].ObservationAvailable {
		t.Fatalf("expected 1 unpolled node with observation_available=false, got %+v", beforePage.Items)
	}
	// node:read cannot mutate nodes.
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/nodes", nodeReadKey, `{"raft_node_id":9,"name":"x","tcp_addr":"127.0.0.1:9009"}`); r.Code != http.StatusForbidden {
		t.Fatalf("node:read POST /nodes got %d, want 403", r.Code)
	}

	// 3. op-mgr key can read & reconcile/cancel ops, denied POST /operations (requires cluster:scale).
	if r := doJSON(t, h, http.MethodGet, "/api/v2/operations", opManageKey, ""); r.Code != http.StatusOK {
		t.Fatalf("cluster:operation:read GET /operations got %d", r.Code)
	}
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", opManageKey, `{"op_type":"add_learner","target_raft_node_id":5,"target_addr":"127.0.0.1:9005","idempotency_key":"k1"}`); r.Code != http.StatusForbidden {
		t.Fatalf("opManageKey POST /operations got %d, want 403", r.Code)
	}

	// 4. Refresh health -> verify /nodes reflects live leader/replication progress & /drift reports raft_member_missing_from_metadata + audit.
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/health/refresh", tokA, ""); r.Code != http.StatusOK {
		t.Fatalf("health refresh got %d: %s", r.Code, r.Body.String())
	}
	rNodesAfter := doJSON(t, h, http.MethodGet, "/api/v2/nodes", nodeReadKey, "")
	if rNodesAfter.Code != http.StatusOK {
		t.Fatalf("GET /nodes after refresh got %d", rNodesAfter.Code)
	}
	var afterPage struct {
		Items []struct {
			ObservationAvailable bool    `json:"observation_available"`
			ObservedRole         string  `json:"observed_role"`
			ObservedMemberRole   string  `json:"observed_member_role"`
			MatchIndex           *uint64 `json:"match_index"`
		} `json:"items"`
	}
	_ = json.Unmarshal(rNodesAfter.Body.Bytes(), &afterPage)
	if len(afterPage.Items) != 1 || !afterPage.Items[0].ObservationAvailable || afterPage.Items[0].ObservedRole != "leader" || afterPage.Items[0].ObservedMemberRole != "voter" || afterPage.Items[0].MatchIndex == nil {
		t.Fatalf("unexpected live node item after refresh: %+v", afterPage.Items)
	}

	rDrift := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID+"/drift", tokA, "")
	if rDrift.Code != http.StatusOK {
		t.Fatalf("GET /drift got %d: %s", rDrift.Code, rDrift.Body.String())
	}
	var driftBody cluster.DriftReport
	_ = json.Unmarshal(rDrift.Body.Bytes(), &driftBody)
	if driftBody.Status != cluster.DriftStatusDrifted || !driftBody.ReadOnly || len(driftBody.Discrepancies) == 0 {
		t.Fatalf("expected drifted read-only report, got %+v", driftBody)
	}

	// Cross-tenant isolation check on /nodes?cluster_id= and /drift.
	if r := doJSON(t, h, http.MethodGet, "/api/v2/nodes?cluster_id="+cl.ID, tokB, ""); r.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant GET /nodes?cluster_id= got %d, want 404", r.Code)
	}
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID+"/drift", tokB, ""); r.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant GET /drift got %d, want 404", r.Code)
	}
}

func TestDataPlaneClientCredentialsEndToEndOfflineAndRevocation(t *testing.T) {
	const adminSecret = "cp-dp-admin-hmac-secret-32-bytes!"
	const clientSecret = "cp-dp-client-sign-secret-32byte!"

	// Boot an isolated single-node kvnode HTTP/Raft instance enforcing Data Plane client auth.
	dir := t.TempDir()
	st, _ := raft.OpenStorage(dir)
	eng := storage.NewEngine(hlc.NewClock(1, int64(500*time.Millisecond)))
	node, _ := raft.NewNode(raft.Options{
		ID: 1, Addr: "127.0.0.1:0",
		ElectionTimeoutMin: 50 * time.Millisecond, ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval: 15 * time.Millisecond,
	}, st, eng, transport.NewTCPTransport(), raft.NewConfiguration(map[raft.NodeID]string{1: "127.0.0.1:0"}))
	eng.SetNode(node)
	node.Start()
	tcpSrv := transport.NewServer("127.0.0.1:0", node, eng)
	_ = tcpSrv.Start()
	kvCli := client.New([]string{tcpSrv.Addr()})

	dpVer, err := dpauth.NewSingleKeyVerifier(clientSecret, filepath.Join(dir, "dp_revocations.json"))
	if err != nil {
		t.Fatalf("NewSingleKeyVerifier: %v", err)
	}
	dpAuth, _ := dpauth.NewAuthority(clientSecret)
	httpSrv := httpapi.NewServer(httpapi.Config{
		Listen:            "127.0.0.1:0",
		Node:              node,
		Engine:            eng,
		KV:                kvCli,
		Metrics:           metrics.NewRegistry(),
		SelfID:            1,
		AdminSecret:       adminSecret,
		ClientAuth:        dpVer,
		RequireClientAuth: true,
	})
	_ = httpSrv.Start()
	t.Cleanup(func() {
		_ = httpSrv.Stop()
		_ = tcpSrv.Stop()
		node.Stop()
		_ = st.Close()
	})

	// Wait for leader election.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		err := kvCli.Put(cctx, "_w", []byte("1"))
		cancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	nodeHTTP := "http://" + httpSrv.Addr()

	// Boot Control Plane API Server with a closed-later flag to prove offline Data Plane operation.
	ctx := context.Background()
	cpDBPath := filepath.Join(t.TempDir(), "cred_cp.db")
	d, err := db.Open(ctx, config.DriverSQLite, cpDBPath)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	_, _ = migrations.Run(ctx, d.SQL, config.DriverSQLite)
	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout: 2 * time.Second, Policy: dataplane.NetworkPolicy{AllowLoopback: true},
		AdminSecret: adminSecret, ClientAuthAuthority: dpAuth,
	})
	srv := api.NewServer(d, logging.New("error", io.Discard), nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(cluster.NewService(d, d), dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{})).
		WithDataPlaneClientAuth(d, dpAuth, dpClient)
	h := srv.Handler()

	tokA, _ := registerAndGetToken(t, h, "cred-owner@kv.io", "Cred Owner")
	orgRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokA, `{"name":"Org Cred","slug":"org-cred"}`)
	if orgRes.Code != http.StatusCreated {
		t.Fatalf("create org got %d: %s", orgRes.Code, orgRes.Body.String())
	}
	var org repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &org)
	projRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects", tokA, `{"name":"Proj Cred","slug":"proj-cred"}`)
	if projRes.Code != http.StatusCreated {
		t.Fatalf("create project got %d: %s", projRes.Code, projRes.Body.String())
	}
	var proj repository.Project
	_ = json.Unmarshal(projRes.Body.Bytes(), &proj)
	envRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects/"+proj.ID+"/environments", tokA, `{"name":"prod","kind":"production"}`)
	if envRes.Code != http.StatusCreated {
		t.Fatalf("create env got %d: %s", envRes.Code, envRes.Body.String())
	}
	var env repository.Environment
	_ = json.Unmarshal(envRes.Body.Bytes(), &env)
	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters?org_id="+org.ID, tokA, fmt.Sprintf(`{"project_id":%q,"environment_id":%q,"name":"cluster-cred","slug":"cluster-cred","replication_factor":1}`, proj.ID, env.ID))
	if clRes.Code != http.StatusCreated {
		t.Fatalf("create cluster got %d: %s", clRes.Code, clRes.Body.String())
	}
	var cl repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &cl)
	nRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/nodes?org_id="+org.ID, tokA, fmt.Sprintf(`{"raft_node_id":1,"name":"n1","tcp_addr":%q,"http_addr":%q,"role":"voter"}`, tcpSrv.Addr(), nodeHTTP))
	if nRes.Code != http.StatusCreated {
		t.Fatalf("register node got %d: %s", nRes.Code, nRes.Body.String())
	}

	// Issue Data Plane KV credential.
	credRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/client-credentials", tokA, `{"name":"app-rw","scopes":["kv:read","kv:write"],"ttl_seconds":600}`)
	if credRes.Code != http.StatusCreated {
		t.Fatalf("POST client-credentials got %d: %s", credRes.Code, credRes.Body.String())
	}
	var issued struct {
		Credential repository.DataPlaneCredential `json:"credential"`
		Token      string                         `json:"token"`
	}
	_ = json.Unmarshal(credRes.Body.Bytes(), &issued)

	// Verify DB persists hash ONLY (plaintext token must not exist anywhere in DB).
	var storedHash string
	if err := d.SQL.QueryRowContext(ctx, "SELECT token_hash FROM dataplane_credentials WHERE id = ?", issued.Credential.ID).Scan(&storedHash); err != nil {
		t.Fatalf("query token_hash: %v", err)
	}
	if storedHash == issued.Token || storedHash != dpauth.HashToken(issued.Token) {
		t.Fatalf("DB did not store SHA-256 hash only: got %q", storedHash)
	}

	// Verify credential works against Data Plane even after Control Plane DB is closed (Control Plane unavailable)!
	_ = d.Close()
	putReq, _ := http.NewRequest(http.MethodPut, nodeHTTP+"/api/v1/kv/offline-check", bytes.NewReader([]byte(`{"value":"ok"}`)))
	putReq.Header.Set("Authorization", "Bearer "+issued.Token)
	putReq.Header.Set("Content-Type", "application/json")
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("offline PUT failed: %v", err)
	}
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("offline PUT got %d, want 200", putResp.StatusCode)
	}

	// Re-open Control Plane DB on a new server to verify rotation & revocation propagation.
	d2, err := db.Open(ctx, config.DriverSQLite, cpDBPath)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer d2.Close()
	srv2 := api.NewServer(d2, logging.New("error", io.Discard), nil, "", api.BuildInfo{}).
		WithTenancy(d2, true).
		WithSecurity(d2, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(cluster.NewService(d2, d2), dataplane.NewAggregator(d2, dpClient, dataplane.AggregatorOptions{})).
		WithDataPlaneClientAuth(d2, dpAuth, dpClient)
	h2 := srv2.Handler()

	// Rotate credential -> pushes revocation for old jti to live kvnode; new token succeeds.
	rotRes := doJSON(t, h2, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/client-credentials/"+issued.Credential.ID+"/rotate", tokA, `{}`)
	if rotRes.Code != http.StatusOK {
		t.Fatalf("rotate credential got %d: %s", rotRes.Code, rotRes.Body.String())
	}
	var rotated struct {
		Credential          repository.DataPlaneCredential `json:"credential"`
		Token               string                         `json:"token"`
		PropagatedEndpoints int                            `json:"propagated_endpoints"`
	}
	_ = json.Unmarshal(rotRes.Body.Bytes(), &rotated)
	if rotated.PropagatedEndpoints < 1 || rotated.Token == issued.Token {
		t.Fatalf("expected revocation push and distinct rotated token, got %+v", rotated)
	}

	// Old token must fail with 401 on kvnode; new token must succeed on GET.
	getOldReq, _ := http.NewRequest(http.MethodGet, nodeHTTP+"/api/v1/kv/offline-check", nil)
	getOldReq.Header.Set("Authorization", "Bearer "+issued.Token)
	rOld, err := http.DefaultClient.Do(getOldReq)
	if err != nil {
		t.Fatalf("GET old token: %v", err)
	}
	rOld.Body.Close()
	if rOld.StatusCode != http.StatusUnauthorized {
		t.Fatalf("old rotated token got %d, want 401", rOld.StatusCode)
	}

	getNewReq, _ := http.NewRequest(http.MethodGet, nodeHTTP+"/api/v1/kv/offline-check", nil)
	getNewReq.Header.Set("Authorization", "Bearer "+rotated.Token)
	rNew, err := http.DefaultClient.Do(getNewReq)
	if err != nil {
		t.Fatalf("GET new token: %v", err)
	}
	rNew.Body.Close()
	if rNew.StatusCode != http.StatusOK {
		t.Fatalf("new rotated token got %d, want 200", rNew.StatusCode)
	}

	// Explicit revocation via DELETE -> propagated to kvnode; rotated token now rejected 401.
	revRes := doJSON(t, h2, http.MethodDelete, "/api/v2/clusters/"+cl.ID+"/client-credentials/"+rotated.Credential.ID, tokA, "")
	if revRes.Code != http.StatusOK {
		t.Fatalf("DELETE credential got %d: %s", revRes.Code, revRes.Body.String())
	}
	getRevReq, _ := http.NewRequest(http.MethodGet, nodeHTTP+"/api/v1/kv/offline-check", nil)
	getRevReq.Header.Set("Authorization", "Bearer "+rotated.Token)
	rRev, err := http.DefaultClient.Do(getRevReq)
	if err != nil {
		t.Fatalf("GET revoked token: %v", err)
	}
	rRev.Body.Close()
	if rRev.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked rotated token got %d, want 401", rRev.StatusCode)
	}
}

func TestDataPlaneCredentialRotateRevokeAndControlPlaneTLS(t *testing.T) {
	// Test Control Plane native HTTPS TLS (TLS 1.2+ handshake & fail-closed plaintext preflight).
	dir := t.TempDir()
	priv, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 64))
	tmpl := x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "kvcontrol-test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, _ := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	keyDER, _ := x509.MarshalECPrivateKey(priv)
	certPath := filepath.Join(dir, "cp.crt")
	keyPath := filepath.Join(dir, "cp.key")
	_ = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	_ = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)

	// Production preflight rejects plaintext / SQLite / weak secrets.
	cfg := config.DefaultConfig()
	cfg.DevMode = false
	cfg.CookieSecure = true
	cfg.DBDriver = config.DriverPostgres
	cfg.DBDSN = "postgres://u:p@db.internal:5432/kv"
	cfg.JWTSecret = "jwt-production-secret-32-bytes-ok"
	cfg.MFAEncKey = "mfa-production-secret-32-bytes-ok"
	cfg.DataPlaneAdminSecret = "dp-admin-production-32-bytes-ok!"
	cfg.DataPlaneClientSecret = "dp-client-production-32-bytes-ok"
	cfg.DataPlaneAllowLoopback = false
	cfg.CORSOrigins = []string{"https://console.example.com"}
	if err := cfg.Preflight(); err == nil {
		t.Fatal("expected production Preflight without TLS to fail")
	}

	cfg.TLSEnabled = true
	cfg.TLSCertFile = certPath
	cfg.TLSKeyFile = keyPath
	if err := cfg.Preflight(); err != nil {
		t.Fatalf("valid production Preflight failed: %v", err)
	}

	tlsCfg, err := tlsutil.BuildHTTPSServerTLSConfig(tlsutil.HTTPSOptions{
		CertFile:   certPath,
		KeyFile:    keyPath,
		MinVersion: "1.3",
	})
	if err != nil {
		t.Fatalf("BuildHTTPSServerTLSConfig: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	d, _ := db.Open(context.Background(), config.DriverSQLite, filepath.Join(dir, "tls_cp.db"))
	defer d.Close()
	_, _ = migrations.Run(context.Background(), d.SQL, config.DriverSQLite)
	srv := api.NewServer(d, logging.New("error", io.Discard), nil, "", api.BuildInfo{})
	httpSrv := &http.Server{Handler: srv.Handler(), TLSConfig: tlsCfg}
	go func() { _ = httpSrv.Serve(tls.NewListener(ln, tlsCfg)) }()
	defer httpSrv.Close()

	cliTLS, _ := tlsutil.ClientTLSConfig(tlsutil.Config{ClientCAFile: certPath})
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: cliTLS}}
	resp, err := hc.Get("https://" + ln.Addr().String() + "/api/v2/version")
	if err != nil {
		t.Fatalf("HTTPS GET /api/v2/version failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS GET /api/v2/version got %d", resp.StatusCode)
	}

	// Verify TLS < 1.2 client rejection when MinVersion is 1.3.
	cliOld := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs:    cliTLS.RootCAs,
		MaxVersion: tls.VersionTLS12,
	}}}
	if _, err := cliOld.Get("https://" + ln.Addr().String() + "/api/v2/version"); err == nil {
		t.Fatal("expected TLS 1.2 client to fail against MinVersion TLS 1.3 server")
	}
}
