package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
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
	"kvstore/internal/hlc"
	"kvstore/internal/httpapi"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

type isolatedKVCluster struct {
	t         *testing.T
	secret    string
	nodes     map[raft.NodeID]*raft.Node
	engines   map[raft.NodeID]*storage.Engine
	storages  map[raft.NodeID]*raft.Storage
	tcpSrvs   map[raft.NodeID]*transport.Server
	httpSrvs  map[raft.NodeID]*httpapi.Server
	addrs     map[raft.NodeID]string
	httpBases map[raft.NodeID]string
	peerHTTP  map[uint64]string
}

func startIsolatedKVCluster(t *testing.T, count int, secret string) *isolatedKVCluster {
	t.Helper()
	c := &isolatedKVCluster{
		t:         t,
		secret:    secret,
		nodes:     make(map[raft.NodeID]*raft.Node),
		engines:   make(map[raft.NodeID]*storage.Engine),
		storages:  make(map[raft.NodeID]*raft.Storage),
		tcpSrvs:   make(map[raft.NodeID]*transport.Server),
		httpSrvs:  make(map[raft.NodeID]*httpapi.Server),
		addrs:     make(map[raft.NodeID]string),
		httpBases: make(map[raft.NodeID]string),
		peerHTTP:  make(map[uint64]string),
	}

	type prep struct {
		id      raft.NodeID
		st      *raft.Storage
		engine  *storage.Engine
		tcpAddr string
	}
	preps := make([]prep, 0, count)
	peers := make(map[raft.NodeID]string, count)
	for i := 1; i <= count; i++ {
		id := raft.NodeID(i)
		st, err := raft.OpenStorage(t.TempDir())
		if err != nil {
			t.Fatalf("OpenStorage %d: %v", i, err)
		}
		eng := storage.NewEngine(hlc.NewClock(uint64(i), int64(500*time.Millisecond)))
		tmp := transport.NewServer("127.0.0.1:0", nil, eng)
		if err := tmp.Start(); err != nil {
			t.Fatalf("reserve tcp port %d: %v", i, err)
		}
		addr := tmp.Addr()
		_ = tmp.Stop()

		peers[id] = addr
		c.addrs[id] = addr
		preps = append(preps, prep{id: id, st: st, engine: eng, tcpAddr: addr})
	}

	peerAddrs := make([]string, 0, len(peers))
	for _, a := range peers {
		peerAddrs = append(peerAddrs, a)
	}

	for _, p := range preps {
		tp := transport.NewTCPTransport()
		node, err := raft.NewNode(raft.Options{
			ID:                 p.id,
			Addr:               p.tcpAddr,
			ElectionTimeoutMin: 80 * time.Millisecond,
			ElectionTimeoutMax: 160 * time.Millisecond,
			HeartbeatInterval:  20 * time.Millisecond,
		}, p.st, p.engine, tp, raft.NewConfiguration(peers))
		if err != nil {
			t.Fatalf("NewNode %d: %v", p.id, err)
		}
		p.engine.SetNode(node)
		node.Start()

		reg := metrics.NewRegistry()
		tcpSrv := transport.NewServer(p.tcpAddr, node, p.engine).WithMetrics(reg)
		if err := tcpSrv.Start(); err != nil {
			t.Fatalf("tcpSrv.Start %d: %v", p.id, err)
		}
		httpSrv := httpapi.NewServer(httpapi.Config{
			Listen:      "127.0.0.1:0",
			Node:        node,
			Engine:      p.engine,
			KV:          client.New(peerAddrs),
			Metrics:     reg,
			SelfID:      uint64(p.id),
			PeerHTTP:    c.peerHTTP,
			AdminSecret: secret,
		})
		if err := httpSrv.Start(); err != nil {
			t.Fatalf("httpSrv.Start %d: %v", p.id, err)
		}

		c.nodes[p.id] = node
		c.engines[p.id] = p.engine
		c.storages[p.id] = p.st
		c.tcpSrvs[p.id] = tcpSrv
		c.httpSrvs[p.id] = httpSrv
		c.httpBases[p.id] = "http://" + httpSrv.Addr()
		c.peerHTTP[uint64(p.id)] = "http://" + httpSrv.Addr()
	}

	t.Cleanup(func() {
		for _, srv := range c.httpSrvs {
			_ = srv.Stop()
		}
		for _, srv := range c.tcpSrvs {
			_ = srv.Stop()
		}
		for _, n := range c.nodes {
			n.Stop()
		}
		for _, st := range c.storages {
			_ = st.Close()
		}
	})
	return c
}

func (c *isolatedKVCluster) startJoiningNode(id raft.NodeID) {
	c.t.Helper()
	st, err := raft.OpenStorage(c.t.TempDir())
	if err != nil {
		c.t.Fatalf("OpenStorage join %d: %v", id, err)
	}
	eng := storage.NewEngine(hlc.NewClock(uint64(id), int64(500*time.Millisecond)))
	tmp := transport.NewServer("127.0.0.1:0", nil, eng)
	if err := tmp.Start(); err != nil {
		c.t.Fatalf("reserve tcp port join %d: %v", id, err)
	}
	tcpAddr := tmp.Addr()
	_ = tmp.Stop()

	tp := transport.NewTCPTransport()
	node, err := raft.NewNode(raft.Options{
		ID:                 id,
		Addr:               tcpAddr,
		ElectionTimeoutMin: 80 * time.Millisecond,
		ElectionTimeoutMax: 160 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
	}, st, eng, tp, raft.NewConfiguration(map[raft.NodeID]string{}))
	if err != nil {
		c.t.Fatalf("NewNode join %d: %v", id, err)
	}
	eng.SetNode(node)
	node.Start()

	reg := metrics.NewRegistry()
	tcpSrv := transport.NewServer(tcpAddr, node, eng).WithMetrics(reg)
	if err := tcpSrv.Start(); err != nil {
		c.t.Fatalf("tcpSrv.Start join %d: %v", id, err)
	}
	httpSrv := httpapi.NewServer(httpapi.Config{
		Listen:      "127.0.0.1:0",
		Node:        node,
		Engine:      eng,
		Metrics:     reg,
		SelfID:      uint64(id),
		PeerHTTP:    c.peerHTTP,
		AdminSecret: c.secret,
	})
	if err := httpSrv.Start(); err != nil {
		c.t.Fatalf("httpSrv.Start join %d: %v", id, err)
	}

	c.nodes[id] = node
	c.engines[id] = eng
	c.storages[id] = st
	c.tcpSrvs[id] = tcpSrv
	c.httpSrvs[id] = httpSrv
	c.addrs[id] = tcpAddr
	c.httpBases[id] = "http://" + httpSrv.Addr()
	c.peerHTTP[uint64(id)] = "http://" + httpSrv.Addr()
}

func (c *isolatedKVCluster) waitLeader(timeout time.Duration) raft.NodeID {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, n := range c.nodes {
			if st := n.StatusSnapshot(); st.Role == raft.Leader {
				return id
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for Raft leader")
	return 0
}

func newOperationsAPITestServer(t *testing.T, adminSecret string, opts cluster.OperationCoordinatorOptions) (http.Handler, *db.DB, *cluster.OperationCoordinator, *bytes.Buffer) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "ops_api.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	var logBuf bytes.Buffer
	logger := logging.New("info", &logBuf)

	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout:     3 * time.Second,
		Policy:      dataplane.NetworkPolicy{AllowLoopback: true},
		AdminSecret: adminSecret,
	})
	dpAgg := dataplane.NewAggregator(d, dpClient, dataplane.AggregatorOptions{
		PollInterval: time.Second,
		StaleAfter:   5 * time.Second,
		WorkerLimit:  4,
	})
	clSvc := cluster.NewService(d, nil)
	if opts.Logger == nil {
		opts.Logger = logger
	}
	if opts.LeaseTTL == 0 {
		opts.LeaseTTL = 5 * time.Second
	}
	if opts.DefaultTimeout == 0 {
		opts.DefaultTimeout = 15 * time.Second
	}
	if opts.CatchupTimeout == 0 {
		opts.CatchupTimeout = 8 * time.Second
	}
	if opts.VerifyTimeout == 0 {
		opts.VerifyTimeout = 8 * time.Second
	}
	opCoord := cluster.NewOperationCoordinator(d, d, d, &dataplane.ClusterAdminAdapter{Client: dpClient}, opts)
	t.Cleanup(opCoord.Stop)

	srv := api.NewServer(d, logger, nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false).
		WithClusters(clSvc, dpAgg).
		WithOperations(opCoord)
	return srv.Handler(), d, opCoord, &logBuf
}

func waitForOperationTerminal(t *testing.T, h http.Handler, token, clusterID, opID string, timeout time.Duration) repository.ClusterOperation {
	t.Helper()
	deadline := time.Now().Add(timeout)
	time.Sleep(100 * time.Millisecond)
	for time.Now().Before(deadline) {
		res := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+clusterID+"/operations/"+opID, token, "")
		if res.Code == http.StatusTooManyRequests {
			time.Sleep(300 * time.Millisecond)
			continue
		}
		if res.Code != http.StatusOK {
			t.Fatalf("GET operation returned %d: %s", res.Code, res.Body.String())
		}
		var op repository.ClusterOperation
		if err := json.Unmarshal(res.Body.Bytes(), &op); err != nil {
			t.Fatalf("unmarshal operation: %v", err)
		}
		if op.State.IsTerminal() {
			return op
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("operation %s did not reach terminal state within %s", opID, timeout)
	return repository.ClusterOperation{}
}

func TestOperationsAPI_EndToEndLifecycleSecurityAndReconciliation(t *testing.T) {
	const adminSecret = "super-secret-dp-admin-key-must-never-leak-in-logs-or-db"
	kv := startIsolatedKVCluster(t, 3, adminSecret)
	leaderID := kv.waitLeader(5 * time.Second)
	kv.startJoiningNode(4)

	h, d, opCoord, logBuf := newOperationsAPITestServer(t, adminSecret, cluster.OperationCoordinatorOptions{})
	ctx := context.Background()

	// Unauthenticated rejection (401)
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/cls-x/operations", "", `{"op_type":"add_learner"}`); r.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /operations got %d, want 401", r.Code)
	}
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters/cls-x/operations", "", ""); r.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /operations got %d, want 401", r.Code)
	}

	// Setup Org A (owner + read_only) and Org B (cross-tenant attacker).
	tokA, _ := registerAndGetToken(t, h, "ops-owner-a@kv.io", "Ops Owner A")
	tokB, _ := registerAndGetToken(t, h, "ops-owner-b@kv.io", "Ops Owner B")

	orgARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokA, `{"name":"Ops Org A","slug":"ops-org-a"}`)
	var orgA repository.Organization
	_ = json.Unmarshal(orgARes.Body.Bytes(), &orgA)
	orgBRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tokB, `{"name":"Ops Org B","slug":"ops-org-b"}`)
	var orgB repository.Organization
	_ = json.Unmarshal(orgBRes.Body.Bytes(), &orgB)

	projARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects", tokA, `{"name":"Ops Proj","slug":"ops-proj"}`)
	var projA repository.Project
	_ = json.Unmarshal(projARes.Body.Bytes(), &projA)
	envARes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/projects/"+projA.ID+"/environments", tokA, `{"name":"prod","kind":"production"}`)
	var envA repository.Environment
	_ = json.Unmarshal(envARes.Body.Bytes(), &envA)

	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tokA, fmt.Sprintf(
		`{"project_id":%q,"environment_id":%q,"name":"Live Cluster","slug":"live-cls","replication_factor":3,"desired_state":"running"}`,
		projA.ID, envA.ID,
	))
	if clRes.Code != http.StatusCreated {
		t.Fatalf("register cluster failed: %d %s", clRes.Code, clRes.Body.String())
	}
	var cl repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &cl)

	// Register initial 3 nodes.
	for id := raft.NodeID(1); id <= 3; id++ {
		nodeRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/nodes", tokA, fmt.Sprintf(
			`{"name":"node-%d","raft_node_id":%d,"tcp_addr":%q,"http_addr":%q,"role":"voter"}`,
			id, id, kv.addrs[id], kv.httpBases[id],
		))
		if nodeRes.Code != http.StatusCreated {
			t.Fatalf("register node %d failed: %d %s", id, nodeRes.Code, nodeRes.Body.String())
		}
	}

	// ReadOnly user cannot submit, reconcile, or cancel operations (403).
	_, uidRO := registerAndGetToken(t, h, "ops-ro@kv.io", "Ops RO")
	if _, err := d.UpsertOrgMembership(ctx, orgA.ID, uidRO, rbac.RoleReadOnly); err != nil {
		t.Fatalf("UpsertOrgMembership: %v", err)
	}
	loginRO := doJSON(t, h, http.MethodPost, "/api/v2/auth/login", "", `{"email":"ops-ro@kv.io","password":"StrongPass123"}`)
	var roAuth struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.Unmarshal(loginRO.Body.Bytes(), &roAuth)
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", roAuth.AccessToken, `{"op_type":"add_learner","target_raft_node_id":4,"idempotency_key":"ro-deny"}`); r.Code != http.StatusForbidden {
		t.Fatalf("ReadOnly POST /operations got %d, want 403", r.Code)
	}
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations/op_missing/reconcile", roAuth.AccessToken, ""); r.Code != http.StatusForbidden {
		t.Fatalf("ReadOnly POST /reconcile got %d, want 403", r.Code)
	}
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations/op_missing/cancel", roAuth.AccessToken, ""); r.Code != http.StatusForbidden {
		t.Fatalf("ReadOnly POST /cancel got %d, want 403", r.Code)
	}

	// API key with cluster:scale only cannot run drain_member (requires node:drain too).
	keyRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+orgA.ID+"/api-keys", tokA, fmt.Sprintf(`{"name":"scale-only","scopes":[%q,%q]}`, rbac.PermClusterRead, rbac.PermClusterScale))
	if keyRes.Code != http.StatusCreated {
		t.Fatalf("create api key got %d: %s", keyRes.Code, keyRes.Body.String())
	}
	var keyBody struct {
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(keyRes.Body.Bytes(), &keyBody)
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", keyBody.Secret, `{"op_type":"drain_member","target_raft_node_id":1,"idempotency_key":"drain-denied"}`); r.Code != http.StatusForbidden {
		t.Fatalf("scale-only API key drain_member got %d, want 403", r.Code)
	}

	// Malformed payload / identifier checks (400).
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tokA, `{"op_type":"add_learner","unknown_field":1}`); r.Code != http.StatusBadRequest {
		t.Fatalf("unknown JSON field got %d, want 400", r.Code)
	}
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID+"/operations?state=bogus", tokA, ""); r.Code != http.StatusBadRequest {
		t.Fatalf("invalid state query filter got %d, want 400", r.Code)
	}

	// 1. Add learner (node 4) via POST /api/v2/clusters/{id}/operations -> 202 Accepted.
	addBody := fmt.Sprintf(`{"op_type":"add_learner","target_raft_node_id":4,"target_addr":%q,"idempotency_key":"add-learner-4"}`, kv.addrs[4])
	addRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tokA, addBody)
	if addRes.Code != http.StatusAccepted {
		t.Fatalf("POST add_learner got %d, want 202: %s", addRes.Code, addRes.Body.String())
	}
	var addOp repository.ClusterOperation
	_ = json.Unmarshal(addRes.Body.Bytes(), &addOp)

	// Cross-tenant isolation check (Org B cannot read, list, reconcile, or cancel Org A operation).
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID+"/operations", tokB, ""); r.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant GET list got %d, want 404 (orgB=%s)", r.Code, orgB.ID)
	}
	if r := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID+"/operations/"+addOp.ID, tokB, ""); r.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant GET op got %d, want 404", r.Code)
	}
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations/"+addOp.ID+"/reconcile", tokB, ""); r.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant POST reconcile got %d, want 404", r.Code)
	}
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations/"+addOp.ID+"/cancel", tokB, ""); r.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant POST cancel got %d, want 404", r.Code)
	}

	// Idempotent replay returns 200 OK with same ID; mismatched payload with same key returns 409 Conflict.
	replayRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tokA, addBody)
	if replayRes.Code != http.StatusOK {
		t.Fatalf("idempotent replay got %d, want 200: %s", replayRes.Code, replayRes.Body.String())
	}
	var replayOp repository.ClusterOperation
	_ = json.Unmarshal(replayRes.Body.Bytes(), &replayOp)
	if replayOp.ID != addOp.ID {
		t.Fatalf("idempotent replay returned %s, want %s", replayOp.ID, addOp.ID)
	}
	conflictKeyRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tokA, `{"op_type":"promote_learner","target_raft_node_id":4,"idempotency_key":"add-learner-4"}`)
	if conflictKeyRes.Code != http.StatusConflict {
		t.Fatalf("idempotency key payload mismatch got %d, want 409: %s", conflictKeyRes.Code, conflictKeyRes.Body.String())
	}

	addDone := waitForOperationTerminal(t, h, tokA, cl.ID, addOp.ID, 10*time.Second)
	if addDone.State != repository.OpStateCompleted {
		t.Fatalf("add_learner final state = %s (code=%s msg=%s reason=%s)", addDone.State, addDone.FailureCode, addDone.FailureMessage, addDone.ReconcileReason)
	}
	leaderStatus := kv.nodes[leaderID].StatusSnapshot()
	if !leaderStatus.Config.IsLearner(4) || leaderStatus.Config.IsVoter(4) {
		t.Fatalf("after add_learner, expected node 4 as learner only, got %+v", leaderStatus.Config)
	}

	// Cancel on terminal operation must be rejected (409).
	if r := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations/"+addOp.ID+"/cancel", tokA, ""); r.Code != http.StatusConflict {
		t.Fatalf("cancel completed op got %d, want 409", r.Code)
	}

	// Register node 4 in Control Plane metadata (with its HTTP endpoint so leader drain/peer calls know it too).
	node4Res := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/nodes", tokA, fmt.Sprintf(
		`{"name":"node-4","raft_node_id":4,"tcp_addr":%q,"http_addr":%q,"role":"learner"}`,
		kv.addrs[4], kv.httpBases[4],
	))
	if node4Res.Code != http.StatusCreated {
		t.Fatalf("register node 4 failed: %d %s", node4Res.Code, node4Res.Body.String())
	}

	// 2. Promote learner node 4 -> voter.
	promRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tokA, `{"op_type":"promote_learner","target_raft_node_id":4,"idempotency_key":"promote-4"}`)
	if promRes.Code != http.StatusAccepted {
		t.Fatalf("POST promote_learner got %d: %s", promRes.Code, promRes.Body.String())
	}
	var promOp repository.ClusterOperation
	_ = json.Unmarshal(promRes.Body.Bytes(), &promOp)
	promDone := waitForOperationTerminal(t, h, tokA, cl.ID, promOp.ID, 10*time.Second)
	if promDone.State != repository.OpStateCompleted {
		t.Fatalf("promote_learner final state = %s (code=%s msg=%s reason=%s)", promDone.State, promDone.FailureCode, promDone.FailureMessage, promDone.ReconcileReason)
	}
	leaderStatus = kv.nodes[leaderID].StatusSnapshot()
	if !leaderStatus.Config.IsVoter(4) || leaderStatus.Config.IsLearner(4) || leaderStatus.Config.Joint {
		t.Fatalf("after promote_learner, expected node 4 as voter only, got %+v", leaderStatus.Config)
	}

	// 3. Transfer leadership to node 4.
	trRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tokA, `{"op_type":"transfer_leadership","target_raft_node_id":4,"idempotency_key":"transfer-4"}`)
	if trRes.Code != http.StatusAccepted {
		t.Fatalf("POST transfer_leadership got %d: %s", trRes.Code, trRes.Body.String())
	}
	var trOp repository.ClusterOperation
	_ = json.Unmarshal(trRes.Body.Bytes(), &trOp)
	trDone := waitForOperationTerminal(t, h, tokA, cl.ID, trOp.ID, 10*time.Second)
	if trDone.State != repository.OpStateCompleted {
		t.Fatalf("transfer_leadership final state = %s (code=%s msg=%s reason=%s)", trDone.State, trDone.FailureCode, trDone.FailureMessage, trDone.ReconcileReason)
	}
	if newLeader := kv.waitLeader(5 * time.Second); newLeader != 4 {
		t.Fatalf("expected leader node 4 after transfer, got %d", newLeader)
	}

	// 4. Drain leader node 4 (transfers leadership away and removes node 4 via verified new leader).
	drRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tokA, `{"op_type":"drain_member","target_raft_node_id":4,"idempotency_key":"drain-4"}`)
	if drRes.Code != http.StatusAccepted {
		t.Fatalf("POST drain_member got %d: %s", drRes.Code, drRes.Body.String())
	}
	var drOp repository.ClusterOperation
	_ = json.Unmarshal(drRes.Body.Bytes(), &drOp)
	drDone := waitForOperationTerminal(t, h, tokA, cl.ID, drOp.ID, 12*time.Second)
	if drDone.State != repository.OpStateCompleted {
		t.Fatalf("drain_member final state = %s (code=%s msg=%s reason=%s)", drDone.State, drDone.FailureCode, drDone.FailureMessage, drDone.ReconcileReason)
	}
	finalLeader := kv.waitLeader(5 * time.Second)
	if finalLeader == 4 {
		t.Fatalf("node 4 should no longer be leader after drain")
	}
	finalSnap := kv.nodes[finalLeader].StatusSnapshot()
	if finalSnap.Config.IsVoter(4) || finalSnap.Config.IsLearner(4) || finalSnap.Config.Joint {
		t.Fatalf("expected node 4 completely removed after drain, got %+v", finalSnap.Config)
	}

	// 5. Re-run reconciliation repeatedly via POST /reconcile -> stays terminal completed safely.
	recRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations/"+drOp.ID+"/reconcile", tokA, "")
	if recRes.Code != http.StatusOK {
		t.Fatalf("POST reconcile got %d: %s", recRes.Code, recRes.Body.String())
	}
	var recOp repository.ClusterOperation
	_ = json.Unmarshal(recRes.Body.Bytes(), &recOp)
	if recOp.State != repository.OpStateCompleted {
		t.Fatalf("expected repeated reconcile state completed, got %s", recOp.State)
	}

	// 6. Verify operation list and ?state=completed filter.
	listRes := doJSON(t, h, http.MethodGet, "/api/v2/clusters/"+cl.ID+"/operations?state=completed&limit=10", tokA, "")
	if listRes.Code != http.StatusOK {
		t.Fatalf("GET operations list got %d: %s", listRes.Code, listRes.Body.String())
	}
	var page repository.Page[repository.ClusterOperation]
	_ = json.Unmarshal(listRes.Body.Bytes(), &page)
	if page.Total != 4 {
		t.Fatalf("expected 4 completed operations, got %d (%+v)", page.Total, page.Items)
	}

	// 7. Create a pre-crash pending_reconciliation remove_member record for absent node 4 directly
	//    and invoke RecoverIncompleteOperations to verify startup reconciliation completes it cleanly.
	recTargetOp, _, err := d.CreateOrGetClusterOperation(ctx, orgA.ID, cl.ID, repository.CreateClusterOperationInput{
		TargetRaftNodeID: 4,
		OpType:           repository.OpRemoveMember,
		RequestedJSON:    `{"op_type":"remove_member","target_raft_node_id":4}`,
		RequestHash:      strings.Repeat("a", 64),
		IdempotencyKey:   "recover-absent-4",
		IdempotencyTTL:   time.Hour,
		DeadlineAt:       time.Now().UTC().Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("seed operation: %v", err)
	}
	if _, err := d.TransitionClusterOperation(ctx, orgA.ID, cl.ID, recTargetOp.ID, repository.OperationTransition{
		NextState: repository.OpStatePendingReconciliation,
	}); err != nil {
		t.Fatalf("transition seeded op: %v", err)
	}
	if processed, err := opCoord.RecoverIncompleteOperations(ctx); err != nil || processed != 1 {
		t.Fatalf("RecoverIncompleteOperations = (%d, %v), want (1, nil)", processed, err)
	}
	recovered, err := d.GetClusterOperation(ctx, orgA.ID, cl.ID, recTargetOp.ID)
	if err != nil || recovered.State != repository.OpStateCompleted {
		t.Fatalf("expected recovered op completed, got %+v err=%v", recovered, err)
	}

	// 8. Verify AdminSecret never appears in logs, API responses, or stored operation records.
	if strings.Contains(logBuf.String(), adminSecret) {
		t.Fatalf("admin secret leaked in logs!")
	}
	allOps, _ := d.ListClusterOperations(ctx, orgA.ID, cl.ID, repository.OperationFilter{}, repository.ListOptions{Limit: 100})
	rawOps, _ := json.Marshal(allOps)
	if strings.Contains(string(rawOps), adminSecret) {
		t.Fatalf("admin secret leaked in operation records!")
	}
}

func TestOperationsAPI_DisableAsyncCancelAndClusterLockConflict(t *testing.T) {
	h, _, _, _ := newOperationsAPITestServer(t, "secret-async", cluster.OperationCoordinatorOptions{
		DisableAsyncStart: true,
	})
	tok, _ := registerAndGetToken(t, h, "async-owner@kv.io", "Async Owner")
	orgRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", tok, `{"name":"Async Org","slug":"async-org"}`)
	var org repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &org)
	projRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects", tok, `{"name":"P","slug":"p-async"}`)
	var proj repository.Project
	_ = json.Unmarshal(projRes.Body.Bytes(), &proj)
	envRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects/"+proj.ID+"/environments", tok, `{"name":"dev","kind":"development"}`)
	var env repository.Environment
	_ = json.Unmarshal(envRes.Body.Bytes(), &env)
	clRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters", tok, fmt.Sprintf(`{"project_id":%q,"environment_id":%q,"name":"C","slug":"c-async"}`, proj.ID, env.ID))
	var cl repository.Cluster
	_ = json.Unmarshal(clRes.Body.Bytes(), &cl)

	op1Res := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tok, `{"op_type":"add_learner","target_raft_node_id":4,"target_addr":"127.0.0.1:9004","idempotency_key":"op-1"}`)
	if op1Res.Code != http.StatusAccepted {
		t.Fatalf("op1 got %d: %s", op1Res.Code, op1Res.Body.String())
	}
	var op1 repository.ClusterOperation
	_ = json.Unmarshal(op1Res.Body.Bytes(), &op1)

	// Conflicting concurrent operation on the same cluster while op1 is active returns 409 Conflict.
	op2Res := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tok, `{"op_type":"remove_member","target_raft_node_id":2,"idempotency_key":"op-2"}`)
	if op2Res.Code != http.StatusConflict || (!strings.Contains(op2Res.Body.String(), "cluster_locked") && !strings.Contains(op2Res.Body.String(), "unresolved operation")) {
		t.Fatalf("conflicting op2 expected 409 conflict/cluster_locked, got %d: %s", op2Res.Code, op2Res.Body.String())
	}

	// Cancel op1 while still accepted -> 200 cancelled, freeing cluster for op2!
	cancelRes := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations/"+op1.ID+"/cancel", tok, "")
	if cancelRes.Code != http.StatusOK {
		t.Fatalf("cancel op1 got %d: %s", cancelRes.Code, cancelRes.Body.String())
	}
	var cancelled repository.ClusterOperation
	_ = json.Unmarshal(cancelRes.Body.Bytes(), &cancelled)
	if cancelled.State != repository.OpStateCancelled {
		t.Fatalf("expected cancelled state, got %s", cancelled.State)
	}

	// Now op2 can be submitted.
	op2Retry := doJSON(t, h, http.MethodPost, "/api/v2/clusters/"+cl.ID+"/operations", tok, `{"op_type":"remove_member","target_raft_node_id":2,"idempotency_key":"op-2"}`)
	if op2Retry.Code != http.StatusAccepted {
		t.Fatalf("op2 after cancel got %d: %s", op2Retry.Code, op2Retry.Body.String())
	}
}
