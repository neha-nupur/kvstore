package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"kvstore/internal/client"
	"kvstore/internal/hlc"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

type multiNodeHarness struct {
	t         *testing.T
	secret    string
	nodes     map[raft.NodeID]*raft.Node
	engines   map[raft.NodeID]*storage.Engine
	storages  map[raft.NodeID]*raft.Storage
	tcpSrvs   map[raft.NodeID]*transport.Server
	httpSrvs  map[raft.NodeID]*Server
	addrs     map[raft.NodeID]string
	httpBases map[raft.NodeID]string
}

func newMultiNodeHarness(t *testing.T, count int, secret string) *multiNodeHarness {
	t.Helper()
	h := &multiNodeHarness{
		t:         t,
		secret:    secret,
		nodes:     make(map[raft.NodeID]*raft.Node),
		engines:   make(map[raft.NodeID]*storage.Engine),
		storages:  make(map[raft.NodeID]*raft.Storage),
		tcpSrvs:   make(map[raft.NodeID]*transport.Server),
		httpSrvs:  make(map[raft.NodeID]*Server),
		addrs:     make(map[raft.NodeID]string),
		httpBases: make(map[raft.NodeID]string),
	}

	// Pre-bind TCP listeners? transport.NewServer binds on Start(), so we can
	// start dummy listeners to reserve ports or use 2-phase setup: actually
	// let's start each node's transport server after finding free ports, or
	// reserve ports first and close right before Start(). Even cleaner:
	// transport.NewServer takes an addr; let's allocate ephemeral ports via
	// net.Listen/Close? No, transport.NewTCPTransport dials peers[id] from
	// initialConfig. Let's allocate free ports cleanly.
	type nodePrep struct {
		id      raft.NodeID
		dir     string
		st      *raft.Storage
		engine  *storage.Engine
		tcpAddr string
	}
	preps := make([]nodePrep, 0, count)
	peers := make(map[raft.NodeID]string, count)
	for i := 1; i <= count; i++ {
		id := raft.NodeID(i)
		dir := t.TempDir()
		st, err := raft.OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage %d: %v", i, err)
		}
		clock := hlc.NewClock(uint64(i), int64(500*time.Millisecond))
		eng := storage.NewEngine(clock)
		srv := transport.NewServer("127.0.0.1:0", nil, eng)
		if err := srv.Start(); err != nil {
			t.Fatalf("temp tcp start %d: %v", i, err)
		}
		addr := srv.Addr()
		_ = srv.Stop()

		peers[id] = addr
		h.addrs[id] = addr
		preps = append(preps, nodePrep{id: id, dir: dir, st: st, engine: eng, tcpAddr: addr})
	}

	peerAddrs := make([]string, 0, len(peers))
	for _, a := range peers {
		peerAddrs = append(peerAddrs, a)
	}

	for _, p := range preps {
		tp := transport.NewTCPTransport()
		opts := raft.Options{
			ID:                 p.id,
			Addr:               p.tcpAddr,
			ElectionTimeoutMin: 80 * time.Millisecond,
			ElectionTimeoutMax: 160 * time.Millisecond,
			HeartbeatInterval:  20 * time.Millisecond,
		}
		cfg := raft.NewConfiguration(peers)
		node, err := raft.NewNode(opts, p.st, p.engine, tp, cfg)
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
		kv := client.New(peerAddrs)
		httpSrv := NewServer(Config{
			Listen:      "127.0.0.1:0",
			Node:        node,
			Engine:      p.engine,
			KV:          kv,
			Metrics:     reg,
			SelfID:      uint64(p.id),
			AdminSecret: secret,
		})
		if err := httpSrv.Start(); err != nil {
			t.Fatalf("httpSrv.Start %d: %v", p.id, err)
		}

		h.nodes[p.id] = node
		h.engines[p.id] = p.engine
		h.storages[p.id] = p.st
		h.tcpSrvs[p.id] = tcpSrv
		h.httpSrvs[p.id] = httpSrv
		h.httpBases[p.id] = "http://" + httpSrv.Addr()
	}

	return h
}

func (h *multiNodeHarness) startJoinNode(id raft.NodeID) {
	h.t.Helper()
	dir := h.t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		h.t.Fatalf("OpenStorage join %d: %v", id, err)
	}
	clock := hlc.NewClock(uint64(id), int64(500*time.Millisecond))
	eng := storage.NewEngine(clock)
	tmpSrv := transport.NewServer("127.0.0.1:0", nil, eng)
	if err := tmpSrv.Start(); err != nil {
		h.t.Fatalf("temp tcp start join %d: %v", id, err)
	}
	tcpAddr := tmpSrv.Addr()
	_ = tmpSrv.Stop()

	tp := transport.NewTCPTransport()
	opts := raft.Options{
		ID:                 id,
		Addr:               tcpAddr,
		ElectionTimeoutMin: 80 * time.Millisecond,
		ElectionTimeoutMax: 160 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
	}
	// Safe join mode: empty initial voters configuration.
	cfg := raft.NewConfiguration(map[raft.NodeID]string{})
	node, err := raft.NewNode(opts, st, eng, tp, cfg)
	if err != nil {
		h.t.Fatalf("NewNode join %d: %v", id, err)
	}
	eng.SetNode(node)
	node.Start()

	reg := metrics.NewRegistry()
	tcpSrv := transport.NewServer(tcpAddr, node, eng).WithMetrics(reg)
	if err := tcpSrv.Start(); err != nil {
		h.t.Fatalf("tcpSrv.Start join %d: %v", id, err)
	}
	kv := client.New([]string{tcpAddr})
	httpSrv := NewServer(Config{
		Listen:      "127.0.0.1:0",
		Node:        node,
		Engine:      eng,
		KV:          kv,
		Metrics:     reg,
		SelfID:      uint64(id),
		AdminSecret: h.secret,
	})
	if err := httpSrv.Start(); err != nil {
		h.t.Fatalf("httpSrv.Start join %d: %v", id, err)
	}

	h.nodes[id] = node
	h.engines[id] = eng
	h.storages[id] = st
	h.tcpSrvs[id] = tcpSrv
	h.httpSrvs[id] = httpSrv
	h.addrs[id] = tcpAddr
	h.httpBases[id] = "http://" + httpSrv.Addr()
}

func (h *multiNodeHarness) shutdown() {
	for _, srv := range h.httpSrvs {
		_ = srv.Stop()
	}
	for _, srv := range h.tcpSrvs {
		_ = srv.Stop()
	}
	for _, n := range h.nodes {
		n.Stop()
	}
	for _, st := range h.storages {
		_ = st.Close()
	}
}

func (h *multiNodeHarness) waitLeader(timeout time.Duration) raft.NodeID {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, n := range h.nodes {
			if n.IsLeader() {
				return id
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	h.t.Fatal("no leader elected in multiNodeHarness")
	return 0
}

func doSignedAdmin(t *testing.T, base, secret, method, path, body string, now time.Time, nonce string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, base+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if err := SignAdminRequest(req, secret, []byte(body), now, nonce); err != nil {
		t.Fatalf("SignAdminRequest: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}

func TestAdminAuthEnforcement(t *testing.T) {
	tc := bootTestCluster(t, true)
	defer tc.shutdown()

	// 1. Missing credentials -> 401 (both cluster admin and ai/transfer).
	for _, path := range []string{"/api/v1/cluster/members/learners", "/api/v1/ai/transfer"} {
		resp, body := tc.do(t, http.MethodPost, path, `{"node_id":2,"addr":"127.0.0.1:9999"}`)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s missing creds: status=%d body=%s, want 401", path, resp.StatusCode, body)
		}
		if strings.Contains(string(body), "test-admin-secret") {
			t.Fatalf("secret leaked in error response: %s", body)
		}
	}

	// 2. Invalid signature -> 401.
	resp, body := doSignedAdmin(t, tc.base, "wrong-secret", http.MethodPost, "/api/v1/cluster/members/learners", `{"node_id":2,"addr":"127.0.0.1:9999"}`, time.Now(), "n1")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid sig: status=%d body=%s, want 401", resp.StatusCode, body)
	}
	if strings.Contains(string(body), "wrong-secret") || strings.Contains(string(body), "test-admin-secret") {
		t.Fatalf("secret leaked in invalid sig response: %s", body)
	}

	// 3. Expired timestamp -> 401.
	resp, body = doSignedAdmin(t, tc.base, "test-admin-secret", http.MethodPost, "/api/v1/cluster/members/learners", `{"node_id":2,"addr":"127.0.0.1:9999"}`, time.Now().Add(-5*time.Minute), "n2")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expired timestamp: status=%d body=%s, want 401", resp.StatusCode, body)
	}

	// 4. Tampered body -> 401.
	req, _ := http.NewRequest(http.MethodPost, tc.base+"/api/v1/cluster/members/learners", strings.NewReader(`{"node_id":99,"addr":"127.0.0.1:9999"}`))
	_ = SignAdminRequest(req, "test-admin-secret", []byte(`{"node_id":2,"addr":"127.0.0.1:9999"}`), time.Now(), "n3")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("tampered body req: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("tampered body: status=%d, want 401", resp.StatusCode)
	}

	// 5. Replay nonce -> second request rejected with 401.
	resp1, _ := doSignedAdmin(t, tc.base, "test-admin-secret", http.MethodPost, "/api/v1/cluster/leadership/transfer", `{"target":1}`, time.Now(), "replay-nonce")
	if resp1.StatusCode == http.StatusUnauthorized {
		t.Fatalf("first valid signed request was unexpectedly rejected with 401")
	}
	resp2, _ := doSignedAdmin(t, tc.base, "test-admin-secret", http.MethodPost, "/api/v1/cluster/leadership/transfer", `{"target":1}`, time.Now(), "replay-nonce")
	if resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("replayed nonce: status=%d, want 401", resp2.StatusCode)
	}

	// 6. Query parameter credentials rejected -> 401.
	resp, _ = tc.do(t, http.MethodPost, "/api/v1/cluster/leadership/transfer?signature=abc", `{"target":1}`)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("query param creds: status=%d, want 401", resp.StatusCode)
	}

	// 7. Non-loopback plain HTTP rejected -> 403.
	rec := httptest.NewRecorder()
	nonLoopReq := httptest.NewRequest(http.MethodPost, "/api/v1/cluster/leadership/transfer", strings.NewReader(`{"target":1}`))
	nonLoopReq.RemoteAddr = "203.0.113.10:54321"
	_ = SignAdminRequest(nonLoopReq, "test-admin-secret", []byte(`{"target":1}`), time.Now(), "n-remote")
	tc.httpSrv.requireAdminAuth(tc.httpSrv.handleClusterAdmin)(rec, nonLoopReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-loopback HTTP: status=%d body=%s, want 403", rec.Code, rec.Body.String())
	}

	// 8. Unconfigured admin secret fails closed -> 503.
	unconfiguredSrv := NewServer(Config{
		Listen: "127.0.0.1:0",
		Node:   tc.node,
		Engine: tc.engine,
		KV:     tc.kv,
		SelfID: 1,
	})
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/cluster/leadership/transfer", strings.NewReader(`{"target":1}`))
	unconfiguredSrv.requireAdminAuth(unconfiguredSrv.handleClusterAdmin)(rec2, req2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured secret: status=%d body=%s, want 503", rec2.Code, rec2.Body.String())
	}
}

func TestStructuredStatusMembership(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	resp, body := tc.get(t, "/api/v1/status")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	var st nodeStatusJSON
	if err := json.Unmarshal(body, &st); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if st.Config == "" {
		t.Fatal("legacy config string field missing")
	}
	if st.Membership == nil {
		t.Fatal("structured membership field missing")
	}
	if len(st.Membership.Voters) != 1 || st.Membership.Voters[0].NodeID != 1 || st.Membership.Voters[0].Role != "voter" {
		t.Fatalf("unexpected voters: %+v", st.Membership.Voters)
	}
	if st.Membership.Joint {
		t.Fatal("expected Joint=false")
	}
}

func TestClusterAdminLifecycleAddPromoteTransferDrainRemove(t *testing.T) {
	const secret = "cluster-lifecycle-secret"
	h := newMultiNodeHarness(t, 3, secret)
	defer h.shutdown()

	leaderID := h.waitLeader(4 * time.Second)
	leaderBase := h.httpBases[leaderID]

	// Write a key before scaling so learner must catch up via Raft.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := client.New([]string{h.addrs[leaderID]}).Put(ctx, "scale-key", []byte("before-join"))
	cancel()
	if err != nil {
		t.Fatalf("initial Put: %v", err)
	}

	// Start node 4 in safe join mode (empty initial voter set).
	h.startJoinNode(4)
	time.Sleep(250 * time.Millisecond)
	if h.nodes[4].IsLeader() {
		t.Fatal("join-mode node 4 elected itself leader with empty voter config")
	}

	// 1. Add node 4 as learner.
	addBody := fmt.Sprintf(`{"node_id":4,"addr":%q}`, h.addrs[4])
	resp, body := doSignedAdmin(t, leaderBase, secret, http.MethodPost, "/api/v1/cluster/members/learners", addBody, time.Now(), "add-4")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("add learner: status=%d body=%s", resp.StatusCode, body)
	}

	// Duplicate learner add -> 409 Conflict.
	respDup, _ := doSignedAdmin(t, leaderBase, secret, http.MethodPost, "/api/v1/cluster/members/learners", addBody, time.Now(), "add-4-dup")
	if respDup.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate learner add: status=%d, want 409", respDup.StatusCode)
	}

	// Verify /api/v1/status shows node 4 as learner.
	respSt, bodySt := httpGet(t, leaderBase+"/api/v1/status")
	if respSt.StatusCode != http.StatusOK {
		t.Fatalf("get status: %d", respSt.StatusCode)
	}
	var st nodeStatusJSON
	if err := json.Unmarshal(bodySt, &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if len(st.Membership.Learners) != 1 || st.Membership.Learners[0].NodeID != 4 {
		t.Fatalf("expected learner 4 in status, got %+v", st.Membership.Learners)
	}

	// 2. Promote learner 4 to voter (retry briefly while replication catches up).
	var promoted bool
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		respP, bodyP := doSignedAdmin(t, leaderBase, secret, http.MethodPost, "/api/v1/cluster/members/learners/4/promote", "", time.Now(), fmt.Sprintf("prom-%d", time.Now().UnixNano()))
		if respP.StatusCode == http.StatusOK {
			promoted = true
			break
		}
		if respP.StatusCode != http.StatusConflict {
			t.Fatalf("unexpected promote error: status=%d body=%s", respP.StatusCode, bodyP)
		}
		time.Sleep(60 * time.Millisecond)
	}
	if !promoted {
		t.Fatal("learner 4 was not promoted within timeout")
	}

	// 3. Transfer leadership to node 4.
	respT, bodyT := doSignedAdmin(t, leaderBase, secret, http.MethodPost, "/api/v1/cluster/leadership/transfer", `{"target":4}`, time.Now(), "xfer-4")
	if respT.StatusCode != http.StatusOK {
		t.Fatalf("transfer leadership to 4: status=%d body=%s", respT.StatusCode, bodyT)
	}
	becameLeader := false
	xferDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(xferDeadline) {
		if h.nodes[4].IsLeader() {
			becameLeader = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !becameLeader {
		t.Fatal("expected node 4 to be leader after transfer")
	}

	// 4. Drain node 4 (which is now leader) -> must transfer leadership away safely.
	respD, bodyD := doSignedAdmin(t, h.httpBases[4], secret, http.MethodPost, "/api/v1/cluster/members/4/drain", `{}`, time.Now(), "drain-4")
	if respD.StatusCode != http.StatusOK {
		t.Fatalf("drain leader 4: status=%d body=%s", respD.StatusCode, bodyD)
	}
	var drainRes struct {
		LeadershipTransferred bool   `json:"leadership_transferred"`
		NewLeader             uint64 `json:"new_leader"`
		Removed               bool   `json:"removed"`
	}
	if err := json.Unmarshal(bodyD, &drainRes); err != nil {
		t.Fatalf("decode drain response: %v", err)
	}
	if !drainRes.LeadershipTransferred || drainRes.NewLeader == 0 || drainRes.NewLeader == 4 || drainRes.Removed {
		t.Fatalf("unexpected drain leader result: %+v", drainRes)
	}

	// 5. Remove node 4 from the new leader.
	newLeaderBase := h.httpBases[raft.NodeID(drainRes.NewLeader)]
	respR, bodyR := doSignedAdmin(t, newLeaderBase, secret, http.MethodDelete, "/api/v1/cluster/members/4", "", time.Now(), "rem-4")
	if respR.StatusCode != http.StatusOK {
		t.Fatalf("remove member 4: status=%d body=%s", respR.StatusCode, bodyR)
	}
	if h.nodes[raft.NodeID(drainRes.NewLeader)].StatusSnapshot().Config.IsMember(4) {
		t.Fatal("node 4 still in config after DELETE")
	}

	// 6. Concurrent conflicting requests on single-node or multi-node cluster do not panic.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _ = doSignedAdmin(t, newLeaderBase, secret, http.MethodPost, "/api/v1/cluster/members/learners", fmt.Sprintf(`{"node_id":5,"addr":"127.0.0.1:1999%d"}`, idx), time.Now(), fmt.Sprintf("conc-%d-%d", idx, time.Now().UnixNano()))
		}(i)
	}
	wg.Wait()
}

func httpGet(t *testing.T, url string) (*http.Response, []byte) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}
