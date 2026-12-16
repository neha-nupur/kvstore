package httpapi

import (
	"bytes"
	"context"
	"crypto/tls"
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
	"kvstore/internal/tlsutil"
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
	peerHTTP  map[uint64]string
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
		peerHTTP:  make(map[uint64]string),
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
			PeerHTTP:    h.peerHTTP,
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
		PeerHTTP:    h.peerHTTP,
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

func (h *multiNodeHarness) stopNode(id raft.NodeID) {
	if srv, ok := h.httpSrvs[id]; ok {
		_ = srv.Stop()
		delete(h.httpSrvs, id)
	}
	if srv, ok := h.tcpSrvs[id]; ok {
		_ = srv.Stop()
		delete(h.tcpSrvs, id)
	}
	if n, ok := h.nodes[id]; ok {
		n.Stop()
		delete(h.nodes, id)
	}
	if st, ok := h.storages[id]; ok {
		_ = st.Close()
		delete(h.storages, id)
	}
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
	if len(st.ReplicationProgress) != 1 || st.ReplicationProgress[0].NodeID != 1 || st.ReplicationProgress[0].Role != "voter" || st.ReplicationProgress[0].MatchIndex != st.LastLogIdx || st.ReplicationProgress[0].Lag != 0 {
		t.Fatalf("unexpected leader replication_progress: %+v", st.ReplicationProgress)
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
	// Empty-membership join node must not expose leader replication_progress.
	respJoinSt, bodyJoinSt := httpGet(t, h.httpBases[4]+"/api/v1/status")
	if respJoinSt.StatusCode != http.StatusOK {
		t.Fatalf("join status: %d", respJoinSt.StatusCode)
	}
	var joinSt nodeStatusJSON
	if err := json.Unmarshal(bodyJoinSt, &joinSt); err != nil {
		t.Fatalf("decode join status: %v", err)
	}
	if len(joinSt.ReplicationProgress) != 0 || len(joinSt.Membership.Voters) != 0 || len(joinSt.Membership.Learners) != 0 {
		t.Fatalf("unexpected join-mode status: %+v", joinSt)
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

	// Verify /api/v1/status shows node 4 as learner and reports per-member replication_progress on leader only.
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
	if len(st.ReplicationProgress) != 4 {
		t.Fatalf("expected 4 replication_progress entries on leader, got %+v", st.ReplicationProgress)
	}
	var sawLearnerProg bool
	for _, rp := range st.ReplicationProgress {
		if rp.NodeID == 4 {
			sawLearnerProg = true
			if rp.Role != "learner" {
				t.Fatalf("expected node 4 progress role=learner, got %+v", rp)
			}
		} else if rp.Role != "voter" {
			t.Fatalf("expected voter progress role, got %+v", rp)
		}
	}
	if !sawLearnerProg {
		t.Fatal("missing node 4 in leader replication_progress")
	}
	// Follower status must NOT expose stale or leader replication_progress.
	var followerID raft.NodeID
	for id := range h.nodes {
		if id != leaderID && id != 4 {
			followerID = id
			break
		}
	}
	_, followerBody := httpGet(t, h.httpBases[followerID]+"/api/v1/status")
	var followerSt nodeStatusJSON
	if err := json.Unmarshal(followerBody, &followerSt); err != nil {
		t.Fatalf("decode follower status: %v", err)
	}
	if len(followerSt.ReplicationProgress) != 0 {
		t.Fatalf("follower must not expose replication_progress, got %+v", followerSt.ReplicationProgress)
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

	// Verify replication_progress moved with leadership: old leader omits it, new leader 4 reports it.
	_, oldLeaderBody := httpGet(t, leaderBase+"/api/v1/status")
	var oldLeaderSt nodeStatusJSON
	if err := json.Unmarshal(oldLeaderBody, &oldLeaderSt); err != nil {
		t.Fatalf("decode old leader status: %v", err)
	}
	if len(oldLeaderSt.ReplicationProgress) != 0 {
		t.Fatalf("stepped-down leader must not expose stale replication_progress, got %+v", oldLeaderSt.ReplicationProgress)
	}
	var newLeaderSt nodeStatusJSON
	statusDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(statusDeadline) {
		_, newLeaderStatusBody := httpGet(t, h.httpBases[4]+"/api/v1/status")
		if err := json.Unmarshal(newLeaderStatusBody, &newLeaderSt); err != nil {
			t.Fatalf("decode new leader status: %v", err)
		}
		if len(newLeaderSt.ReplicationProgress) == 4 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(newLeaderSt.ReplicationProgress) != 4 {
		t.Fatalf("expected new leader 4 to expose 4 replication_progress entries, got %+v", newLeaderSt.ReplicationProgress)
	}

	// 4. Drain node 4 (which is now leader) without PeerHTTP configured -> must transfer leadership,
	// verify the actual new leader, and truthfully report pending removal with a next_step.
	respD, bodyD := doSignedAdmin(t, h.httpBases[4], secret, http.MethodPost, "/api/v1/cluster/members/4/drain", `{}`, time.Now(), "drain-4")
	if respD.StatusCode != http.StatusOK {
		t.Fatalf("drain leader 4: status=%d body=%s", respD.StatusCode, bodyD)
	}
	var drainRes struct {
		OperationID            string `json:"operation_id"`
		LeadershipTransferred  bool   `json:"leadership_transferred"`
		NewLeader              uint64 `json:"new_leader"`
		Removed                bool   `json:"removed"`
		RequiresReconciliation bool   `json:"requires_reconciliation"`
		Status                 string `json:"status"`
		NextStep               string `json:"next_step"`
	}
	if err := json.Unmarshal(bodyD, &drainRes); err != nil {
		t.Fatalf("decode drain response: %v", err)
	}
	if drainRes.OperationID == "" || !drainRes.LeadershipTransferred || drainRes.NewLeader == 0 || drainRes.NewLeader == 4 || drainRes.Removed || !drainRes.RequiresReconciliation || drainRes.Status != "leadership_transferred_pending_removal" || drainRes.NextStep == "" {
		t.Fatalf("unexpected drain leader result: %+v", drainRes)
	}
	if !h.nodes[raft.NodeID(drainRes.NewLeader)].IsLeader() {
		t.Fatalf("reported new_leader %d is not actually leader", drainRes.NewLeader)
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

func TestClusterAdminLearnerDrainAndPeerLeaderDrain(t *testing.T) {
	const secret = "peer-drain-secret"
	h := newMultiNodeHarness(t, 3, secret)
	defer h.shutdown()

	// Wire PeerHTTP across all nodes so leader drain can verify the new leader
	// and execute authenticated removal through it.
	for id, base := range h.httpBases {
		h.peerHTTP[uint64(id)] = strings.TrimPrefix(base, "http://")
	}

	leaderID := h.waitLeader(4 * time.Second)
	leaderBase := h.httpBases[leaderID]

	// 1. Add node 4 as a learner and drain it directly -> must wait for finalized removal.
	h.startJoinNode(4)
	h.peerHTTP[4] = strings.TrimPrefix(h.httpBases[4], "http://")

	addBody := fmt.Sprintf(`{"node_id":4,"addr":%q}`, h.addrs[4])
	respAdd, bodyAdd := doSignedAdmin(t, leaderBase, secret, http.MethodPost, "/api/v1/cluster/members/learners", addBody, time.Now(), "add-l4")
	if respAdd.StatusCode != http.StatusOK {
		t.Fatalf("add learner 4: status=%d body=%s", respAdd.StatusCode, bodyAdd)
	}

	respDrainLearner, bodyDrainLearner := doSignedAdmin(t, leaderBase, secret, http.MethodPost, "/api/v1/cluster/members/4/drain", `{}`, time.Now(), "drain-l4")
	if respDrainLearner.StatusCode != http.StatusOK {
		t.Fatalf("drain learner 4: status=%d body=%s", respDrainLearner.StatusCode, bodyDrainLearner)
	}
	var learnerDrainRes struct {
		OK                    bool            `json:"ok"`
		LeadershipTransferred bool            `json:"leadership_transferred"`
		Removed               bool            `json:"removed"`
		Status                string          `json:"status"`
		Membership            *membershipJSON `json:"membership"`
	}
	if err := json.Unmarshal(bodyDrainLearner, &learnerDrainRes); err != nil {
		t.Fatalf("decode learner drain: %v", err)
	}
	if !learnerDrainRes.OK || learnerDrainRes.LeadershipTransferred || !learnerDrainRes.Removed || learnerDrainRes.Status != "removed" {
		t.Fatalf("unexpected learner drain result: %+v", learnerDrainRes)
	}
	if h.nodes[leaderID].StatusSnapshot().Config.IsMember(4) || membershipContainsNode(learnerDrainRes.Membership, 4) {
		t.Fatalf("node 4 still present after learner drain: %+v", learnerDrainRes.Membership)
	}

	// 2. Drain the active leader with PeerHTTP configured -> transfers leadership,
	// verifies the new leader, and removes the old leader via the new leader.
	respLeaderDrain, bodyLeaderDrain := doSignedAdmin(t, leaderBase, secret, http.MethodPost, fmt.Sprintf("/api/v1/cluster/members/%d/drain", leaderID), `{}`, time.Now(), "drain-leader-auto")
	if respLeaderDrain.StatusCode != http.StatusOK {
		t.Fatalf("drain leader %d with PeerHTTP: status=%d body=%s", leaderID, respLeaderDrain.StatusCode, bodyLeaderDrain)
	}
	var leaderDrainRes struct {
		OK                    bool            `json:"ok"`
		LeadershipTransferred bool            `json:"leadership_transferred"`
		NewLeader             uint64          `json:"new_leader"`
		Removed               bool            `json:"removed"`
		Status                string          `json:"status"`
		Membership            *membershipJSON `json:"membership"`
	}
	if err := json.Unmarshal(bodyLeaderDrain, &leaderDrainRes); err != nil {
		t.Fatalf("decode leader drain: %v", err)
	}
	if !leaderDrainRes.OK || !leaderDrainRes.LeadershipTransferred || leaderDrainRes.NewLeader == 0 || leaderDrainRes.NewLeader == uint64(leaderID) {
		t.Fatalf("unexpected leader drain transfer fields: %+v", leaderDrainRes)
	}
	if !leaderDrainRes.Removed || leaderDrainRes.Status != "removed" {
		t.Fatalf("expected PeerHTTP leader drain to complete removal, got %+v", leaderDrainRes)
	}
	if membershipContainsNode(leaderDrainRes.Membership, leaderID) || len(leaderDrainRes.Membership.Voters) != 2 {
		t.Fatalf("expected old leader %d removed from 2 remaining voters, got %+v", leaderID, leaderDrainRes.Membership)
	}
	if h.nodes[raft.NodeID(leaderDrainRes.NewLeader)].StatusSnapshot().Config.IsMember(leaderID) {
		t.Fatalf("new leader %d still reports old leader %d as member", leaderDrainRes.NewLeader, leaderID)
	}
}

func TestHTTPServerTLSAndLoopbackCompatibility(t *testing.T) {
	// 1. Server.Start() fails clearly if TLSConfig has no certificate.
	badSrv := NewServer(Config{
		Listen:      "127.0.0.1:0",
		AdminSecret: "tls-secret",
		TLSConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
	})
	if err := badSrv.Start(); err == nil {
		_ = badSrv.Stop()
		t.Fatal("expected Start() to fail when TLSConfig has no certificates")
	}

	// 2. Valid TLSConfig serves HTTPS and populates r.TLS so non-loopback
	// authenticated requests are permitted over TLS, while plaintext HTTP is rejected.
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	defer st.Close()
	clock := hlc.NewClock(1, int64(500*time.Millisecond))
	eng := storage.NewEngine(clock)
	node, err := raft.NewNode(raft.Options{
		ID:                 1,
		Addr:               "127.0.0.1:0",
		ElectionTimeoutMin: 50 * time.Millisecond,
		ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
	}, st, eng, transport.NewTCPTransport(), raft.NewConfiguration(map[raft.NodeID]string{1: "127.0.0.1:0"}))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)
	node.Start()
	defer node.Stop()

	srvTLS, err := tlsutil.ServerTLSConfig(tlsutil.Config{})
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	cliTLS, err := tlsutil.ClientTLSConfig(tlsutil.Config{InsecureSkip: true})
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}

	httpSrv := NewServer(Config{
		Listen:      "127.0.0.1:0",
		Node:        node,
		Engine:      eng,
		SelfID:      1,
		AdminSecret: "tls-secret",
		TLSConfig:   srvTLS,
	})
	if err := httpSrv.Start(); err != nil {
		t.Fatalf("TLS httpSrv.Start: %v", err)
	}
	defer httpSrv.Stop()

	httpsClient := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{TLSClientConfig: cliTLS},
	}
	resp, err := httpsClient.Get("https://" + httpSrv.Addr() + "/api/v1/status")
	if err != nil {
		t.Fatalf("HTTPS GET /api/v1/status: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS status=%d, want 200", resp.StatusCode)
	}

	// Signed admin request over HTTPS succeeds (returns 409 for self-transfer, not 401/403).
	req, _ := http.NewRequest(http.MethodPost, "https://"+httpSrv.Addr()+"/api/v1/cluster/leadership/transfer", strings.NewReader(`{"target":1}`))
	req.Header.Set("Content-Type", "application/json")
	_ = SignAdminRequest(req, "tls-secret", []byte(`{"target":1}`), time.Now(), "tls-nonce-1")
	adminResp, err := httpsClient.Do(req)
	if err != nil {
		t.Fatalf("HTTPS signed admin request: %v", err)
	}
	adminResp.Body.Close()
	if adminResp.StatusCode != http.StatusConflict {
		t.Fatalf("HTTPS signed admin status=%d, want 409 (auth accepted, self-transfer rejected)", adminResp.StatusCode)
	}

	// Non-loopback RemoteAddr WITH r.TLS != nil passes transport guard.
	rec := httptest.NewRecorder()
	nonLoopTLSReq := httptest.NewRequest(http.MethodPost, "/api/v1/cluster/leadership/transfer", strings.NewReader(`{"target":1}`))
	nonLoopTLSReq.RemoteAddr = "203.0.113.10:54321"
	nonLoopTLSReq.TLS = &tls.ConnectionState{Version: tls.VersionTLS13}
	_ = SignAdminRequest(nonLoopTLSReq, "tls-secret", []byte(`{"target":1}`), time.Now(), "tls-nonce-2")
	httpSrv.requireAdminAuth(httpSrv.handleClusterAdmin)(rec, nonLoopTLSReq)
	if rec.Code == http.StatusForbidden || rec.Code == http.StatusUnauthorized {
		t.Fatalf("expected non-loopback TLS request to pass auth/TLS guard, got %d (%s)", rec.Code, rec.Body.String())
	}

	// Plaintext HTTP against the TLS listener is rejected (Go's HTTP/TLS server
	// either fails the connection or returns 400 Bad Request).
	plainClient := &http.Client{Timeout: time.Second}
	if plainResp, err := plainClient.Get("http://" + httpSrv.Addr() + "/api/v1/status"); err == nil {
		plainResp.Body.Close()
		if plainResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected plaintext HTTP request against TLS listener to fail or return 400, got %d", plainResp.StatusCode)
		}
	}
}

func TestClusterAdminDrainTimeoutIsolationAndRanking(t *testing.T) {
	const secret = "drain-isolation-secret"
	// Use a 4-node cluster so when 1 follower is down, the remaining 2 healthy
	// voters still retain majority quorum (2/3) to commit leader removal.
	h := newMultiNodeHarness(t, 4, secret)
	defer h.shutdown()

	leaderID := h.waitLeader(4 * time.Second)
	var followers []raft.NodeID
	for id := range h.nodes {
		if id != leaderID {
			followers = append(followers, id)
		}
	}
	// Stop one follower so it is unreachable, while keeping remaining followers healthy.
	downID := followers[0]
	h.stopNode(downID)

	// Write a few entries so healthy followers catch up and downID falls behind.
	ctxPut, cancelPut := context.WithTimeout(context.Background(), 3*time.Second)
	err := client.New([]string{h.addrs[leaderID]}).Put(ctxPut, "isolation-key", []byte("val"))
	cancelPut()
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	time.Sleep(150 * time.Millisecond)

	// Wire PeerHTTP for all 4 (downID is dead on HTTP too).
	for id, base := range h.httpBases {
		h.peerHTTP[uint64(id)] = strings.TrimPrefix(base, "http://")
	}

	st := h.nodes[leaderID].StatusSnapshot()
	order, err := h.httpSrvs[leaderID].drainCandidateOrder(context.Background(), st, leaderID, 0)
	if err != nil {
		t.Fatalf("drainCandidateOrder: %v", err)
	}
	for _, id := range order {
		if id == downID {
			t.Fatalf("expected unreachable follower %d excluded when healthy followers exist, got %v", downID, order)
		}
	}

	// Verify candidateAttemptContext isolates per-candidate budgets without exhausting overall deadline.
	parent, parentCancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer parentCancel()
	c1, c1Cancel := candidateAttemptContext(parent, 2)
	defer c1Cancel()
	d1, ok1 := c1.Deadline()
	dParent, _ := parent.Deadline()
	if !ok1 || !d1.Before(dParent) {
		t.Fatalf("expected first candidate deadline (%v) strictly before parent deadline (%v)", d1, dParent)
	}

	// Draining leader transfers cleanly to a healthy follower and removes leaderID without hanging on downID.
	respD, bodyD := doSignedAdmin(t, h.httpBases[leaderID], secret, http.MethodPost, fmt.Sprintf("/api/v1/cluster/members/%d/drain", leaderID), `{}`, time.Now(), "drain-iso")
	if respD.StatusCode != http.StatusOK {
		t.Fatalf("drain leader with one unreachable follower: status=%d body=%s", respD.StatusCode, bodyD)
	}
	var drainRes struct {
		NewLeader uint64 `json:"new_leader"`
		Removed   bool   `json:"removed"`
		Status    string `json:"status"`
	}
	if err := json.Unmarshal(bodyD, &drainRes); err != nil {
		t.Fatalf("decode drain response: %v", err)
	}
	if drainRes.NewLeader == 0 || drainRes.NewLeader == uint64(leaderID) || drainRes.NewLeader == uint64(downID) || !drainRes.Removed || drainRes.Status != "removed" {
		t.Fatalf("expected drain to move leadership to healthy follower and remove %d, got %+v", leaderID, drainRes)
	}

	// Overall expired deadline fails cleanly on subsequent drain attempt.
	expiredCtx, expiredCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expiredCancel()
	reqExp, _ := http.NewRequestWithContext(expiredCtx, http.MethodPost, h.httpBases[raft.NodeID(drainRes.NewLeader)]+fmt.Sprintf("/api/v1/cluster/members/%d/drain", drainRes.NewLeader), strings.NewReader(`{}`))
	_ = SignAdminRequest(reqExp, secret, []byte(`{}`), time.Now(), "exp-drain")
	if _, err := http.DefaultClient.Do(reqExp); err == nil {
		t.Fatal("expected expired context request to fail")
	}
}

func TestClusterAdminPeerRedirectBlocked(t *testing.T) {
	trapHit := false
	var trapSig string
	trapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trapHit = true
		trapSig = r.Header.Get(headerAdminSignature)
		w.WriteHeader(http.StatusOK)
	}))
	defer trapSrv.Close()

	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, trapSrv.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	defer redirSrv.Close()

	srv := NewServer(Config{
		Listen:      "127.0.0.1:0",
		AdminSecret: "redir-secret",
		// Intentionally pass a client WITHOUT CheckRedirect to prove internal wrapper disables redirects.
		HTTPClient: &http.Client{Timeout: 2 * time.Second},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := fetchPeerStatusContext(ctx, srv.cfg.HTTPClient, redirSrv.URL, false); err == nil {
		t.Fatal("expected fetchPeerStatusContext to reject redirect")
	}
	if _, err := srv.removeDrainedLeaderViaPeer(ctx, 2, redirSrv.URL, 1); err == nil {
		t.Fatal("expected removeDrainedLeaderViaPeer to reject redirect")
	}
	if trapHit || trapSig != "" {
		t.Fatalf("redirect forwarded request/signature to third-party host (hit=%v sig=%q)", trapHit, trapSig)
	}
}

func TestClusterAdminNewLeaderVerificationChecks(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	// Add node 2 as learner and node 3 as voter in local Raft config via direct status check mock?
	// Use a unit Raft node with Voters={1,2} and Learners={3} so verifyNewLeader tests real config rules.
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	defer st.Close()
	eng := storage.NewEngine(hlc.NewClock(1, int64(500*time.Millisecond)))
	cfg := raft.Configuration{
		Voters:   map[raft.NodeID]string{1: "127.0.0.1:9001", 2: "127.0.0.1:9002"},
		Learners: map[raft.NodeID]string{3: "127.0.0.1:9003"},
	}
	node, err := raft.NewNode(raft.Options{ID: 1}, st, eng, transport.NewTCPTransport(), cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)

	// Helper to run verifyNewLeader with a mock peer response for a given node ID.
	runVerify := func(peerID uint64, payload nodeStatusJSON) bool {
		mockPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, payload)
		}))
		defer mockPeer.Close()

		srv := NewServer(Config{
			Listen:      "127.0.0.1:0",
			Node:        node,
			Engine:      eng,
			SelfID:      1,
			AdminSecret: "sec",
			PeerHTTP:    map[uint64]string{peerID: mockPeer.URL},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()
		_, _, ok := srv.verifyNewLeader(ctx, 1, 1, 1)
		return ok
	}

	// 1. Learner (node 3) reporting leader must be rejected.
	if runVerify(3, nodeStatusJSON{
		NodeID: 3, Role: "leader", Term: 2, CommitIndex: 1,
		Membership: &membershipJSON{
			Voters:   []membershipMemberJSON{{NodeID: 1, Role: "voter"}, {NodeID: 2, Role: "voter"}},
			Learners: []membershipMemberJSON{{NodeID: 3, Role: "learner"}},
		},
	}) {
		t.Fatal("learner reporting leader must be rejected")
	}

	// 2. Non-member (node 9) reporting leader must be rejected.
	if runVerify(9, nodeStatusJSON{
		NodeID: 9, Role: "leader", Term: 2, CommitIndex: 1,
		Membership: &membershipJSON{
			Voters: []membershipMemberJSON{{NodeID: 9, Role: "voter"}},
		},
	}) {
		t.Fatal("non-member reporting leader must be rejected")
	}

	// 3. Old leader (node 1) reporting leader must be rejected.
	if runVerify(1, nodeStatusJSON{
		NodeID: 1, Role: "leader", Term: 2, CommitIndex: 1,
		Membership: &membershipJSON{
			Voters: []membershipMemberJSON{{NodeID: 1, Role: "voter"}, {NodeID: 2, Role: "voter"}},
		},
	}) {
		t.Fatal("old leader reporting leader must be rejected")
	}

	// 4. Valid distinct voter (node 2) in higher term reporting leader must be accepted.
	if !runVerify(2, nodeStatusJSON{
		NodeID: 2, Role: "leader", Term: 2, CommitIndex: 1,
		Membership: &membershipJSON{
			Voters:   []membershipMemberJSON{{NodeID: 1, Role: "voter"}, {NodeID: 2, Role: "voter"}},
			Learners: []membershipMemberJSON{{NodeID: 3, Role: "learner"}},
		},
	}) {
		t.Fatal("expected valid distinct voter leader in higher term to be accepted")
	}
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
