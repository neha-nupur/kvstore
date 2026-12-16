package transport

import (
	"context"
	"strings"
	"testing"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

func startHLCNode(t *testing.T, id uint64, fixedPhysical int64, maxDrift int64) (*Server, *storage.Engine, *hlc.Clock, string) {
	t.Helper()
	st, err := raft.OpenStorage(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	clk := hlc.NewClock(id, maxDrift)
	clk.SetPhysicalClock(func() int64 { return fixedPhysical })
	eng := storage.NewEngine(clk)

	probe := NewServer("127.0.0.1:0", nil, eng)
	if err := probe.Start(); err != nil {
		t.Fatalf("probe Start: %v", err)
	}
	addr := probe.Addr()
	_ = probe.Stop()

	cfg := raft.NewConfiguration(map[raft.NodeID]string{raft.NodeID(id): addr})
	tp := NewTCPTransport()
	node, err := raft.NewNode(raft.Options{
		ID:                 raft.NodeID(id),
		Addr:               addr,
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 80 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
		Clock:              clk,
	}, st, eng, tp, cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)
	node.Start()
	t.Cleanup(node.Stop)

	srv := NewServer(addr, node, eng).WithMetrics(metrics.NewRegistry())
	if err := srv.Start(); err != nil {
		t.Fatalf("srv Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if node.IsLeader() {
			return srv, eng, clk, srv.Addr()
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("node %d never became leader", id)
	return nil, nil, nil, ""
}

func TestHLCPropagationClientRequestAndReply(t *testing.T) {
	// Server physical clock sits at T=10_000_000ns, client sits ahead at T=15_000_000ns (within 20ms maxDrift).
	_, eng, srvClk, addr := startHLCNode(t, 1, 10_000_000, int64(20*time.Millisecond))

	cliClk := hlc.NewClock(99, int64(20*time.Millisecond))
	cliClk.SetPhysicalClock(func() int64 { return 15_000_000 })
	tp := NewTCPTransport().WithClock(cliClk)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sentStart := cliClk.Now()
	reply, err := tp.ClientCall(ctx, addr, ClientRequest{
		Op:    OpPut,
		Key:   "hlc-k1",
		Value: []byte("v1"),
		HLC:   sentStart,
	})
	if err != nil {
		t.Fatalf("ClientCall PUT: %v", err)
	}
	if reply.Err != "" {
		t.Fatalf("ClientCall error: %s", reply.Err)
	}
	// Server observed sentStart (15ms) -> commit timestamp & reply.HLC must strictly follow sentStart.
	if !sentStart.Less(reply.HLC) {
		t.Fatalf("expected server reply HLC (%s) > request HLC (%s)", reply.HLC, sentStart)
	}
	if got := srvClk.Now(); !reply.HLC.Less(got) {
		t.Fatalf("expected server local clock (%s) advanced past reply (%s)", got, reply.HLC)
	}
	// Client folded reply.HLC (at physical=15ms + logical > 0) into cliClk.
	cliAfter := cliClk.Now()
	if !reply.HLC.Less(cliAfter) {
		t.Fatalf("expected client HLC (%s) to advance past server reply (%s)", cliAfter, reply.HLC)
	}
	_ = eng
}

func TestHLCZeroValueBackwardCompatibilityAndRejections(t *testing.T) {
	_, _, srvClk, addr := startHLCNode(t, 1, 10_000_000, int64(500*time.Millisecond))

	// Zero-value client request (no clock attached) succeeds cleanly.
	rawTP := NewTCPTransport()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	repZero, err := rawTP.ClientCall(ctx, addr, ClientRequest{Op: OpGet, Key: "missing"})
	if err != nil || repZero.Err != "" {
		t.Fatalf("zero-value HLC Get failed: rep=%+v err=%v", repZero, err)
	}
	if repZero.HLC.IsZero() {
		t.Fatal("expected server reply to stamp HLC even on legacy zero-value request")
	}

	before := srvClk.Now()

	// Malformed timestamp (Physical <= 0 with Logical > 0) rejected cleanly without advancing server clock.
	repBad, err := rawTP.ClientCall(ctx, addr, ClientRequest{
		Op:  OpPut,
		Key: "bad",
		HLC: hlc.Timestamp{Physical: -10, Logical: 1, NodeID: 2},
	})
	if err != nil {
		t.Fatalf("transport failed unexpectedly: %v", err)
	}
	if !strings.Contains(repBad.Err, "malformed") {
		t.Fatalf("expected malformed timestamp error, got %q", repBad.Err)
	}

	// Unsafe future skew (> 500ms maxDrift) rejected cleanly without clamping or poisoning server clock.
	futureSkewed := hlc.Timestamp{
		Physical: 10_000_000 + int64(5*time.Second),
		Logical:  0,
		NodeID:   77,
	}
	repSkew, err := rawTP.ClientCall(ctx, addr, ClientRequest{
		Op:  OpPut,
		Key: "future",
		HLC: futureSkewed,
	})
	if err != nil {
		t.Fatalf("transport failed unexpectedly: %v", err)
	}
	if !strings.Contains(repSkew.Err, "drift") {
		t.Fatalf("expected clock drift rejection error, got %q", repSkew.Err)
	}

	after := srvClk.Now()
	if !after.Less(futureSkewed) || after.Physical < before.Physical {
		t.Fatalf("server clock should remain unpoisoned below %s, got %s", futureSkewed, after)
	}

	// Client-side reply validation also rejects excessively future-skewed replies.
	slowCliClk := hlc.NewClock(50, int64(2*time.Millisecond))
	slowCliClk.SetPhysicalClock(func() int64 { return 1_000 }) // server at 10ms -> ~9.999ms forward drift exceeds 2ms maxDrift
	strictTP := NewTCPTransport().WithClock(slowCliClk)
	_, skewErr := strictTP.ClientCall(ctx, addr, ClientRequest{Op: OpGet, Key: "missing", HLC: hlc.Timestamp{Physical: 1_000, NodeID: 50}})
	if skewErr == nil || !strings.Contains(skewErr.Error(), "drift") {
		t.Fatalf("expected client reply clock drift error, got %v", skewErr)
	}
}

func TestHLCAppendEntriesAndMultiNodeCausalOrdering(t *testing.T) {
	// Node 1 & Node 2 in a 2-node cluster where Node 1 has higher physical clock than Node 2 (within maxDrift).
	s1Dir, s2Dir := t.TempDir(), t.TempDir()
	st1, _ := raft.OpenStorage(s1Dir)
	st2, _ := raft.OpenStorage(s2Dir)
	defer st1.Close()
	defer st2.Close()

	clk1 := hlc.NewClock(1, int64(500*time.Millisecond))
	clk1.SetPhysicalClock(func() int64 { return 50_000_000 }) // 50ms
	clk2 := hlc.NewClock(2, int64(500*time.Millisecond))
	clk2.SetPhysicalClock(func() int64 { return 10_000_000 }) // 10ms (40ms behind Node 1)

	eng1 := storage.NewEngine(clk1)
	eng2 := storage.NewEngine(clk2)

	p1, p2 := NewServer("127.0.0.1:0", nil, eng1), NewServer("127.0.0.1:0", nil, eng2)
	_ = p1.Start()
	_ = p2.Start()
	a1, a2 := p1.Addr(), p2.Addr()
	_ = p1.Stop()
	_ = p2.Stop()

	peers := map[raft.NodeID]string{1: a1, 2: a2}
	cfg := raft.NewConfiguration(peers)

	n1, err := raft.NewNode(raft.Options{
		ID: 1, Addr: a1, ElectionTimeoutMin: 60 * time.Millisecond, ElectionTimeoutMax: 120 * time.Millisecond, HeartbeatInterval: 15 * time.Millisecond, Clock: clk1,
	}, st1, eng1, NewTCPTransport(), cfg)
	if err != nil {
		t.Fatalf("NewNode 1: %v", err)
	}
	n2, err := raft.NewNode(raft.Options{
		ID: 2, Addr: a2, ElectionTimeoutMin: 200 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond, HeartbeatInterval: 15 * time.Millisecond, Clock: clk2,
	}, st2, eng2, NewTCPTransport(), cfg)
	if err != nil {
		t.Fatalf("NewNode 2: %v", err)
	}
	eng1.SetNode(n1)
	eng2.SetNode(n2)
	n1.Start()
	n2.Start()
	defer n1.Stop()
	defer n2.Stop()

	srv1 := NewServer(a1, n1, eng1)
	srv2 := NewServer(a2, n2, eng2)
	_ = srv1.Start()
	_ = srv2.Start()
	defer srv1.Stop()
	defer srv2.Stop()

	// Wait for Node 1 to become leader and send AppendEntries heartbeats to Node 2.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if n1.IsLeader() && clk2.Now().Physical >= 50_000_000 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !n1.IsLeader() {
		t.Fatal("expected node 1 to win election")
	}
	if ts2 := clk2.Now(); ts2.Physical < 50_000_000 {
		t.Fatalf("expected AppendEntries heartbeat from node 1 (50ms) to advance follower node 2 clock beyond 10ms, got %s", ts2)
	}

	// Verify HandleAppendEntries validates & rejects malformed or unsafe future HLC timestamps cleanly.
	badReply := n2.HandleAppendEntries(&raft.AppendEntriesArgs{
		Term:     n1.Term(),
		LeaderID: 1,
		HLC:      hlc.Timestamp{Physical: -5, Logical: 1, NodeID: 1},
	})
	if badReply.Success {
		t.Fatal("expected HandleAppendEntries to reject malformed negative physical HLC")
	}

	skewReply := n2.HandleAppendEntries(&raft.AppendEntriesArgs{
		Term:     n1.Term(),
		LeaderID: 1,
		HLC:      hlc.Timestamp{Physical: 50_000_000 + int64(10*time.Second), NodeID: 1},
	})
	if skewReply.Success {
		t.Fatal("expected HandleAppendEntries to reject unsafe future-skewed HLC")
	}

	// Cross-node client causal chain: Node A (standalone) commits k1 at T1 -> Client reads/forwards HLC -> Node B (behind physical clock) commits k2 at T2 > T1.
	_, _, _, nodeBAddr := startHLCNode(t, 3, 5_000_000, int64(500*time.Millisecond))
	chainClk := hlc.NewClock(7, int64(500*time.Millisecond))
	chainClk.SetPhysicalClock(func() int64 { return 2_000_000 })
	chainTP := NewTCPTransport().WithClock(chainClk)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	r1, err := chainTP.ClientCall(ctx, srv1.Addr(), ClientRequest{Op: OpPut, Key: "cause", Value: []byte("1")})
	if err != nil || r1.Err != "" {
		t.Fatalf("PUT on node 1: rep=%+v err=%v", r1, err)
	}
	r2, err := chainTP.ClientCall(ctx, nodeBAddr, ClientRequest{Op: OpPut, Key: "effect", Value: []byte("2")})
	if err != nil || r2.Err != "" {
		t.Fatalf("PUT on node 3: rep=%+v err=%v", r2, err)
	}
	if !r1.HLC.Less(r2.HLC) {
		t.Fatalf("causal ordering violated across nodes: effect (%s) must be > cause (%s)", r2.HLC, r1.HLC)
	}
}
