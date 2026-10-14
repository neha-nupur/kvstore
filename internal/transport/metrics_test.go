package transport

import (
	"context"
	"testing"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

func TestServerRecordsMetricsForClientOps(t *testing.T) {
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	clock := hlc.NewClock(1, int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)
	tp := NewTCPTransport()

	opts := raft.Options{
		ID: 1, Addr: "127.0.0.1:0",
		ElectionTimeoutMin: 50 * time.Millisecond, ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval: 15 * time.Millisecond,
	}
	config := raft.NewConfiguration(map[raft.NodeID]string{1: "127.0.0.1:0"})
	node, err := raft.NewNode(opts, st, engine, tp, config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	engine.SetNode(node)
	node.Start()
	defer func() {
		node.Stop()
		_ = st.Close()
	}()

	reg := metrics.NewRegistry()
	srv := NewServer("127.0.0.1:0", node, engine).WithMetrics(reg)
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Stop()

	// Retry the first put until leadership is established, same pattern
	// used by the other transport integration tests.
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		reply, err := tp.ClientCall(ctx, srv.Addr(), ClientRequest{Op: OpPut, Key: "k", Value: []byte("v")})
		cancel()
		if err == nil && reply.Err == "" {
			lastErr = nil
			break
		}
		lastErr = err
		time.Sleep(20 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("put never succeeded: %v", lastErr)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_, _ = tp.ClientCall(ctx, srv.Addr(), ClientRequest{Op: OpGet, Key: "k"})
	cancel()
	// Trigger a recorded error too: getting from a bogus key isn't an
	// error (Found=false), so use an operation the engine actually
	// rejects — an empty Txn with a delete of a never-set key still
	// succeeds (deletes are idempotent), so instead assert only on the
	// counters we can be certain about: total ops and per-op counters.

	snap := reg.Snapshot()
	if snap.Counters["ops_total"] < 2 {
		t.Fatalf("expected at least 2 total ops recorded, got %d", snap.Counters["ops_total"])
	}
	if snap.Counters["ops_put_total"] < 1 {
		t.Fatalf("expected at least 1 put recorded, got %d", snap.Counters["ops_put_total"])
	}
	if snap.Counters["ops_get_total"] < 1 {
		t.Fatalf("expected at least 1 get recorded, got %d", snap.Counters["ops_get_total"])
	}
	hist, ok := snap.Histograms["op_latency_ms"]
	if !ok || hist.Count < 2 {
		t.Fatalf("expected op_latency_ms histogram with >=2 samples, got %+v", hist)
	}
	if reg.Gauge("inflight_ops").Value() != 0 {
		t.Fatalf("expected inflight_ops to return to 0 after requests complete, got %v", reg.Gauge("inflight_ops").Value())
	}
}

func TestServerWithoutMetricsStillWorks(t *testing.T) {
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	clock := hlc.NewClock(1, int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)
	tp := NewTCPTransport()
	opts := raft.Options{
		ID: 1, Addr: "127.0.0.1:0",
		ElectionTimeoutMin: 50 * time.Millisecond, ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval: 15 * time.Millisecond,
	}
	config := raft.NewConfiguration(map[raft.NodeID]string{1: "127.0.0.1:0"})
	node, err := raft.NewNode(opts, st, engine, tp, config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	engine.SetNode(node)
	node.Start()
	defer func() {
		node.Stop()
		_ = st.Close()
	}()

	srv := NewServer("127.0.0.1:0", node, engine) // WithMetrics never called
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer srv.Stop()

	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		reply, err := tp.ClientCall(ctx, srv.Addr(), ClientRequest{Op: OpPut, Key: "k", Value: []byte("v")})
		cancel()
		if err == nil && reply.Err == "" {
			lastErr = nil
			break
		}
		lastErr = err
		time.Sleep(20 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("put never succeeded without metrics attached: %v", lastErr)
	}
}
