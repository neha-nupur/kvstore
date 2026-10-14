package transport

import (
	"context"
	"testing"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/tlsutil"
)

// bootSingleNodeTLS stands up a single-voter raft cluster talking over a
// real TCP listener with TLS enabled end to end (server cert, client trust
// via InsecureSkip since this is a self-signed test cert), and returns a
// ready-to-use client Server plus a shutdown func. This exercises the exact
// code path production traffic takes when -tls is enabled, not a simulated
// network.
func bootSingleNodeTLS(t *testing.T) (addr string, shutdown func()) {
	t.Helper()
	dir := t.TempDir()

	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	clock := hlc.NewClock(1, int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)

	srvTLS, err := tlsutil.ServerTLSConfig(tlsutil.Config{})
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	clientTLS, err := tlsutil.ClientTLSConfig(tlsutil.Config{InsecureSkip: true})
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}

	tp := NewTCPTransport().WithTLS(clientTLS)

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

	srv := NewServer("127.0.0.1:0", node, engine).WithTLS(srvTLS)
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}

	return srv.Addr(), func() {
		_ = srv.Stop()
		node.Stop()
		_ = st.Close()
	}
}

func TestTLSEndToEndPutGetOverRealTCP(t *testing.T) {
	addr, shutdown := bootSingleNodeTLS(t)
	defer shutdown()

	clientTLS, err := tlsutil.ClientTLSConfig(tlsutil.Config{InsecureSkip: true})
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}
	tp := NewTCPTransport().WithTLS(clientTLS)

	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		reply, err := tp.ClientCall(ctx, addr, ClientRequest{Op: OpPut, Key: "greeting", Value: []byte("hello over tls")})
		cancel()
		if err == nil && reply.Err == "" {
			lastErr = nil
			break
		}
		lastErr = err
		time.Sleep(20 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("put over TLS never succeeded: %v", lastErr)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	reply, err := tp.ClientCall(ctx, addr, ClientRequest{Op: OpGet, Key: "greeting"})
	if err != nil {
		t.Fatalf("get over TLS: %v", err)
	}
	if !reply.Found || string(reply.Value) != "hello over tls" {
		t.Fatalf("unexpected get reply: %+v", reply)
	}
}

func TestPlaintextStillWorksWithoutTLS(t *testing.T) {
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	clock := hlc.NewClock(1, int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)
	tp := NewTCPTransport() // no WithTLS call: must behave exactly as before TLS existed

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

	srv := NewServer("127.0.0.1:0", node, engine) // no WithTLS call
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
		t.Fatalf("plaintext put never succeeded: %v", lastErr)
	}
}
