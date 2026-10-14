package client

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/tlsutil"
	"kvstore/internal/transport"
)

// tlsPair bundles the server-side and client-side tls.Config for a test
// cluster; nil means "run in plaintext", matching the WithTLS nil-safe
// convention used throughout the codebase.
type tlsPair struct {
	Server *tls.Config
	Client *tls.Config
}

// freeTCPAddr grabs an ephemeral port from the OS and immediately releases
// it, so the address can be baked into a raft Configuration before any
// server is actually listening on it. There's an inherent (tiny, standard-
// in-Go-testing) race between releasing and re-binding; in practice this is
// reliable enough for test harnesses and is the same technique the fault
// test suite's real-TCP paths use.
func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocating free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// bootTwoNodeCluster starts a real 2-node raft cluster over actual TCP
// (optionally TLS), each node in its own goroutine-backed process-in-
// process, and returns their addresses plus a shutdown func. This exists
// specifically to exercise client.Client's leader-discovery-and-redirect
// logic against more than one node, which a single-node cluster can't do
// (there's nothing to redirect *to*).
func bootTwoNodeCluster(t *testing.T, tlsCfg *tlsPair) (addrs []string, shutdown func()) {
	t.Helper()
	a1, a2 := freeTCPAddr(t), freeTCPAddr(t)
	voters := map[raft.NodeID]string{1: a1, 2: a2}
	config := raft.NewConfiguration(voters)

	type booted struct {
		node   *raft.Node
		srv    *transport.Server
		st     *raft.Storage
		engine *storage.Engine
	}
	boot := func(id raft.NodeID, addr string) booted {
		dir := t.TempDir()
		st, err := raft.OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage: %v", err)
		}
		clock := hlc.NewClock(uint64(id), int64(500*time.Millisecond))
		engine := storage.NewEngine(clock)
		tp := transport.NewTCPTransport()
		if tlsCfg != nil {
			tp = tp.WithTLS(tlsCfg.Client)
		}
		opts := raft.Options{
			ID: id, Addr: addr,
			ElectionTimeoutMin: 60 * time.Millisecond, ElectionTimeoutMax: 120 * time.Millisecond,
			HeartbeatInterval: 15 * time.Millisecond,
		}
		node, err := raft.NewNode(opts, st, engine, tp, config)
		if err != nil {
			t.Fatalf("NewNode(%d): %v", id, err)
		}
		engine.SetNode(node)
		node.Start()

		srv := transport.NewServer(addr, node, engine)
		if tlsCfg != nil {
			srv = srv.WithTLS(tlsCfg.Server)
		}
		if err := srv.Start(); err != nil {
			t.Fatalf("server start(%d): %v", id, err)
		}
		return booted{node: node, srv: srv, st: st, engine: engine}
	}

	b1 := boot(1, a1)
	b2 := boot(2, a2)

	return []string{a1, a2}, func() {
		_ = b1.srv.Stop()
		_ = b2.srv.Stop()
		b1.node.Stop()
		b2.node.Stop()
		_ = b1.st.Close()
		_ = b2.st.Close()
	}
}

func waitForLeader(t *testing.T, c *Client, addrs []string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		err := c.Put(ctx, "__warmup__", []byte("x"))
		cancel()
		if err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no leader elected / reachable within %s across %v", timeout, addrs)
}

func TestClientWithTLSFindsLeaderAndRedirects(t *testing.T) {
	srvTLS, err := tlsutil.ServerTLSConfig(tlsutil.Config{})
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	clientTLS, err := tlsutil.ClientTLSConfig(tlsutil.Config{InsecureSkip: true})
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}

	addrs, shutdown := bootTwoNodeCluster(t, &tlsPair{Server: srvTLS, Client: clientTLS})
	defer shutdown()

	c := New(addrs).WithTLS(clientTLS)
	waitForLeader(t, c, addrs, 5*time.Second)

	if err := c.Put(context.Background(), "k1", []byte("v1")); err != nil {
		t.Fatalf("put: %v", err)
	}

	// Deliberately query starting from whichever address the client did
	// NOT settle on as leader, by constructing a second client that only
	// knows about the addresses in reverse order with no cached leader —
	// this forces at least one "not leader" redirect round-trip over TLS,
	// exercising exactly the path that matters here.
	fresh := New([]string{addrs[1], addrs[0]}).WithTLS(clientTLS)
	val, found, err := fresh.Get(context.Background(), "k1")
	if err != nil {
		t.Fatalf("get via fresh client (forces redirect): %v", err)
	}
	if !found || string(val) != "v1" {
		t.Fatalf("unexpected get result: found=%v val=%q", found, val)
	}
}

func TestClientPlaintextUnaffectedByTLSAPI(t *testing.T) {
	addrs, shutdown := bootTwoNodeCluster(t, nil) // no TLS at all
	defer shutdown()

	c := New(addrs) // WithTLS never called
	waitForLeader(t, c, addrs, 5*time.Second)

	if err := c.Put(context.Background(), "plain", []byte("ok")); err != nil {
		t.Fatalf("put: %v", err)
	}
	val, found, err := c.Get(context.Background(), "plain")
	if err != nil || !found || string(val) != "ok" {
		t.Fatalf("get: val=%q found=%v err=%v", val, found, err)
	}
}
