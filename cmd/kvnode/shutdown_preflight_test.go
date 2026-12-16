package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"kvstore/internal/client"
	"kvstore/internal/hlc"
	"kvstore/internal/httpapi"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

func TestValidateKVNodePreflight(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeTestCertPair(t, dir)

	validProd := kvnodePreflightConfig{
		ID:                      1,
		Env:                     "production",
		ListenAddr:              "127.0.0.1:9001",
		HTTPListen:              "127.0.0.1:8081",
		TLSEnabled:              true,
		TLSCert:                 certPath,
		TLSKey:                  keyPath,
		HTTPTLSEnabled:          true,
		HTTPTLSCert:             certPath,
		HTTPTLSKey:              keyPath,
		AdminSecret:             "prod-admin-hmac-secret-32-bytes!",
		ClientAuthSecret:        "prod-client-auth-secret-32-byte!",
		ShutdownGrace:           5 * time.Second,
		ShutdownTransferTimeout: 5 * time.Second,
	}
	if err := validateKVNodePreflight(validProd); err != nil {
		t.Fatalf("valid production preflight failed: %v", err)
	}

	// Production rejects missing TCP TLS, missing HTTP TLS, reused secrets, weak secrets, insecure-dev flag.
	badCases := []struct {
		name   string
		mutate func(*kvnodePreflightConfig)
	}{
		{"no tcp tls", func(c *kvnodePreflightConfig) { c.TLSEnabled = false }},
		{"self-signed tcp tls in prod", func(c *kvnodePreflightConfig) { c.TLSCert = ""; c.TLSKey = "" }},
		{"no http tls", func(c *kvnodePreflightConfig) { c.HTTPTLSEnabled = false }},
		{"reused client/admin secret", func(c *kvnodePreflightConfig) { c.ClientAuthSecret = c.AdminSecret }},
		{"weak client secret", func(c *kvnodePreflightConfig) { c.ClientAuthSecret = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }},
		{"missing admin secret", func(c *kvnodePreflightConfig) { c.AdminSecret = "" }},
		{"insecure dev flag in prod", func(c *kvnodePreflightConfig) { c.HTTPTLSAllowInsecureDev = true }},
		{"bad cert path", func(c *kvnodePreflightConfig) { c.HTTPTLSCert = filepath.Join(dir, "missing.crt") }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := validProd
			tc.mutate(&cp)
			if err := validateKVNodePreflight(cp); err == nil {
				t.Fatalf("expected preflight failure for %s", tc.name)
			}
		})
	}
}

func TestKVNodeGracefulShutdownTransfersLeadershipAndPreservesWAL(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	type nodeBundle struct {
		id     raft.NodeID
		dir    string
		addr   string
		st     *raft.Storage
		engine *storage.Engine
		node   *raft.Node
		tcp    *transport.Server
		http   *httpapi.Server
	}

	peers := make(map[raft.NodeID]string)
	dirs := make(map[raft.NodeID]string)
	addrs := make([]string, 0, 3)
	for i := 1; i <= 3; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve tcp port: %v", err)
		}
		a := ln.Addr().String()
		_ = ln.Close()
		peers[raft.NodeID(i)] = a
		dirs[raft.NodeID(i)] = t.TempDir()
		addrs = append(addrs, a)
	}

	bundles := make(map[raft.NodeID]*nodeBundle, 3)
	for i := 1; i <= 3; i++ {
		id := raft.NodeID(i)
		st, err := raft.OpenStorage(dirs[id])
		if err != nil {
			t.Fatalf("OpenStorage %d: %v", i, err)
		}
		eng := storage.NewEngine(hlc.NewClock(uint64(id), int64(500*time.Millisecond)))
		n, err := raft.NewNode(raft.Options{
			ID:                 id,
			Addr:               peers[id],
			ElectionTimeoutMin: 80 * time.Millisecond,
			ElectionTimeoutMax: 160 * time.Millisecond,
			HeartbeatInterval:  20 * time.Millisecond,
		}, st, eng, transport.NewTCPTransport(), raft.NewConfiguration(peers))
		if err != nil {
			t.Fatalf("NewNode %d: %v", i, err)
		}
		eng.SetNode(n)
		n.Start()

		reg := metrics.NewRegistry()
		tcpSrv := transport.NewServer(peers[id], n, eng).WithMetrics(reg)
		if err := tcpSrv.Start(); err != nil {
			t.Fatalf("tcpSrv.Start %d: %v", i, err)
		}
		httpSrv := httpapi.NewServer(httpapi.Config{
			Listen:  "127.0.0.1:0",
			Node:    n,
			Engine:  eng,
			KV:      client.New(addrs),
			Metrics: reg,
			SelfID:  uint64(id),
		})
		if err := httpSrv.Start(); err != nil {
			t.Fatalf("httpSrv.Start %d: %v", i, err)
		}
		bundles[id] = &nodeBundle{id: id, dir: dirs[id], addr: peers[id], st: st, engine: eng, node: n, tcp: tcpSrv, http: httpSrv}
	}

	t.Cleanup(func() {
		for _, b := range bundles {
			_ = executeGracefulShutdown(context.Background(), gracefulShutdownDeps{
				Node: b.node, Engine: b.engine, Storage: b.st, TCPServer: b.tcp, HTTPServer: b.http,
				GracePeriod: time.Second,
			})
		}
	})

	// Commit data through leader and wait for followers to catch up.
	cli := client.New(addrs)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		err := cli.Put(ctx, "durable-key", []byte("durable-val"))
		cancel()
		if err == nil {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	time.Sleep(250 * time.Millisecond)

	var leader *nodeBundle
	for _, b := range bundles {
		if b.node.IsLeader() {
			leader = b
			break
		}
	}
	if leader == nil {
		t.Fatal("expected leader to be elected")
	}

	// Shut down the leader with TransferLeadership=true.
	res := executeGracefulShutdown(context.Background(), gracefulShutdownDeps{
		Node:               leader.node,
		Engine:             leader.engine,
		Storage:            leader.st,
		TCPServer:          leader.tcp,
		HTTPServer:         leader.http,
		TransferLeadership: true,
		TransferTimeout:    4 * time.Second,
		GracePeriod:        2 * time.Second,
	})
	delete(bundles, leader.id)

	if !res.TransferAttempted || !res.TransferVerified || res.NewLeaderID == 0 || res.NewLeaderID == leader.id {
		t.Fatalf("expected verified leadership transfer on shutdown, got %+v", res)
	}

	// Remaining 2-voter quorum stays operational and serves committed key.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	val, found, err := cli.Get(ctx, "durable-key")
	if err != nil || !found || string(val) != "durable-val" {
		t.Fatalf("post-shutdown read got (%q, %v, %v)", val, found, err)
	}

	// New HTTP requests to the stopped leader are refused; reopening WAL preserves entries.
	if _, err := http.Get(fmt.Sprintf("http://%s/api/v1/health", leader.http.Addr())); err == nil {
		t.Fatal("expected closed leader HTTP endpoint to refuse connections")
	}
	reopened, err := raft.OpenStorage(leader.dir)
	if err != nil {
		t.Fatalf("reopen leader WAL storage: %v", err)
	}
	entries, err := reopened.LoadAllEntries()
	_ = reopened.Close()
	if err != nil || len(entries) == 0 {
		t.Fatalf("expected durable WAL entries after shutdown, got len=%d err=%v", len(entries), err)
	}

	// Follower shutdown should not attempt leadership transfer.
	var follower *nodeBundle
	for _, b := range bundles {
		if !b.node.IsLeader() {
			follower = b
			break
		}
	}
	if follower != nil {
		fRes := executeGracefulShutdown(context.Background(), gracefulShutdownDeps{
			Node: follower.node, Engine: follower.engine, Storage: follower.st, TCPServer: follower.tcp, HTTPServer: follower.http,
			TransferLeadership: true, GracePeriod: time.Second,
		})
		delete(bundles, follower.id)
		if fRes.TransferAttempted || fRes.Err != nil {
			t.Fatalf("follower shutdown should not transfer leadership or error, got %+v", fRes)
		}
	}

	// Shut down remaining bundle and verify goroutines return near baseline cleanly.
	for id, b := range bundles {
		_ = executeGracefulShutdown(context.Background(), gracefulShutdownDeps{
			Node: b.node, Engine: b.engine, Storage: b.st, TCPServer: b.tcp, HTTPServer: b.http,
			TransferLeadership: false, GracePeriod: time.Second,
		})
		delete(bundles, id)
	}
	time.Sleep(150 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > baseGoroutines+8 {
		t.Fatalf("possible goroutine leak on shutdown: before=%d after=%d", baseGoroutines, after)
	}
}
