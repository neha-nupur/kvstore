package main

import (
	"context"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/raft"
	"kvstore/internal/shard"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

// bootShard starts one real single-node raft cluster over real TCP, acting
// as one "shard" for the gateway to route to.
func bootShard(t *testing.T, id raft.NodeID) (addr string, shutdown func()) {
	t.Helper()
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	clock := hlc.NewClock(uint64(id), int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)
	tp := transport.NewTCPTransport()

	freeAddr := func() string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("allocating port: %v", err)
		}
		a := ln.Addr().String()
		_ = ln.Close()
		return a
	}
	addr = freeAddr()

	opts := raft.Options{
		ID: id, Addr: addr,
		ElectionTimeoutMin: 50 * time.Millisecond, ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval: 15 * time.Millisecond,
	}
	config := raft.NewConfiguration(map[raft.NodeID]string{id: addr})
	node, err := raft.NewNode(opts, st, engine, tp, config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	engine.SetNode(node)
	node.Start()

	srv := transport.NewServer(addr, node, engine)
	if err := srv.Start(); err != nil {
		t.Fatalf("server start: %v", err)
	}

	return addr, func() {
		_ = srv.Stop()
		node.Stop()
		_ = st.Close()
	}
}

func waitReady(t *testing.T, g *gatewayBackend, key string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		lastErr = g.Put(ctx, key, []byte("warmup"))
		cancel()
		if lastErr == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("shard never became ready for key %q: %v", key, lastErr)
}

func TestGatewayRoutesKeysToCorrectShard(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	addrB, shutdownB := bootShard(t, 2)
	defer shutdownB()

	m := shard.NewMap(map[shard.ID][]string{
		"shard-a": {addrA},
		"shard-b": {addrB},
	})
	g := newGatewayBackend(m)

	// Find one key that routes to each shard so both code paths get
	// exercised (rather than hoping the first key we try happens to land
	// on shard-a).
	var keyA, keyB string
	for i := 0; i < 1000; i++ {
		k := "probe-" + string(rune('a'+i%26)) + string(rune('0'+i%10)) + string(rune(i))
		switch g.ring.ShardFor(k) {
		case "shard-a":
			if keyA == "" {
				keyA = k
			}
		case "shard-b":
			if keyB == "" {
				keyB = k
			}
		}
		if keyA != "" && keyB != "" {
			break
		}
	}
	if keyA == "" || keyB == "" {
		t.Fatal("failed to find probe keys landing on both shards")
	}

	waitReady(t, g, keyA)
	waitReady(t, g, keyB)

	ctx := context.Background()
	if err := g.Put(ctx, keyA, []byte("value-a")); err != nil {
		t.Fatalf("put keyA: %v", err)
	}
	if err := g.Put(ctx, keyB, []byte("value-b")); err != nil {
		t.Fatalf("put keyB: %v", err)
	}

	// Verify the data actually landed on the shard the ring says it
	// should have, by reading directly from each shard's own client
	// rather than through the gateway's routing (which would trivially
	// "work" even if routing were broken, since it always asks the same
	// shard it wrote to).
	directA := g.clients["shard-a"]
	directB := g.clients["shard-b"]

	val, found, err := directA.Get(ctx, keyA)
	if err != nil || !found || string(val) != "value-a" {
		t.Fatalf("keyA not found on shard-a directly: val=%q found=%v err=%v", val, found, err)
	}
	if _, found, _ := directB.Get(ctx, keyA); found {
		t.Fatalf("keyA leaked onto shard-b, routing is broken")
	}

	val, found, err = directB.Get(ctx, keyB)
	if err != nil || !found || string(val) != "value-b" {
		t.Fatalf("keyB not found on shard-b directly: val=%q found=%v err=%v", val, found, err)
	}
	if _, found, _ := directA.Get(ctx, keyB); found {
		t.Fatalf("keyB leaked onto shard-a, routing is broken")
	}
}

func TestGatewayRejectsCrossShardTxn(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	addrB, shutdownB := bootShard(t, 2)
	defer shutdownB()

	m := shard.NewMap(map[shard.ID][]string{
		"shard-a": {addrA},
		"shard-b": {addrB},
	})
	g := newGatewayBackend(m)

	var keyA, keyB string
	for i := 0; i < 1000; i++ {
		k := "xprobe-" + string(rune('a'+i%26)) + string(rune(i))
		switch g.ring.ShardFor(k) {
		case "shard-a":
			if keyA == "" {
				keyA = k
			}
		case "shard-b":
			if keyB == "" {
				keyB = k
			}
		}
		if keyA != "" && keyB != "" {
			break
		}
	}
	waitReady(t, g, keyA)

	err := g.Txn(context.Background(), []transport.KVOp{
		{Kind: transport.OpPut, Key: keyA, Value: []byte("1")},
		{Kind: transport.OpPut, Key: keyB, Value: []byte("2")},
	})
	if err == nil {
		t.Fatal("expected cross-shard txn to be rejected, got nil error")
	}
}

func TestGatewayHTTPStatusEndpoint(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()

	m := shard.NewMap(map[shard.ID][]string{"only": {addrA}})
	g := newGatewayBackend(m)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/api/v1/status", nil)
	g.handleStatus(rr, req)
	if rr.Code != 200 {
		t.Fatalf("status code = %d", rr.Code)
	}
}
