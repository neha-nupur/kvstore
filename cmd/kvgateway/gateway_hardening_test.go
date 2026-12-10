package main

// Gateway hardening + failure-isolation tests.
//
// G1: kvgateway's own handlers decode unbounded request bodies — the same
// hole fixed in internal/httpapi. A single oversized PUT could balloon
// gateway memory, and values flow into a shard's raft log.
//
// S2: when one shard's cluster is down, its keys must fail (promptly, with
// an error) and keys on live shards must keep working with ZERO errors —
// silent wrong-shard success would be data corruption.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"kvstore/internal/shard"
	"kvstore/internal/transport"
)

func TestGatewayPutOversizeValueRejected413(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	m := shard.NewMap(map[shard.ID][]string{"only": {addrA}})
	g := newGatewayBackend(m)
	// Warm the shard on a DIFFERENT key so the post-rejection check below
	// proves "big" was never written (waitReady on "big" itself would
	// leave a warmup value there and false-positive the check).
	waitReady(t, g, "warmup-only")

	big := strings.Repeat("v", 65*1024) // 1 byte over the 64KiB value cap
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/api/v1/kv/big", strings.NewReader(`{"value":"`+big+`"}`))
	g.handleKV(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize value: status=%d body=%.120s, want 413", rr.Code, rr.Body.String())
	}

	// Nothing may have been stored under the rejected key.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, found, _ := g.Get(ctx, "big"); found {
		t.Fatal("oversize value was stored despite 413")
	}
}

func TestGatewayPutRawBodyOverLimitRejected413(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	m := shard.NewMap(map[shard.ID][]string{"only": {addrA}})
	g := newGatewayBackend(m)
	waitReady(t, g, "junk")

	huge := strings.Repeat("a", 2<<20) // 2MiB raw body, over the 1MiB cap
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/api/v1/kv/junk", strings.NewReader(`{"value":"`+huge+`"}`))
	g.handleKV(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("2MiB body: status=%d, want 413", rr.Code)
	}
}

func TestGatewayOversizeKeyRejected414(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	m := shard.NewMap(map[shard.ID][]string{"only": {addrA}})
	g := newGatewayBackend(m)

	longKey := strings.Repeat("k", 300)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/api/v1/kv/"+longKey, strings.NewReader(`{"value":"x"}`))
	g.handleKV(rr, req)
	if rr.Code != http.StatusRequestURITooLong {
		t.Fatalf("oversize key: status=%d, want 414", rr.Code)
	}
}

func TestGatewayTxnOversizeValueRejected413(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	m := shard.NewMap(map[shard.ID][]string{"only": {addrA}})
	g := newGatewayBackend(m)
	waitReady(t, g, "tkey")

	big := strings.Repeat("v", 65*1024)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/txn",
		strings.NewReader(`{"ops":[{"kind":"put","key":"tkey","value":"`+big+`"}]}`))
	g.handleTxn(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("txn oversize value: status=%d, want 413", rr.Code)
	}
}

func TestGatewayShardOutageIsolatesErrorsToDeadShard(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	addrB, shutdownB := bootShard(t, 2)
	defer shutdownA()

	m := shard.NewMap(map[shard.ID][]string{
		"shard-a": {addrA},
		"shard-b": {addrB},
	})
	g := newGatewayBackend(m)

	// Find keys on each shard.
	var keyA, keyB string
	for i := 0; i < 1000 && (keyA == "" || keyB == ""); i++ {
		k := "outage-" + string(rune('a'+i%26)) + string(rune(i))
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
	}
	waitReady(t, g, keyA)
	waitReady(t, g, keyB)

	ctx := context.Background()
	if err := g.Put(ctx, keyA, []byte("a")); err != nil {
		t.Fatalf("seed put keyA: %v", err)
	}
	if err := g.Put(ctx, keyB, []byte("b")); err != nil {
		t.Fatalf("seed put keyB: %v", err)
	}

	// Kill shard-b entirely.
	shutdownB()

	// Live shard: many ops, ZERO errors.
	for i := 0; i < 20; i++ {
		opCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := g.Put(opCtx, keyA, []byte("a")); err != nil {
			cancel()
			t.Fatalf("live shard op %d failed while only the other shard was down: %v", i, err)
		}
		cancel()
	}

	// Dead shard: must ERROR, not hang beyond the op timeout, and never
	// silently succeed by routing elsewhere.
	deadline := time.Now().Add(10 * time.Second)
	for {
		opCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := g.Put(opCtx, keyB, []byte("b"))
		cancel()
		if err != nil {
			break // correct: loud failure
		}
		if time.Now().After(deadline) {
			t.Fatal("dead shard accepted writes — routing sent them somewhere wrong")
		}
		time.Sleep(100 * time.Millisecond)
	}

	// And the previously-written value on the live shard must be intact.
	val, found, err := g.Get(ctx, keyA)
	if err != nil || !found || string(val) != "a" {
		t.Fatalf("live shard data disturbed by other shard's outage: found=%v val=%q err=%v", found, val, err)
	}
}

// compile-guard reference so the transport import stays meaningful if ops change.
var _ = transport.OpPut

func TestGatewayXTxnValidationAndSizeLimits(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	m := shard.NewMap(map[shard.ID][]string{"only": {addrA}})
	g := newTestGatewayWithCoordinator(t, m)

	// 1. Oversize value -> 413
	bigVal := strings.Repeat("v", 65*1024)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/xtxn",
		strings.NewReader(`{"ops":[{"kind":"put","key":"k1","value":"`+bigVal+`"}]}`))
	g.handleXTxn(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("xtxn oversize value: status=%d, want 413", rr.Code)
	}

	// 2. Oversize raw body -> 413
	hugeBody := strings.Repeat("x", 5<<20)
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/xtxn",
		strings.NewReader(`{"ops":[{"kind":"put","key":"k1","value":"`+hugeBody+`"}]}`))
	g.handleXTxn(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("xtxn oversize body: status=%d, want 413", rr.Code)
	}

	// 3. Malformed JSON -> 400
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/xtxn", strings.NewReader(`{"ops":[`))
	g.handleXTxn(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("xtxn malformed JSON: status=%d, want 400", rr.Code)
	}

	// 4. Empty key -> 400
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/xtxn",
		strings.NewReader(`{"ops":[{"kind":"put","key":"","value":"v"}]}`))
	g.handleXTxn(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("xtxn empty key: status=%d, want 400", rr.Code)
	}

	// 5. Too many ops (>128) -> 400
	var ops []string
	for i := 0; i < 129; i++ {
		ops = append(ops, `{"kind":"put","key":"k","value":"v"}`)
	}
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/xtxn",
		strings.NewReader(`{"ops":[`+strings.Join(ops, ",")+`]}`))
	g.handleXTxn(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("xtxn too many ops: status=%d, want 400", rr.Code)
	}
}
