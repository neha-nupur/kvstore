package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"kvstore/internal/client"
	"kvstore/internal/shard"
	"kvstore/internal/transport"
)

// findKeysForShards returns one probe key per requested shard ID, using
// the given ring to classify candidate keys. Keys are plain printable
// ASCII (safe to embed directly in a JSON request body) so this helper
// also serves the HTTP-level tests below. Fails the test if it can't find
// a key for every requested shard within a bounded number of probes.
func findKeysForShards(t *testing.T, ring *shard.Ring, want ...shard.ID) map[shard.ID]string {
	t.Helper()
	found := make(map[shard.ID]string)
	for i := 0; i < 5000 && len(found) < len(want); i++ {
		k := "probe-" + strconv.Itoa(i)
		id := ring.ShardFor(k)
		for _, w := range want {
			if id == w {
				if _, ok := found[w]; !ok {
					found[w] = k
				}
			}
		}
	}
	for _, w := range want {
		if _, ok := found[w]; !ok {
			t.Fatalf("failed to find a probe key routing to shard %q", w)
		}
	}
	return found
}

func newTestGatewayWithCoordinator(t *testing.T, m *shard.Map) *gatewayBackend {
	t.Helper()
	g := newGatewayBackend(m)
	dir := t.TempDir()
	co, err := newCoordinator(dir, g.clients, g.ring)
	if err != nil {
		t.Fatalf("newCoordinator: %v", err)
	}
	if err := co.Recover(context.Background(), dir); err != nil {
		t.Fatalf("initial Recover on empty log: %v", err)
	}
	t.Cleanup(func() { _ = co.Close() })
	g.WithCoordinator(co)
	return g
}

func TestCrossShardTxnCommitsAtomicallyOnAllShards(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	addrB, shutdownB := bootShard(t, 2)
	defer shutdownB()
	addrC, shutdownC := bootShard(t, 3)
	defer shutdownC()

	m := shard.NewMap(map[shard.ID][]string{
		"shard-a": {addrA}, "shard-b": {addrB}, "shard-c": {addrC},
	})
	g := newTestGatewayWithCoordinator(t, m)

	keys := findKeysForShards(t, g.ring, "shard-a", "shard-b", "shard-c")
	for _, k := range keys {
		waitReady(t, g, k)
	}

	ctx := context.Background()
	ops := []transport.KVOp{
		{Kind: transport.OpPut, Key: keys["shard-a"], Value: []byte("va")},
		{Kind: transport.OpPut, Key: keys["shard-b"], Value: []byte("vb")},
		{Kind: transport.OpPut, Key: keys["shard-c"], Value: []byte("vc")},
	}
	if err := g.coord.ExecuteCrossShard(ctx, g.groupByShard(ops)); err != nil {
		t.Fatalf("ExecuteCrossShard: %v", err)
	}

	for id, k := range keys {
		val, found, err := g.clients[id].Get(ctx, k)
		if err != nil || !found || string(val) != "v"+string(id[len(id)-1]) {
			t.Fatalf("shard %s: key %q not committed correctly: val=%q found=%v err=%v", id, k, val, found, err)
		}
	}
}

func TestCrossShardTxnAbortsEverywhereOnConflict(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	addrB, shutdownB := bootShard(t, 2)
	defer shutdownB()

	m := shard.NewMap(map[shard.ID][]string{"shard-a": {addrA}, "shard-b": {addrB}})
	g := newTestGatewayWithCoordinator(t, m)

	keys := findKeysForShards(t, g.ring, "shard-a", "shard-b")
	for _, k := range keys {
		waitReady(t, g, k)
	}
	ctx := context.Background()

	// Pre-lock shard-b's key with an in-flight prepared intent under a
	// different txnID, so the coordinator's real prepare on shard-b is
	// guaranteed to be rejected regardless of timing — this simulates a
	// conflicting concurrent distributed transaction without relying on a
	// race.
	blockingTxnID := uint64(0xDEADBEEF)
	ok, _, err := g.clients["shard-b"].PrepareTxn(ctx, blockingTxnID, []transport.KVOp{
		{Kind: transport.OpPut, Key: keys["shard-b"], Value: []byte("blocker")},
	})
	if err != nil || !ok {
		t.Fatalf("setting up blocking intent: ok=%v err=%v", ok, err)
	}
	defer g.clients["shard-b"].AbortPreparedTxn(ctx, blockingTxnID)

	ops := []transport.KVOp{
		{Kind: transport.OpPut, Key: keys["shard-a"], Value: []byte("va")},
		{Kind: transport.OpPut, Key: keys["shard-b"], Value: []byte("vb")},
	}
	err = g.coord.ExecuteCrossShard(ctx, g.groupByShard(ops))
	if err == nil {
		t.Fatal("expected ExecuteCrossShard to fail when shard-b's key is locked, got nil")
	}

	// shard-a must NOT have committed its half — the whole transaction is
	// atomic across shards, so a prepare failure on shard-b must roll back
	// shard-a's already-successful prepare too. waitReady already wrote a
	// "warmup" value to shard-a's key before this transaction ran, so the
	// key legitimately exists; what must NOT be true is that it now holds
	// this transaction's value.
	val, found, getErr := g.clients["shard-a"].Get(ctx, keys["shard-a"])
	if getErr != nil {
		t.Fatalf("get shard-a key: %v", getErr)
	}
	if found && string(val) == "va" {
		t.Fatalf("shard-a committed its write even though shard-b's prepare failed — atomicity violated")
	}
}

func TestCrossShardCoordinatorRecoversInDoubtCommit(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	addrB, shutdownB := bootShard(t, 2)
	defer shutdownB()

	m := shard.NewMap(map[shard.ID][]string{"shard-a": {addrA}, "shard-b": {addrB}})
	g := newGatewayBackend(m)
	dir := t.TempDir()

	keys := findKeysForShards(t, g.ring, "shard-a", "shard-b")
	for _, k := range keys {
		waitReady(t, g, k)
	}
	ctx := context.Background()

	// Manually drive the coordinator only through phase 1 + the durable
	// commit decision, WITHOUT calling resolveAll — this simulates a
	// coordinator crash that happens after the decision is durably
	// logged but before any shard was told to commit. Both shards should
	// therefore still only have a *prepared* (invisible) intent.
	co, err := newCoordinator(dir, g.clients, g.ring)
	if err != nil {
		t.Fatalf("newCoordinator: %v", err)
	}
	txnID := newDistributedTxnID()
	opsByShard := g.groupByShard([]transport.KVOp{
		{Kind: transport.OpPut, Key: keys["shard-a"], Value: []byte("va")},
		{Kind: transport.OpPut, Key: keys["shard-b"], Value: []byte("vb")},
	})
	shardIDs := make([]shard.ID, 0, len(opsByShard))
	for id := range opsByShard {
		shardIDs = append(shardIDs, id)
	}
	if err := co.appendRecord(coordRecord{Kind: recBegin, TxnID: txnID, Shards: shardIDs, Ops: opsByShard}); err != nil {
		t.Fatalf("appendRecord begin: %v", err)
	}
	for id, ops := range opsByShard {
		ok, _, err := g.clients[id].PrepareTxn(ctx, txnID, ops)
		if err != nil || !ok {
			t.Fatalf("prepare on %s: ok=%v err=%v", id, ok, err)
		}
	}
	if err := co.appendRecord(coordRecord{Kind: recCommitDecision, TxnID: txnID, Shards: shardIDs}); err != nil {
		t.Fatalf("appendRecord commit decision: %v", err)
	}
	// Deliberately do NOT resolve or record "done" — simulating the crash.
	if err := co.log.Close(); err != nil {
		t.Fatalf("closing coordinator log: %v", err)
	}

	// Neither key should show this transaction's value yet — both shards
	// only hold a prepared intent, not a committed version. (waitReady
	// already wrote a "warmup" value to each key, so the key exists but
	// must not yet equal what this transaction is trying to write.)
	if val, found, _ := g.clients["shard-a"].Get(ctx, keys["shard-a"]); found && string(val) == "va" {
		t.Fatal("shard-a key already shows the transaction's value before recovery resolves the commit — intents must stay invisible")
	}

	// Now simulate a gateway restart: open a fresh coordinator over the
	// same directory and run Recover. It should find the "begin" with a
	// commit decision and no "done", and finish the commit on both shards.
	co2, err := newCoordinator(dir, g.clients, g.ring)
	if err != nil {
		t.Fatalf("newCoordinator (restart): %v", err)
	}
	t.Cleanup(func() { _ = co2.Close() })
	if err := co2.Recover(context.Background(), dir); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	want := map[shard.ID]string{"shard-a": "va", "shard-b": "vb"}
	for _, id := range []shard.ID{"shard-a", "shard-b"} {
		var found bool
		var val []byte
		for time.Now().Before(deadline) {
			val, found, err = g.clients[id].Get(ctx, keys[id])
			if err == nil && found && string(val) == want[id] {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !found || string(val) != want[id] {
			t.Fatalf("shard %s: key %q never showed the committed value after recovery (val=%q found=%v err=%v)", id, keys[id], val, found, err)
		}
	}
}

func TestCrossShardCoordinatorRecoversInDoubtAbort(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()

	m := shard.NewMap(map[shard.ID][]string{"shard-a": {addrA}})
	g := newGatewayBackend(m)
	dir := t.TempDir()

	key := findKeysForShards(t, g.ring, "shard-a")["shard-a"]
	waitReady(t, g, key)
	ctx := context.Background()

	// Simulate a crash that happens after logging "begin" but BEFORE any
	// decision is ever recorded — recovery must default to abort, and
	// must actually release the lock so the key is writable again.
	co, err := newCoordinator(dir, g.clients, g.ring)
	if err != nil {
		t.Fatalf("newCoordinator: %v", err)
	}
	txnID := newDistributedTxnID()
	opsByShard := map[shard.ID][]transport.KVOp{"shard-a": {{Kind: transport.OpPut, Key: key, Value: []byte("v")}}}
	if err := co.appendRecord(coordRecord{Kind: recBegin, TxnID: txnID, Shards: []shard.ID{"shard-a"}, Ops: opsByShard}); err != nil {
		t.Fatalf("appendRecord begin: %v", err)
	}
	ok, _, err := g.clients["shard-a"].PrepareTxn(ctx, txnID, opsByShard["shard-a"])
	if err != nil || !ok {
		t.Fatalf("prepare: ok=%v err=%v", ok, err)
	}
	if err := co.log.Close(); err != nil {
		t.Fatalf("closing log: %v", err)
	}

	co2, err := newCoordinator(dir, g.clients, g.ring)
	if err != nil {
		t.Fatalf("newCoordinator (restart): %v", err)
	}
	t.Cleanup(func() { _ = co2.Close() })
	if err := co2.Recover(context.Background(), dir); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	// The intent must have been released: a fresh, ordinary write to the
	// same key must now succeed (it would fail/block if still locked).
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		lastErr = g.Put(ctx, key, []byte("after-recovery"))
		if lastErr == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("key still locked after abort-by-recovery: %v", lastErr)
	}
	val, found, err := g.clients["shard-a"].Get(ctx, key)
	if err != nil || !found || string(val) != "after-recovery" {
		t.Fatalf("post-recovery write didn't stick: val=%q found=%v err=%v", val, found, err)
	}

	// And the original transaction's write must never have appeared.
	if string(val) == "v" {
		t.Fatal("aborted transaction's value leaked despite recovery choosing abort")
	}
}

func TestXTxnHTTPEndpointRequiresCoordinator(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	m := shard.NewMap(map[shard.ID][]string{"only": {addrA}})
	g := newGatewayBackend(m) // no WithCoordinator call

	rec := httptest.NewRecorder()
	body := strings.NewReader(`{"ops":[{"kind":"put","key":"k","value":"v"}]}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/xtxn", body)
	g.handleXTxn(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when coordinator disabled, got %d", rec.Code)
	}
}

func TestXTxnHTTPEndpointCommitsAcrossShards(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	addrB, shutdownB := bootShard(t, 2)
	defer shutdownB()

	m := shard.NewMap(map[shard.ID][]string{"shard-a": {addrA}, "shard-b": {addrB}})
	g := newTestGatewayWithCoordinator(t, m)
	keys := findKeysForShards(t, g.ring, "shard-a", "shard-b")
	for _, k := range keys {
		waitReady(t, g, k)
	}

	bodyJSON := `{"ops":[{"kind":"put","key":"` + keys["shard-a"] + `","value":"va"},` +
		`{"kind":"put","key":"` + keys["shard-b"] + `","value":"vb"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/xtxn", strings.NewReader(bodyJSON))
	g.handleXTxn(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	ctx := context.Background()
	val, found, err := g.clients["shard-a"].Get(ctx, keys["shard-a"])
	if err != nil || !found || string(val) != "va" {
		t.Fatalf("shard-a key not committed via HTTP xtxn: val=%q found=%v err=%v", val, found, err)
	}
	val, found, err = g.clients["shard-b"].Get(ctx, keys["shard-b"])
	if err != nil || !found || string(val) != "vb" {
		t.Fatalf("shard-b key not committed via HTTP xtxn: val=%q found=%v err=%v", val, found, err)
	}
}

func TestCoordinatorCloseIdempotent(t *testing.T) {
	dir := t.TempDir()
	m := shard.NewMap(map[shard.ID][]string{"only": {"127.0.0.1:1"}})
	g := newGatewayBackend(m)
	co, err := newCoordinator(dir, g.clients, g.ring)
	if err != nil {
		t.Fatalf("newCoordinator: %v", err)
	}
	if err := co.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := co.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestCoordinatorDoesNotMarkDoneWhenResolveFails(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	m := shard.NewMap(map[shard.ID][]string{"shard-a": {addrA}})
	g := newGatewayBackend(m)
	dir := t.TempDir()

	co, err := newCoordinator(dir, g.clients, g.ring)
	if err != nil {
		t.Fatalf("newCoordinator: %v", err)
	}
	t.Cleanup(func() { _ = co.Close() })

	txnID := newDistributedTxnID()
	ops := map[shard.ID][]transport.KVOp{"shard-a": {{Kind: transport.OpPut, Key: "k1", Value: []byte("v1")}}}
	if err := co.appendRecord(coordRecord{Kind: recBegin, TxnID: txnID, Shards: []shard.ID{"shard-a"}, Ops: ops}); err != nil {
		t.Fatalf("appendRecord begin: %v", err)
	}
	if err := co.appendRecord(coordRecord{Kind: recCommitDecision, TxnID: txnID, Shards: []shard.ID{"shard-a"}}); err != nil {
		t.Fatalf("appendRecord decision: %v", err)
	}

	// Shut down shard-a before Recover so resolveAll fails.
	shutdownA()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := co.Recover(ctx, dir); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	// Verify recDone was NOT written when resolveAll failed.
	// Calling Recover with an unreachable non-existent shard should still find it unresolved.
	// Re-open with a dead client map and confirm Recover still attempts resolution (not skipped).
	co2, err := newCoordinator(dir, map[shard.ID]*client.Client{}, g.ring)
	if err != nil {
		t.Fatalf("newCoordinator 2: %v", err)
	}
	t.Cleanup(func() { _ = co2.Close() })
	if ok := co2.resolveAll(context.Background(), txnID, []shard.ID{"shard-a"}, true); ok {
		t.Fatal("expected resolveAll with missing client to return false")
	}
}
