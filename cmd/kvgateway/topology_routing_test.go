package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"kvstore/internal/httpapi"
	"kvstore/internal/shard"
	"kvstore/internal/transport"
)

func doSignedGatewayReq(t *testing.T, handler http.Handler, method, path, secret string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	req.RemoteAddr = "127.0.0.1:45678"
	if err := httpapi.SignAdminRequest(req, secret, body, time.Now().UTC(), fmtNonce(t)); err != nil {
		t.Fatalf("SignAdminRequest: %v", err)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func fmtNonce(t *testing.T) string {
	t.Helper()
	return time.Now().UTC().Format("150405.000000000")
}

func TestGatewayDynamicTopologyReloadStaleCheckIdempotencyAndPending2PC(t *testing.T) {
	// Spin up two isolated real Raft shards using gateway_test helpers.
	addrA, stopA := bootShard(t, 1)
	defer stopA()
	addrB, stopB := bootShard(t, 1)
	defer stopB()
	sAAddrs := []string{addrA}
	sBAddrs := []string{addrB}
	time.Sleep(250 * time.Millisecond)

	m, err := shard.ParseMap("shard-a=" + sAAddrs[0] + ",shard-b=" + sBAddrs[0])
	if err != nil {
		t.Fatalf("ParseMap: %v", err)
	}
	const adminSecret = "gw-phase8-admin-secret-32bytes-minimum!"
	gb := newGatewayBackend(m).WithAuth(nil, false, true, adminSecret)
	coord, err := newCoordinator(filepath.Join(t.TempDir(), "coord"), gb.clients, gb.ring)
	if err != nil {
		t.Fatalf("newCoordinator: %v", err)
	}
	defer coord.Close()
	gb.WithCoordinator(coord)
	h := gb.handler()

	// 1. Reload to version 2 range topology via HMAC-signed endpoint.
	topoV2 := shard.TopologySnapshot{
		ClusterID: "cls-gw",
		Version:   2,
		Strategy:  shard.StrategyRange,
		Shards: []shard.ShardDescriptor{
			{ID: "shard-a", State: shard.StateActive, OwnerEpoch: 2, KeyRange: shard.KeyRange{StartKey: "", EndKey: "m"}, TCPAddrs: sAAddrs},
			{ID: "shard-b", State: shard.StateActive, OwnerEpoch: 2, KeyRange: shard.KeyRange{StartKey: "m", EndKey: ""}, TCPAddrs: sBAddrs},
		},
	}
	rawTopo, _ := json.Marshal(topoV2)
	relRes := doSignedGatewayReq(t, h, http.MethodPost, "/api/v1/cluster/topology/reload", adminSecret, rawTopo)
	if relRes.Code != http.StatusOK {
		t.Fatalf("topology reload failed (%d): %s", relRes.Code, relRes.Body.String())
	}

	// Reject topology downgrade (version 1 < 2).
	topoV1 := topoV2
	topoV1.Version = 1
	rawOld, _ := json.Marshal(topoV1)
	if oldRes := doSignedGatewayReq(t, h, http.MethodPost, "/api/v1/cluster/topology/reload", adminSecret, rawOld); oldRes.Code != http.StatusConflict {
		t.Fatalf("expected 409 on topology version downgrade, got %d", oldRes.Code)
	}

	// Reject client pinned at stale version 1!
	staleReq := httptest.NewRequest(http.MethodGet, "/api/v1/kv/apple", nil)
	staleReq.Header.Set("X-KV-Topology-Version", "1")
	staleRec := httptest.NewRecorder()
	h.ServeHTTP(staleRec, staleReq)
	if staleRec.Code != http.StatusConflict || !bytes.Contains(staleRec.Body.Bytes(), []byte("routing_stale")) {
		t.Fatalf("expected 409 routing_stale, got %d: %s", staleRec.Code, staleRec.Body.String())
	}

	// 2. Write "zulu" -> lands on shard-b cleanly; test Idempotency-Key deduplication & conflict.
	putReq := httptest.NewRequest(http.MethodPut, "/api/v1/kv/zulu", bytes.NewBufferString(`{"value":"v1"}`))
	putReq.Header.Set("Idempotency-Key", "gw-idem-1")
	putRec := httptest.NewRecorder()
	h.ServeHTTP(putRec, putReq)
	if putRec.Code != http.StatusOK || !bytes.Contains(putRec.Body.Bytes(), []byte(`"shard":"shard-b"`)) {
		t.Fatalf("PUT zulu failed (%d): %s", putRec.Code, putRec.Body.String())
	}

	// Identical retry -> X-Idempotent-Replay: true
	replayReq := httptest.NewRequest(http.MethodPut, "/api/v1/kv/zulu", bytes.NewBufferString(`{"value":"v1"}`))
	replayReq.Header.Set("Idempotency-Key", "gw-idem-1")
	replayRec := httptest.NewRecorder()
	h.ServeHTTP(replayRec, replayReq)
	if replayRec.Code != http.StatusOK || replayRec.Header().Get("X-Idempotent-Replay") != "true" {
		t.Fatalf("expected idempotent replay header, got %d %v", replayRec.Code, replayRec.Header())
	}

	// Mismatched payload with same Idempotency-Key -> 409 Conflict!
	conflictReq := httptest.NewRequest(http.MethodPut, "/api/v1/kv/zulu", bytes.NewBufferString(`{"value":"v2"}`))
	conflictReq.Header.Set("Idempotency-Key", "gw-idem-1")
	conflictRec := httptest.NewRecorder()
	h.ServeHTTP(conflictRec, conflictReq)
	if conflictRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 idempotency_conflict, got %d", conflictRec.Code)
	}

	// 3. Verify GET /api/v1/cluster/xtxn/pending detects an undecided WAL begin record!
	if err := coord.appendRecord(coordRecord{
		Kind:   recBegin,
		TxnID:  998877,
		Shards: []shard.ID{"shard-a", "shard-b"},
		Ops:    map[shard.ID][]transport.KVOp{"shard-a": {{Kind: transport.OpPut, Key: "a", Value: []byte("1")}}},
	}); err != nil {
		t.Fatal(err)
	}
	pendRes := doSignedGatewayReq(t, h, http.MethodGet, "/api/v1/cluster/xtxn/pending", adminSecret, nil)
	if pendRes.Code != http.StatusOK || !bytes.Contains(pendRes.Body.Bytes(), []byte(`"pending_count":1`)) {
		t.Fatalf("expected 1 pending 2PC txn in WAL, got %d: %s", pendRes.Code, pendRes.Body.String())
	}
}
