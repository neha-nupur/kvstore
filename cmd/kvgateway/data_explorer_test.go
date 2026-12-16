package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kvstore/internal/dpauth"
	"kvstore/internal/explorer"
	"kvstore/internal/shard"
	"kvstore/internal/transport"
)

func TestGatewayDataExplorerMultiShardPaginationPartialAndCoordinator(t *testing.T) {
	addrA, stopA := bootShard(t, 1)
	defer stopA()
	addrB, stopB := bootShard(t, 1)
	time.Sleep(250 * time.Millisecond)

	m, err := shard.ParseMap("shard-a=" + addrA + ",shard-b=" + addrB)
	if err != nil {
		t.Fatalf("ParseMap: %v", err)
	}
	clientSecret := "gw-dp-client-secret-32-bytes-minimum!"
	adminSecret := "gw-dp-admin-secret-32-bytes-minimum!!"
	auth, err := dpauth.NewAuthority(clientSecret)
	if err != nil {
		t.Fatalf("NewAuthority: %v", err)
	}
	verifier, err := dpauth.NewSingleKeyVerifier(clientSecret, "")
	if err != nil {
		t.Fatalf("NewSingleKeyVerifier: %v", err)
	}

	gb := newGatewayBackend(m).WithAuth(verifier, true, true, adminSecret)
	coord, err := newCoordinator(filepath.Join(t.TempDir(), "coord"), gb.clients, gb.ring)
	if err != nil {
		t.Fatalf("newCoordinator: %v", err)
	}
	defer coord.Close()
	gb.WithCoordinator(coord)

	// Install range topology v2 so a..m -> shard-a and m.. -> shard-b deterministically
	topoV2 := shard.TopologySnapshot{
		ClusterID: "cls-exp",
		Version:   2,
		Strategy:  shard.StrategyRange,
		Shards: []shard.ShardDescriptor{
			{ID: "shard-a", State: shard.StateActive, OwnerEpoch: 1, KeyRange: shard.KeyRange{StartKey: "", EndKey: "m"}, TCPAddrs: []string{addrA}},
			{ID: "shard-b", State: shard.StateActive, OwnerEpoch: 1, KeyRange: shard.KeyRange{StartKey: "m", EndKey: ""}, TCPAddrs: []string{addrB}},
		},
	}
	if err := gb.ReloadTopology(topoV2); err != nil {
		stopB()
		t.Fatalf("ReloadTopology: %v", err)
	}

	h := gb.handler()
	tok, _, _, _ := auth.Issue(dpauth.IssueInput{
		Subject: "exp-user",
		Scopes: []string{
			dpauth.ScopeKVWrite, dpauth.ScopeDataRead, dpauth.ScopeDataKeysList,
			dpauth.ScopeDataHistoryRead, dpauth.ScopeDataTxnsRead, dpauth.ScopeDataMetadataRead, dpauth.ScopeDataExport,
		},
		TTL: 5 * time.Minute,
	})

	doAuthGet := func(path string, extraHeaders map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = "127.0.0.1:40001"
		req.Header.Set("Authorization", "Bearer "+tok)
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Write keys to both shards + a cross-shard 2PC transaction
	ctx := t.Context()
	if err := gb.clients["shard-a"].Put(ctx, "a/1", []byte("va1")); err != nil {
		stopB()
		t.Fatalf("Put a/1: %v", err)
	}
	if err := gb.clients["shard-a"].PutWithTTL(ctx, "b/2", []byte(`{"x":1}`), time.Hour); err != nil {
		stopB()
		t.Fatalf("Put b/2: %v", err)
	}
	if err := coord.ExecuteCrossShard(ctx, map[shard.ID][]transport.KVOp{
		"shard-a": {{Kind: transport.OpPut, Key: "c/x", Value: []byte("SECRET_XTXN_VAL_A")}},
		"shard-b": {{Kind: transport.OpPut, Key: "z/y", Value: []byte("SECRET_XTXN_VAL_B")}},
	}); err != nil {
		stopB()
		t.Fatalf("ExecuteCrossShard: %v", err)
	}

	// 1. Stale topology header rejected cleanly -> 409
	if rec := doAuthGet("/api/v1/data/key?key=a/1", map[string]string{"X-KV-Topology-Version": "1"}); rec.Code != http.StatusConflict {
		stopB()
		t.Fatalf("expected 409 on stale topology version header, got %d", rec.Code)
	}

	// 2. Exact key inspection routes to shard-a with topology_version=2
	rec := doAuthGet("/api/v1/data/key?key="+url.QueryEscape("b/2"), nil)
	if rec.Code != http.StatusOK {
		stopB()
		t.Fatalf("inspect b/2 failed: %d %s", rec.Code, rec.Body.String())
	}
	var insp explorer.KeyInspection
	_ = json.Unmarshal(rec.Body.Bytes(), &insp)
	if insp.ShardID != "shard-a" || insp.TopologyVersion != 2 || insp.TTL.State != explorer.TTLActive {
		stopB()
		t.Fatalf("unexpected gateway inspection: %+v", insp)
	}

	// 3. Multi-shard sorted pagination across shard-a and shard-b (limit=2 -> 2 pages cover 4 keys in exact sort order)
	rec = doAuthGet("/api/v1/data/keys?limit=2", nil)
	if rec.Code != http.StatusOK {
		stopB()
		t.Fatalf("gateway list page 1 failed: %d %s", rec.Code, rec.Body.String())
	}
	var page1 explorer.KeyListResult
	_ = json.Unmarshal(rec.Body.Bytes(), &page1)
	if page1.Returned != 2 || !page1.HasMore || page1.Items[0].Key != "a/1" || page1.Items[1].Key != "b/2" {
		stopB()
		t.Fatalf("unexpected page1: %+v", page1)
	}
	rec = doAuthGet("/api/v1/data/keys?limit=2&cursor="+url.QueryEscape(page1.NextCursor), nil)
	if rec.Code != http.StatusOK {
		stopB()
		t.Fatalf("gateway list page 2 failed: %d %s", rec.Code, rec.Body.String())
	}
	var page2 explorer.KeyListResult
	_ = json.Unmarshal(rec.Body.Bytes(), &page2)
	if page2.Returned != 2 || page2.Items[0].Key != "c/x" || page2.Items[1].Key != "z/y" {
		stopB()
		t.Fatalf("unexpected page2: %+v", page2)
	}

	// 4. Bump topology v2 -> v3: stale cursor from v2 rejected with 409 Conflict!
	topoV3 := topoV2.Clone()
	topoV3.Version = 3
	if err := gb.ReloadTopology(topoV3); err != nil {
		stopB()
		t.Fatalf("ReloadTopology v3: %v", err)
	}
	if rec := doAuthGet("/api/v1/data/keys?limit=2&cursor="+url.QueryEscape(page1.NextCursor), nil); rec.Code != http.StatusConflict {
		stopB()
		t.Fatalf("expected 409 cursor_topology_changed after topology bump, got %d %s", rec.Code, rec.Body.String())
	}

	// 5. Coordinator transaction inspection lists committed cross-shard txn WITHOUT leaking raw values!
	rec = doAuthGet("/api/v1/data/transactions", nil)
	if rec.Code != http.StatusOK {
		stopB()
		t.Fatalf("list txns failed: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "SECRET_XTXN_VAL") {
		stopB()
		t.Fatalf("coordinator txn list leaked write values: %s", rec.Body.String())
	}
	var txnList struct {
		Items                []explorer.TransactionInspection `json:"items"`
		CoordinatorAvailable bool                             `json:"coordinator_available"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &txnList)
	if !txnList.CoordinatorAvailable || len(txnList.Items) == 0 || txnList.Items[0].State != "committed" {
		stopB()
		t.Fatalf("unexpected txn list: %+v", txnList)
	}

	// 6. Stop shard-b -> multi-shard list MUST report Partial=true and UnavailableShards=["shard-b"] cleanly!
	stopB()
	rec = doAuthGet("/api/v1/data/keys?limit=10", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("partial list failed: %d %s", rec.Code, rec.Body.String())
	}
	var partRes explorer.KeyListResult
	_ = json.Unmarshal(rec.Body.Bytes(), &partRes)
	if !partRes.Partial || len(partRes.UnavailableShards) != 1 || partRes.UnavailableShards[0] != "shard-b" {
		t.Fatalf("expected explicit partial result reporting shard-b unavailable, got %+v", partRes)
	}
}
