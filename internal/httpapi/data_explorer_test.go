package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"kvstore/internal/dpauth"
	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
	"kvstore/internal/metrics"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

func TestDataExplorerEndpointsSecurityHistoryTTLAndExport(t *testing.T) {
	st, err := raft.OpenStorage(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	defer st.Close()

	clk := hlc.NewClock(1, int64(500*time.Millisecond))
	eng := storage.NewEngine(clk)
	tp := transport.NewTCPTransport()
	node, err := raft.NewNode(raft.Options{
		ID:                 1,
		Addr:               "127.0.0.1:0",
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 80 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
		Clock:              clk,
	}, st, eng, tp, raft.Configuration{
		Voters: map[raft.NodeID]string{1: "127.0.0.1:0"},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)
	node.Start()
	defer node.Stop()

	for i := 0; i < 100 && !node.IsLeader(); i++ {
		time.Sleep(15 * time.Millisecond)
	}
	if !node.IsLeader() {
		t.Fatalf("node never became leader")
	}

	reg := metrics.NewRegistry()
	clientSecret := "dp-client-secret-at-least-32-chars!"
	auth, err := dpauth.NewAuthority(clientSecret)
	if err != nil {
		t.Fatalf("NewAuthority: %v", err)
	}
	verifier, err := dpauth.NewSingleKeyVerifier(clientSecret, "")
	if err != nil {
		t.Fatalf("NewSingleKeyVerifier: %v", err)
	}
	srv := NewServer(Config{
		Listen:                  "127.0.0.1:0",
		Node:                    node,
		Engine:                  eng,
		Metrics:                 reg,
		AdminSecret:             "different-admin-secret-at-least-32-chars",
		ClientAuth:              verifier,
		RequireClientAuth:       true,
		ExplorerCursorSecret:    "cursor-signing-secret-phase9",
		ExplorerRateLimitPerMin: 20,
		ShardID:                 "shard-alpha",
	})

	doReq := func(method, target, tok string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, nil)
		req.RemoteAddr = "127.0.0.1:23456"
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		rec := httptest.NewRecorder()
		srv.mux.ServeHTTP(rec, req)
		return rec
	}

	ctx := t.Context()
	txn1, _ := eng.Begin(ctx)
	txn1.Put("app/config/main", []byte(`{"env":"prod","xss":"<script>alert(1)</script>"}`))
	ts1, err := txn1.Commit(ctx)
	if err != nil {
		t.Fatalf("commit1: %v", err)
	}
	txn2, _ := eng.Begin(ctx)
	txn2.PutWithTTL("app/config/main", []byte(`{"env":"prod","v":2}`), time.Hour)
	txn2.Put("bin/raw", []byte{0x00, 0x01, 0xff, 0xfe})
	ts2, err := txn2.Commit(ctx)
	if err != nil {
		t.Fatalf("commit2: %v", err)
	}
	if ok, _, err := eng.PrepareTxn(ctx, 7777, []mvcc.WriteOp{{Key: "secret/pending", Value: []byte("TOP_SECRET_UNDECIDED")}}); err != nil || !ok {
		t.Fatalf("PrepareTxn failed: ok=%v err=%v", ok, err)
	}

	// 1. Unauthenticated -> 401
	if rec := doReq(http.MethodGet, "/api/v1/data/keys", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", rec.Code)
	}

	// 2. Wrong scope -> 403
	kvOnlyTok, _, _, _ := auth.Issue(dpauth.IssueInput{Subject: "u1", Scopes: []string{dpauth.ScopeKVRead}, TTL: 5 * time.Minute})
	if rec := doReq(http.MethodGet, "/api/v1/data/keys", kvOnlyTok); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 missing data:keys:list scope, got %d", rec.Code)
	}

	// 3. Admin secret cannot be used as client credential -> 401
	if rec := doReq(http.MethodGet, "/api/v1/data/keys", "different-admin-secret-at-least-32-chars"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when presenting admin secret, got %d", rec.Code)
	}

	// 4. Read-only enforcement -> 405 on POST
	fullTok, _, _, _ := auth.Issue(dpauth.IssueInput{
		Subject: "explorer-op",
		Scopes: []string{
			dpauth.ScopeDataRead, dpauth.ScopeDataKeysList, dpauth.ScopeDataHistoryRead,
			dpauth.ScopeDataTxnsRead, dpauth.ScopeDataMetadataRead, dpauth.ScopeDataExport,
		},
		TTL: 5 * time.Minute,
	})
	if rec := doReq(http.MethodPost, "/api/v1/data/keys", fullTok); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on POST, got %d", rec.Code)
	}

	// 5. Paginated listing + cursor validation
	rec := doReq(http.MethodGet, "/api/v1/data/keys?limit=1", fullTok)
	if rec.Code != http.StatusOK {
		t.Fatalf("list keys failed: %d %s", rec.Code, rec.Body.String())
	}
	var listRes explorer.KeyListResult
	_ = json.Unmarshal(rec.Body.Bytes(), &listRes)
	if listRes.Returned != 1 || !listRes.HasMore || listRes.NextCursor == "" || listRes.Items[0].Key != "app/config/main" {
		t.Fatalf("unexpected first page: %+v", listRes)
	}
	if rec := doReq(http.MethodGet, "/api/v1/data/keys?limit=1&prefix=wrong&cursor="+url.QueryEscape(listRes.NextCursor), fullTok); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on cursor query mismatch, got %d", rec.Code)
	}
	rec = doReq(http.MethodGet, "/api/v1/data/keys?limit=1&cursor="+url.QueryEscape(listRes.NextCursor), fullTok)
	if rec.Code != http.StatusOK {
		t.Fatalf("list page 2 failed: %d %s", rec.Code, rec.Body.String())
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &listRes)
	if listRes.Returned != 1 || listRes.Items[0].Key != "bin/raw" || listRes.Items[0].Value.Encoding != explorer.EncodingBinary {
		t.Fatalf("unexpected page 2: %+v", listRes)
	}

	// 6. Base64 key lookup, metadata, history, and version comparison
	b64Bin := base64.RawURLEncoding.EncodeToString([]byte("bin/raw"))
	if rec := doReq(http.MethodGet, "/api/v1/data/key?key_b64="+b64Bin, fullTok); rec.Code != http.StatusOK {
		t.Fatalf("key_b64 lookup failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v1/data/metadata?key="+url.QueryEscape("app/config/main"), fullTok); rec.Code != http.StatusOK {
		t.Fatalf("metadata lookup failed: %d %s", rec.Code, rec.Body.String())
	}
	v1ID := explorer.FormatVersionID(ts1)
	v2ID := explorer.FormatVersionID(ts2)
	if rec := doReq(http.MethodGet, "/api/v1/data/compare?key="+url.QueryEscape("app/config/main")+"&left="+v1ID+"&right="+v2ID, fullTok); rec.Code != http.StatusOK {
		t.Fatalf("compare failed: %d %s", rec.Code, rec.Body.String())
	} else {
		var cmp explorer.VersionComparison
		_ = json.Unmarshal(rec.Body.Bytes(), &cmp)
		if cmp.IdenticalBytes || cmp.SameTTL {
			t.Fatalf("expected differing versions & TTL: %+v", cmp)
		}
	}

	// 7. Transaction inspection hides undecided value/keys
	rec = doReq(http.MethodGet, "/api/v1/data/transactions/7777", fullTok)
	if rec.Code != http.StatusOK {
		t.Fatalf("txn lookup failed: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "TOP_SECRET_UNDECIDED") || strings.Contains(rec.Body.String(), "secret/pending") {
		t.Fatalf("transaction inspection leaked uncommitted data/key: %s", rec.Body.String())
	}

	// 8. Export NDJSON & stats
	if rec := doReq(http.MethodGet, "/api/v1/data/shards/shard-alpha/statistics", fullTok); rec.Code != http.StatusOK {
		t.Fatalf("shard statistics failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v1/data/export?max_items=10", fullTok); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"app/config/main"`) {
		t.Fatalf("export failed: %d %s", rec.Code, rec.Body.String())
	}

	// 9. Rate limiter triggers 429 & increments rejection metric
	hit429 := false
	for i := 0; i < 30; i++ {
		if r := doReq(http.MethodGet, "/api/v1/data/shards/shard-alpha/statistics", fullTok); r.Code == http.StatusTooManyRequests {
			hit429 = true
			break
		}
	}
	if !hit429 {
		t.Fatalf("expected rate limiter 429 after exceeding 20 req/min limit")
	}
	snap := reg.Snapshot()
	if snap.Counters["explorer_rate_limit_rejections_total"] == 0 || snap.Counters["explorer_requests_total"] == 0 {
		t.Fatalf("expected explorer metrics recorded, got %+v", snap.Counters)
	}
}
