package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"kvstore/internal/ai"
	"kvstore/internal/client"
	"kvstore/internal/hlc"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

// testCluster boots one real single-node raft cluster over real TCP (the
// same pattern used by internal/transport's integration tests) plus a
// client.Client pointed at it, and wraps everything in an httpapi.Server.
// Every handler in this package is exercised against this, not a mock —
// consistent with the project's existing bar for "tested" (PLAN.md §4.5).
type testCluster struct {
	httpSrv  *Server
	node     *raft.Node
	engine   *storage.Engine
	kv       *client.Client
	reg      *metrics.Registry
	aiEng    *ai.Engine
	base     string
	shutdown func()
}

func bootTestCluster(t *testing.T, withAI bool) *testCluster {
	t.Helper()
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	clock := hlc.NewClock(1, int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)
	tp := transport.NewTCPTransport()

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

	reg := metrics.NewRegistry()
	tcpSrv := transport.NewServer("127.0.0.1:0", node, engine).WithMetrics(reg)
	if err := tcpSrv.Start(); err != nil {
		t.Fatalf("tcp server start: %v", err)
	}

	kv := client.New([]string{tcpSrv.Addr()})

	var aiEng *ai.Engine
	if withAI {
		aiEng = ai.NewEngine(ai.DefaultEngineConfig())
	}

	httpSrv := NewServer(Config{
		Listen: "127.0.0.1:0",
		Node:   node, Engine: engine, KV: kv, Metrics: reg, AI: aiEng,
		SelfID:      1,
		AdminSecret: "test-admin-secret",
	})
	if err := httpSrv.Start(); err != nil {
		t.Fatalf("http server start: %v", err)
	}
	if aiEng != nil {
		aiEng.Start(httpSrv.StatsProvider(), 50*time.Millisecond)
	}

	tc := &testCluster{
		httpSrv: httpSrv, node: node, engine: engine, kv: kv, reg: reg, aiEng: aiEng,
		base: "http://" + httpSrv.Addr(),
	}
	tc.shutdown = func() {
		if aiEng != nil {
			aiEng.Stop()
		}
		_ = httpSrv.Stop()
		_ = tcpSrv.Stop()
		node.Stop()
		_ = st.Close()
	}

	tc.waitForLeader(t)
	return tc
}

func (tc *testCluster) waitForLeader(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		err := tc.kv.Put(ctx, "__warmup__", []byte("x"))
		cancel()
		if err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader elected within timeout")
}

func (tc *testCluster) get(t *testing.T, path string) (*http.Response, []byte) {
	t.Helper()
	resp, err := http.Get(tc.base + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}

func (tc *testCluster) doSigned(t *testing.T, method, path, body string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, tc.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	nonce := fmt.Sprintf("test-%d", time.Now().UnixNano())
	if err := SignAdminRequest(req, "test-admin-secret", []byte(body), time.Now(), nonce); err != nil {
		t.Fatalf("SignAdminRequest: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}

func (tc *testCluster) do(t *testing.T, method, path, body string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, tc.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("building request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	buf := new(bytes.Buffer)
	buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}

func TestHTTPKVRoundTrip(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	resp, body := tc.do(t, http.MethodPut, "/api/v1/kv/greeting", `{"value":"hello world"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put status=%d body=%s", resp.StatusCode, body)
	}

	resp, body = tc.get(t, "/api/v1/kv/greeting")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get status=%d body=%s", resp.StatusCode, body)
	}
	var got struct {
		Key, Value string
		Found      bool
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decoding: %v (%s)", err, body)
	}
	if !got.Found || got.Value != "hello world" {
		t.Fatalf("unexpected get result: %+v", got)
	}

	resp, _ = tc.do(t, http.MethodDelete, "/api/v1/kv/greeting", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete status=%d", resp.StatusCode)
	}
	_, body = tc.get(t, "/api/v1/kv/greeting")
	json.Unmarshal(body, &got)
	if got.Found {
		t.Fatalf("expected not found after delete, got %+v", got)
	}
}

func TestHTTPKVMissingKeyPathIs400(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()
	resp, _ := tc.get(t, "/api/v1/kv/")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d, want 400", resp.StatusCode)
	}
}

func TestHTTPTxn(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	body := `{"ops":[{"kind":"put","key":"a","value":"1"},{"kind":"put","key":"b","value":"2"}]}`
	resp, respBody := tc.do(t, http.MethodPost, "/api/v1/txn", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("txn status=%d body=%s", resp.StatusCode, respBody)
	}

	_, b := tc.get(t, "/api/v1/kv/a")
	if !strings.Contains(string(b), `"1"`) {
		t.Fatalf("key a not set correctly: %s", b)
	}
}

func TestHTTPTxnRejectsUnknownOpKind(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()
	resp, _ := tc.do(t, http.MethodPost, "/api/v1/txn", `{"ops":[{"kind":"bogus","key":"a"}]}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d, want 400", resp.StatusCode)
	}
}

func TestHTTPKeysBrowser(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	tc.do(t, http.MethodPut, "/api/v1/kv/user:1", `{"value":"alice"}`)
	tc.do(t, http.MethodPut, "/api/v1/kv/user:2", `{"value":"bob"}`)
	tc.do(t, http.MethodPut, "/api/v1/kv/order:1", `{"value":"x"}`)

	_, body := tc.get(t, "/api/v1/keys?prefix=user:")
	var got struct {
		Keys []struct{ Key, Value string }
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got.Keys) != 2 {
		t.Fatalf("expected 2 keys with prefix user:, got %d (%s)", len(got.Keys), body)
	}
}

func TestHTTPStatus(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()
	resp, body := tc.get(t, "/api/v1/status")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	var got nodeStatusJSON
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode: %v (%s)", err, body)
	}
	if got.NodeID != 1 {
		t.Fatalf("node_id = %d, want 1", got.NodeID)
	}
	if !got.HasLeader {
		t.Fatalf("expected has_leader=true, got %+v", got)
	}
}

func TestHTTPMetricsPromAndJSON(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()
	tc.do(t, http.MethodPut, "/api/v1/kv/x", `{"value":"y"}`)

	resp, body := tc.get(t, "/api/v1/metrics")
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "kvstore_ops_total") {
		t.Fatalf("prom metrics missing expected series: status=%d body=%s", resp.StatusCode, body)
	}

	_, body = tc.get(t, "/api/v1/metrics.json")
	var snap metrics.Snapshot
	if err := json.Unmarshal(body, &snap); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if snap.Counters["ops_total"] == 0 {
		t.Fatalf("expected nonzero ops_total, got %+v", snap.Counters)
	}
}

func TestHTTPAIDisabledReturns404(t *testing.T) {
	tc := bootTestCluster(t, false) // AI disabled
	defer tc.shutdown()
	resp, _ := tc.get(t, "/api/v1/ai/insights")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status=%d, want 404 when AI disabled", resp.StatusCode)
	}
}

func TestHTTPAIQueryAnswersKeyCount(t *testing.T) {
	tc := bootTestCluster(t, true) // AI enabled
	defer tc.shutdown()

	tc.do(t, http.MethodPut, "/api/v1/kv/only-key", `{"value":"v"}`)

	resp, body := tc.do(t, http.MethodPost, "/api/v1/ai/query", `{"text":"how many keys"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	var got struct {
		Answer     string `json:"answer"`
		AnsweredBy string `json:"answered_by"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.AnsweredBy != "rules" {
		t.Fatalf("answered_by = %q, want rules", got.AnsweredBy)
	}
	if !strings.Contains(got.Answer, "key") {
		t.Fatalf("unexpected answer: %q", got.Answer)
	}
}

func TestHTTPAIQueryEmptyTextIs400(t *testing.T) {
	tc := bootTestCluster(t, true)
	defer tc.shutdown()
	resp, _ := tc.do(t, http.MethodPost, "/api/v1/ai/query", `{"text":""}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d, want 400", resp.StatusCode)
	}
}

func TestHTTPAIInsightsAndAnomaliesEndpointsWork(t *testing.T) {
	tc := bootTestCluster(t, true)
	defer tc.shutdown()

	// Drive enough traffic that the AI sampling loop has something to
	// observe; we don't assert a specific anomaly fired (that's covered
	// exhaustively by internal/ai's own tests), just that the endpoints
	// are wired and return well-formed JSON.
	for i := 0; i < 5; i++ {
		tc.do(t, http.MethodPut, fmt.Sprintf("/api/v1/kv/k%d", i), `{"value":"v"}`)
	}
	time.Sleep(200 * time.Millisecond)

	resp, body := tc.get(t, "/api/v1/ai/insights")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("insights status=%d", resp.StatusCode)
	}
	var insights []map[string]any
	if err := json.Unmarshal(body, &insights); err != nil {
		t.Fatalf("decode insights: %v (%s)", err, body)
	}

	resp, body = tc.get(t, "/api/v1/ai/anomalies")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("anomalies status=%d", resp.StatusCode)
	}
	var series []map[string]any
	if err := json.Unmarshal(body, &series); err != nil {
		t.Fatalf("decode anomalies: %v (%s)", err, body)
	}

	resp, _ = tc.get(t, "/api/v1/ai/recommendation")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("recommendation status=%d", resp.StatusCode)
	}
	resp, _ = tc.get(t, "/api/v1/ai/tuning")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("tuning status=%d", resp.StatusCode)
	}
}

func TestHTTPDashboardServesHTML(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	resp, body := tc.get(t, "/")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	if !strings.Contains(string(body), "control room") {
		t.Fatalf("dashboard HTML missing expected content")
	}

	resp, body = tc.get(t, "/dashboard")
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "<html") {
		t.Fatalf("dashboard alt route broken: status=%d", resp.StatusCode)
	}
}

func TestHTTPSSEDeliversConnectedEvent(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, tc.base+"/api/v1/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE connect: %v", err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	reader := bufio.NewReader(resp.Body)
	deadline := time.Now().Add(2 * time.Second)
	var sawConnected bool
	for time.Now().Before(deadline) {
		line, err := reader.ReadString('\n')
		if err != nil {
			break
		}
		if strings.Contains(line, "event: connected") {
			sawConnected = true
			break
		}
	}
	if !sawConnected {
		t.Fatal("never received the initial SSE 'connected' event")
	}
}

func TestHTTPSSEBroadcastsMetricsTick(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, tc.base+"/api/v1/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE connect: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	deadline := time.Now().Add(4 * time.Second)
	var sawMetrics bool
	for time.Now().Before(deadline) {
		line, err := reader.ReadString('\n')
		if err != nil {
			break
		}
		if strings.Contains(line, "event: metrics") {
			sawMetrics = true
			break
		}
	}
	if !sawMetrics {
		t.Fatal("never received a 'metrics' SSE tick within the tick interval")
	}
}

func TestHTTPLeadershipTransferWithExplicitTarget(t *testing.T) {
	// This exercises the HTTP endpoint against a real single-node cluster,
	// where the only "valid" transfer target is the node itself — which
	// TransferLeadership correctly rejects (ErrTransferSelf), confirming
	// the endpoint plumbs the error straight through rather than hanging
	// or panicking. The full multi-node, actually-succeeds path is
	// covered by test/leadership_transfer_test.go against the real raft
	// package directly; duplicating a multi-node boot here would just be
	// a slower version of the same coverage.
	tc := bootTestCluster(t, true)
	defer tc.shutdown()

	resp, body := tc.doSigned(t, http.MethodPost, "/api/v1/ai/transfer", `{"target":1}`)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status=%d body=%s, want 409 (self-transfer rejected)", resp.StatusCode, body)
	}
}

func TestHTTPLeadershipTransferNoTargetNoRecommendationIs400(t *testing.T) {
	tc := bootTestCluster(t, true)
	defer tc.shutdown()

	resp, body := tc.doSigned(t, http.MethodPost, "/api/v1/ai/transfer", `{}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400 when there's no target and no recommendation", resp.StatusCode, body)
	}
}

func TestHTTPLeadershipTransferRequiresAI(t *testing.T) {
	tc := bootTestCluster(t, false) // AI disabled
	defer tc.shutdown()

	resp, _ := tc.doSigned(t, http.MethodPost, "/api/v1/ai/transfer", `{"target":1}`)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status=%d, want 404 when AI is disabled", resp.StatusCode)
	}
}

func TestHTTPDashboardDoesNotLeakAdminSecretOrPersistCredentials(t *testing.T) {
	tc := bootTestCluster(t, true)
	defer tc.shutdown()

	resp, body := tc.get(t, "/dashboard")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("dashboard status=%d", resp.StatusCode)
	}
	html := string(body)
	if strings.Contains(html, "test-admin-secret") {
		t.Fatal("embedded dashboard leaked server AdminSecret")
	}
	for _, forbidden := range []string{"localStorage", "sessionStorage", "document.cookie"} {
		if strings.Contains(html, forbidden) {
			t.Fatalf("dashboard must not persist secrets in %s", forbidden)
		}
	}
	for _, required := range []string{"X-KV-Timestamp", "X-KV-Nonce", "X-KV-Signature", "webCrypto.subtle", "clearTransferAuthState"} {
		if !strings.Contains(html, required) {
			t.Fatalf("dashboard missing expected HMAC auth integration element %q", required)
		}
	}
}
