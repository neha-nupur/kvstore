package httpapi

// Hardening tests for the HTTP surface. Sizes are deliberately hardcoded
// here (not references to the limits' constants) so these tests fail
// behaviorally — not at compile time — against an unhardened server, and
// so a later bump of a server-side cap shows up as a red test instead of
// silently un-guarding the endpoint.
//
// Cap values these tests assume (see limits.go):
//   key ≤ 256 bytes, value ≤ 64KiB, KV raw body ≤ 1MiB,
//   txn ≤ 128 ops / raw body ≤ 4MiB, AI query text ≤ 8KiB,
//   keys limit / insights n / forecast horizon ≤ 1000.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestHTTPPutOversizeValueRejected413(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	big := strings.Repeat("v", 65*1024) // 1 byte over the 64KiB value cap
	resp, body := tc.do(t, http.MethodPut, "/api/v1/kv/big", `{"value":"`+big+`"}`)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize value: status=%d body=%.120s, want 413", resp.StatusCode, body)
	}
	// And nothing may have been written.
	resp, body = tc.get(t, "/api/v1/kv/big")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get after rejected put: status=%d", resp.StatusCode)
	}
	var got struct {
		Found bool `json:"found"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode get: %v (%s)", err, body)
	}
	if got.Found {
		t.Fatal("oversize value was stored despite 413")
	}
}

func TestHTTPPutRawBodyOverLimitRejected413(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	// 2MiB of garbage: exceeds the raw-body cap before JSON parsing even
	// completes. Must be 413 (size), not 400 (parse).
	huge := strings.Repeat("a", 2<<20)
	resp, body := tc.do(t, http.MethodPut, "/api/v1/kv/junk", `{"value":"`+huge+`"}`)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("2MiB body: status=%d body=%.120s, want 413", resp.StatusCode, body)
	}
}

func TestHTTPOversizeKeyRejected414(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	longKey := strings.Repeat("k", 300) // 44 bytes over the 256-byte key cap
	resp, body := tc.do(t, http.MethodPut, "/api/v1/kv/"+longKey, `{"value":"x"}`)
	if resp.StatusCode != http.StatusRequestURITooLong {
		t.Fatalf("oversize key: status=%d body=%.120s, want 414", resp.StatusCode, body)
	}
	// Same guard on GET and DELETE paths.
	resp, _ = tc.get(t, "/api/v1/kv/"+longKey)
	if resp.StatusCode != http.StatusRequestURITooLong {
		t.Fatalf("oversize key GET: status=%d, want 414", resp.StatusCode)
	}
}

func TestHTTPTxnOpsCountCap400(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	var b strings.Builder
	b.WriteString(`{"ops":[`)
	for i := 0; i < 200; i++ { // 72 over the 128-op cap
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"kind":"put","key":"k%d","value":"v"}`, i)
	}
	b.WriteString(`]}`)
	resp, body := tc.do(t, http.MethodPost, "/api/v1/txn", b.String())
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("200-op txn: status=%d body=%.120s, want 400", resp.StatusCode, body)
	}
}

func TestHTTPTxnOversizeValueRejected413(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	big := strings.Repeat("v", 65*1024)
	resp, body := tc.do(t, http.MethodPost, "/api/v1/txn",
		`{"ops":[{"kind":"put","key":"k","value":"`+big+`"}]}`)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("txn oversize value: status=%d body=%.120s, want 413", resp.StatusCode, body)
	}
}

func TestHTTPAIQueryTextCap413(t *testing.T) {
	tc := bootTestCluster(t, true)
	defer tc.shutdown()

	big := strings.Repeat("x", 9*1024) // 1KiB over the 8KiB query cap
	resp, body := tc.do(t, http.MethodPost, "/api/v1/ai/query", `{"text":"`+big+`"}`)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize NL query: status=%d body=%.120s, want 413", resp.StatusCode, body)
	}
}

func TestHTTPKeysLimitClamped(t *testing.T) {
	tc := bootTestCluster(t, false)
	defer tc.shutdown()

	tc.do(t, http.MethodPut, "/api/v1/kv/lim:1", `{"value":"v"}`)

	resp, body := tc.get(t, "/api/v1/keys?limit=999999")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("keys status=%d body=%s", resp.StatusCode, body)
	}
	var got struct {
		Limit int `json:"limit"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode: %v (%s)", err, body)
	}
	if got.Limit != 1000 {
		t.Fatalf("limit echoed = %d, want clamped to 1000", got.Limit)
	}
}

func TestHTTPLeadershipTransferMalformedBodyIs400(t *testing.T) {
	tc := bootTestCluster(t, true)
	defer tc.shutdown()

	// A type-broken body must be a loud 400, not a silent fall-through to
	// "use whatever the current recommendation says".
	resp, body := tc.doSigned(t, http.MethodPost, "/api/v1/ai/transfer", `{"target":"nope"}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed transfer body: status=%d body=%.120s, want 400", resp.StatusCode, body)
	}
	if !strings.Contains(string(body), "invalid JSON") {
		t.Fatalf("expected an invalid-JSON error, got: %s", body)
	}
}
