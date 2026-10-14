package httpapi

import (
	"encoding/json"
	"net/http"
	"testing"
)

// The usage endpoint must expose the rules-vs-LLM split and (when a
// backend is present) the backend's call counters.
func TestHTTPAIUsageEndpoint(t *testing.T) {
	tc := bootTestCluster(t, true)
	defer tc.shutdown()

	// One rules-answered query (keycount is a rule), one LLM-intent query
	// that degrades to rules (no backend configured in this cluster).
	tc.do(t, http.MethodPost, "/api/v1/ai/query", `{"text":"how many keys"}`)
	tc.do(t, http.MethodPost, "/api/v1/ai/query", `{"text":"frobnicate the wigwam"}`)

	resp, body := tc.get(t, "/api/v1/ai/usage")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("usage status=%d body=%s", resp.StatusCode, body)
	}
	var got struct {
		NLQueries struct {
			RulesAnswered uint64 `json:"rules_answered"`
			LLMAnswered   uint64 `json:"llm_answered"`
			LLMFailures   uint64 `json:"llm_failures"`
		} `json:"nl_queries"`
		LLMBackend *struct {
			Calls uint64 `json:"calls"`
		} `json:"llm_backend"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode usage: %v (%s)", err, body)
	}
	if got.NLQueries.RulesAnswered != 2 || got.NLQueries.LLMFailures != 0 {
		t.Fatalf("no-backend cluster: want rules=2 failures=0 (gibberish is rules traffic when no LLM is configured), got %+v", got.NLQueries)
	}
	if got.LLMBackend != nil {
		t.Fatalf("llm_backend should be null with no backend configured, got %+v", got.LLMBackend)
	}

	// And the endpoint must 404 cleanly with AI disabled.
	tc2 := bootTestCluster(t, false)
	defer tc2.shutdown()
	resp, _ = tc2.get(t, "/api/v1/ai/usage")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("usage with AI disabled: status=%d, want 404", resp.StatusCode)
	}
}
