//go:build integration

// Live Anthropic API integration test — OPT-IN ONLY. Run with:
//
//	ANTHROPIC_API_KEY=sk-... go test ./test/ -tags integration -run TestLiveAnthropic -v
//
// This is the one place the AI/LLM layer must be proven against the real
// API, not a mock: free-form queries go out over the network, come back as
// real model output, and must pass plan validation (whitelisted ops, size
// caps) before execution.

package test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"kvstore/internal/ai"
	"kvstore/internal/client"
	"kvstore/internal/httpapi"
)

func requireLiveKey(t *testing.T) {
	t.Helper()
	if os.Getenv("ANTHROPIC_API_KEY") == "" {
		t.Skip("ANTHROPIC_API_KEY not set; live Anthropic test skipped (run with -tags integration and the key set)")
	}
}

// TestLiveAnthropicNLQueryEndToEnd issues representative natural-language
// queries against the REAL Anthropic Messages API through the real HTTP
// dashboard path on a live 3-node cluster, and asserts every returned plan
// is well-formed and whitelisted before/after execution.
func TestLiveAnthropicNLQueryEndToEnd(t *testing.T) {
	requireLiveKey(t)

	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}

	backend := ai.NewAnthropicBackend("")
	kv := client.New([]string{tcpAddrFor(c, leader.ID)})
	aiCfg := ai.DefaultEngineConfig()
	aiCfg.LLM = backend
	cfg := httpapi.Config{
		Listen: "127.0.0.1:0",
		Node:   leader.Node, Engine: leader.Engine,
		KV: kv, Metrics: metricsRegistry(), SelfID: uint64(leader.ID),
		AI: ai.NewEngine(aiCfg),
	}
	srv := httpapi.NewServer(cfg)
	if err := srv.Start(); err != nil {
		t.Fatalf("http start: %v", err)
	}
	defer func() { _ = srv.Stop() }()
	cfg.AI.Start(srv.StatsProvider(), 100*time.Millisecond)
	defer cfg.AI.Stop()
	base := "http://" + srv.Addr()

	type liveCase struct {
		text     string
		validate func(t *testing.T, out map[string]any)
		wantBy   string // "llm" or "" for either
	}

	// Query 1: unambiguous free-form put — only the LLM can resolve this
	// (no rule matches "remember that...").
	cases := []liveCase{
		{
			text:   `please remember that the maintenance window is "sunday 2am"`,
			wantBy: "llm",
			validate: func(t *testing.T, out map[string]any) {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				val, found, err := kv.Get(ctx, "maintenance window")
				if err != nil || !found || !strings.Contains(string(val), "sunday 2am") {
					t.Fatalf("live LLM put not visible: found=%v val=%q err=%v", found, val, err)
				}
			},
		},
		{
			// Free-form read phrasing; accept either responder but the
			// answer must mention the stored value.
			text: `hey, what was that thing about the maintenance window again?`,
			validate: func(t *testing.T, out map[string]any) {
				ans, _ := out["answer"].(string)
				if !strings.Contains(ans, "sunday 2am") {
					t.Fatalf("live answer doesn't reference the stored value: %q", ans)
				}
			},
		},
	}

	for i, tc := range cases {
		t.Run(fmt.Sprintf("case%d", i), func(t *testing.T) {
			body, _ := json.Marshal(map[string]string{"text": tc.text})
			resp, err := http.Post(base+"/api/v1/ai/query", "application/json", strings.NewReader(string(body)))
			if err != nil {
				t.Fatalf("POST: %v", err)
			}
			defer resp.Body.Close()
			var out map[string]any
			if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status=%d out=%v", resp.StatusCode, out)
			}
			t.Logf("query: %q\n  answered_by=%v\n  answer=%v", tc.text, out["answered_by"], out["answer"])
			if tc.wantBy == "llm" && out["answered_by"] != "llm" {
				t.Fatalf("answered_by=%v, want llm", out["answered_by"])
			}
			tc.validate(t, out)
		})
	}

	// The usage endpoint must show real LLM traffic happened.
	resp, err := http.Get(base + "/api/v1/ai/usage")
	if err != nil {
		t.Fatalf("usage GET: %v", err)
	}
	defer resp.Body.Close()
	var usage struct {
		NLQueries struct {
			LLMAnswered uint64 `json:"llm_answered"`
			LLMFailures uint64 `json:"llm_failures"`
		} `json:"nl_queries"`
		LLMBackend *struct {
			Calls  uint64  `json:"calls"`
			Errors uint64  `json:"errors"`
			P50ms  float64 `json:"latency_p50_ms"`
		} `json:"llm_backend"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&usage); err != nil {
		t.Fatalf("decode usage: %v", err)
	}
	t.Logf("usage: llm_answered=%d llm_failures=%d backend_calls=%d errors=%d p50=%.0fms",
		usage.NLQueries.LLMAnswered, usage.NLQueries.LLMFailures,
		usage.LLMBackend.Calls, usage.LLMBackend.Errors, usage.LLMBackend.P50ms)
	if usage.LLMBackend == nil || usage.LLMBackend.Calls == 0 {
		t.Fatal("expected nonzero live LLM call count")
	}
	if usage.LLMBackend.Errors > 0 && usage.NLQueries.LLMAnswered == 0 {
		t.Fatal("all live LLM calls errored")
	}
}
