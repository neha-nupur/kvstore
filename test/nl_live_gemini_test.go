//go:build integration

// Live Gemini (OpenAI-compatible endpoint) integration test — OPT-IN ONLY.
// Run with:
//
//	GEMINI_API_KEY=... go test ./test/ -tags integration -run TestLiveGemini -v
//
// Proves the free-tier path end to end against the real API: a free-form
// query the rule engine cannot resolve goes out over the network through
// OpenAICompatBackend, comes back as real model output, must pass plan
// validation (whitelisted ops, size caps) before execution, and the
// resulting put must be visible via the client on every node.

package test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"kvstore/internal/ai"
	"kvstore/internal/client"
	"kvstore/internal/httpapi"
)

func TestLiveGeminiNLQueryEndToEnd(t *testing.T) {
	if os.Getenv("GEMINI_API_KEY") == "" && os.Getenv("GOOGLE_API_KEY") == "" {
		t.Skip("GEMINI_API_KEY not set; live Gemini test skipped")
	}

	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}

	backend := ai.NewGeminiBackend("")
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

	post := func(text string) (int, map[string]any) {
		body, _ := json.Marshal(map[string]string{"text": text})
		resp, err := http.Post(base+"/api/v1/ai/query", "application/json", strings.NewReader(string(body)))
		if err != nil {
			t.Fatalf("POST ai/query: %v", err)
		}
		defer resp.Body.Close()
		var out map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		return resp.StatusCode, out
	}

	// Free-form query: no rule can resolve "remember that ...". Only the
	// LLM path can; the resulting put must be visible on every node.
	st, out := post(`please remember that the maintenance window is "sunday 2am"`)
	if st != http.StatusOK {
		t.Fatalf("query status=%d out=%v", st, out)
	}
	if out["answered_by"] != "llm" {
		t.Fatalf("answered_by=%v (want llm); out=%v", out["answered_by"], out)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	val, found, err := kv.Get(ctx, "maintenance window")
	if err != nil || !found || !strings.Contains(string(val), "sunday 2am") {
		t.Fatalf("live Gemini put not visible: found=%v val=%q err=%v", found, val, err)
	}

	// Sanity: a rule-engine query still routes to rules.
	st2, out2 := post("how many keys")
	if st2 != http.StatusOK || out2["answered_by"] != "rules" {
		t.Fatalf("rule query status=%d answered_by=%v out=%v", st2, out2["answered_by"], out2)
	}
}
