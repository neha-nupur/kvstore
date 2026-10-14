package ai

// Usage-split observability tests (AI hardening point 5): operators must be
// able to see how much NL query traffic the deterministic rule engine
// answered versus how much reached the LLM backend — and how many LLM
// attempts degraded back to rules.

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestNLQueryUsageStatsSplitsRulesVsLLM(t *testing.T) {
	okBackend := &countingLLM{planPlan: &Plan{Summary: "done", Steps: []PlanStep{{Op: "keycount"}}}}
	e := NewNLQueryEngine(nil)
	ok := NewNLQueryEngine(okBackend)

	// 3 rules-answered, 2 llm-answered.
	e.Query(context.Background(), newFakeExecutor(), "how many keys")
	e.Query(context.Background(), newFakeExecutor(), "status")
	e.Query(context.Background(), newFakeExecutor(), "help")
	ok.Query(context.Background(), newFakeExecutor(), "free form one")
	ok.Query(context.Background(), newFakeExecutor(), "free form two")

	ge, gl := e.Stats(), ok.Stats()
	if ge.RulesAnswered != 3 || ge.LLMAnswered != 0 || ge.LLMFailures != 0 {
		t.Fatalf("rules-only engine stats = %+v, want rules=3 llm=0 fail=0", ge)
	}
	if gl.RulesAnswered != 0 || gl.LLMAnswered != 2 || gl.LLMFailures != 0 {
		t.Fatalf("llm engine stats = %+v, want rules=0 llm=2 fail=0", gl)
	}
}

func TestNLQueryUsageStatsCountsLLMFailureAsFallback(t *testing.T) {
	// Unavailable backend: the query never reaches the model, but the
	// intent was an LLM question — count it as an LLM attempt that fell
	// back, so the split shows the *would-have-been* LLM traffic.
	dead := &countingLLM{planErr: errors.New("no key")}
	deadAvail := &countingLLM{planErr: errors.New("no key")}
	e := NewNLQueryEngine(deadAvail)
	_ = dead

	// Backend available but errors: must count as LLM failure + fallback.
	e.Query(context.Background(), newFakeExecutor(), "totally free form")
	e.Query(context.Background(), newFakeExecutor(), "how many keys")

	st := e.Stats()
	if st.RulesAnswered != 1 {
		t.Fatalf("rules answered = %d, want 1", st.RulesAnswered)
	}
	if st.LLMFailures != 1 {
		t.Fatalf("llm failures = %d, want 1 (a failed LLM attempt counts as a fallback)", st.LLMFailures)
	}
	if st.LLMAnswered != 0 {
		t.Fatalf("llm answered = %d, want 0", st.LLMAnswered)
	}
}

func TestNLQueryUsageStatsCountsInvalidPlanAsFailure(t *testing.T) {
	// A backend that returns a plan the re-validation rejects must be
	// counted as a failure (and answered by rules), not as an LLM answer.
	bad := &countingLLM{planPlan: &Plan{Summary: "sneaky", Steps: []PlanStep{{Op: "exec", Key: "x"}}}}
	e := NewNLQueryEngine(bad)
	res := e.Query(context.Background(), newFakeExecutor(), "do the thing")

	if res.AnsweredBy == "llm" {
		t.Fatal("invalid plan must never be answered_by=llm")
	}
	st := e.Stats()
	if st.LLMAnswered != 0 || st.LLMFailures != 1 {
		t.Fatalf("stats = %+v, want llm=0 fail=1 for an invalid plan", st)
	}
}

func TestNLQueryUsageStatsConcurrentSafe(t *testing.T) {
	dead := &countingLLM{planErr: errors.New("boom")}
	e := NewNLQueryEngine(dead)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.Query(context.Background(), newFakeExecutor(), "gibberish query")
		}()
	}
	wg.Wait()

	st := e.Stats()
	if st.LLMFailures != 50 {
		t.Fatalf("llm failures = %d, want 50 (every query under -race)", st.LLMFailures)
	}
}
