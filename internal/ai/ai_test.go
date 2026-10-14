package ai

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestAnomalyDetectorFlagsSpike(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0) // no cooldown for test determinism
	// Warm up with stable baseline noise around 10ms.
	for i := 0; i < 30; i++ {
		if ins := d.Observe("latency", 10+float64(i%3)); ins != nil {
			t.Fatalf("unexpected anomaly during warmup/stable period: %+v", ins)
		}
	}
	// Now inject a sustained large spike; EWMA should pull away from the
	// baseline mean enough to cross the z-score threshold.
	var fired *Insight
	for i := 0; i < 10; i++ {
		if ins := d.Observe("latency", 500); ins != nil {
			fired = ins
			break
		}
	}
	if fired == nil {
		t.Fatalf("expected an anomaly insight after sustained spike, got none")
	}
	if fired.Subject != "latency" {
		t.Fatalf("subject = %q, want latency", fired.Subject)
	}
}

func TestAnomalyDetectorCooldownSuppressesRepeats(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, time.Hour)
	for i := 0; i < 30; i++ {
		d.Observe("m", 1)
	}
	first := d.Observe("m", 1000)
	if first == nil {
		t.Fatalf("expected first spike to fire")
	}
	second := d.Observe("m", 1000)
	if second != nil {
		t.Fatalf("expected cooldown to suppress immediate repeat, got %+v", second)
	}
}

func TestLeaderAdvisorRecommendsHealthierFollower(t *testing.T) {
	adv := NewLeaderAdvisor(DefaultAdvisorWeights())
	obs := []NodeObservation{
		{NodeID: 1, IsLeader: true, IsReachable: true, LatencyEWMA: 200, ErrorRate: 0.05, LogLag: 10},
		{NodeID: 2, IsLeader: false, IsReachable: true, LatencyEWMA: 2, ErrorRate: 0, LogLag: 0},
		{NodeID: 3, IsLeader: false, IsReachable: true, LatencyEWMA: 5, ErrorRate: 0, LogLag: 1},
	}
	rec := adv.Evaluate(obs)
	if !rec.ShouldTransfer {
		t.Fatalf("expected a transfer recommendation given a clearly unhealthy leader, got %+v", rec)
	}
	if rec.SuggestedLeader != 2 {
		t.Fatalf("suggested leader = %d, want 2 (healthiest node)", rec.SuggestedLeader)
	}
}

func TestLeaderAdvisorNoTransferWhenLeaderIsBest(t *testing.T) {
	adv := NewLeaderAdvisor(DefaultAdvisorWeights())
	obs := []NodeObservation{
		{NodeID: 1, IsLeader: true, IsReachable: true, LatencyEWMA: 1, ErrorRate: 0, LogLag: 0},
		{NodeID: 2, IsLeader: false, IsReachable: true, LatencyEWMA: 50, ErrorRate: 0.1, LogLag: 5},
	}
	rec := adv.Evaluate(obs)
	if rec.ShouldTransfer {
		t.Fatalf("expected no transfer when the current leader is already the best node, got %+v", rec)
	}
}

func TestLeaderAdvisorIgnoresUnreachableNodes(t *testing.T) {
	adv := NewLeaderAdvisor(DefaultAdvisorWeights())
	obs := []NodeObservation{
		{NodeID: 1, IsLeader: true, IsReachable: true, LatencyEWMA: 20},
		{NodeID: 2, IsLeader: false, IsReachable: false, LatencyEWMA: 0},
	}
	rec := adv.Evaluate(obs)
	if rec.ShouldTransfer {
		t.Fatalf("must never recommend transferring to an unreachable node, got %+v", rec)
	}
}

func TestAutoTunerTightensOnHighGrowth(t *testing.T) {
	cfg := TunerConfig{
		InitialGCInterval: 5 * time.Second, MinGCInterval: time.Second, MaxGCInterval: 60 * time.Second,
		InitialSnapThreshold: 2000, MinSnapThreshold: 200, MaxSnapThreshold: 50000,
	}
	tuner := NewAutoTuner(cfg)
	tuner.Tick(1000, 10)        // establish baseline
	res := tuner.Tick(3000, 10) // 200% growth, way over target
	if res.GCInterval >= 5*time.Second {
		t.Fatalf("expected GC interval to tighten on high version growth, got %s", res.GCInterval)
	}
}

func TestAutoTunerLowersSnapshotThresholdUnderHeavyWrites(t *testing.T) {
	cfg := TunerConfig{
		InitialGCInterval: 5 * time.Second, MinGCInterval: time.Second, MaxGCInterval: 60 * time.Second,
		InitialSnapThreshold: 2000, MinSnapThreshold: 200, MaxSnapThreshold: 50000,
	}
	tuner := NewAutoTuner(cfg)
	res := tuner.Tick(100, 1000) // heavy write rate
	if res.SnapThreshold >= 2000 {
		t.Fatalf("expected snapshot threshold to drop under heavy write load, got %d", res.SnapThreshold)
	}
}

func TestAutoTunerRespectsBounds(t *testing.T) {
	cfg := TunerConfig{
		InitialGCInterval: time.Second, MinGCInterval: time.Second, MaxGCInterval: 2 * time.Second,
		InitialSnapThreshold: 200, MinSnapThreshold: 200, MaxSnapThreshold: 400,
	}
	tuner := NewAutoTuner(cfg)
	for i := 0; i < 20; i++ {
		res := tuner.Tick(1000+i*1000, 1000)
		if res.GCInterval < cfg.MinGCInterval || res.GCInterval > cfg.MaxGCInterval {
			t.Fatalf("GC interval escaped bounds: %s", res.GCInterval)
		}
		if res.SnapThreshold < cfg.MinSnapThreshold || res.SnapThreshold > cfg.MaxSnapThreshold {
			t.Fatalf("snapshot threshold escaped bounds: %d", res.SnapThreshold)
		}
	}
}

// fakeExecutor is an in-memory Executor for testing the NL engine without
// any raft/storage machinery.
type fakeExecutor struct {
	data     map[string]string
	leaderID uint64
	hasLead  bool
	insights []Insight
	rec      Recommendation
	forecast map[string]Forecast
}

func newFakeExecutor() *fakeExecutor {
	return &fakeExecutor{data: map[string]string{"foo": "bar"}, leaderID: 1, hasLead: true}
}

func (f *fakeExecutor) Get(_ context.Context, key string) (string, bool, error) {
	v, ok := f.data[key]
	return v, ok, nil
}
func (f *fakeExecutor) Put(_ context.Context, key, value string) error {
	f.data[key] = value
	return nil
}
func (f *fakeExecutor) Delete(_ context.Context, key string) error {
	delete(f.data, key)
	return nil
}
func (f *fakeExecutor) KeyCount(_ context.Context) (int, error) { return len(f.data), nil }
func (f *fakeExecutor) StatusText(_ context.Context) (string, error) {
	return "role=leader term=1", nil
}
func (f *fakeExecutor) LeaderID(_ context.Context) (uint64, bool, error) {
	return f.leaderID, f.hasLead, nil
}
func (f *fakeExecutor) RecentAnomalies(_ context.Context) []Insight            { return f.insights }
func (f *fakeExecutor) CurrentRecommendation(_ context.Context) Recommendation { return f.rec }
func (f *fakeExecutor) Forecast(_ context.Context, series string, horizonTicks int) (Forecast, bool) {
	if f.forecast == nil {
		return Forecast{}, false
	}
	fc, ok := f.forecast[series]
	return fc, ok
}

func TestNLQueryEngineRuleBasedGetSetDelete(t *testing.T) {
	e := NewNLQueryEngine(nil)
	exec := newFakeExecutor()
	ctx := context.Background()

	res := e.Query(ctx, exec, "get foo")
	if res.AnsweredBy != "rules" || res.Answer != `foo = "bar"` {
		t.Fatalf("unexpected get result: %+v", res)
	}

	res = e.Query(ctx, exec, "set baz to qux")
	if res.Answer != `set baz = "qux"` {
		t.Fatalf("unexpected set result: %+v", res)
	}
	if exec.data["baz"] != "qux" {
		t.Fatalf("set did not apply: %v", exec.data)
	}

	res = e.Query(ctx, exec, "delete baz")
	if res.Answer != "deleted baz" {
		t.Fatalf("unexpected delete result: %+v", res)
	}
	if _, ok := exec.data["baz"]; ok {
		t.Fatalf("delete did not apply: %v", exec.data)
	}
}

func TestNLQueryEngineKeyCountAndLeader(t *testing.T) {
	e := NewNLQueryEngine(nil)
	exec := newFakeExecutor()
	ctx := context.Background()

	res := e.Query(ctx, exec, "how many keys are there")
	if res.Answer != "there are currently 1 keys in the store" {
		t.Fatalf("unexpected key count answer: %+v", res)
	}

	res = e.Query(ctx, exec, "who is the leader")
	if res.Answer != "node 1 is the current leader" {
		t.Fatalf("unexpected leader answer: %+v", res)
	}
}

func TestNLQueryEngineForecast(t *testing.T) {
	e := NewNLQueryEngine(nil)
	exec := newFakeExecutor()
	exec.forecast = map[string]Forecast{
		"latency": {Series: "latency", SlopePerTick: 2.5, Current: 100, Projected: 125, HorizonTicks: 10, RSquared: 0.85},
	}
	ctx := context.Background()

	res := e.Query(ctx, exec, "forecast latency")
	if res.Intent != "forecast" {
		t.Fatalf("expected intent 'forecast', got %q (answer: %s)", res.Intent, res.Answer)
	}
	if !strings.Contains(res.Answer, "rising") || !strings.Contains(res.Answer, "high confidence") {
		t.Fatalf("expected a rising, high-confidence forecast answer, got: %s", res.Answer)
	}

	res = e.Query(ctx, exec, "forecast unknown_metric")
	if !strings.Contains(res.Answer, "no forecast available") {
		t.Fatalf("expected a graceful 'no forecast' answer for an untracked metric, got: %s", res.Answer)
	}
}

func TestNLQueryEngineUnrecognizedFallsBackToHelp(t *testing.T) {
	e := NewNLQueryEngine(nil)
	exec := newFakeExecutor()
	res := e.Query(context.Background(), exec, "sing me a song")
	if res.Intent != "unrecognized" {
		t.Fatalf("expected unrecognized intent, got %+v", res)
	}
}

// fakeLLM lets us test the LLM fallback path deterministically without any
// network access.
type fakeLLM struct {
	available bool
	plan      *Plan
	err       error
}

func (f *fakeLLM) Available() bool                                 { return f.available }
func (f *fakeLLM) Plan(_ context.Context, _ string) (*Plan, error) { return f.plan, f.err }

func TestNLQueryEngineFallsBackToLLMWhenUnmatched(t *testing.T) {
	llm := &fakeLLM{
		available: true,
		plan: &Plan{
			Summary: "looked it up",
			Steps:   []PlanStep{{Op: "get", Key: "foo"}},
		},
	}
	e := NewNLQueryEngine(llm)
	exec := newFakeExecutor()
	res := e.Query(context.Background(), exec, "hey can you tell me what foo is set to please")
	if res.AnsweredBy != "llm" {
		t.Fatalf("expected llm-answered result, got %+v", res)
	}
	if res.Answer == "" {
		t.Fatalf("expected non-empty answer")
	}
}

func TestNLQueryEngineLLMUnavailableFallsBackToHelp(t *testing.T) {
	llm := &fakeLLM{available: false}
	e := NewNLQueryEngine(llm)
	exec := newFakeExecutor()
	res := e.Query(context.Background(), exec, "totally unparseable gibberish")
	if res.AnsweredBy != "rules" || res.Intent != "unrecognized" {
		t.Fatalf("expected fallback to rules/unrecognized when LLM unavailable, got %+v", res)
	}
}

func TestEngineSampleRecordsInsightsAndBoundsFeed(t *testing.T) {
	cfg := DefaultEngineConfig()
	cfg.MaxInsights = 3
	cfg.AnomalyCooldown = 0
	eng := NewEngine(cfg)

	for i := 0; i < 10; i++ {
		eng.recordInsight(Insight{Kind: "test", Message: "x"})
	}
	insights := eng.RecentInsights(0)
	if len(insights) != 3 {
		t.Fatalf("expected bounded feed of 3, got %d", len(insights))
	}
	// newest first
	if insights[0].ID != "i-10" {
		t.Fatalf("expected newest-first ordering, got ids: %v", ids(insights))
	}
}

func ids(insights []Insight) []string {
	out := make([]string, len(insights))
	for i, ins := range insights {
		out[i] = ins.ID
	}
	return out
}

func TestEngineQueryRecordsInsight(t *testing.T) {
	eng := NewEngine(DefaultEngineConfig())
	exec := newFakeExecutor()
	eng.Query(context.Background(), exec, "get foo")
	insights := eng.RecentInsights(1)
	if len(insights) != 1 || insights[0].Kind != "query" {
		t.Fatalf("expected a query insight to be recorded, got %+v", insights)
	}
}
