package ai

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"kvstore/internal/metrics"
)

// snapshotOf builds a minimal metrics.Snapshot with the given histogram
// EWMA values — enough to drive Engine.Sample without needing a real
// metrics.Registry.
func snapshotOf(values map[string]float64) metrics.Snapshot {
	hist := make(map[string]metrics.Stat, len(values))
	for name, v := range values {
		hist[name] = metrics.Stat{Count: 1, EWMA: v}
	}
	return metrics.Snapshot{Histograms: hist}
}

func TestEngineRecordsCorrelationInsightOnCriticalAnomaly(t *testing.T) {
	e := NewEngine(DefaultEngineConfig())

	// Warm up two series that move together, plus one unrelated flat
	// series, all well within baseline.
	for i := 0; i < 40; i++ {
		base := 10 + float64(i%3)
		e.Sample(snapshotOf(map[string]float64{
			"latency": base,
			"errors":  base * 0.1, // tracks latency closely
			"flat":    5,
		}), nil, 0, 0)
	}

	// Now inject a sustained, correlated spike in both latency and
	// errors, well past the critical z-score threshold (zCrit=5.0).
	var sawCorrelation bool
	for i := 0; i < 15 && !sawCorrelation; i++ {
		e.Sample(snapshotOf(map[string]float64{
			"latency": 1000,
			"errors":  100,
			"flat":    5,
		}), nil, 0, 0)
		for _, ins := range e.RecentInsights(0) {
			if ins.Kind == "correlation" && ins.Subject == "latency" {
				sawCorrelation = true
				break
			}
		}
	}
	if !sawCorrelation {
		t.Fatal("expected a correlation insight once latency's critical anomaly fired alongside errors' matching spike")
	}
}

// fakeDiagnoser is a test double for DiagnosisBackend that never makes a
// network call. It records every Diagnose invocation so tests can assert
// on call count (rate limiting) without any timing flakiness from a real
// HTTP round trip.
type fakeDiagnoser struct {
	mu         sync.Mutex
	calls      int
	fail       bool
	hypothesis string
}

func (f *fakeDiagnoser) Available() bool { return true }

func (f *fakeDiagnoser) Plan(ctx context.Context, query string) (*Plan, error) {
	return nil, errors.New("not used by these tests")
}

func (f *fakeDiagnoser) Diagnose(ctx context.Context, incident Insight, correlated []SeriesCorrelation) (*Diagnosis, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.fail {
		return nil, errors.New("simulated diagnosis failure")
	}
	return &Diagnosis{Hypothesis: f.hypothesis, Suggestion: "check the obvious thing"}, nil
}

func (f *fakeDiagnoser) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func waitForInsightKind(t *testing.T, e *Engine, kind string, timeout time.Duration) *Insight {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, ins := range e.RecentInsights(0) {
			if ins.Kind == kind {
				cp := ins
				return &cp
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}

func TestEngineCallsDiagnoseOnCriticalAnomalyAndRecordsInsight(t *testing.T) {
	fake := &fakeDiagnoser{hypothesis: "the disk is probably slow"}
	cfg := DefaultEngineConfig()
	cfg.LLM = fake
	cfg.DiagnosisCooldown = time.Hour // isolate this test from rate-limit interactions
	e := NewEngine(cfg)
	defer e.Stop()

	for i := 0; i < 40; i++ {
		base := 10 + float64(i%3)
		e.Sample(snapshotOf(map[string]float64{"latency": base, "errors": base * 0.1}), nil, 0, 0)
	}
	e.Sample(snapshotOf(map[string]float64{"latency": 1000, "errors": 100}), nil, 0, 0)
	// A few more rounds in case the first didn't cross zCrit yet.
	for i := 0; i < 10; i++ {
		e.Sample(snapshotOf(map[string]float64{"latency": 1000, "errors": 100}), nil, 0, 0)
	}

	ins := waitForInsightKind(t, e, "diagnosis", 3*time.Second)
	if ins == nil {
		t.Fatal("expected a diagnosis insight to be recorded after a critical anomaly")
	}
	if ins.Message != fake.hypothesis {
		t.Fatalf("diagnosis message = %q, want %q", ins.Message, fake.hypothesis)
	}
	if fake.callCount() == 0 {
		t.Fatal("expected Diagnose to have been called at least once")
	}
}

func TestEngineDiagnosisIsRateLimited(t *testing.T) {
	fake := &fakeDiagnoser{hypothesis: "x"}
	cfg := DefaultEngineConfig()
	cfg.LLM = fake
	cfg.DiagnosisCooldown = time.Hour // must NOT see a second call within this test
	e := NewEngine(cfg)
	defer e.Stop()

	trigger := func() {
		for i := 0; i < 40; i++ {
			base := 10 + float64(i%3)
			e.Sample(snapshotOf(map[string]float64{"latency": base, "errors": base * 0.1}), nil, 0, 0)
		}
		for i := 0; i < 10; i++ {
			e.Sample(snapshotOf(map[string]float64{"latency": 1000, "errors": 100}), nil, 0, 0)
		}
	}

	trigger()
	if ins := waitForInsightKind(t, e, "diagnosis", 3*time.Second); ins == nil {
		t.Fatal("expected the first trigger to produce a diagnosis")
	}
	firstCount := fake.callCount()
	if firstCount == 0 {
		t.Fatal("expected at least one Diagnose call from the first trigger")
	}

	// Second trigger, well within the (1 hour) cooldown: must not add a
	// second Diagnose call, even though new critical anomalies fire.
	trigger()
	time.Sleep(200 * time.Millisecond) // let any (incorrect) async call have a chance to land
	if got := fake.callCount(); got != firstCount {
		t.Fatalf("expected diagnosis calls to stay at %d during cooldown, got %d", firstCount, got)
	}
}

func TestEngineDiagnosisFailureDoesNotRecordInsight(t *testing.T) {
	fake := &fakeDiagnoser{fail: true}
	cfg := DefaultEngineConfig()
	cfg.LLM = fake
	e := NewEngine(cfg)
	defer e.Stop()

	for i := 0; i < 40; i++ {
		base := 10 + float64(i%3)
		e.Sample(snapshotOf(map[string]float64{"latency": base, "errors": base * 0.1}), nil, 0, 0)
	}
	for i := 0; i < 10; i++ {
		e.Sample(snapshotOf(map[string]float64{"latency": 1000, "errors": 100}), nil, 0, 0)
	}

	// Give the async goroutine time to run and fail.
	time.Sleep(300 * time.Millisecond)
	if fake.callCount() == 0 {
		t.Fatal("expected Diagnose to have been attempted")
	}
	for _, ins := range e.RecentInsights(0) {
		if ins.Kind == "diagnosis" {
			t.Fatalf("did not expect a diagnosis insight when Diagnose failed, got %+v", ins)
		}
	}
}

func TestEngineWithoutLLMNeverCallsDiagnose(t *testing.T) {
	// cfg.LLM is nil by default — the correlation pass must still run and
	// record its own insight, but maybeDiagnose must be a no-op.
	e := NewEngine(DefaultEngineConfig())
	defer e.Stop()

	for i := 0; i < 40; i++ {
		base := 10 + float64(i%3)
		e.Sample(snapshotOf(map[string]float64{"latency": base, "errors": base * 0.1}), nil, 0, 0)
	}
	for i := 0; i < 10; i++ {
		e.Sample(snapshotOf(map[string]float64{"latency": 1000, "errors": 100}), nil, 0, 0)
	}
	time.Sleep(100 * time.Millisecond)
	for _, ins := range e.RecentInsights(0) {
		if ins.Kind == "diagnosis" {
			t.Fatalf("did not expect any diagnosis insight with no LLM configured, got %+v", ins)
		}
	}
}

func TestEngineForecastDelegatesToDetector(t *testing.T) {
	e := NewEngine(DefaultEngineConfig())
	defer e.Stop()
	for i := 0; i < 20; i++ {
		e.Sample(snapshotOf(map[string]float64{"growing": float64(i) * 2}), nil, 0, 0)
	}
	f, ok := e.Forecast("growing", 5)
	if !ok {
		t.Fatal("expected a forecast for a series with enough history")
	}
	if f.SlopePerTick <= 0 {
		t.Fatalf("expected a positive slope for a steadily growing series, got %.4f", f.SlopePerTick)
	}
}
