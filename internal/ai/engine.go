package ai

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"kvstore/internal/metrics"
)

// StatsProvider is how the AI engine's background loop pulls a fresh
// snapshot of cluster state each tick. It is implemented by an adapter in
// internal/httpapi that reads the metrics registry, raft status of every
// peer, and the MVCC store's version count — the ai package itself stays
// free of any dependency on raft/storage/transport.
type StatsProvider interface {
	MetricsSnapshot() metrics.Snapshot
	NodeObservations() []NodeObservation
	VersionCount() int
}

// Engine is the process-wide AI subsystem: it owns the anomaly detector,
// leader advisor, auto-tuner, and NL query engine, runs a periodic sampling
// loop that feeds all three, and keeps a bounded, timestamped feed of the
// resulting Insights for the dashboard and HTTP API to read.
type Engine struct {
	detector *AnomalyDetector
	advisor  *LeaderAdvisor
	tuner    *AutoTuner
	nlp      *NLQueryEngine

	mu                 sync.RWMutex
	insights           []Insight
	maxInsights        int
	nextID             uint64
	lastRecommendation Recommendation
	lastTune           TuneResult

	prevWriteTotal uint64
	prevSampleTime time.Time

	// diagnoser is the optional LLM-backed root-cause layer (see llm.go's
	// DiagnosisBackend and maybeDiagnose above). nil when no LLM backend
	// is configured, or when the configured backend doesn't implement
	// DiagnosisBackend at all — either way Sample() keeps working exactly
	// as it did before this feature existed.
	diagnoser         DiagnosisBackend
	diagnosisCooldown time.Duration
	diagnosisMu       sync.Mutex
	diagnosisInFlight bool
	lastDiagnosis     time.Time

	stopCh chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

// EngineConfig bundles the tunable knobs for every sub-component so callers
// (cmd/kvnode) have one place to configure "how aggressive is the AI layer".
type EngineConfig struct {
	AnomalyZWarn    float64
	AnomalyZCrit    float64
	AnomalyCooldown time.Duration
	AdvisorWeights  AdvisorWeights
	Tuner           TunerConfig
	MaxInsights     int
	LLM             LLMBackend // nil disables LLM-augmented NL queries

	// DiagnosisCooldown limits how often the engine will spend an LLM call
	// on root-cause diagnosis, regardless of how many critical anomalies
	// fire — an incident storm should still cost at most one API call per
	// cooldown window. Only takes effect if LLM also implements
	// DiagnosisBackend. Zero uses a sensible default.
	DiagnosisCooldown time.Duration
}

// DefaultEngineConfig returns sane defaults for a small/medium cluster.
func DefaultEngineConfig() EngineConfig {
	return EngineConfig{
		AnomalyZWarn:    3.0,
		AnomalyZCrit:    5.0,
		AnomalyCooldown: 30 * time.Second,
		AdvisorWeights:  DefaultAdvisorWeights(),
		Tuner: TunerConfig{
			InitialGCInterval:    5 * time.Second,
			MinGCInterval:        500 * time.Millisecond,
			MaxGCInterval:        60 * time.Second,
			InitialSnapThreshold: 2000,
			MinSnapThreshold:     200,
			MaxSnapThreshold:     50000,
		},
		MaxInsights:       200,
		DiagnosisCooldown: 2 * time.Minute,
	}
}

func NewEngine(cfg EngineConfig) *Engine {
	max := cfg.MaxInsights
	if max <= 0 {
		max = 200
	}
	cooldown := cfg.DiagnosisCooldown
	if cooldown <= 0 {
		cooldown = 2 * time.Minute
	}
	var diagnoser DiagnosisBackend
	if d, ok := cfg.LLM.(DiagnosisBackend); ok {
		diagnoser = d
	}
	return &Engine{
		detector:          NewAnomalyDetector(cfg.AnomalyZWarn, cfg.AnomalyZCrit, cfg.AnomalyCooldown),
		advisor:           NewLeaderAdvisor(cfg.AdvisorWeights),
		tuner:             NewAutoTuner(cfg.Tuner),
		nlp:               NewNLQueryEngine(cfg.LLM),
		maxInsights:       max,
		diagnoser:         diagnoser,
		diagnosisCooldown: cooldown,
		stopCh:            make(chan struct{}),
	}
}

func (e *Engine) recordInsight(ins Insight) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextID++
	ins.ID = fmt.Sprintf("i-%d", e.nextID)
	e.insights = append(e.insights, ins)
	if len(e.insights) > e.maxInsights {
		e.insights = e.insights[len(e.insights)-e.maxInsights:]
	}
}

// RecentInsights returns up to n most recent insights, newest first. n<=0
// returns everything currently retained.
func (e *Engine) RecentInsights(n int) []Insight {
	e.mu.RLock()
	defer e.mu.RUnlock()
	src := e.insights
	if n > 0 && n < len(src) {
		src = src[len(src)-n:]
	}
	out := make([]Insight, len(src))
	for i := range src {
		out[i] = src[len(src)-1-i] // newest first
	}
	return out
}

// CurrentRecommendation returns the advisor's most recent evaluation.
func (e *Engine) CurrentRecommendation() Recommendation {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.lastRecommendation
}

// CurrentTuning returns the auto-tuner's most recent decision.
func (e *Engine) CurrentTuning() TuneResult {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.lastTune
}

// AnomalySeries exposes the raw per-series baselines, for a dashboard chart
// showing each monitored metric against its learned "normal" band.
func (e *Engine) AnomalySeries() []SeriesSnapshot {
	return e.detector.Snapshot()
}

// Forecast projects a tracked series' recent trend horizonTicks sampling
// rounds forward — see correlation.go's AnomalyDetector.Forecast for the
// method and its honesty caveats (R² near zero means "this trend is
// mostly noise," not "here's what will happen").
func (e *Engine) Forecast(series string, horizonTicks int) (Forecast, bool) {
	return e.detector.Forecast(series, horizonTicks)
}

// Query answers a natural-language question via the NL engine.
// QueryUsage reports the NL engine's rules-vs-LLM traffic split, plus the
// configured backend's own call/error/latency counters when one is
// configured (nil Backend otherwise) — the operator-facing view of how
// much AI surface is actually in use.
func (e *Engine) QueryUsage() (QueryUsageStats, *LLMStats) {
	usage := e.nlp.Stats()
	if lb, ok := e.nlp.llm.(interface{ LLMStats() LLMStats }); ok {
		st := lb.LLMStats()
		return usage, &st
	}
	return usage, nil
}

func (e *Engine) Query(ctx context.Context, exec Executor, text string) QueryResult {
	res := e.nlp.Query(ctx, exec, text)
	e.recordInsight(Insight{
		Timestamp: time.Now(),
		Kind:      "query",
		Severity:  SeverityInfo,
		Subject:   "nlp",
		Message:   fmt.Sprintf("%q -> %s", text, res.Answer),
		Detail:    "answered_by=" + res.AnsweredBy,
	})
	return res
}

// correlationMinAbsR and correlationTopK bound the deterministic
// correlation pass that runs whenever a critical anomaly fires — see
// Sample below and correlation.go's CorrelatedSeries.
const (
	correlationMinAbsR = 0.6
	correlationTopK    = 3
)

// Sample runs one full pass of the AI pipeline over a fresh snapshot of
// cluster state: feeds every histogram's EWMA into the anomaly detector,
// re-evaluates the leader advisor, and ticks the auto-tuner. Called
// periodically by the background loop started via Start, and directly by
// tests.
func (e *Engine) Sample(snap metrics.Snapshot, nodeObs []NodeObservation, versionCount int, writeOpsPerSec float64) {
	e.detector.BeginRound()

	var criticalIncidents []Insight
	for name, stat := range snap.Histograms {
		if stat.Count == 0 {
			continue
		}
		if ins := e.detector.Observe(name, stat.EWMA); ins != nil {
			e.recordInsight(*ins)
			if ins.Severity == SeverityCritical {
				criticalIncidents = append(criticalIncidents, *ins)
			}
		}
	}

	// Deterministic correlation pass: for every critical anomaly this
	// round, check whether other tracked series moved together with it —
	// turning "X spiked" into "X spiked, and so did Y, Z at the same
	// moments (r=0.87)". This runs unconditionally (no LLM needed) and is
	// already useful triage on its own; the LLM diagnosis below only ever
	// adds a narrative on top of what this already found.
	for _, incident := range criticalIncidents {
		correlated := e.detector.CorrelatedSeries(incident.Subject, correlationMinAbsR, correlationTopK)
		if len(correlated) == 0 {
			continue
		}
		e.recordInsight(Insight{
			Timestamp: time.Now(),
			Kind:      "correlation",
			Severity:  SeverityWarning,
			Subject:   incident.Subject,
			Message:   fmt.Sprintf("%s's anomaly coincides with %d other series moving together", incident.Subject, len(correlated)),
			Detail:    formatCorrelations(correlated),
		})
		e.maybeDiagnose(incident, correlated)
	}

	if len(nodeObs) > 0 {
		rec := e.advisor.Evaluate(nodeObs)
		e.mu.Lock()
		e.lastRecommendation = rec
		e.mu.Unlock()
		if rec.ShouldTransfer {
			e.recordInsight(Insight{
				Timestamp: rec.Timestamp,
				Kind:      "advisor",
				Severity:  SeverityWarning,
				Subject:   fmt.Sprintf("node.%d", rec.CurrentLeader),
				Message: fmt.Sprintf(
					"leadership transfer recommended: node %d -> node %d (margin %.1f)",
					rec.CurrentLeader, rec.SuggestedLeader, rec.Margin,
				),
			})
		}
	}

	tune := e.tuner.Tick(versionCount, writeOpsPerSec)
	e.mu.Lock()
	e.lastTune = tune
	e.mu.Unlock()
	if tune.Changed {
		e.recordInsight(Insight{
			Timestamp: tune.Timestamp,
			Kind:      "tuner",
			Severity:  SeverityInfo,
			Subject:   "autotuner",
			Message: fmt.Sprintf(
				"adjusted gc_interval=%s snapshot_threshold=%d: %s",
				tune.GCInterval, tune.SnapThreshold, tune.Reason,
			),
		})
	}
}

func formatCorrelations(cs []SeriesCorrelation) string {
	parts := make([]string, len(cs))
	for i, c := range cs {
		parts[i] = fmt.Sprintf("%s (r=%.2f, n=%d)", c.Series, c.Coefficient, c.Samples)
	}
	return strings.Join(parts, "; ")
}

// maybeDiagnose asks the configured LLM backend (if any, and if it also
// implements DiagnosisBackend) for a grounded root-cause hypothesis for a
// critical incident, given the correlated signals the deterministic pass
// already found. It is rate-limited and runs in its own goroutine so a
// slow or unavailable LLM never blocks the sampling loop — Sample() must
// stay cheap and synchronous for tests and for the periodic ticker alike.
// Diagnose is advisory-only: its output is narrative text, never anything
// that executes — see llm.go's Diagnosis doc comment.
func (e *Engine) maybeDiagnose(incident Insight, correlated []SeriesCorrelation) {
	if e.diagnoser == nil || !e.diagnoser.Available() {
		return
	}

	e.diagnosisMu.Lock()
	if e.diagnosisInFlight || time.Since(e.lastDiagnosis) < e.diagnosisCooldown {
		e.diagnosisMu.Unlock()
		return
	}
	e.diagnosisInFlight = true
	e.lastDiagnosis = time.Now()
	e.diagnosisMu.Unlock()

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer func() {
			e.diagnosisMu.Lock()
			e.diagnosisInFlight = false
			e.diagnosisMu.Unlock()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		diag, err := e.diagnoser.Diagnose(ctx, incident, correlated)
		if err != nil {
			// A failed diagnosis call degrades to silence, not an error
			// insight — the deterministic anomaly + correlation insights
			// already recorded stand on their own; the LLM layer only
			// ever adds, it never needs to be seen to fail.
			return
		}
		e.recordInsight(Insight{
			Timestamp: time.Now(),
			Kind:      "diagnosis",
			Severity:  SeverityInfo,
			Subject:   incident.Subject,
			Message:   diag.Hypothesis,
			Detail:    "suggestion: " + diag.Suggestion,
		})
	}()
}

// Start begins the periodic sampling loop, pulling from provider every
// interval. Safe to call once; subsequent calls are no-ops.
func (e *Engine) Start(provider StatsProvider, interval time.Duration) {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-e.stopCh:
				return
			case <-ticker.C:
				e.tick(provider)
			}
		}
	}()
}

func (e *Engine) tick(provider StatsProvider) {
	snap := provider.MetricsSnapshot()
	obs := provider.NodeObservations()
	versionCount := provider.VersionCount()

	writeTotal := snap.Counters["ops_put_total"] + snap.Counters["ops_delete_total"] + snap.Counters["ops_txn_total"]
	now := time.Now()
	var wps float64
	if !e.prevSampleTime.IsZero() {
		elapsed := now.Sub(e.prevSampleTime).Seconds()
		if elapsed > 0 && writeTotal >= e.prevWriteTotal {
			wps = float64(writeTotal-e.prevWriteTotal) / elapsed
		}
	}
	e.prevWriteTotal = writeTotal
	e.prevSampleTime = now

	e.Sample(snap, obs, versionCount, wps)
}

// Stop halts the background loop and waits for it to exit.
func (e *Engine) Stop() {
	e.once.Do(func() { close(e.stopCh) })
	e.wg.Wait()
}
