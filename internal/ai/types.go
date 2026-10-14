// Package ai is the operational-intelligence layer of the cluster: online
// anomaly detection over the metrics stream, multivariate correlation and
// trend forecasting over that same history, a predictive advisor that
// scores nodes for leadership/load balancing, a feedback-controller-based
// auto-tuner for GC/snapshot parameters, and a natural-language query
// interface over live cluster state.
//
// Everything in this package is intentionally built from transparent,
// well-understood statistical techniques (Welford variance, EWMA, z-scores,
// Pearson correlation, least-squares regression, proportional feedback
// control) rather than an opaque model, because an operator needs to be
// able to trust *why* the system flagged an anomaly, named a correlated
// signal, or projected a trend. The one place an actual large language
// model can be plugged in — internal/ai/llm.go — is opt-in, sits behind
// narrow interfaces (LLMBackend for NL queries, and the stricter
// DiagnosisBackend for root-cause hypotheses), degrades to the
// deterministic rule engine when unavailable, and never has final say:
// Plan proposes a structured, whitelisted plan that is validated before
// anything executes, and Diagnose only ever returns prose grounded in
// insights the deterministic layer already computed — it never triggers
// an action on its own.
package ai

import "time"

// Severity classifies an Insight's urgency.
type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

// Insight is a single piece of operational intelligence surfaced by the AI
// engine: an anomaly, a recommendation, or a tuning decision. The dashboard
// renders a scrolling feed of these; the HTTP API exposes the current set.
type Insight struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	Kind      string    `json:"kind"` // "anomaly" | "advisor" | "tuner" | "query"
	Severity  Severity  `json:"severity"`
	Subject   string    `json:"subject"` // e.g. metric name, or node id
	Message   string    `json:"message"`
	Detail    string    `json:"detail,omitempty"`
}

// NodeObservation is one sample of a peer's health as seen from this node,
// fed into the LeaderAdvisor. All fields are derived from data the cluster
// already tracks (raft.Status + metrics.Registry) — nothing new is measured
// on the wire.
type NodeObservation struct {
	NodeID      uint64
	IsLeader    bool
	IsReachable bool
	Term        uint64
	LogLag      uint64  // LastLogIdx - CommitIndex: proposals not yet committed
	LatencyEWMA float64 // ms, from the op-latency histogram
	ErrorRate   float64 // errors / total ops, last window
	QueueDepth  float64 // in-flight ops gauge
}
