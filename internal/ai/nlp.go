package ai

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

// Executor is the narrow set of operations the NL query engine is allowed
// to perform. It is implemented by an adapter in internal/httpapi that
// wraps the raft node, storage engine, and metrics/AI state — the ai
// package itself never imports raft/storage/transport, keeping the
// dependency graph a strict DAG and the AI logic testable in isolation.
type Executor interface {
	Get(ctx context.Context, key string) (value string, found bool, err error)
	Put(ctx context.Context, key, value string) error
	Delete(ctx context.Context, key string) error
	KeyCount(ctx context.Context) (int, error)
	StatusText(ctx context.Context) (string, error)
	LeaderID(ctx context.Context) (uint64, bool, error)
	RecentAnomalies(ctx context.Context) []Insight
	CurrentRecommendation(ctx context.Context) Recommendation
	Forecast(ctx context.Context, series string, horizonTicks int) (Forecast, bool)
}

// QueryResult is the answer to one NL query, including which layer answered
// it — useful for the dashboard to show "answered by rule engine" vs.
// "answered by LLM plan" so operators know how much to trust a free-form
// answer.
type QueryResult struct {
	Answer     string `json:"answer"`
	AnsweredBy string `json:"answered_by"` // "rules" | "llm"
	Intent     string `json:"intent,omitempty"`
}

// intentRule pairs a compiled pattern with a handler. Patterns are matched
// in order, case-insensitively, against the trimmed query; the first match
// wins. This is a deliberately simple, auditable rule engine — every intent
// it can recognize is right here in one place, not learned or hidden.
type intentRule struct {
	name    string
	pattern *regexp.Regexp
	handle  func(ctx context.Context, exec Executor, m []string) (string, error)
}

// QueryUsageStats is the aggregate rules-vs-LLM split over this engine's
// lifetime. It lets operators see how much NL traffic the deterministic
// rules handle versus how much reaches the LLM — and how often LLM
// attempts degraded back to rules — without scraping logs.
type QueryUsageStats struct {
	RulesAnswered uint64 `json:"rules_answered"`
	LLMAnswered   uint64 `json:"llm_answered"`
	// LLMFailures counts queries whose intent needed the LLM (no rule
	// matched) but degraded back to the rule engine because the backend
	// was unavailable, errored, or produced an invalid plan.
	LLMFailures uint64 `json:"llm_failures"`
}

// NLQueryEngine answers natural-language questions about cluster and data
// state. It first tries its deterministic rule set; anything unmatched is
// handed to an optional LLM backend (see llm.go) if one is configured, and
// otherwise gets a helpful "I don't understand" response listing what it
// *can* do.
type NLQueryEngine struct {
	rules []intentRule
	llm   LLMBackend // may be nil

	usageMu sync.Mutex
	usage   QueryUsageStats
}

func NewNLQueryEngine(llm LLMBackend) *NLQueryEngine {
	e := &NLQueryEngine{llm: llm}
	e.rules = e.buildRules()
	return e
}

// Stats returns a snapshot of the rules-vs-LLM usage split.
func (e *NLQueryEngine) Stats() QueryUsageStats {
	e.usageMu.Lock()
	defer e.usageMu.Unlock()
	return e.usage
}

func (e *NLQueryEngine) recordUsage(kind string) {
	e.usageMu.Lock()
	defer e.usageMu.Unlock()
	switch kind {
	case "rules":
		e.usage.RulesAnswered++
	case "llm":
		e.usage.LLMAnswered++
	case "llm_failure":
		e.usage.LLMFailures++
	}
}

func (e *NLQueryEngine) buildRules() []intentRule {
	// Rule order is part of the contract: fixed-phrase rules (no greedy
	// capture group) MUST precede the generic get/set/delete rules, whose
	// capture would otherwise swallow phrases like "show anomalies" as a
	// key literally named "anomalies". A user who genuinely stores data
	// under such a name can still reach the get rule with an explicit verb:
	// "get anomalies".
	return []intentRule{
		{
			name:    "help",
			pattern: regexp.MustCompile(`(?i)^help\??$`),
			handle: func(ctx context.Context, exec Executor, _ []string) (string, error) {
				return e.helpText(), nil
			},
		},
		{
			name:    "key_count",
			pattern: regexp.MustCompile(`(?i)^(?:how many keys(?: are there)?|key count|count keys)\??$`),
			handle: func(ctx context.Context, exec Executor, _ []string) (string, error) {
				n, err := exec.KeyCount(ctx)
				if err != nil {
					return "", err
				}
				return fmt.Sprintf("there are currently %d keys in the store", n), nil
			},
		},
		{
			name:    "status",
			pattern: regexp.MustCompile(`(?i)^(?:status|cluster status|how is the cluster(?: doing)?)\??$`),
			handle: func(ctx context.Context, exec Executor, _ []string) (string, error) {
				return exec.StatusText(ctx)
			},
		},
		{
			name:    "leader",
			pattern: regexp.MustCompile(`(?i)^(?:who is the leader|current leader|leader)\??$`),
			handle: func(ctx context.Context, exec Executor, _ []string) (string, error) {
				id, has, err := exec.LeaderID(ctx)
				if err != nil {
					return "", err
				}
				if !has {
					return "the cluster does not currently have a leader (likely mid-election)", nil
				}
				return fmt.Sprintf("node %d is the current leader", id), nil
			},
		},
		{
			name:    "anomalies",
			pattern: regexp.MustCompile(`(?i)^(?:anomalies|any problems|show anomalies|any issues)\??$`),
			handle: func(ctx context.Context, exec Executor, _ []string) (string, error) {
				insights := exec.RecentAnomalies(ctx)
				if len(insights) == 0 {
					return "no anomalies detected — all monitored metrics are within their statistical baseline", nil
				}
				var sb strings.Builder
				sb.WriteString(fmt.Sprintf("%d recent anomal", len(insights)))
				if len(insights) == 1 {
					sb.WriteString("y: ")
				} else {
					sb.WriteString("ies: ")
				}
				for i, ins := range insights {
					if i > 0 {
						sb.WriteString("; ")
					}
					sb.WriteString(ins.Message)
				}
				return sb.String(), nil
			},
		},
		{
			name:    "recommend",
			pattern: regexp.MustCompile(`(?i)^(?:should we (?:transfer|switch) leadership|show recommendation|recommend(?:ation)?|advice)\??$`),
			handle: func(ctx context.Context, exec Executor, _ []string) (string, error) {
				rec := exec.CurrentRecommendation(ctx)
				if !rec.ShouldTransfer {
					return fmt.Sprintf("no leadership change recommended; node %d remains the best candidate", rec.CurrentLeader), nil
				}
				return fmt.Sprintf(
					"recommend transferring leadership from node %d to node %d (fitness margin %.1f)",
					rec.CurrentLeader, rec.SuggestedLeader, rec.Margin,
				), nil
			},
		},
		// Generic capture-group rules last: their greedy capture must never
		// outrank a fixed-phrase intent above.
		{
			name:    "forecast",
			pattern: regexp.MustCompile(`(?i)^(?:forecast|trend|predict)\s+["']?([^\s"']+)["']?$`),
			handle: func(ctx context.Context, exec Executor, m []string) (string, error) {
				f, ok := exec.Forecast(ctx, m[1], 10)
				if !ok {
					return fmt.Sprintf("no forecast available for %q (not tracked yet, or too little history)", m[1]), nil
				}
				direction := "rising"
				if f.SlopePerTick < 0 {
					direction = "falling"
				} else if f.SlopePerTick == 0 {
					direction = "flat"
				}
				confidence := "low"
				if f.RSquared >= 0.7 {
					confidence = "high"
				} else if f.RSquared >= 0.3 {
					confidence = "moderate"
				}
				return fmt.Sprintf(
					"%s is %s (slope %.4g/sample, %s confidence, R²=%.2f): currently %.3f, projected %.3f in %d samples",
					m[1], direction, f.SlopePerTick, confidence, f.RSquared, f.Current, f.Projected, f.HorizonTicks,
				), nil
			},
		},
		{
			name:    "get",
			pattern: regexp.MustCompile(`(?i)^(?:get|what is|show|read)\s+(?:the\s+)?(?:value\s+of\s+|key\s+)?["']?([^\s"']+)["']?\s*(?:\?)?$`),
			handle: func(ctx context.Context, exec Executor, m []string) (string, error) {
				val, found, err := exec.Get(ctx, m[1])
				if err != nil {
					return "", err
				}
				if !found {
					return fmt.Sprintf("there is no key %q in the store", m[1]), nil
				}
				return fmt.Sprintf("%s = %q", m[1], val), nil
			},
		},
		{
			name:    "set",
			pattern: regexp.MustCompile(`(?i)^(?:set|put)\s+["']?([^\s"']+)["']?\s+(?:to|=|as)\s+["']?(.+?)["']?$`),
			handle: func(ctx context.Context, exec Executor, m []string) (string, error) {
				if err := exec.Put(ctx, m[1], m[2]); err != nil {
					return "", err
				}
				return fmt.Sprintf("set %s = %q", m[1], m[2]), nil
			},
		},
		{
			name:    "delete",
			pattern: regexp.MustCompile(`(?i)^(?:delete|remove|unset)\s+["']?([^\s"']+)["']?$`),
			handle: func(ctx context.Context, exec Executor, m []string) (string, error) {
				if err := exec.Delete(ctx, m[1]); err != nil {
					return "", err
				}
				return fmt.Sprintf("deleted %s", m[1]), nil
			},
		},
	}
}

func (e *NLQueryEngine) helpText() string {
	return "try things like: \"get <key>\", \"set <key> to <value>\", \"delete <key>\", " +
		"\"how many keys\", \"status\", \"who is the leader\", \"anomalies\", \"recommend\", \"forecast <metric name>\""
}

// Query answers a free-form natural-language question. It never blocks
// indefinitely: the provided context should carry a reasonable deadline,
// which is also honored by the optional LLM backend.
func (e *NLQueryEngine) Query(ctx context.Context, exec Executor, text string) QueryResult {
	trimmed := strings.TrimSpace(text)
	for _, r := range e.rules {
		if m := r.pattern.FindStringSubmatch(trimmed); m != nil {
			answer, err := r.handle(ctx, exec, m)
			if err != nil {
				e.recordUsage("rules")
				return QueryResult{Answer: fmt.Sprintf("error handling %q: %v", r.name, err), AnsweredBy: "rules", Intent: r.name}
			}
			e.recordUsage("rules")
			return QueryResult{Answer: answer, AnsweredBy: "rules", Intent: r.name}
		}
	}

	if e.llm != nil && e.llm.Available() {
		plan, err := e.llm.Plan(ctx, trimmed)
		if err == nil {
			// Defense in depth: re-validate whatever the backend returned
			// before a single step executes. A buggy or manipulated backend
			// must never be able to hand the executor a step outside the
			// whitelisted ops or size caps — see llm.go's ValidatePlan.
			if verr := ValidatePlan(plan); verr != nil {
				plan = nil
			}
			if plan != nil {
				e.recordUsage("llm")
				return e.executePlan(ctx, exec, plan)
			}
			// A returned-but-invalid plan counts as an LLM failure.
			e.recordUsage("llm_failure")
			return e.unrecognizedResult()
		}
		// LLM errored (network, auth, rate limit, invalid model name,
		// malformed JSON, contract violation...) — degrade to a deterministic
		// response that makes clear the AI WAS attempted, without surfacing
		// the raw backend error (which may carry sensitive detail such as
		// auth material or upstream URLs). The generic "I didn't recognize
		// that" copy would falsely imply the LLM was never tried, which
		// makes e.g. a misconfigured -ai-anthropic-model indistinguishable
		// from an uncovered query.
		e.recordUsage("llm_failure")
		return QueryResult{
			Answer:     "the AI assistant is enabled but the request failed; falling back to rule-based matching. " + e.helpText(),
			AnsweredBy: "rules",
			Intent:     "llm_failure",
		}
	}

	// No rule matched and there is no usable LLM backend (nil or
	// unavailable): the deterministic fallback answer.
	e.recordUsage("rules")
	return e.unrecognizedResult()
}

// unrecognizedResult is the deterministic "I can't help with that" answer
// used whenever no rule matches and the LLM path is absent or failed.
func (e *NLQueryEngine) unrecognizedResult() QueryResult {
	return QueryResult{
		Answer:     "I didn't recognize that. " + e.helpText(),
		AnsweredBy: "rules",
		Intent:     "unrecognized",
	}
}

// executePlan runs a validated Plan produced by the LLM backend. Every step
// is restricted to the same Executor surface the rule engine uses — the
// LLM can never do anything the deterministic path couldn't already do,
// it just extends *language* coverage, not *capability*.
func (e *NLQueryEngine) executePlan(ctx context.Context, exec Executor, plan *Plan) QueryResult {
	var results []string
	for _, step := range plan.Steps {
		switch strings.ToLower(step.Op) {
		case "get":
			val, found, err := exec.Get(ctx, step.Key)
			if err != nil {
				results = append(results, fmt.Sprintf("get %s failed: %v", step.Key, err))
				continue
			}
			if !found {
				results = append(results, fmt.Sprintf("%s not found", step.Key))
				continue
			}
			results = append(results, fmt.Sprintf("%s = %q", step.Key, val))
		case "put":
			if err := exec.Put(ctx, step.Key, step.Value); err != nil {
				results = append(results, fmt.Sprintf("set %s failed: %v", step.Key, err))
				continue
			}
			results = append(results, fmt.Sprintf("set %s = %q", step.Key, step.Value))
		case "delete":
			if err := exec.Delete(ctx, step.Key); err != nil {
				results = append(results, fmt.Sprintf("delete %s failed: %v", step.Key, err))
				continue
			}
			results = append(results, fmt.Sprintf("deleted %s", step.Key))
		case "status":
			txt, err := exec.StatusText(ctx)
			if err != nil {
				results = append(results, fmt.Sprintf("status failed: %v", err))
				continue
			}
			results = append(results, txt)
		case "keycount":
			n, err := exec.KeyCount(ctx)
			if err != nil {
				results = append(results, fmt.Sprintf("key count failed: %v", err))
				continue
			}
			results = append(results, strconv.Itoa(n)+" keys")
		default:
			results = append(results, fmt.Sprintf("unsupported operation %q", step.Op))
		}
	}
	answer := plan.Summary
	if answer == "" {
		answer = strings.Join(results, "; ")
	} else if len(results) > 0 {
		answer = answer + " (" + strings.Join(results, "; ") + ")"
	}
	return QueryResult{Answer: answer, AnsweredBy: "llm"}
}
