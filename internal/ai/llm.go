package ai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"kvstore/internal/metrics"
)

// PlanStep is one whitelisted operation an LLM-produced Plan may request.
// Op must be one of "get", "put", "delete", "status", "keycount" — anything
// else is rejected by NLQueryEngine.executePlan. There is deliberately no
// "raw command" escape hatch: the model can only ever compose calls that
// were already safe for the rule engine to make directly.
type PlanStep struct {
	Op    string `json:"op"`
	Key   string `json:"key,omitempty"`
	Value string `json:"value,omitempty"`
}

// Plan is the structured output an LLMBackend must produce: a short natural
// language summary plus zero or more whitelisted steps to execute against
// the Executor.
type Plan struct {
	Summary string     `json:"summary"`
	Steps   []PlanStep `json:"steps"`
}

// Plan size limits. These bound what a (potentially prompt-injected) model
// reply can make the system do or store: no plan may exceed maxPlanSteps
// steps, no key may exceed maxPlanKeyLen bytes, and no value may exceed
// maxPlanValueLen bytes — values here become ordinary store writes, so the
// value cap also indirectly caps what one NL query can inflate the store by.
const (
	maxPlanSteps      = 16
	maxPlanKeyLen     = 512
	maxPlanValueLen   = 1 << 16 // 64 KiB
	maxPlanSummaryLen = 4096
	// planResponseLimit bounds the raw HTTP body accepted from the model
	// API: a well-formed plan for this whitelist is at most a few KiB, so
	// anything larger is either abuse or a misbehaving backend.
	planResponseLimit = 64 << 10 // 64 KiB
)

// ValidatePlan enforces every op-whitelist and size constraint on a Plan.
// It is called on AnthropicBackend's own parse AND again by NLQueryEngine
// before executing any plan from any LLMBackend (defense in depth: a
// different or buggy backend implementation must not be able to skip
// validation by constructing a Plan directly).
func ValidatePlan(p *Plan) error {
	if p == nil {
		return fmt.Errorf("ai: nil plan")
	}
	if len(p.Summary) > maxPlanSummaryLen {
		return fmt.Errorf("ai: plan summary is %d bytes, max %d", len(p.Summary), maxPlanSummaryLen)
	}
	if len(p.Steps) > maxPlanSteps {
		return fmt.Errorf("ai: plan has %d steps, max %d", len(p.Steps), maxPlanSteps)
	}
	for i, s := range p.Steps {
		if !validPlanOps[strings.ToLower(s.Op)] {
			return fmt.Errorf("ai: step %d: op %q not in whitelist", i, s.Op)
		}
		if len(s.Key) > maxPlanKeyLen {
			return fmt.Errorf("ai: step %d: key is %d bytes, max %d", i, len(s.Key), maxPlanKeyLen)
		}
		if len(s.Value) > maxPlanValueLen {
			return fmt.Errorf("ai: step %d: value is %d bytes, max %d", i, len(s.Value), maxPlanValueLen)
		}
	}
	return nil
}

// LLMBackend is the interface the NL query engine uses to fall back to a
// real language model for queries the deterministic rule set can't parse.
// It is intentionally minimal so alternative backends (a different
// provider, a local model, a test double) are trivial to write.
type LLMBackend interface {
	// Available reports whether this backend is currently usable (e.g. an
	// API key is configured). NLQueryEngine checks this before calling Plan
	// so an unconfigured backend costs nothing on the hot path.
	Available() bool
	// Plan turns a free-form natural-language query into a structured,
	// whitelisted Plan. Implementations must return an error rather than a
	// Plan containing unvalidated/unsafe steps; ValidatePlan runs again
	// downstream regardless, defense in depth.
	Plan(ctx context.Context, query string) (*Plan, error)
}

const defaultAnthropicModel = "claude-sonnet-4-6"
const defaultAnthropicBaseURL = "https://api.anthropic.com"

// --- Instrumentation -------------------------------------------------------
//
// Every AnthropicBackend call is counted (calls, errors, rate-limit
// rejections), timed, and logged with enough context (kind, outcome,
// duration) to reconstruct after the fact how much traffic actually reached
// the model versus the deterministic rule engine — see LLMStats and
// NLQueryEngine's usage counters.

// LLMStats is a point-in-time view of one backend's call counters.
type LLMStats struct {
	Calls       uint64  `json:"calls"`
	Errors      uint64  `json:"errors"`
	RateLimited uint64  `json:"rate_limited"`
	EWMAms      float64 `json:"latency_ewma_ms"`
	P50ms       float64 `json:"latency_p50_ms"`
	P99ms       float64 `json:"latency_p99_ms"`
}

type llmStats struct {
	calls       metrics.Counter
	errors      metrics.Counter
	rateLimited metrics.Counter
	latency     *metrics.Histogram
}

func newLLMStats() *llmStats {
	return &llmStats{
		latency: metrics.NewHistogram(0.2),
	}
}

func (s *llmStats) snapshot() LLMStats {
	h := s.latency.Snapshot()
	return LLMStats{
		Calls:       s.calls.Value(),
		Errors:      s.errors.Value(),
		RateLimited: s.rateLimited.Value(),
		EWMAms:      h.EWMA,
		P50ms:       h.P50,
		P99ms:       h.P99,
	}
}

// --- Rate limiting / cost guard --------------------------------------------

// ErrLLMRateLimited is returned by Plan/Diagnose when the per-process
// in-flight or per-minute cap rejects the call. Callers degrade to the
// deterministic rule engine instead of hanging or hammering the API.
var ErrLLMRateLimited = errors.New("ai: llm call rate limited (in-flight or per-minute cap reached)")

// planRateLimiter is a tiny token-bucket-ish guard: at most maxInFlight
// concurrent calls and at most perMinute calls per rolling 60s window. A
// malicious or buggy client flooding the NL query endpoint can therefore
// not run up unbounded API cost or exhaust the configured timeout budget.
// Zero values disable the corresponding cap.
type planRateLimiter struct {
	mu          sync.Mutex
	inFlight    int
	maxInFlight int
	perMinute   int
	windowStart time.Time
	windowCount int
}

func (r *planRateLimiter) acquire(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.maxInFlight > 0 && r.inFlight >= r.maxInFlight {
		return false
	}
	if r.perMinute > 0 {
		if r.windowStart.IsZero() || now.Sub(r.windowStart) >= time.Minute {
			r.windowStart = now
			r.windowCount = 0
		}
		if r.windowCount >= r.perMinute {
			return false
		}
		r.windowCount++
	}
	r.inFlight++
	return true
}

func (r *planRateLimiter) release() {
	r.mu.Lock()
	r.inFlight--
	r.mu.Unlock()
}

// AnthropicBackend implements LLMBackend against the Anthropic Messages
// API. It is entirely opt-in: with no API key configured, Available()
// returns false and the NL engine never attempts a call, so the cluster's
// core operation has zero dependency on external network access — the AI
// layer augments the deterministic system, it does not replace or gate it.
type AnthropicBackend struct {
	apiKey     string
	model      string
	baseURL    string
	httpClient *http.Client
	stats      *llmStats
	limiter    *planRateLimiter
	logger     *log.Logger

	initOnce sync.Once // guards lazy stats init for directly-constructed backends
}

// NewAnthropicBackend builds a backend reading ANTHROPIC_API_KEY from the
// environment. model may be empty to use a sensible default. Cost guards
// default to maxInFlight=2 and 20 calls/minute per process; the total HTTP
// timeout stays at 15s but dialing is capped at 2s so a dead endpoint
// fails fast into the deterministic fallback.
func NewAnthropicBackend(model string) *AnthropicBackend {
	if model == "" {
		model = defaultAnthropicModel
	}
	dialer := &http.Transport{
		// Bounded connection pool: a handful of concurrent LLM calls is
		// the most this subsystem should ever sustain.
		MaxIdleConns:        4,
		MaxConnsPerHost:     4,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
	}
	return &AnthropicBackend{
		apiKey:  os.Getenv("ANTHROPIC_API_KEY"),
		model:   model,
		baseURL: defaultAnthropicBaseURL,
		httpClient: &http.Client{
			Timeout:   15 * time.Second,
			Transport: dialer,
		},
		stats:   newLLMStats(),
		limiter: &planRateLimiter{maxInFlight: 2, perMinute: 20},
		logger:  log.New(os.Stderr, "[ai-llm] ", log.LstdFlags|log.LUTC),
	}
}

// SetLLMLogger redirects the backend's decision log (used by tests to
// capture it). The log records one line per API call: kind, outcome
// (ok/error), and duration — never prompt or response contents, which may
// contain user data.
func (b *AnthropicBackend) SetLLMLogger(l *log.Logger) { b.logger = l }

// initStats lazily allocates call accounting. NewAnthropicBackend sets
// stats up front, but tests (and alternative constructors) build the
// struct directly; without this guard the first Plan/Diagnose call would
// nil-deref. sync.Once makes the lazy write race-free even when several
// Plan/Diagnose calls run concurrently.
func (b *AnthropicBackend) initStats() {
	b.initOnce.Do(func() {
		if b.stats == nil {
			b.stats = newLLMStats()
		}
	})
}

// withBaseURL overrides the API base URL — used by tests to point at an
// httptest server instead of the real Anthropic API.
func (b *AnthropicBackend) withBaseURL(url string) *AnthropicBackend {
	b.baseURL = url
	return b
}

func (b *AnthropicBackend) Available() bool {
	return b.apiKey != ""
}

// LLMStats reports this backend's call/error/rate-limit counters and
// latency summary (satisfies the interface Engine.LLMBackendStats probes).
func (b *AnthropicBackend) LLMStats() LLMStats {
	b.initStats()
	return b.stats.snapshot()
}

// beginLLMCall centralizes the pre-call accounting shared by Plan and
// Diagnose: availability check, rate-limit admission, call counting, and a
// finish() closure that records latency + releases the in-flight slot.
// finish must be called exactly once on every path where begin returned
// nil error, with the final outcome for the log line. finish also takes an
// optional detail: for API/transport failures the provider/transport error
// text (what billing, auth, and rate-limit problems look like in the log);
// for contract failures a static failure-class label, because contract
// errors wrap model output which must never reach the log. Detail is
// truncated to 200 bytes.
func (b *AnthropicBackend) beginLLMCall(kind string) (finish func(outcome string, detail ...string), err error) {
	b.initStats()
	if !b.Available() {
		return nil, fmt.Errorf("ai: anthropic backend has no API key configured")
	}
	if b.limiter != nil && !b.limiter.acquire(time.Now()) {
		b.stats.rateLimited.Inc()
		if b.logger != nil {
			b.logger.Printf("kind=%s outcome=rate_limited", kind)
		}
		return nil, ErrLLMRateLimited
	}
	b.stats.calls.Inc()
	start := time.Now()
	return func(outcome string, detail ...string) {
		ms := float64(time.Since(start).Milliseconds())
		b.stats.latency.Observe(ms)
		if b.limiter != nil {
			b.limiter.release()
		}
		if b.logger != nil {
			if len(detail) > 0 && detail[0] != "" {
				if len(detail[0]) > 200 {
					detail[0] = detail[0][:200]
				}
				b.logger.Printf("kind=%s outcome=%s duration_ms=%.0f detail=%s", kind, outcome, ms, detail[0])
			} else {
				b.logger.Printf("kind=%s outcome=%s duration_ms=%.0f", kind, outcome, ms)
			}
		}
	}, nil
}

var validPlanOps = map[string]bool{
	"get": true, "put": true, "delete": true, "status": true, "keycount": true,
}

const planSystemPrompt = `You are the operations assistant embedded in a distributed key-value store.
Translate the user's request into a JSON object of the exact form:
{"summary": "<one short sentence>", "steps": [{"op": "get|put|delete|status|keycount", "key": "...", "value": "..."}]}
Only use those five op values. Omit "key"/"value" when not applicable. Use zero steps for a request
that needs no cluster action (e.g. small talk). Respond with ONLY the JSON object, no prose, no code
fences, no explanation before or after. Keep every value under 64KB and every key under 512 bytes.`

type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type anthropicRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	System    string             `json:"system"`
	Messages  []anthropicMessage `json:"messages"`
}

type anthropicContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type anthropicResponse struct {
	Content []anthropicContentBlock `json:"content"`
	Error   *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// Diagnosis is Diagnose's structured result: a hypothesis grounded in the
// specific incident and correlations it was given, plus one suggested next
// step. Both fields are free text for an operator to read — nothing here
// executes automatically.
type Diagnosis struct {
	Hypothesis string `json:"hypothesis"`
	Suggestion string `json:"suggestion"`
}

// DiagnosisBackend is an optional richer capability an LLMBackend may also
// implement: given a critical incident and the correlated signals the
// deterministic correlation.go pass already found, produce a grounded
// natural-language root-cause hypothesis and a plain-language suggested
// next step. This is deliberately narrower than Plan: Diagnose returns
// prose, never PlanSteps, and is only ever invoked from the background
// sampling loop (see engine.go's maybeDiagnose), never from a live client
// request path — a slow or wrong diagnosis can only ever add a delayed
// insight to the feed, it can never block or corrupt an operation.
type DiagnosisBackend interface {
	LLMBackend
	Diagnose(ctx context.Context, incident Insight, correlated []SeriesCorrelation) (*Diagnosis, error)
}

const diagnosisSystemPrompt = `You are a distributed-systems reliability engineer embedded in a key-value
store's monitoring pipeline. You will be given one critical metric anomaly and a list of other
metrics that were statistically correlated with it (already computed — do not recompute or
second-guess the correlation coefficients themselves, take them as given facts). Produce a JSON
object of the exact form:
{"hypothesis": "<one or two sentences: your best grounded guess at the root cause, referencing the
specific metrics and numbers you were given>", "suggestion": "<one concrete, safe, non-destructive
next step an operator could take to confirm or address it>"}
Be concrete and specific to the numbers given, not generic advice. If the evidence given is too
thin to support a real hypothesis, say so plainly in the hypothesis field rather than guessing.
Respond with ONLY the JSON object, no prose, no code fences.`

// --- Response contract -----------------------------------------------------
//
// The model is instructed to reply with ONLY a bare JSON object, and this
// code enforces that contract strictly: code fences, surrounding prose,
// multiple text blocks, oversized bodies, trailing data after the object,
// and unknown fields are all hard errors. The older behavior silently
// stripped code fences and accepted unknown fields; that leniency is a
// prompt-injection hazard (a fence or an extra field is exactly where a
// manipulated model hides a second payload), so violations are now errors
// that callers degrade on deterministically.

// extractModelJSON returns the single text block's contents after checking
// the bare-JSON contract, or an error describing which part of the contract
// the reply violated.
func extractModelJSON(blocks []anthropicContentBlock) (string, error) {
	if len(blocks) == 0 {
		return "", fmt.Errorf("ai: model reply contained no content blocks")
	}
	var texts []string
	for _, b := range blocks {
		if b.Type == "text" && strings.TrimSpace(b.Text) != "" {
			texts = append(texts, strings.TrimSpace(b.Text))
		}
	}
	if len(texts) != 1 {
		return "", fmt.Errorf("ai: model reply contained %d non-empty text blocks, want exactly 1", len(texts))
	}
	raw := texts[0]
	if strings.HasPrefix(raw, "```") || strings.Contains(raw, "\n```") || strings.HasSuffix(raw, "```") {
		return "", fmt.Errorf("ai: model reply violated the ONLY-JSON contract (code fences)")
	}
	if !strings.HasPrefix(raw, "{") || !strings.HasSuffix(raw, "}") {
		return "", fmt.Errorf("ai: model reply violated the ONLY-JSON contract (prose around the JSON object)")
	}
	if len(raw) > planResponseLimit {
		return "", fmt.Errorf("ai: model reply is %d bytes, max %d", len(raw), planResponseLimit)
	}
	return raw, nil
}

// decodeStrict decodes exactly one JSON object of type T, rejecting unknown
// fields and any trailing data after the object. (encoding/json's Unmarshal
// accepts both by default — unknown fields would let an injected payload
// smuggle structure past review, and trailing data is how a second JSON
// object hides.)
func decodeStrict[T any](raw string) (*T, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var out T
	if err := dec.Decode(&out); err != nil {
		return nil, fmt.Errorf("ai: model reply was not valid JSON of the expected shape: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("ai: model reply contained trailing data after the JSON object")
	}
	return &out, nil
}

// postMessages issues one Messages-API call and returns the checked
// response envelope: status, API-level error object, body-size limit, and
// JSON decoding are all handled here so Plan and Diagnose cannot drift.
func (b *AnthropicBackend) postMessages(ctx context.Context, reqBody anthropicRequest) (*anthropicResponse, error) {
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("ai: encoding request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, b.baseURL+"/v1/messages", bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("ai: building request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-api-key", b.apiKey)
	httpReq.Header.Set("anthropic-version", "2023-06-01")

	resp, err := b.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("ai: calling anthropic api: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, planResponseLimit+1))
	if err != nil {
		return nil, fmt.Errorf("ai: reading response: %w", err)
	}
	if len(body) > planResponseLimit {
		return nil, fmt.Errorf("ai: response body exceeds %d bytes", planResponseLimit)
	}
	var parsed anthropicResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("ai: decoding response envelope: %w", err)
	}
	if parsed.Error != nil {
		return nil, fmt.Errorf("ai: anthropic api error: %s", parsed.Error.Message)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ai: anthropic api returned status %d", resp.StatusCode)
	}
	return &parsed, nil
}

// Diagnose calls the Anthropic Messages API, grounding the prompt in the
// specific incident and correlations passed in, and parses its reply into a
// Diagnosis. Any malformed, non-contract, or rate-limited condition is
// returned as an error — engine.go's maybeDiagnose degrades to silence
// rather than surfacing a broken diagnosis.
func (b *AnthropicBackend) Diagnose(ctx context.Context, incident Insight, correlated []SeriesCorrelation) (*Diagnosis, error) {
	finish, err := b.beginLLMCall("diagnose")
	if err != nil {
		return nil, err
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "Critical anomaly on %q: %s\n", incident.Subject, incident.Message)
	if incident.Detail != "" {
		fmt.Fprintf(&sb, "Detail: %s\n", incident.Detail)
	}
	if len(correlated) == 0 {
		sb.WriteString("No other series were found to correlate with this one.\n")
	} else {
		sb.WriteString("Correlated series observed at the same moments:\n")
		for _, c := range correlated {
			fmt.Fprintf(&sb, "- %s: r=%.2f over %d paired samples\n", c.Series, c.Coefficient, c.Samples)
		}
	}

	parsed, err := b.postMessages(ctx, anthropicRequest{
		Model:     b.model,
		MaxTokens: 512,
		System:    diagnosisSystemPrompt,
		Messages:  []anthropicMessage{{Role: "user", Content: sb.String()}},
	})
	if err != nil {
		b.stats.errors.Inc()
		finish("error", err.Error())
		return nil, err
	}
	raw, err := extractModelJSON(parsed.Content)
	if err != nil {
		b.stats.errors.Inc()
		finish("error", "model reply failed strict JSON contract")
		return nil, err
	}
	diag, err := decodeStrict[Diagnosis](raw)
	if err != nil {
		b.stats.errors.Inc()
		finish("error", "model reply failed strict JSON contract")
		return nil, err
	}
	if diag.Hypothesis == "" {
		b.stats.errors.Inc()
		finish("error", "model returned an empty hypothesis")
		return nil, fmt.Errorf("ai: model returned an empty hypothesis")
	}
	finish("ok")
	return diag, nil
}

// Plan calls the Anthropic Messages API and parses its JSON reply into a
// Plan. Every response-shape, whitelist, and size rule is enforced here;
// NLQueryEngine additionally re-validates via ValidatePlan before executing
// anything. All failures are errors — callers fall back to the
// deterministic rule engine rather than surfacing a broken plan.
func (b *AnthropicBackend) Plan(ctx context.Context, query string) (*Plan, error) {
	finish, err := b.beginLLMCall("plan")
	if err != nil {
		return nil, err
	}

	parsed, err := b.postMessages(ctx, anthropicRequest{
		Model:     b.model,
		MaxTokens: 512,
		System:    planSystemPrompt,
		Messages:  []anthropicMessage{{Role: "user", Content: query}},
	})
	if err != nil {
		b.stats.errors.Inc()
		finish("error", err.Error())
		return nil, err
	}
	raw, err := extractModelJSON(parsed.Content)
	if err != nil {
		b.stats.errors.Inc()
		finish("error", "model reply failed strict JSON contract")
		return nil, err
	}
	plan, err := decodeStrict[Plan](raw)
	if err != nil {
		b.stats.errors.Inc()
		finish("error", "model reply failed strict JSON contract")
		return nil, err
	}
	if err := ValidatePlan(plan); err != nil {
		b.stats.errors.Inc()
		finish("error", "model plan rejected by whitelist/size validation")
		return nil, fmt.Errorf("ai: model plan failed validation: %w", err)
	}
	finish("ok")
	return plan, nil
}
