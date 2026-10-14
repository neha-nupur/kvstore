package ai

// OpenAI-compatible LLM backend. Speaks the OpenAI Chat Completions wire
// format, which lets the engine run on genuinely free providers:
//
//   - Google Gemini (free tier, key from https://aistudio.google.com) via
//     https://generativelanguage.googleapis.com/v1beta/openai
//   - Groq free tier, OpenRouter free models, vLLM/Ollama — via a custom
//     base URL passed to NewOpenAICompatBackend
//
// It enforces the exact same safety contract as AnthropicBackend: strict
// JSON-only reply, DisallowUnknownFields, no trailing data, whitelist
// validation, plan size caps, in-flight + per-minute rate limiting, and
// error-cause-carrying log lines without prompt/response payload.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	// defaultGeminiOpenAIBaseURL is Gemini's OpenAI-compatible base. The
	// OpenAI convention appends /chat/completions.
	defaultGeminiOpenAIBaseURL = "https://generativelanguage.googleapis.com/v1beta/openai"
	// defaultGeminiModel is a current, free-tier-eligible Gemini model.
	defaultGeminiModel = "gemini-3.6-flash"
	// (gemini-2.5-flash was retired for new accounts — the API's own error
	// message pointed at gemini-3.6-flash; verified live.)
)

// openaiMessage is one Chat Completions message.
type openaiMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type openaiRequest struct {
	Model     string          `json:"model"`
	MaxTokens int             `json:"max_tokens"`
	Messages  []openaiMessage `json:"messages"`
}

type openaiChoice struct {
	Message struct {
		Content string `json:"content"`
	} `json:"message"`
	FinishReason string `json:"finish_reason"`
}

type openaiResponse struct {
	Choices []openaiChoice `json:"choices"`
	Error   *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

// OpenAICompatBackend is an LLMBackend + Diagnoser over any OpenAI-compatible
// Chat Completions endpoint (Gemini free tier by default).
type OpenAICompatBackend struct {
	apiKey     string
	model      string
	baseURL    string
	httpClient *http.Client
	stats      *llmStats
	limiter    *planRateLimiter
	logger     *log.Logger

	initOnce sync.Once
}

// NewGeminiBackend builds an OpenAI-compatible backend pointed at Gemini's
// free-tier OpenAI endpoint. model may be empty for the default
// (gemini-2.5-flash). The API key comes from GEMINI_API_KEY (or the
// GOOGLE_API_KEY alias), so no key material is stored on disk or in flags.
func NewGeminiBackend(model string) *OpenAICompatBackend {
	if model == "" {
		model = defaultGeminiModel
	}
	key := os.Getenv("GEMINI_API_KEY")
	if key == "" {
		key = os.Getenv("GOOGLE_API_KEY")
	}
	return newOpenAICompatBackend(key, model, defaultGeminiOpenAIBaseURL)
}

// NewOpenAICompatBackend builds a backend for any OpenAI-compatible
// endpoint (Groq, OpenRouter, vLLM, Ollama, ...). Key source is the
// caller's choice; env lookups belong at the caller.
func NewOpenAICompatBackend(apiKey, model, baseURL string) *OpenAICompatBackend {
	return newOpenAICompatBackend(apiKey, model, baseURL)
}

func newOpenAICompatBackend(apiKey, model, baseURL string) *OpenAICompatBackend {
	if model == "" {
		model = defaultGeminiModel
	}
	dialer := &http.Transport{
		// Bounded connection pool, matching the Anthropic backend: a
		// handful of concurrent LLM calls is the most this subsystem
		// should ever sustain.
		MaxIdleConns:        4,
		MaxConnsPerHost:     4,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
	}
	return &OpenAICompatBackend{
		apiKey:  apiKey,
		model:   model,
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout:   15 * time.Second,
			Transport: dialer,
		},
		stats:   newLLMStats(),
		limiter: &planRateLimiter{maxInFlight: 2, perMinute: 20},
		logger:  log.New(os.Stderr, "[ai-llm-openai] ", log.LstdFlags|log.LUTC),
	}
}

// SetLLMLogger redirects the backend's decision log (same contract as the
// Anthropic backend's: kind/outcome/duration/detail, never payloads).
func (b *OpenAICompatBackend) SetLLMLogger(l *log.Logger) { b.logger = l }

// initStats lazily allocates call accounting for directly-constructed
// backends (tests, alternative constructors).
func (b *OpenAICompatBackend) initStats() {
	b.initOnce.Do(func() {
		if b.stats == nil {
			b.stats = newLLMStats()
		}
	})
}

// withBaseURL overrides the endpoint — used by tests via an httptest server.
func (b *OpenAICompatBackend) withBaseURL(url string) *OpenAICompatBackend {
	b.baseURL = url
	return b
}

// Available reports whether a key was configured. For local no-auth servers
// (Ollama) a non-empty dummy key like "ollama" satisfies this.
func (b *OpenAICompatBackend) Available() bool { return b.apiKey != "" }

// LLMStats reports the backend's call/error/rate-limit counters and latency
// summary (satisfies the Engine.LLMBackendStats probe).
func (b *OpenAICompatBackend) LLMStats() LLMStats {
	b.initStats()
	return b.stats.snapshot()
}

// beginLLMCallOpenAI mirrors AnthropicBackend.beginLLMCall: availability
// check, rate-limit admission, call counting, and a finish() closure
// recording latency + releasing the in-flight slot, with an optional
// error-cause detail (truncated) on error outcomes.
func (b *OpenAICompatBackend) beginLLMCallOpenAI(kind string) (finish func(outcome string, detail ...string), err error) {
	b.initStats()
	if !b.Available() {
		return nil, fmt.Errorf("ai: openai-compatible backend has no API key configured")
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

// Plan turns a free-form query into a whitelisted Plan via one Chat
// Completions call. All contract violations are errors; callers fall back
// to the deterministic rule engine rather than surfacing a broken plan.
func (b *OpenAICompatBackend) Plan(ctx context.Context, query string) (*Plan, error) {
	finish, err := b.beginLLMCallOpenAI("plan")
	if err != nil {
		return nil, err
	}

	parsed, err := b.postChatCompletions(ctx, openaiRequest{
		Model:     b.model,
		MaxTokens: 512,
		Messages: []openaiMessage{
			{Role: "system", Content: planSystemPrompt},
			{Role: "user", Content: query},
		},
	})
	if err != nil {
		b.stats.errors.Inc()
		finish("error", err.Error())
		return nil, err
	}
	raw, err := openaiExtractModelJSON(parsed)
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

// Diagnose calls the Chat Completions endpoint with the same grounding
// prompt as AnthropicBackend.Diagnose and parses a Diagnosis reply. Failures
// are always errors — engine.go's maybeDiagnose degrades to silence.
func (b *OpenAICompatBackend) Diagnose(ctx context.Context, incident Insight, correlated []SeriesCorrelation) (*Diagnosis, error) {
	finish, err := b.beginLLMCallOpenAI("diagnose")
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

	parsed, err := b.postChatCompletions(ctx, openaiRequest{
		Model:     b.model,
		MaxTokens: 512,
		Messages: []openaiMessage{
			{Role: "system", Content: diagnosisSystemPrompt},
			{Role: "user", Content: sb.String()},
		},
	})
	if err != nil {
		b.stats.errors.Inc()
		finish("error", err.Error())
		return nil, err
	}
	raw, err := openaiExtractModelJSON(parsed)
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

// postChatCompletions issues one Chat Completions call with the same
// response checks as the Anthropic path: body cap, envelope error object,
// status, single-choice invariant, and non-empty content.
func (b *OpenAICompatBackend) postChatCompletions(ctx context.Context, reqBody openaiRequest) (*openaiResponse, error) {
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("ai: encoding request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, b.baseURL+"/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("ai: building request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+b.apiKey)

	resp, err := b.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("ai: calling openai-compatible api: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, planResponseLimit+1))
	if err != nil {
		return nil, fmt.Errorf("ai: reading response: %w", err)
	}
	if len(body) > planResponseLimit {
		return nil, fmt.Errorf("ai: response body exceeds %d bytes", planResponseLimit)
	}
	// Gemini documents errors as a bare object, but in practice returns
	// them wrapped in a JSON ARRAY: [{"error":{"code":404,"message":...}}].
	// Sniff the envelope shape so the provider's real cause survives instead
	// of dying as "cannot unmarshal array".
	envelope := bytes.TrimLeft(body, " \t\r\n")
	var parsed openaiResponse
	if len(envelope) > 0 && envelope[0] == '[' {
		var wrapped []openaiResponse
		if err := json.Unmarshal(body, &wrapped); err != nil {
			return nil, fmt.Errorf("ai: decoding response envelope (array form): %w", err)
		}
		if len(wrapped) != 1 {
			return nil, fmt.Errorf("ai: provider reply contained %d envelopes, want exactly 1", len(wrapped))
		}
		parsed = wrapped[0]
	} else {
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("ai: decoding response envelope: %w", err)
		}
	}
	if parsed.Error != nil && parsed.Error.Message != "" {
		// Gemini/OpenAI-compatible servers return non-2xx with this object;
		// check it before the status check so the cause is preserved.
		return nil, fmt.Errorf("ai: provider api error: %s", parsed.Error.Message)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ai: provider returned status %d", resp.StatusCode)
	}
	// Exactly one choice, non-empty content: a multi-choice reply would
	// make plan selection ambiguous; empty content means the model refused
	// or hit max_tokens before producing JSON.
	if len(parsed.Choices) != 1 {
		return nil, fmt.Errorf("ai: provider reply contained %d choices, want exactly 1", len(parsed.Choices))
	}
	if strings.TrimSpace(parsed.Choices[0].Message.Content) == "" {
		return nil, fmt.Errorf("ai: provider reply contained no message content")
	}
	return &parsed, nil
}

// openaiExtractModelJSON applies the same strict contract as
// extractModelJSON but over a Chat Completions reply.
func openaiExtractModelJSON(parsed *openaiResponse) (string, error) {
	raw := strings.TrimSpace(parsed.Choices[0].Message.Content)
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
