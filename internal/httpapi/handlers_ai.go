package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"kvstore/internal/raft"
)

// requireAI is called first by every /api/v1/ai/* handler; the AI engine
// is optional (-ai=false), and a cluster running without it should report
// a clear 404 rather than a nil-pointer panic.
func (s *Server) requireAI(w http.ResponseWriter) bool {
	if s.cfg.AI == nil {
		writeJSONError(w, http.StatusNotFound, "the AI subsystem is disabled on this node (-ai=false)")
		return false
	}
	return true
}

func (s *Server) handleAIInsights(w http.ResponseWriter, r *http.Request) {
	if !s.requireAI(w) {
		return
	}
	n := clampLimit(r.URL.Query().Get("n"), 50)
	writeJSON(w, http.StatusOK, s.cfg.AI.RecentInsights(n))
}

func (s *Server) handleAIRecommendation(w http.ResponseWriter, r *http.Request) {
	if !s.requireAI(w) {
		return
	}
	writeJSON(w, http.StatusOK, s.cfg.AI.CurrentRecommendation())
}

func (s *Server) handleAITuning(w http.ResponseWriter, r *http.Request) {
	if !s.requireAI(w) {
		return
	}
	writeJSON(w, http.StatusOK, s.cfg.AI.CurrentTuning())
}

func (s *Server) handleAIAnomalies(w http.ResponseWriter, r *http.Request) {
	if !s.requireAI(w) {
		return
	}
	writeJSON(w, http.StatusOK, s.cfg.AI.AnomalySeries())
}

// handleAIForecast projects a tracked series' recent trend forward — see
// ai.Engine.Forecast / correlation.go's least-squares fit. ?series=<name>
// is required; ?horizon=<n> (sampling rounds, not seconds) defaults to 10.
func (s *Server) handleAIForecast(w http.ResponseWriter, r *http.Request) {
	if !s.requireAI(w) {
		return
	}
	series := r.URL.Query().Get("series")
	if series == "" {
		writeJSONError(w, http.StatusBadRequest, "\"series\" query parameter is required")
		return
	}
	horizon := clampLimit(r.URL.Query().Get("horizon"), 10)
	forecast, ok := s.cfg.AI.Forecast(series, horizon)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "no forecast available for series "+series+" (not tracked yet, or too little history)")
		return
	}
	writeJSON(w, http.StatusOK, forecast)
}

// handleAIUsage reports the rules-vs-LLM NL query traffic split plus the
// LLM backend's own call counters — the operator-facing view of AI point 5
// (observability of AI decisions/usage).
func (s *Server) handleAIUsage(w http.ResponseWriter, r *http.Request) {
	if !s.requireAI(w) {
		return
	}
	usage, backend := s.cfg.AI.QueryUsage()
	writeJSON(w, http.StatusOK, map[string]any{
		"nl_queries":  usage,
		"llm_backend": backend, // null when no backend is configured
	})
}

func (s *Server) handleAIQuery(w http.ResponseWriter, r *http.Request) {
	if !s.requireAI(w) {
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSONError(w, http.StatusMethodNotAllowed, "query requires POST")
		return
	}
	var body struct {
		Text string `json:"text"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAIQueryText)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		if isMaxBytesError(err) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "query text exceeds cap")
			return
		}
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if body.Text == "" {
		writeJSONError(w, http.StatusBadRequest, "\"text\" must not be empty")
		return
	}
	if len(body.Text) > maxAIQueryText {
		writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("query text is %d bytes, cap is %d", len(body.Text), maxAIQueryText))
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second) // LLM round trips can be slow
	defer cancel()
	result := s.cfg.AI.Query(ctx, s.adapter, body.Text)
	writeJSON(w, http.StatusOK, result)

	// Note: the query itself is counted inside AI.Query (see
	// NLQueryEngine.Stats); the split is readable at GET /api/v1/ai/usage.
}

// handleLeadershipTransfer triggers raft.Node.TransferLeadership on this
// node. It requires the AI subsystem to be enabled (transfers are always
// operator- or advisor-initiated here, never blind) but does NOT require
// the advisor to currently recommend a transfer — an operator watching the
// dashboard may reasonably want to move leadership for reasons the
// heuristic scorer doesn't model. If the request body omits "target", the
// current recommendation's suggested leader is used, and a 400 is returned
// if there isn't one.
//
// This only ever calls the already independently-tested
// raft.Node.TransferLeadership; it adds no new consensus logic of its own.
func (s *Server) handleLeadershipTransfer(w http.ResponseWriter, r *http.Request) {
	if !s.requireAI(w) {
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSONError(w, http.StatusMethodNotAllowed, "transfer requires POST")
		return
	}
	var body struct {
		Target uint64 `json:"target"`
	}
	// A present-but-malformed body is a client error, not a silent
	// fall-through to the recommendation path: an operator who typo'd a
	// target must see their mistake, not have the system silently move
	// leadership somewhere else entirely.
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && err != io.EOF {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}

	target := body.Target
	if target == 0 {
		rec := s.cfg.AI.CurrentRecommendation()
		if !rec.ShouldTransfer || rec.SuggestedLeader == 0 {
			writeJSONError(w, http.StatusBadRequest, "no \"target\" given and there is no current transfer recommendation")
			return
		}
		target = rec.SuggestedLeader
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := s.cfg.Node.TransferLeadership(ctx, raft.NodeID(target)); err != nil {
		writeJSONError(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "new_leader": target})
}
