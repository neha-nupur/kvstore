package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"kvstore/internal/controlplane/intelligence"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerIntelligenceRoutes() {
	s.mux.HandleFunc("GET /api/v2/intelligence/overview", s.requireClusterPerm(rbac.PermAnalytics, s.handleIntelligenceOverview))
	s.mux.HandleFunc("GET /api/v2/intelligence/clusters/{clusterId}/health", s.requireClusterPerm(rbac.PermAnalytics, s.handleIntelligenceClusterHealth))
	s.mux.HandleFunc("GET /api/v2/intelligence/clusters/{clusterId}/anomalies", s.requireClusterPerm(rbac.PermAnalytics, s.handleIntelligenceAnomalies))
	s.mux.HandleFunc("GET /api/v2/intelligence/clusters/{clusterId}/correlations", s.requireClusterPerm(rbac.PermAnalytics, s.handleIntelligenceCorrelations))
	s.mux.HandleFunc("GET /api/v2/intelligence/clusters/{clusterId}/investigations", s.requireClusterPerm(rbac.PermAnalytics, s.handleListInvestigations))
	s.mux.HandleFunc("POST /api/v2/intelligence/clusters/{clusterId}/investigations", s.requireClusterPerm(rbac.PermIntelligenceInvestigate, s.handleCreateInvestigation))
	s.mux.HandleFunc("GET /api/v2/intelligence/investigations/{id}", s.requireClusterPerm(rbac.PermAnalytics, s.handleGetInvestigation))
	s.mux.HandleFunc("GET /api/v2/intelligence/clusters/{clusterId}/forecasts", s.requireClusterPerm(rbac.PermAnalytics, s.handleIntelligenceForecasts))
	s.mux.HandleFunc("POST /api/v2/intelligence/query", s.requireClusterPerm(rbac.PermAIAssistant, s.handleIntelligenceQuery))
	s.mux.HandleFunc("GET /api/v2/intelligence/history", s.requireClusterPerm(rbac.PermAnalytics, s.handleIntelligenceHistory))
}

func (s *Server) requireIntelligence(w http.ResponseWriter, r *http.Request) bool {
	if s.intel == nil || s.intelRepo == nil {
		writeError(w, r, http.StatusServiceUnavailable, "intelligence_unavailable", "federated intelligence service is not configured")
		return false
	}
	return true
}

func (s *Server) writeIntelError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		writeError(w, r, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, repository.ErrValidation):
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
	default:
		writeError(w, r, http.StatusInternalServerError, "intelligence_error", "internal intelligence processing error")
	}
}

func intelActorID(scope tenancy.Scope) string {
	if strings.TrimSpace(scope.ActorUserID) != "" {
		return scope.ActorUserID
	}
	return scope.ActorAPIKeyID
}

func parseIntelWindow(r *http.Request) (time.Duration, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("window_hours"))
	if raw == "" {
		return intelligence.DefaultEvalWindow, nil
	}
	hrs, err := strconv.Atoi(raw)
	if err != nil || hrs < 1 || hrs > intelligence.MaxForecastHorizonHrs {
		return 0, fmt.Errorf("%w: window_hours must be between 1 and %d", repository.ErrValidation, intelligence.MaxForecastHorizonHrs)
	}
	return time.Duration(hrs) * time.Hour, nil
}

func parseLimitOffset(r *http.Request, defLimit, maxLimit int) (int, int, error) {
	limit := defLimit
	offset := 0
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > maxLimit {
			return 0, 0, fmt.Errorf("%w: limit must be between 1 and %d", repository.ErrValidation, maxLimit)
		}
		limit = v
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 || v > 10000 {
			return 0, 0, fmt.Errorf("%w: invalid offset", repository.ErrValidation)
		}
		offset = v
	}
	return limit, offset, nil
}

func (s *Server) handleIntelligenceOverview(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	refresh := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("refresh")), "true")
	ov, err := s.intel.FleetOverview(r.Context(), scope.OrgID, refresh)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleIntelligenceClusterHealth(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.PathValue("clusterId"))
	win, err := parseIntelWindow(r)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	snap, _, err := s.intel.BuildClusterSnapshot(r.Context(), scope.OrgID, clusterID, win)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleIntelligenceAnomalies(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.PathValue("clusterId"))
	if _, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	win, err := parseIntelWindow(r)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	limit, offset, err := parseLimitOffset(r, 100, intelligence.MaxResultRows)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	sev := strings.TrimSpace(r.URL.Query().Get("severity"))
	if sev != "" && sev != "info" && sev != "warning" && sev != "critical" {
		writeError(w, r, http.StatusBadRequest, "validation_error", "severity must be info, warning, or critical")
		return
	}

	var dq *intelligence.DataQuality
	if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("refresh")), "true") {
		snap, _, eerr := s.intel.EvaluateAnomalies(r.Context(), scope.OrgID, clusterID, win)
		if eerr != nil {
			s.writeIntelError(w, r, eerr)
			return
		}
		dq = &snap.DataQuality
	}
	items, err := s.intelRepo.ListFindings(r.Context(), scope.OrgID, clusterID, sev, limit, offset)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	baselines, _ := s.intelRepo.ListBaselines(r.Context(), scope.OrgID, clusterID, "", 100)
	writeJSON(w, http.StatusOK, map[string]any{
		"items":        items,
		"baselines":    baselines,
		"data_quality": dq,
		"algo_version": intelligence.AlgoVersion,
	})
}

func (s *Server) handleIntelligenceCorrelations(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.PathValue("clusterId"))
	if _, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	win, err := parseIntelWindow(r)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	limit, offset, err := parseLimitOffset(r, 100, intelligence.MaxResultRows)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	var timeline []intelligence.DistributedEvent
	if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("refresh")), "true") {
		snap, groups, serr := s.intel.BuildClusterSnapshot(r.Context(), scope.OrgID, clusterID, win)
		if serr != nil {
			s.writeIntelError(w, r, serr)
			return
		}
		events, _, cerr := s.intel.CorrelateEvents(r.Context(), snap, groups)
		if cerr != nil {
			s.writeIntelError(w, r, cerr)
			return
		}
		timeline = events
	}
	items, err := s.intelRepo.ListCorrelations(r.Context(), scope.OrgID, clusterID, limit, offset)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":        items,
		"events":       timeline,
		"algo_version": intelligence.AlgoVersion,
	})
}

func (s *Server) handleListInvestigations(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.PathValue("clusterId"))
	if _, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	limit, offset, err := parseLimitOffset(r, 50, 200)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	items, err := s.intelRepo.ListInvestigations(r.Context(), scope.OrgID, clusterID, limit, offset)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "algo_version": intelligence.AlgoVersion})
}

func (s *Server) handleCreateInvestigation(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.PathValue("clusterId"))
	var req intelligence.InvestigationRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid investigation request body")
		return
	}
	req.ClusterID = clusterID
	detail, err := s.intel.InvestigateCluster(r.Context(), scope.OrgID, intelActorID(scope), req)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "intelligence.investigation.created", "cluster", clusterID, "success", `{"investigation_id":"`+detail.Investigation.ID+`","status":"`+detail.Investigation.Status+`"}`)
	writeJSON(w, http.StatusCreated, detail)
}

func (s *Server) handleGetInvestigation(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	id := strings.TrimSpace(r.PathValue("id"))
	detail, err := s.intel.GetInvestigationDetail(r.Context(), scope.OrgID, id)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleIntelligenceForecasts(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.PathValue("clusterId"))
	if _, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	horizon := 24
	if raw := strings.TrimSpace(r.URL.Query().Get("horizon_hours")); raw != "" {
		h, err := strconv.Atoi(raw)
		if err != nil || h < 1 || h > intelligence.MaxForecastHorizonHrs {
			writeError(w, r, http.StatusBadRequest, "validation_error", "horizon_hours must be between 1 and 720")
			return
		}
		horizon = h
	}
	if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("refresh")), "true") {
		if _, err := s.intel.ComputeClusterForecasts(r.Context(), scope.OrgID, clusterID, horizon); err != nil {
			s.writeIntelError(w, r, err)
			return
		}
	}
	items, err := s.intelRepo.ListForecasts(r.Context(), scope.OrgID, clusterID, 100)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "algo_version": intelligence.AlgoVersion})
}

func (s *Server) handleIntelligenceQuery(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var req intelligence.QueryRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid query payload")
		return
	}
	resp, err := s.intel.Ask(r.Context(), scope.OrgID, intelActorID(scope), req)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "intelligence.query", "cluster", resp.ClusterID, resp.Status, `{"intent":"`+resp.Intent+`","query_id":"`+resp.QueryID+`"}`)
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleIntelligenceHistory(w http.ResponseWriter, r *http.Request) {
	if !s.requireIntelligence(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.URL.Query().Get("cluster_id"))
	if clusterID != "" {
		if _, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID); err != nil {
			s.writeRepoError(w, r, err)
			return
		}
	}
	limit, offset, err := parseLimitOffset(r, 50, 200)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	items, err := s.intelRepo.ListQueryHistory(r.Context(), scope.OrgID, clusterID, limit, offset)
	if err != nil {
		s.writeIntelError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "algo_version": intelligence.AlgoVersion})
}
