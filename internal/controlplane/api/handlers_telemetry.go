package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	cptel "kvstore/internal/controlplane/telemetry"
	"kvstore/internal/controlplane/tenancy"
	"kvstore/internal/dpauth"
	"kvstore/internal/telemetry"
)

const maxTelemetryIngestBodyBytes = 2 << 20 // 2 MiB max per batch

func (s *Server) registerTelemetryRoutes() {
	// Node / Gateway push endpoint authenticated exclusively via scoped dpauth credential.
	s.mux.HandleFunc("POST /api/v2/telemetry/ingest", s.handleTelemetryIngest)

	// Operator / API-key endpoints protected by RBAC + tenant scoping.
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/telemetry/credentials", s.requireClusterPerm(rbac.PermTelemetryManage, s.handleIssueTelemetryCredential))
	s.mux.HandleFunc("GET /api/v2/telemetry/metrics", s.requireClusterPerm(rbac.PermTelemetryRead, s.handleListTelemetryMetrics))
	s.mux.HandleFunc("GET /api/v2/telemetry/query", s.requireClusterPerm(rbac.PermTelemetryQuery, s.handleQueryTelemetry))
	s.mux.HandleFunc("GET /api/v2/telemetry/clusters/{clusterId}/overview", s.requireClusterPerm(rbac.PermTelemetryRead, s.handleClusterTelemetryOverview))
	s.mux.HandleFunc("GET /api/v2/telemetry/nodes/{nodeId}", s.requireClusterPerm(rbac.PermTelemetryRead, s.handleNodeTelemetry))
	s.mux.HandleFunc("GET /api/v2/telemetry/shards/{shardId}", s.requireClusterPerm(rbac.PermTelemetryRead, s.handleShardTelemetry))
	s.mux.HandleFunc("GET /api/v2/telemetry/ingestion/status", s.requireClusterPerm(rbac.PermTelemetryRead, s.handleTelemetryIngestionStatus))
	s.mux.HandleFunc("GET /api/v2/telemetry/retention", s.requireClusterPerm(rbac.PermTelemetryRead, s.handleGetTelemetryRetention))
	s.mux.HandleFunc("PUT /api/v2/telemetry/retention", s.requireClusterPerm(rbac.PermTelemetryManage, s.handlePutTelemetryRetention))

	s.mux.HandleFunc("GET /api/v2/alerts", s.requireClusterPerm(rbac.PermAlertsRead, s.handleListAlerts))
	s.mux.HandleFunc("GET /api/v2/alerts/history", s.requireClusterPerm(rbac.PermAlertsRead, s.handleListAlertHistory))
	s.mux.HandleFunc("GET /api/v2/alerts/rules", s.requireClusterPerm(rbac.PermAlertsRead, s.handleListAlertRules))
	s.mux.HandleFunc("POST /api/v2/alerts/rules", s.requireClusterPerm(rbac.PermAlertsManage, s.handleCreateAlertRule))
	s.mux.HandleFunc("PATCH /api/v2/alerts/rules/{ruleId}", s.requireClusterPerm(rbac.PermAlertsManage, s.handleUpdateAlertRule))
	s.mux.HandleFunc("GET /api/v2/alerts/webhooks", s.requireClusterPerm(rbac.PermNotificationsManage, s.handleListAlertWebhooks))
	s.mux.HandleFunc("POST /api/v2/alerts/webhooks", s.requireClusterPerm(rbac.PermNotificationsManage, s.handleCreateAlertWebhook))
	s.mux.HandleFunc("DELETE /api/v2/alerts/webhooks/{webhookId}", s.requireClusterPerm(rbac.PermNotificationsManage, s.handleDeleteAlertWebhook))
	s.mux.HandleFunc("GET /api/v2/alerts/{alertId}", s.requireClusterPerm(rbac.PermAlertsRead, s.handleGetAlert))
	s.mux.HandleFunc("POST /api/v2/alerts/{alertId}/silence", s.requireClusterPerm(rbac.PermAlertsSilence, s.handleSilenceAlert))
}

func (s *Server) requireTelemetry(w http.ResponseWriter, r *http.Request) bool {
	if s.telemetry == nil {
		writeError(w, r, http.StatusServiceUnavailable, "telemetry_unavailable", "telemetry service is not configured")
		return false
	}
	return true
}

func (s *Server) writeTelemetryError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		writeError(w, r, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, telemetry.ErrUnauthorizedSender):
		writeError(w, r, http.StatusForbidden, "forbidden", err.Error())
	case errors.Is(err, telemetry.ErrClockSkew),
		errors.Is(err, telemetry.ErrBatchTooLarge),
		errors.Is(err, telemetry.ErrUnsupportedSchema),
		errors.Is(err, telemetry.ErrInvalidEnvelope),
		errors.Is(err, telemetry.ErrInvalidMetric),
		errors.Is(err, telemetry.ErrInvalidLabels),
		errors.Is(err, repository.ErrValidation):
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
	case errors.Is(err, telemetry.ErrCardinalityCap):
		writeError(w, r, http.StatusTooManyRequests, "cardinality_exceeded", err.Error())
	case errors.Is(err, repository.ErrConflict):
		writeError(w, r, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, r, http.StatusGatewayTimeout, "query_timeout", "telemetry operation timed out")
	default:
		writeError(w, r, http.StatusInternalServerError, "telemetry_error", err.Error())
	}
}

func (s *Server) handleTelemetryIngest(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	if !s.apiLimiter.Allow("telemetry-ingest:" + clientIP(r)) {
		writeError(w, r, http.StatusTooManyRequests, "rate_limited", "telemetry ingest rate limit exceeded")
		return
	}
	verifier := s.telemetryVerifier
	if verifier == nil && s.dpCredAuth != nil {
		verifier = s.dpCredAuth.AsVerifier()
	}
	if verifier == nil {
		writeError(w, r, http.StatusServiceUnavailable, "telemetry_auth_unavailable", "telemetry token verifier is not configured")
		return
	}
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(strings.ToLower(authz), "bearer ") {
		writeError(w, r, http.StatusUnauthorized, "unauthorized", "bearer telemetry credential is required")
		return
	}
	token := strings.TrimSpace(authz[len("bearer "):])
	claims, err := verifier.Verify(token, dpauth.ScopeTelemetryWrite)
	if err != nil {
		writeError(w, r, http.StatusUnauthorized, "unauthorized", "invalid or insufficient telemetry credential")
		return
	}

	// Enforce DB-backed credential revocation if a stored record exists for this JTI.
	if s.dpCredRepo != nil && claims.OrgID != "" && claims.ClusterID != "" {
		page, lerr := s.dpCredRepo.ListDataPlaneCredentials(r.Context(), claims.OrgID, claims.ClusterID, repository.ListOptions{Limit: 200})
		if lerr == nil {
			for _, rec := range page.Items {
				if rec.JTI == claims.JTI && rec.RevokedAt != nil {
					writeError(w, r, http.StatusUnauthorized, "credential_revoked", "telemetry credential has been revoked")
					return
				}
			}
		}
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxTelemetryIngestBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", "telemetry batch exceeds 2 MiB limit")
			return
		}
		writeError(w, r, http.StatusBadRequest, "bad_request", "failed to read telemetry batch")
		return
	}
	var env telemetry.Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_json", "malformed telemetry envelope")
		return
	}

	out, err := s.telemetry.Ingest(r.Context(), claims, env)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, out)
}

func (s *Server) handleIssueTelemetryCredential(w http.ResponseWriter, r *http.Request) {
	if !s.requireDPCreds(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}
	if _, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID); err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	var in struct {
		SenderID   string `json:"sender_id"`
		TTLSeconds int    `json:"ttl_seconds"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	name := strings.TrimSpace(in.SenderID)
	if name == "" {
		name = "telemetry-agent"
	}
	ttl := 24 * time.Hour
	if in.TTLSeconds != 0 {
		ttl = time.Duration(in.TTLSeconds) * time.Second
		if ttl <= 0 || ttl > 30*24*time.Hour {
			writeError(w, r, http.StatusBadRequest, "validation_error", "ttl_seconds must be between 1 and 2592000 (30d)")
			return
		}
	}
	tok, claims, hash, err := s.dpCredAuth.Issue(dpauth.IssueInput{
		Subject:   name,
		OrgID:     scope.OrgID,
		ClusterID: clusterID,
		Scopes:    []string{dpauth.ScopeTelemetryWrite},
		TTL:       ttl,
	})
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	prefix := tok
	if len(prefix) > 16 {
		prefix = prefix[:16]
	}
	rec, err := s.dpCredRepo.CreateDataPlaneCredential(r.Context(), repository.CreateDataPlaneCredentialInput{
		OrgID:           scope.OrgID,
		ClusterID:       clusterID,
		Name:            "telemetry:" + name,
		KeyPrefix:       prefix,
		TokenHash:       hash,
		JTI:             claims.JTI,
		KID:             claims.KID,
		Scopes:          claims.Scopes,
		ExpiresAt:       time.Unix(claims.Exp, 0).UTC(),
		CreatedByUserID: scope.ActorUserID,
		CreatedByKeyID:  scope.ActorAPIKeyID,
	})
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "telemetry.credential.issued", "cluster", clusterID, "success", `{"cred_id":"`+rec.ID+`"}`)
	writeJSON(w, http.StatusCreated, map[string]any{
		"credential": rec,
		"token":      tok,
		"scopes":     claims.Scopes,
		"expires_at": rec.ExpiresAt,
	})
}

func parseTimeParamMs(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if n > 0 && n < 10_000_000_000 {
			return n * 1000 // accept unix seconds or unix ms safely
		}
		return n
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC().UnixMilli()
	}
	return 0
}

func (s *Server) handleListTelemetryMetrics(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.URL.Query().Get("cluster_id"))
	items, err := s.telemetry.ListMetrics(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleQueryTelemetry(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	q := r.URL.Query()
	maxPts := 0
	if raw := strings.TrimSpace(q.Get("max_points")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			writeError(w, r, http.StatusBadRequest, "validation_error", "invalid max_points")
			return
		}
		maxPts = n
	}
	comparePrev := strings.EqualFold(q.Get("compare_previous"), "true") || q.Get("compare_previous") == "1"
	senderID := strings.TrimSpace(q.Get("sender_id"))
	if senderID == "" {
		senderID = strings.TrimSpace(q.Get("node_id"))
	}
	res, err := s.telemetry.Query(r.Context(), scope.OrgID, cptel.QueryOptions{
		ClusterID:       strings.TrimSpace(q.Get("cluster_id")),
		MetricName:      strings.TrimSpace(q.Get("metric")),
		SenderID:        senderID,
		ShardID:         strings.TrimSpace(q.Get("shard_id")),
		Resolution:      strings.TrimSpace(q.Get("resolution")),
		StartMs:         parseTimeParamMs(q.Get("from")),
		EndMs:           parseTimeParamMs(q.Get("to")),
		MaxPoints:       maxPts,
		ComparePrevious: comparePrev,
	})
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleClusterTelemetryOverview(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId")
		return
	}
	ov, err := s.telemetry.ClusterOverview(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleNodeTelemetry(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	nodeID := strings.TrimSpace(r.PathValue("nodeId"))
	if nodeID == "" {
		writeError(w, r, http.StatusBadRequest, "validation_error", "nodeId is required")
		return
	}
	q := r.URL.Query()
	clusterID := strings.TrimSpace(q.Get("cluster_id"))
	metric := strings.TrimSpace(q.Get("metric"))
	if metric == "" {
		all, err := s.telemetry.ListMetrics(r.Context(), scope.OrgID, clusterID)
		if err != nil {
			s.writeTelemetryError(w, r, err)
			return
		}
		var filtered []repository.TelemetrySeriesRecord
		for _, item := range all {
			if item.SenderID == nodeID {
				filtered = append(filtered, item)
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"node_id":    nodeID,
			"cluster_id": clusterID,
			"series":     filtered,
			"total":      len(filtered),
		})
		return
	}
	res, err := s.telemetry.Query(r.Context(), scope.OrgID, cptel.QueryOptions{
		ClusterID:  clusterID,
		MetricName: metric,
		SenderID:   nodeID,
		Resolution: strings.TrimSpace(q.Get("resolution")),
		StartMs:    parseTimeParamMs(q.Get("from")),
		EndMs:      parseTimeParamMs(q.Get("to")),
	})
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleShardTelemetry(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	shardID := strings.TrimSpace(r.PathValue("shardId"))
	if shardID == "" {
		writeError(w, r, http.StatusBadRequest, "validation_error", "shardId is required")
		return
	}
	q := r.URL.Query()
	clusterID := strings.TrimSpace(q.Get("cluster_id"))
	metric := strings.TrimSpace(q.Get("metric"))
	if metric == "" {
		all, err := s.telemetry.ListMetrics(r.Context(), scope.OrgID, clusterID)
		if err != nil {
			s.writeTelemetryError(w, r, err)
			return
		}
		var filtered []repository.TelemetrySeriesRecord
		for _, item := range all {
			if item.ShardID == shardID {
				filtered = append(filtered, item)
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"shard_id":   shardID,
			"cluster_id": clusterID,
			"series":     filtered,
			"total":      len(filtered),
		})
		return
	}
	res, err := s.telemetry.Query(r.Context(), scope.OrgID, cptel.QueryOptions{
		ClusterID:  clusterID,
		MetricName: metric,
		ShardID:    shardID,
		Resolution: strings.TrimSpace(q.Get("resolution")),
		StartMs:    parseTimeParamMs(q.Get("from")),
		EndMs:      parseTimeParamMs(q.Get("to")),
	})
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleTelemetryIngestionStatus(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.URL.Query().Get("cluster_id"))
	items, err := s.telemetry.ListIngestionStatus(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleGetTelemetryRetention(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	pol, err := s.telemetry.GetRetentionPolicy(r.Context(), scope.OrgID)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, pol)
}

func (s *Server) handlePutTelemetryRetention(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in repository.TelemetryRetentionPolicy
	if !decodeJSONBody(w, r, &in) {
		return
	}
	saved, err := s.telemetry.UpsertRetentionPolicy(r.Context(), scope.OrgID, scope.ActorUserID, in)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleListAlertRules(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := strings.TrimSpace(r.URL.Query().Get("cluster_id"))
	items, err := s.telemetry.ListAlertRules(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleCreateAlertRule(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var raw struct {
		ClusterID       string  `json:"cluster_id"`
		Name            string  `json:"name"`
		Description     string  `json:"description"`
		MetricName      string  `json:"metric_name"`
		NodeID          string  `json:"node_id"`
		ShardID         string  `json:"shard_id"`
		Operator        string  `json:"operator"`
		Threshold       float64 `json:"threshold"`
		ForDurationSec  int     `json:"for_duration_sec"`
		EvalIntervalSec int     `json:"eval_interval_sec"`
		CooldownSec     int     `json:"cooldown_sec"`
		Severity        string  `json:"severity"`
		Enabled         *bool   `json:"enabled"`
		WebhookID       string  `json:"webhook_id"`
	}
	if !decodeJSONBody(w, r, &raw) {
		return
	}
	enabled := true
	if raw.Enabled != nil {
		enabled = *raw.Enabled
	}
	in := repository.AlertRule{
		ClusterID:       raw.ClusterID,
		Name:            raw.Name,
		Description:     raw.Description,
		MetricName:      raw.MetricName,
		NodeID:          raw.NodeID,
		ShardID:         raw.ShardID,
		Operator:        raw.Operator,
		Threshold:       raw.Threshold,
		ForDurationSec:  raw.ForDurationSec,
		EvalIntervalSec: raw.EvalIntervalSec,
		CooldownSec:     raw.CooldownSec,
		Severity:        raw.Severity,
		Enabled:         enabled,
		WebhookID:       raw.WebhookID,
	}
	saved, err := s.telemetry.CreateAlertRule(r.Context(), scope.OrgID, scope.ActorUserID, in)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleUpdateAlertRule(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	ruleID := strings.TrimSpace(r.PathValue("ruleId"))
	var raw struct {
		Name           *string  `json:"name"`
		Description    *string  `json:"description"`
		MetricName     *string  `json:"metric_name"`
		Operator       *string  `json:"operator"`
		Severity       *string  `json:"severity"`
		Threshold      *float64 `json:"threshold"`
		ForDurationSec *int     `json:"for_duration_sec"`
		CooldownSec    *int     `json:"cooldown_sec"`
		Enabled        *bool    `json:"enabled"`
		WebhookID      *string  `json:"webhook_id"`
	}
	if !decodeJSONBody(w, r, &raw) {
		return
	}
	all, err := s.telemetry.ListAlertRules(r.Context(), scope.OrgID, "")
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	var base repository.AlertRule
	found := false
	for _, item := range all {
		if item.ID == ruleID {
			base = item
			found = true
			break
		}
	}
	if !found {
		s.writeTelemetryError(w, r, repository.ErrNotFound)
		return
	}
	if raw.Name != nil {
		base.Name = *raw.Name
	}
	if raw.Description != nil {
		base.Description = *raw.Description
	}
	if raw.MetricName != nil {
		base.MetricName = *raw.MetricName
	}
	if raw.Operator != nil {
		base.Operator = *raw.Operator
	}
	if raw.Severity != nil {
		base.Severity = *raw.Severity
	}
	if raw.Threshold != nil {
		base.Threshold = *raw.Threshold
	}
	if raw.ForDurationSec != nil {
		base.ForDurationSec = *raw.ForDurationSec
	}
	if raw.CooldownSec != nil {
		base.CooldownSec = *raw.CooldownSec
	}
	if raw.Enabled != nil {
		base.Enabled = *raw.Enabled
	}
	if raw.WebhookID != nil {
		base.WebhookID = *raw.WebhookID
	}
	updated, err := s.telemetry.UpdateAlertRule(r.Context(), scope.OrgID, ruleID, scope.ActorUserID, base)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleListAlerts(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	q := r.URL.Query()
	limit := 100
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	items, err := s.telemetry.ListAlerts(r.Context(), scope.OrgID, strings.TrimSpace(q.Get("cluster_id")), strings.TrimSpace(q.Get("state")), limit)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleGetAlert(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	rec, err := s.telemetry.GetAlert(r.Context(), scope.OrgID, strings.TrimSpace(r.PathValue("alertId")))
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) handleSilenceAlert(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	alertID := strings.TrimSpace(r.PathValue("alertId"))
	var in struct {
		DurationSeconds int    `json:"duration_seconds"`
		Reason          string `json:"reason"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if in.DurationSeconds <= 0 {
		in.DurationSeconds = 3600
	}
	saved, err := s.telemetry.SilenceAlert(r.Context(), scope.OrgID, alertID, scope.ActorUserID, time.Duration(in.DurationSeconds)*time.Second, in.Reason)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleListAlertHistory(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	q := r.URL.Query()
	limit := 100
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	items, err := s.telemetry.ListAlertHistory(r.Context(), scope.OrgID, strings.TrimSpace(q.Get("cluster_id")), strings.TrimSpace(q.Get("alert_id")), limit)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleListAlertWebhooks(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	items, err := s.telemetry.ListWebhooks(r.Context(), scope.OrgID)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleCreateAlertWebhook(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in struct {
		Name      string `json:"name"`
		TargetURL string `json:"target_url"`
		Secret    string `json:"secret"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	saved, err := s.telemetry.CreateNotificationWebhook(r.Context(), scope.OrgID, scope.ActorUserID, in.Name, in.TargetURL, in.Secret)
	if err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleDeleteAlertWebhook(w http.ResponseWriter, r *http.Request) {
	if !s.requireTelemetry(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	whID := strings.TrimSpace(r.PathValue("webhookId"))
	if err := s.telemetry.DeleteWebhook(r.Context(), scope.OrgID, whID, scope.ActorUserID); err != nil {
		s.writeTelemetryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": whID})
}
