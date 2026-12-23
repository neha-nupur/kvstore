package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"

	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerOperationRoutes() {
	s.mux.HandleFunc("GET /api/v2/operations", s.requireClusterPerm(rbac.PermClusterOperationRead, s.handleListOrgOperations))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/operations", s.requireClusterPerm(rbac.PermClusterScale, s.handleSubmitClusterOperation))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/operations", s.requireClusterPerm(rbac.PermClusterOperationRead, s.handleListClusterOperations))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/operations/{operationId}", s.requireClusterPerm(rbac.PermClusterOperationRead, s.handleGetClusterOperation))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/operations/{operationId}/reconcile", s.requireClusterPerm(rbac.PermClusterOperationManage, s.handleReconcileClusterOperation))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/operations/{operationId}/cancel", s.requireClusterPerm(rbac.PermClusterOperationManage, s.handleCancelClusterOperation))
}

func (s *Server) hasEffectivePermission(ctx context.Context, scope tenancy.Scope, perm string) bool {
	if s.sec == nil {
		return true
	}
	if scope.AuthType == "apikey" {
		if !slices.Contains(scope.Scopes, perm) {
			return false
		}
		callerKey, err := s.sec.GetAPIKey(ctx, scope.OrgID, scope.ActorAPIKeyID)
		if err != nil || callerKey.RevokedAt != nil {
			return false
		}
		mem, err := s.sec.GetOrgMembership(ctx, scope.OrgID, callerKey.CreatedBy)
		return err == nil && rbac.HasPermission(mem.RoleName, perm)
	}
	return scope.Role != "" && rbac.HasPermission(scope.Role, perm)
}

func (s *Server) requireOperations(w http.ResponseWriter, r *http.Request) bool {
	if s.ops == nil {
		writeError(w, r, http.StatusServiceUnavailable, "operations_unavailable", "cluster operation coordinator is not configured")
		return false
	}
	return true
}

func validateAPIIdentifier(kind, raw string) (string, bool) {
	id := strings.TrimSpace(raw)
	if id == "" || len(id) > 128 {
		return "", false
	}
	for i := 0; i < len(id); i++ {
		ch := id[i]
		if ch < 0x21 || ch > 0x7e || ch == '/' || ch == '\\' || ch == '?' || ch == '#' {
			return "", false
		}
	}
	return id, true
}

func isValidOperationStateFilter(st repository.OperationState) bool {
	switch st {
	case repository.OpStateAccepted,
		repository.OpStateRunning,
		repository.OpStateWaitingForCatchup,
		repository.OpStateTransferringLeadership,
		repository.OpStateApplyingMembershipChange,
		repository.OpStateVerifying,
		repository.OpStateCompleted,
		repository.OpStateFailed,
		repository.OpStatePendingReconciliation,
		repository.OpStateCancelled:
		return true
	default:
		return false
	}
}

func (s *Server) handleSubmitClusterOperation(w http.ResponseWriter, r *http.Request) {
	if !s.requireOperations(w, r) {
		return
	}
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}

	var in cluster.SubmitOperationInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	headerKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	bodyKey := strings.TrimSpace(in.IdempotencyKey)
	if headerKey != "" {
		if bodyKey != "" && bodyKey != headerKey {
			writeError(w, r, http.StatusBadRequest, "validation_error", "Idempotency-Key header does not match idempotency_key body field")
			return
		}
		if bodyKey == "" {
			in.IdempotencyKey = headerKey
		}
	}

	scope, _ := tenancy.FromContext(r.Context())
	if in.OpType == repository.OpDrainMember && s.sec != nil {
		if !s.hasEffectivePermission(r.Context(), scope, rbac.PermNodeDrain) {
			_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "authz.denied", "cluster", clusterID, "denied", `{"perm":"node:drain"}`)
			writeError(w, r, http.StatusForbidden, "forbidden", "insufficient permissions for drain_member (requires node:drain)")
			return
		}
	}

	op, created, err := s.ops.SubmitOperation(r.Context(), scope.OrgID, clusterID, in)
	if err != nil {
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.operation_rejected", "cluster", clusterID, "failure", fmt.Sprintf(`{"op_type":%q}`, string(in.OpType)))
		s.writeOperationError(w, r, err)
		return
	}
	if created {
		if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.operation_submitted", "cluster_operation", op.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"op_type":%q,"target_raft_node_id":%d}`, clusterID, op.OpType, op.TargetRaftNodeID)) {
			return
		}
		writeJSON(w, http.StatusAccepted, op)
		return
	}
	writeJSON(w, http.StatusOK, op)
}

func (s *Server) handleListOrgOperations(w http.ResponseWriter, r *http.Request) {
	if !s.requireOperations(w, r) || !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	filterClusterID := strings.TrimSpace(r.URL.Query().Get("cluster_id"))
	if filterClusterID != "" {
		if _, ok := validateAPIIdentifier("cluster_id", filterClusterID); !ok {
			writeError(w, r, http.StatusBadRequest, "validation_error", "invalid cluster_id filter")
			return
		}
	}
	var filter repository.OperationFilter
	if rawState := strings.TrimSpace(r.URL.Query().Get("state")); rawState != "" {
		st := repository.OperationState(rawState)
		if !isValidOperationStateFilter(st) {
			writeError(w, r, http.StatusBadRequest, "validation_error", "invalid operation state filter")
			return
		}
		filter.State = st
	}

	var clusters []repository.Cluster
	if filterClusterID != "" {
		cl, err := s.clusters.GetCluster(r.Context(), scope.OrgID, filterClusterID)
		if err != nil {
			s.writeOperationError(w, r, err)
			return
		}
		clusters = []repository.Cluster{cl}
	} else {
		clPage, err := s.clusters.ListClusters(r.Context(), scope.OrgID, repository.ClusterFilter{}, repository.ListOptions{Limit: 100})
		if err != nil {
			s.writeOperationError(w, r, err)
			return
		}
		clusters = clPage.Items
	}

	all := make([]repository.ClusterOperation, 0)
	for _, cl := range clusters {
		opPage, err := s.ops.ListOperations(r.Context(), scope.OrgID, cl.ID, filter, repository.ListOptions{Limit: 50})
		if err != nil {
			s.writeOperationError(w, r, err)
			return
		}
		all = append(all, opPage.Items...)
	}
	sort.Slice(all, func(i, j int) bool {
		return all[i].CreatedAt.After(all[j].CreatedAt)
	})
	opts := parsePageOpts(r)
	total := len(all)
	start := opts.Offset
	if start > total {
		start = total
	}
	end := start + opts.Limit
	if end > total {
		end = total
	}
	writeJSON(w, http.StatusOK, repository.Page[repository.ClusterOperation]{
		Items:  all[start:end],
		Total:  total,
		Limit:  opts.Limit,
		Offset: opts.Offset,
	})
}

func (s *Server) handleListClusterOperations(w http.ResponseWriter, r *http.Request) {
	if !s.requireOperations(w, r) {
		return
	}
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}
	var filter repository.OperationFilter
	if rawState := strings.TrimSpace(r.URL.Query().Get("state")); rawState != "" {
		st := repository.OperationState(rawState)
		if !isValidOperationStateFilter(st) {
			writeError(w, r, http.StatusBadRequest, "validation_error", "invalid operation state filter")
			return
		}
		filter.State = st
	}
	scope, _ := tenancy.FromContext(r.Context())
	page, err := s.ops.ListOperations(r.Context(), scope.OrgID, clusterID, filter, parsePageOpts(r))
	if err != nil {
		s.writeOperationError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGetClusterOperation(w http.ResponseWriter, r *http.Request) {
	if !s.requireOperations(w, r) {
		return
	}
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}
	opID, ok := validateAPIIdentifier("operation_id", r.PathValue("operationId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid operationId path parameter")
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	op, err := s.ops.GetOperation(r.Context(), scope.OrgID, clusterID, opID)
	if err != nil {
		s.writeOperationError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, op)
}

func (s *Server) handleReconcileClusterOperation(w http.ResponseWriter, r *http.Request) {
	if !s.requireOperations(w, r) {
		return
	}
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}
	opID, ok := validateAPIIdentifier("operation_id", r.PathValue("operationId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid operationId path parameter")
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	op, err := s.ops.ReconcileOperation(r.Context(), scope.OrgID, clusterID, opID)
	if err != nil {
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.operation_reconcile_failed", "cluster_operation", opID, "failure", fmt.Sprintf(`{"cluster_id":%q}`, clusterID))
		s.writeOperationError(w, r, err)
		return
	}
	_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.operation_reconciled", "cluster_operation", op.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"state":%q}`, clusterID, op.State))
	writeJSON(w, http.StatusOK, op)
}

func (s *Server) handleCancelClusterOperation(w http.ResponseWriter, r *http.Request) {
	if !s.requireOperations(w, r) {
		return
	}
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}
	opID, ok := validateAPIIdentifier("operation_id", r.PathValue("operationId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid operationId path parameter")
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	op, err := s.ops.CancelOperation(r.Context(), scope.OrgID, clusterID, opID)
	if err != nil {
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.operation_cancel_rejected", "cluster_operation", opID, "denied", fmt.Sprintf(`{"cluster_id":%q}`, clusterID))
		s.writeOperationError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.operation_cancelled", "cluster_operation", op.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"state":%q}`, clusterID, op.State)) {
		return
	}
	writeJSON(w, http.StatusOK, op)
}

func (s *Server) writeOperationError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, repository.ErrClusterLocked):
		writeError(w, r, http.StatusConflict, "cluster_locked", err.Error())
	case errors.Is(err, repository.ErrInvalidTransition):
		writeError(w, r, http.StatusConflict, "invalid_state_transition", err.Error())
	case errors.Is(err, repository.ErrStaleWorker):
		writeError(w, r, http.StatusConflict, "stale_worker", err.Error())
	default:
		s.writeClusterError(w, r, err)
	}
}
