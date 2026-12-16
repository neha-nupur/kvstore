package api

import (
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	kvbackup "kvstore/internal/backup"
	backupservice "kvstore/internal/controlplane/backup"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerBackupRoutes() {
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/backups", s.requireClusterPerm(rbac.PermBackupRead, s.handleListBackups))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/backups", s.requireClusterPerm(rbac.PermBackupCreate, s.handleCreateBackup))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/backups/observability", s.requireClusterPerm(rbac.PermBackupRead, s.handleBackupObservability))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/backups/retention", s.requireClusterPerm(rbac.PermBackupRetentionManage, s.handleBackupRetention))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/backups/{backupId}", s.requireClusterPerm(rbac.PermBackupRead, s.handleGetBackup))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/backups/{backupId}/verify", s.requireClusterPerm(rbac.PermBackupVerify, s.handleVerifyBackup))

	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/backup-policy", s.requireClusterPerm(rbac.PermBackupRead, s.handleGetBackupPolicy))
	s.mux.HandleFunc("PUT /api/v2/clusters/{clusterId}/backup-policy", s.requireClusterPerm(rbac.PermBackupPolicyManage, s.handleUpsertBackupPolicy))

	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/restores", s.requireClusterPerm(rbac.PermRestoreRead, s.handleListRestores))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/restores", s.requireClusterPerm(rbac.PermRestoreValidate, s.handleCreateRestore))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/restores/{restoreId}", s.requireClusterPerm(rbac.PermRestoreRead, s.handleGetRestore))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/restores/{restoreId}/cancel", s.requireClusterPerm(rbac.PermRestoreValidate, s.handleCancelRestore))
}

func (s *Server) requireBackups(w http.ResponseWriter, r *http.Request) bool {
	if s.backups == nil {
		writeError(w, r, http.StatusServiceUnavailable, "backups_unavailable", "backup subsystem is not configured")
		return false
	}
	return true
}

func (s *Server) writeBackupError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, repository.ErrNotFound), errors.Is(err, kvbackup.ErrObjectNotFound):
		writeError(w, r, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, repository.ErrValidation),
		errors.Is(err, kvbackup.ErrInvalidManifest),
		errors.Is(err, kvbackup.ErrInvalidTarget),
		errors.Is(err, kvbackup.ErrInvalidObjectKey):
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
	case errors.Is(err, repository.ErrConflict),
		errors.Is(err, repository.ErrClusterLocked),
		errors.Is(err, repository.ErrStaleWorker),
		errors.Is(err, kvbackup.ErrDestinationNotEmpty):
		writeError(w, r, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, repository.ErrPreconditionFailed),
		errors.Is(err, kvbackup.ErrIncompleteBackup),
		errors.Is(err, kvbackup.ErrChainBroken),
		errors.Is(err, kvbackup.ErrChecksumMismatch),
		errors.Is(err, kvbackup.ErrDecryptFailed):
		writeError(w, r, http.StatusUnprocessableEntity, "precondition_failed", err.Error())
	case errors.Is(err, dataplane.ErrUnreachable), errors.Is(err, dataplane.ErrEndpointRejected):
		writeError(w, r, http.StatusBadGateway, "dataplane_unreachable", err.Error())
	default:
		writeError(w, r, http.StatusInternalServerError, "backup_error", err.Error())
	}
}

func (s *Server) handleListBackups(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.backups.ListBackups(r.Context(), scope.OrgID, clusterID, limit)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleCreateBackup(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var in backupservice.CreateBackupRequest
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if strings.TrimSpace(in.IdempotencyKey) == "" {
		in.IdempotencyKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	rec, err := s.backups.CreateBackup(r.Context(), scope.OrgID, clusterID, in)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, rec)
}

func (s *Server) handleGetBackup(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	backupID := r.PathValue("backupId")
	rec, err := s.backups.GetBackup(r.Context(), scope.OrgID, clusterID, backupID)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) handleVerifyBackup(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	backupID := r.PathValue("backupId")
	rec, err := s.backups.VerifyBackup(r.Context(), scope.OrgID, clusterID, backupID)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) handleGetBackupPolicy(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	pol, err := s.backups.GetPolicy(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			writeJSON(w, http.StatusOK, map[string]any{
				"configured": false,
				"cluster_id": clusterID,
				"org_id":     scope.OrgID,
			})
			return
		}
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"configured": true,
		"policy":     pol,
	})
}

func (s *Server) handleUpsertBackupPolicy(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var in repository.UpsertBackupPolicyInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	pol, err := s.backups.UpsertPolicy(r.Context(), scope.OrgID, clusterID, in)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, pol)
}

func (s *Server) handleBackupRetention(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var req struct {
		DryRun bool `json:"dry_run"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	res, err := s.backups.EnforceRetention(r.Context(), scope.OrgID, clusterID, req.DryRun)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleBackupObservability(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	sum, err := s.backups.GetObservability(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sum)
}

func (s *Server) handleListRestores(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.backups.ListRestoreOperations(r.Context(), scope.OrgID, clusterID, limit)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) callerHasPerm(r *http.Request, perm string) bool {
	if s.sec == nil {
		return true
	}
	scope, _ := tenancy.FromContext(r.Context())
	if scope.AuthType == "apikey" {
		if !slices.Contains(scope.Scopes, perm) {
			return false
		}
		k, err := s.sec.GetAPIKey(r.Context(), scope.OrgID, scope.ActorAPIKeyID)
		if err != nil || k.RevokedAt != nil {
			return false
		}
		mem, err := s.sec.GetOrgMembership(r.Context(), scope.OrgID, k.CreatedBy)
		return err == nil && rbac.HasPermission(mem.RoleName, perm)
	}
	return rbac.HasPermission(scope.Role, perm)
}

func (s *Server) handleCreateRestore(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var req backupservice.RestoreRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.IdempotencyKey) == "" {
		req.IdempotencyKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	// Non-validation restore workflows require elevated restore:execute privilege.
	isValidationOnly := req.ValidateOnly || req.Mode == string(kvbackup.ModeValidationOnly)
	if !isValidationOnly && !s.callerHasPerm(r, rbac.PermRestoreExecute) {
		writeError(w, r, http.StatusForbidden, "forbidden", "restore execution requires restore:execute permission")
		return
	}
	op, err := s.backups.ExecuteRestore(r.Context(), scope.OrgID, clusterID, req)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, op)
}

func (s *Server) handleGetRestore(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	restoreID := r.PathValue("restoreId")
	op, err := s.backups.GetRestoreOperation(r.Context(), scope.OrgID, clusterID, restoreID)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, op)
}

func (s *Server) handleCancelRestore(w http.ResponseWriter, r *http.Request) {
	if !s.requireBackups(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	restoreID := r.PathValue("restoreId")
	op, err := s.backups.CancelRestore(r.Context(), scope.OrgID, clusterID, restoreID)
	if err != nil {
		s.writeBackupError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, op)
}
