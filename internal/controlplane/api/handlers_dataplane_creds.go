package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
	"kvstore/internal/dpauth"
)

func (s *Server) registerDataPlaneCredentialRoutes() {
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/client-credentials", s.requireClusterPerm(rbac.PermDataPlaneCredManage, s.handleCreateDPClientCred))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/client-credentials", s.requireClusterPerm(rbac.PermDataPlaneCredRead, s.handleListDPClientCreds))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/client-credentials/{credId}/rotate", s.requireClusterPerm(rbac.PermDataPlaneCredManage, s.handleRotateDPClientCred))
	s.mux.HandleFunc("DELETE /api/v2/clusters/{clusterId}/client-credentials/{credId}", s.requireClusterPerm(rbac.PermDataPlaneCredManage, s.handleRevokeDPClientCred))
}

func (s *Server) requireDPCreds(w http.ResponseWriter, r *http.Request) bool {
	if s.dpCredRepo == nil || s.dpCredAuth == nil || s.clusters == nil {
		writeError(w, r, http.StatusServiceUnavailable, "dataplane_auth_unavailable", "data plane client credential authority is not configured")
		return false
	}
	return true
}

func (s *Server) handleCreateDPClientCred(w http.ResponseWriter, r *http.Request) {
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
		Name       string   `json:"name"`
		Scopes     []string `json:"scopes"`
		TTLSeconds int      `json:"ttl_seconds"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if err := dpauth.ValidateScopes(in.Scopes); err != nil {
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	ttl := 24 * time.Hour
	if in.TTLSeconds != 0 {
		ttl = time.Duration(in.TTLSeconds) * time.Second
		if ttl <= 0 || ttl > dpauth.MaxTokenTTL {
			writeError(w, r, http.StatusBadRequest, "validation_error", "ttl_seconds must be between 1 and 31536000")
			return
		}
	}

	tok, claims, hash, err := s.dpCredAuth.Issue(dpauth.IssueInput{
		Subject:   strings.TrimSpace(in.Name),
		OrgID:     scope.OrgID,
		ClusterID: clusterID,
		Scopes:    in.Scopes,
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
		Name:            in.Name,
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
		s.writeClusterError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "dataplane_cred.created", "dataplane_credential", rec.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"jti":%q}`, clusterID, rec.JTI)) {
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"credential": rec,
		"token":      tok, // returned ONCE; Control Plane stores SHA-256 hash only
	})
}

func (s *Server) handleListDPClientCreds(w http.ResponseWriter, r *http.Request) {
	if s.dpCredRepo == nil || s.clusters == nil {
		writeError(w, r, http.StatusServiceUnavailable, "dataplane_auth_unavailable", "data plane client credential repository is not configured")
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
	page, err := s.dpCredRepo.ListDataPlaneCredentials(r.Context(), scope.OrgID, clusterID, parsePageOpts(r))
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleRotateDPClientCred(w http.ResponseWriter, r *http.Request) {
	if !s.requireDPCreds(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}
	credID, ok := validateAPIIdentifier("cred_id", r.PathValue("credId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid credId path parameter")
		return
	}
	existing, err := s.dpCredRepo.GetDataPlaneCredential(r.Context(), scope.OrgID, clusterID, credID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	if existing.RevokedAt != nil {
		writeError(w, r, http.StatusConflict, "already_revoked", "cannot rotate an already revoked credential")
		return
	}
	var in struct {
		TTLSeconds int `json:"ttl_seconds"`
	}
	if r.Body != nil {
		_ = decodeOptionalJSON(r.Body, &in)
	}
	ttl := 24 * time.Hour
	if in.TTLSeconds > 0 {
		ttl = time.Duration(in.TTLSeconds) * time.Second
		if ttl > dpauth.MaxTokenTTL {
			writeError(w, r, http.StatusBadRequest, "validation_error", "ttl_seconds exceeds maximum")
			return
		}
	}

	revokedOld, err := s.dpCredRepo.RevokeDataPlaneCredential(r.Context(), scope.OrgID, clusterID, credID, "rotated")
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	tok, claims, hash, err := s.dpCredAuth.Issue(dpauth.IssueInput{
		Subject:   existing.Name,
		OrgID:     scope.OrgID,
		ClusterID: clusterID,
		Scopes:    existing.Scopes,
		TTL:       ttl,
	})
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	prefix := tok
	if len(prefix) > 16 {
		prefix = prefix[:16]
	}
	created, err := s.dpCredRepo.CreateDataPlaneCredential(r.Context(), repository.CreateDataPlaneCredentialInput{
		OrgID:           scope.OrgID,
		ClusterID:       clusterID,
		Name:            existing.Name,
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
		s.writeClusterError(w, r, err)
		return
	}
	propagated, pending := s.pushCredentialRevocation(r.Context(), scope.OrgID, clusterID, revokedOld.JTI, revokedOld.ExpiresAt)
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "dataplane_cred.rotated", "dataplane_credential", created.ID, "success", fmt.Sprintf(`{"old_id":%q,"old_jti":%q,"new_jti":%q}`, existing.ID, revokedOld.JTI, created.JTI)) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"revoked":              revokedOld,
		"credential":           created,
		"token":                tok,
		"propagated_endpoints": propagated,
		"pending_endpoints":    pending,
	})
}

func (s *Server) handleRevokeDPClientCred(w http.ResponseWriter, r *http.Request) {
	if s.dpCredRepo == nil || s.clusters == nil {
		writeError(w, r, http.StatusServiceUnavailable, "dataplane_auth_unavailable", "data plane client credential repository is not configured")
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}
	credID, ok := validateAPIIdentifier("cred_id", r.PathValue("credId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid credId path parameter")
		return
	}
	revoked, err := s.dpCredRepo.RevokeDataPlaneCredential(r.Context(), scope.OrgID, clusterID, credID, "revoked_by_operator")
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	propagated, pending := s.pushCredentialRevocation(r.Context(), scope.OrgID, clusterID, revoked.JTI, revoked.ExpiresAt)
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "dataplane_cred.revoked", "dataplane_credential", revoked.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"jti":%q}`, clusterID, revoked.JTI)) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"revoked":              true,
		"credential":           revoked,
		"propagated_endpoints": propagated,
		"pending_endpoints":    pending,
	})
}

func (s *Server) pushCredentialRevocation(ctx context.Context, orgID, clusterID, jti string, exp time.Time) (int, []string) {
	if s.dpClient == nil || s.clusters == nil {
		return 0, nil
	}
	cl, err := s.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return 0, nil
	}
	nodesPage, err := s.clusters.ListNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		return 0, nil
	}
	var endpoints []string
	for _, n := range nodesPage.Items {
		if n.Status != "removed" && strings.TrimSpace(n.HTTPAddr) != "" {
			endpoints = append(endpoints, strings.TrimSpace(n.HTTPAddr))
		}
	}
	if strings.TrimSpace(cl.GatewayURL) != "" {
		endpoints = append(endpoints, strings.TrimSpace(cl.GatewayURL))
	}
	var propagated int
	var pending []string
	pCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for _, ep := range endpoints {
		if err := s.dpClient.PushRevocation(pCtx, ep, jti, exp); err != nil {
			pending = append(pending, ep)
		} else {
			propagated++
		}
	}
	return propagated, pending
}

// attachDPClient is helper-wired on router setup.
var _ = (*dataplane.Client)(nil)
