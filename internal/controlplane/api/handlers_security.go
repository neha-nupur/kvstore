package api

import (
	"context"
	"net/http"
	"slices"
	"time"

	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerSecurityRoutes() {
	s.mux.HandleFunc("GET /api/v2/roles", s.requireAuth(s.handleListRoles))

	// Invitations (recipient actions)
	s.mux.HandleFunc("POST /api/v2/invitations/accept", s.requireAuth(s.handleAcceptInvitation))
	s.mux.HandleFunc("POST /api/v2/invitations/reject", s.requireAuth(s.handleRejectInvitation))

	// Organization members & ownership
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/members", s.requireOrgPerm(rbac.PermMemberRead, s.handleListOrgMembers))
	s.mux.HandleFunc("PATCH /api/v2/orgs/{orgId}/members/{userId}", s.requireOrgPerm(rbac.PermMemberManage, s.handleUpdateMemberRole))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/members/{userId}", s.requireOrgPerm(rbac.PermMemberManage, s.handleRemoveOrgMember))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/transfer-ownership", s.requireOrgPerm(rbac.PermOrgDelete, s.handleTransferOwnership))

	// Organization invitations
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/invitations", s.requireOrgPerm(rbac.PermMemberInvite, s.handleCreateInvitation))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/invitations", s.requireOrgPerm(rbac.PermMemberRead, s.handleListInvitations))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/invitations/{invId}", s.requireOrgPerm(rbac.PermMemberManage, s.handleRevokeInvitation))

	// API Keys
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/api-keys", s.requireOrgPerm(rbac.PermAPIKeyManage, s.handleCreateAPIKey))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/api-keys", s.requireOrgPerm(rbac.PermAPIKeyRead, s.handleListAPIKeys))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/api-keys/{keyId}/rotate", s.requireOrgPerm(rbac.PermAPIKeyManage, s.handleRotateAPIKey))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/api-keys/{keyId}", s.requireOrgPerm(rbac.PermAPIKeyManage, s.handleRevokeAPIKey))

	// Audit Logs
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/audit-logs", s.requireOrgPerm(rbac.PermAuditRead, s.handleListAuditLogs))
}

func (s *Server) handleListRoles(w http.ResponseWriter, r *http.Request) {
	roles := make([]map[string]any, 0, len(rbac.SystemRoles))
	for _, role := range rbac.SystemRoles {
		roles = append(roles, map[string]any{
			"name":        role,
			"permissions": rbac.PermissionsFor(role),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"roles": roles})
}

func (s *Server) handleListOrgMembers(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	page, err := s.sec.ListOrgMembers(r.Context(), r.PathValue("orgId"), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleUpdateMemberRole(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	targetUserID := r.PathValue("userId")
	var in struct {
		RoleName string `json:"role_name"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if !rbac.CanAssignRole(scope.Role, in.RoleName) {
		s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "member.role_change", "user", targetUserID, "denied", `{"target_role":"`+in.RoleName+`"}`)
		writeError(w, r, http.StatusForbidden, "forbidden", "cannot assign requested role")
		return
	}
	m, err := s.sec.UpdateMemberRole(r.Context(), orgID, targetUserID, in.RoleName)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "member.role_change", "user", targetUserID, "success", `{"new_role":"`+in.RoleName+`"}`) {
		return
	}
	writeJSON(w, http.StatusOK, m)
}

func (s *Server) handleRemoveOrgMember(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	targetUserID := r.PathValue("userId")
	if err := s.sec.RemoveOrgMember(r.Context(), orgID, targetUserID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "member.removed", "user", targetUserID, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

func (s *Server) handleTransferOwnership(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	if scope.Role != rbac.RoleOrgOwner {
		writeError(w, r, http.StatusForbidden, "forbidden", "only an organization owner can transfer ownership")
		return
	}
	var in struct {
		NewOwnerUserID string `json:"new_owner_user_id"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if err := s.sec.TransferOrgOwnership(r.Context(), orgID, scope.ActorUserID, in.NewOwnerUserID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, "", "org.ownership_transferred", "user", in.NewOwnerUserID, "success", "{}") {
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"transferred": true})
}

func (s *Server) handleCreateInvitation(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		Email    string `json:"email"`
		RoleName string `json:"role_name"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if !rbac.CanAssignRole(scope.Role, in.RoleName) {
		writeError(w, r, http.StatusForbidden, "forbidden", "cannot invite with a higher-privilege role")
		return
	}
	plain, hash, err := security.RandomToken(24)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to generate invitation token")
		return
	}
	inv, err := s.sec.CreateInvitation(r.Context(), orgID, in.Email, in.RoleName, hash, scope.ActorUserID, time.Now().UTC().Add(7*24*time.Hour))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	s.audit(r, orgID, scope.ActorUserID, "", "invitation.created", "invitation", inv.ID, "success", `{"role":"`+in.RoleName+`"}`)
	writeJSON(w, http.StatusCreated, map[string]any{
		"invitation": inv,
		"token":      plain, // shown once to inviter for delivery
	})
}

func (s *Server) handleListInvitations(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	page, err := s.sec.ListInvitations(r.Context(), r.PathValue("orgId"), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleRevokeInvitation(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	invID := r.PathValue("invId")
	if err := s.sec.RevokeInvitation(r.Context(), orgID, invID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	s.audit(r, orgID, scope.ActorUserID, "", "invitation.revoked", "invitation", invID, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"revoked": true})
}

func (s *Server) handleAcceptInvitation(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	usr, err := s.sec.GetUserByID(r.Context(), scope.ActorUserID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	var in struct {
		Token string `json:"token"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	mem, err := s.sec.AcceptInvitation(r.Context(), security.HashToken(in.Token), usr.ID, usr.Email)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	s.audit(r, mem.OrgID, usr.ID, "", "invitation.accepted", "org_membership", mem.ID, "success", "{}")
	writeJSON(w, http.StatusOK, mem)
}

func (s *Server) handleRejectInvitation(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	usr, err := s.sec.GetUserByID(r.Context(), scope.ActorUserID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	var in struct {
		Token string `json:"token"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if err := s.sec.RejectInvitation(r.Context(), security.HashToken(in.Token), usr.Email); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"rejected": true})
}

// effectiveOrgPermissions resolves the caller's server-side effective permissions
// within orgID based on their authenticated identity, active membership, and API-key scopes.
func (s *Server) effectiveOrgPermissions(ctx context.Context, orgID string, scope tenancy.Scope) ([]string, error) {
	switch scope.AuthType {
	case "apikey":
		if scope.OrgID != orgID {
			return nil, tenancy.ErrForbidden
		}
		callerKey, err := s.sec.GetAPIKey(ctx, orgID, scope.ActorAPIKeyID)
		if err != nil || callerKey.RevokedAt != nil {
			return nil, tenancy.ErrForbidden
		}
		mem, err := s.sec.GetOrgMembership(ctx, orgID, callerKey.CreatedBy)
		if err != nil {
			return nil, tenancy.ErrForbidden
		}
		rolePerms := rbac.PermissionsFor(mem.RoleName)
		valid := make([]string, 0, len(scope.Scopes))
		for _, sc := range scope.Scopes {
			if rbac.IsValidPermission(sc) && slices.Contains(rolePerms, sc) {
				valid = append(valid, sc)
			}
		}
		return valid, nil
	case "jwt":
		mem, err := s.sec.GetOrgMembership(ctx, orgID, scope.ActorUserID)
		if err != nil {
			return nil, tenancy.ErrForbidden
		}
		return rbac.PermissionsFor(mem.RoleName), nil
	default:
		return nil, tenancy.ErrForbidden
	}
}

func (s *Server) handleCreateAPIKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		Name          string   `json:"name"`
		Scopes        []string `json:"scopes"`
		ExpiresInDays int      `json:"expires_in_days"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if len(in.Scopes) == 0 {
		writeError(w, r, http.StatusBadRequest, "validation_error", "at least one scope is required")
		return
	}
	if in.ExpiresInDays < 0 || in.ExpiresInDays > 3650 {
		writeError(w, r, http.StatusBadRequest, "validation_error", "expires_in_days must be between 0 and 3650")
		return
	}
	effective, err := s.effectiveOrgPermissions(r.Context(), orgID, scope)
	if err != nil {
		s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "apikey.create_denied", "organization", orgID, "denied", `{"reason":"no_effective_permissions"}`)
		writeError(w, r, http.StatusForbidden, "forbidden", "insufficient permissions to create API key")
		return
	}
	for _, sc := range in.Scopes {
		if !rbac.IsValidPermission(sc) {
			writeError(w, r, http.StatusBadRequest, "validation_error", "unknown permission scope: "+sc)
			return
		}
		if !slices.Contains(effective, sc) {
			s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "apikey.create_denied", "organization", orgID, "denied", `{"scope":"`+sc+`"}`)
			writeError(w, r, http.StatusForbidden, "forbidden", "cannot grant scope "+sc+" exceeding your effective permissions")
			return
		}
	}
	raw, hash, err := security.RandomToken(32)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to generate API key")
		return
	}
	secret := "kva_" + raw
	hash = security.HashToken(secret)
	prefix := secret[:12]

	var expPtr *time.Time
	if in.ExpiresInDays > 0 {
		t := time.Now().UTC().Add(time.Duration(in.ExpiresInDays) * 24 * time.Hour)
		expPtr = &t
	}
	createdBy := scope.ActorUserID
	if createdBy == "" && scope.AuthType == "apikey" {
		callerKey, err := s.sec.GetAPIKey(r.Context(), orgID, scope.ActorAPIKeyID)
		if err != nil {
			s.writeRepoError(w, r, err)
			return
		}
		createdBy = callerKey.CreatedBy
	}
	k, err := s.sec.CreateAPIKey(r.Context(), orgID, in.Name, prefix, hash, in.Scopes, createdBy, expPtr)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "apikey.created", "api_key", k.ID, "success", "{}") {
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"api_key": k,
		"secret":  secret, // displayed ONCE
	})
}

func (s *Server) handleListAPIKeys(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	page, err := s.sec.ListAPIKeys(r.Context(), r.PathValue("orgId"), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleRotateAPIKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	keyID := r.PathValue("keyId")

	effective, err := s.effectiveOrgPermissions(r.Context(), orgID, scope)
	if err != nil {
		s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "apikey.rotate_denied", "api_key", keyID, "denied", `{"reason":"no_effective_permissions"}`)
		writeError(w, r, http.StatusForbidden, "forbidden", "insufficient permissions to rotate API key")
		return
	}
	existing, err := s.sec.GetAPIKey(r.Context(), orgID, keyID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	for _, sc := range existing.Scopes {
		if !slices.Contains(effective, sc) {
			s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "apikey.rotate_denied", "api_key", keyID, "denied", `{"scope":"`+sc+`"}`)
			writeError(w, r, http.StatusForbidden, "forbidden", "cannot rotate API key holding scope "+sc+" exceeding your effective permissions")
			return
		}
	}

	raw, _, err := security.RandomToken(32)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to generate API key")
		return
	}
	secret := "kva_" + raw
	actorID := scope.ActorUserID
	if actorID == "" && scope.AuthType == "apikey" {
		actorID = existing.CreatedBy
	}
	k, err := s.sec.RotateAPIKey(r.Context(), orgID, keyID, secret[:12], security.HashToken(secret), actorID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "apikey.rotated", "api_key", k.ID, "success", `{"old_key_id":"`+keyID+`"}`) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"api_key": k,
		"secret":  secret,
	})
}

func (s *Server) handleRevokeAPIKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	keyID := r.PathValue("keyId")
	if err := s.sec.RevokeAPIKey(r.Context(), orgID, keyID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "apikey.revoked", "api_key", keyID, "success", "{}") {
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"revoked": true})
}

func (s *Server) handleListAuditLogs(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	page, err := s.sec.ListAuditEvents(r.Context(), r.PathValue("orgId"), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}
