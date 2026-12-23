package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

const maxControlBodyBytes = 1 << 20 // 1 MiB

func (s *Server) registerTenancyRoutes() {
	// Organizations
	s.mux.HandleFunc("POST /api/v2/orgs", s.requireAuth(s.handleCreateOrg))
	s.mux.HandleFunc("GET /api/v2/orgs", s.requireAuth(s.handleListOrgs))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}", s.requireOrgPerm(rbac.PermOrgRead, s.handleGetOrg))
	s.mux.HandleFunc("PATCH /api/v2/orgs/{orgId}", s.requireOrgPerm(rbac.PermOrgUpdate, s.handleUpdateOrg))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}", s.requireOrgPerm(rbac.PermOrgDelete, s.handleDeleteOrg))

	// Projects
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/projects", s.requireOrgPerm(rbac.PermProjectWrite, s.handleCreateProject))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/projects", s.requireOrgPerm(rbac.PermProjectRead, s.handleListProjects))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/projects/{projectId}", s.requireOrgPerm(rbac.PermProjectRead, s.handleGetProject))
	s.mux.HandleFunc("PATCH /api/v2/orgs/{orgId}/projects/{projectId}", s.requireOrgPerm(rbac.PermProjectWrite, s.handleUpdateProject))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/projects/{projectId}", s.requireOrgPerm(rbac.PermProjectWrite, s.handleDeleteProject))

	// Environments (strictly org-scoped via parent project)
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/projects/{projectId}/environments", s.requireOrgPerm(rbac.PermEnvWrite, s.handleCreateEnv))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/projects/{projectId}/environments", s.requireOrgPerm(rbac.PermEnvRead, s.handleListEnvs))
	s.mux.HandleFunc("PATCH /api/v2/orgs/{orgId}/projects/{projectId}/environments/{environmentId}", s.requireOrgPerm(rbac.PermEnvWrite, s.handleUpdateEnv))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/projects/{projectId}/environments/{environmentId}", s.requireOrgPerm(rbac.PermEnvWrite, s.handleDeleteEnv))

	// Teams & membership
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/teams", s.requireOrgPerm(rbac.PermTeamWrite, s.handleCreateTeam))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/teams", s.requireOrgPerm(rbac.PermTeamRead, s.handleListTeams))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/teams/{teamId}", s.requireOrgPerm(rbac.PermTeamRead, s.handleGetTeam))
	s.mux.HandleFunc("PATCH /api/v2/orgs/{orgId}/teams/{teamId}", s.requireOrgPerm(rbac.PermTeamWrite, s.handleUpdateTeam))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/teams/{teamId}", s.requireOrgPerm(rbac.PermTeamWrite, s.handleDeleteTeam))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/teams/{teamId}/members", s.requireOrgPerm(rbac.PermTeamWrite, s.handleAddTeamMember))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/teams/{teamId}/members", s.requireOrgPerm(rbac.PermTeamRead, s.handleListTeamMembers))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/teams/{teamId}/members/{userId}", s.requireOrgPerm(rbac.PermTeamWrite, s.handleRemoveTeamMember))

	// Quotas
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/quotas", s.requireOrgPerm(rbac.PermOrgRead, s.handleGetQuotas))
	s.mux.HandleFunc("PATCH /api/v2/orgs/{orgId}/quotas", s.requireOrgPerm(rbac.PermOrgBilling, s.handleUpdateQuotas))
}

func (s *Server) requireTenancy(w http.ResponseWriter, r *http.Request) bool {
	if s.tenancy == nil {
		writeError(w, r, http.StatusServiceUnavailable, "tenancy_unavailable", "tenancy repository is not configured")
		return false
	}
	return true
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxControlBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if strings.Contains(err.Error(), "request body too large") {
			writeError(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB limit")
			return false
		}
		writeError(w, r, http.StatusBadRequest, "invalid_json", "invalid request body: "+err.Error())
		return false
	}
	return true
}

func parsePageOpts(r *http.Request) repository.ListOptions {
	limit := 20
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 100 {
		limit = 100
	}
	offset := 0
	if raw := r.URL.Query().Get("offset"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			offset = n
		}
	}
	return repository.ListOptions{Limit: limit, Offset: offset}
}

func (s *Server) writeRepoError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, tenancy.ErrForbidden), errors.Is(err, repository.ErrForbidden):
		writeError(w, r, http.StatusForbidden, "forbidden", "access to the requested organization is forbidden")
	case errors.Is(err, repository.ErrUnauthorized):
		writeError(w, r, http.StatusUnauthorized, "unauthorized", err.Error())
	case errors.Is(err, repository.ErrNotFound):
		writeError(w, r, http.StatusNotFound, "not_found", "requested resource was not found")
	case errors.Is(err, repository.ErrConflict):
		writeError(w, r, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, repository.ErrPreconditionFailed):
		writeError(w, r, http.StatusConflict, "precondition_failed", err.Error())
	case errors.Is(err, repository.ErrQuotaExceeded):
		writeError(w, r, http.StatusUnprocessableEntity, "quota_exceeded", err.Error())
	case errors.Is(err, repository.ErrValidation):
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
	default:
		s.logger.Error("repository error", "request_id", RequestIDFromContext(r.Context()), "error", err.Error())
		writeError(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

// ---- Organizations ----

func (s *Server) handleCreateOrg(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	if s.sec != nil && (scope.AuthType != "jwt" || scope.ActorUserID == "") {
		s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "org.create", "organization", "", "denied", `{"reason":"user_session_required"}`)
		writeError(w, r, http.StatusForbidden, "forbidden", "organization creation requires an authenticated user session")
		return
	}
	var in repository.CreateOrgInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	org, err := s.tenancy.CreateOrganization(r.Context(), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	s.audit(r, org.ID, scope.ActorUserID, scope.ActorAPIKeyID, "org.create", "organization", org.ID, "success", "{}")
	writeJSON(w, http.StatusCreated, org)
}

func (s *Server) handleListOrgs(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	page, err := s.tenancy.ListOrganizations(r.Context(), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGetOrg(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	org, err := s.tenancy.GetOrganization(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, org)
}

func (s *Server) handleUpdateOrg(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in repository.UpdateOrgInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	org, err := s.tenancy.UpdateOrganization(r.Context(), r.PathValue("orgId"), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, org)
}

func (s *Server) handleDeleteOrg(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	force := r.URL.Query().Get("force") == "true"
	if err := s.tenancy.DeleteOrganization(r.Context(), r.PathValue("orgId"), force); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

// ---- Projects ----

func (s *Server) handleCreateProject(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in repository.CreateProjectInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	p, err := s.tenancy.CreateProject(r.Context(), r.PathValue("orgId"), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, p)
}

func (s *Server) handleListProjects(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	page, err := s.tenancy.ListProjects(r.Context(), r.PathValue("orgId"), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGetProject(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	p, err := s.tenancy.GetProject(r.Context(), r.PathValue("orgId"), r.PathValue("projectId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleUpdateProject(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in repository.UpdateProjectInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	p, err := s.tenancy.UpdateProject(r.Context(), r.PathValue("orgId"), r.PathValue("projectId"), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleDeleteProject(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	if err := s.tenancy.DeleteProject(r.Context(), r.PathValue("orgId"), r.PathValue("projectId")); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

// ---- Environments ----

func (s *Server) handleCreateEnv(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in repository.CreateEnvironmentInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	env, err := s.tenancy.CreateEnvironment(r.Context(), r.PathValue("orgId"), r.PathValue("projectId"), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, env)
}

func (s *Server) handleListEnvs(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	page, err := s.tenancy.ListEnvironments(r.Context(), r.PathValue("orgId"), r.PathValue("projectId"), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleUpdateEnv(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in repository.UpdateEnvironmentInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	env, err := s.tenancy.UpdateEnvironment(r.Context(), r.PathValue("orgId"), r.PathValue("projectId"), r.PathValue("environmentId"), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, env)
}

func (s *Server) handleDeleteEnv(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	if err := s.tenancy.DeleteEnvironment(r.Context(), r.PathValue("orgId"), r.PathValue("projectId"), r.PathValue("environmentId")); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

// ---- Teams & Members ----

func (s *Server) handleCreateTeam(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in repository.CreateTeamInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	t, err := s.tenancy.CreateTeam(r.Context(), r.PathValue("orgId"), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, t)
}

func (s *Server) handleListTeams(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	page, err := s.tenancy.ListTeams(r.Context(), r.PathValue("orgId"), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGetTeam(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	t, err := s.tenancy.GetTeam(r.Context(), r.PathValue("orgId"), r.PathValue("teamId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleUpdateTeam(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in repository.UpdateTeamInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	t, err := s.tenancy.UpdateTeam(r.Context(), r.PathValue("orgId"), r.PathValue("teamId"), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleDeleteTeam(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	if err := s.tenancy.DeleteTeam(r.Context(), r.PathValue("orgId"), r.PathValue("teamId")); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

func (s *Server) handleAddTeamMember(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in struct {
		Email string `json:"email"`
		Name  string `json:"name"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	m, err := s.tenancy.AddTeamMember(r.Context(), r.PathValue("orgId"), r.PathValue("teamId"), in.Email, in.Name)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, m)
}

func (s *Server) handleListTeamMembers(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	page, err := s.tenancy.ListTeamMembers(r.Context(), r.PathValue("orgId"), r.PathValue("teamId"), parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleRemoveTeamMember(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	if err := s.tenancy.RemoveTeamMember(r.Context(), r.PathValue("orgId"), r.PathValue("teamId"), r.PathValue("userId")); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

// ---- Quotas ----

func (s *Server) handleGetQuotas(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	rep, err := s.tenancy.GetQuotaReport(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleUpdateQuotas(w http.ResponseWriter, r *http.Request) {
	if !s.requireTenancy(w, r) {
		return
	}
	var in repository.UpdateQuotasInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	q, err := s.tenancy.UpdateQuotas(r.Context(), r.PathValue("orgId"), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}
