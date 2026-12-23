package api

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"kvstore/internal/controlplane/kms"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/siem"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerComplianceRoutes() {
	// KMS & Envelope Encryption Management
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/kms/providers", s.requireOrgPerm(rbac.PermKMSRead, s.handleListKMSProviders))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/kms/config", s.requireOrgPerm(rbac.PermKMSRead, s.handleGetKMSConfig))
	s.mux.HandleFunc("PUT /api/v2/orgs/{orgId}/kms/config", s.requireOrgPerm(rbac.PermKMSManage, s.handleUpsertKMSConfig))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/kms/keys", s.requireOrgPerm(rbac.PermKMSRead, s.handleListEncryptionKeys))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/kms/rotate", s.requireOrgPerm(rbac.PermKMSManage, s.handleRotateEncryptionKey))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/kms/keys/{keyId}", s.requireOrgPerm(rbac.PermKMSManage, s.handleDeleteEncryptionKey))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/kms/rotation-jobs", s.requireOrgPerm(rbac.PermKMSRead, s.handleListRotationJobs))

	// SIEM Integrations
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/siem/destinations", s.requireOrgPerm(rbac.PermSIEMRead, s.handleListSIEMDestinations))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/siem/destinations", s.requireOrgPerm(rbac.PermSIEMManage, s.handleCreateSIEMDestination))
	s.mux.HandleFunc("PATCH /api/v2/orgs/{orgId}/siem/destinations/{destId}", s.requireOrgPerm(rbac.PermSIEMManage, s.handleUpdateSIEMDestination))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/siem/destinations/{destId}", s.requireOrgPerm(rbac.PermSIEMManage, s.handleDeleteSIEMDestination))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/siem/destinations/{destId}/deliveries", s.requireOrgPerm(rbac.PermSIEMRead, s.handleListSIEMDeliveries))

	// Compliance & Audit Integrity / Exports
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/compliance/status", s.requireOrgPerm(rbac.PermComplianceRead, s.handleComplianceStatus))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/compliance/audit/verify", s.requireOrgPerm(rbac.PermComplianceRead, s.handleVerifyAuditChain))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/compliance/retention", s.requireOrgPerm(rbac.PermComplianceRead, s.handleGetAuditRetention))
	s.mux.HandleFunc("PUT /api/v2/orgs/{orgId}/compliance/retention", s.requireOrgPerm(rbac.PermSecurityManage, s.handleUpsertAuditRetention))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/compliance/exports", s.requireOrgPerm(rbac.PermComplianceExport, s.handleCreateAuditExport))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/compliance/exports", s.requireOrgPerm(rbac.PermComplianceRead, s.handleListAuditExports))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/compliance/exports/{exportId}", s.requireOrgPerm(rbac.PermComplianceExport, s.handleGetAuditExport))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/security-events", s.requireOrgPerm(rbac.PermAuditRead, s.handleListSecurityEventsFiltered))
}

func (s *Server) handleListKMSProviders(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"providers": kms.InspectProviders()})
}

func (s *Server) handleGetKMSConfig(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	cfg, err := s.idComplianceRepo.GetKMSConfiguration(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, cfg)
}

func (s *Server) handleUpsertKMSConfig(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) || s.kmsSvc == nil {
		writeError(w, r, http.StatusServiceUnavailable, "kms_unavailable", "KMS service not configured")
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		ProviderKind string `json:"provider_kind"`
		Enabled      bool   `json:"enabled"`
		Region       string `json:"region"`
		Endpoint     string `json:"endpoint"`
		KeyARNOrID   string `json:"key_arn_or_id"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	saved, err := s.kmsSvc.ConfigureOrg(r.Context(), repository.KMSConfiguration{
		OrgID: orgID, ProviderKind: in.ProviderKind, Enabled: in.Enabled,
		Region: in.Region, Endpoint: in.Endpoint, KeyARNOrID: in.KeyARNOrID,
	})
	if err != nil {
		if kms.IsUnavailable(err) {
			_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "kms.provider_unavailable", "kms", orgID, "failure", `{"provider":"`+in.ProviderKind+`"}`)
			writeJSON(w, http.StatusOK, map[string]any{"config": saved, "available": false, "error": err.Error()})
			return
		}
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "kms.config_updated", "kms", orgID, "success", `{"provider":"`+saved.ProviderKind+`"}`)
	writeJSON(w, http.StatusOK, map[string]any{"config": saved, "available": true})
}

func (s *Server) handleListEncryptionKeys(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	items, err := s.idComplianceRepo.ListEncryptionKeys(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.EncryptionKey{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleRotateEncryptionKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) || s.kmsSvc == nil {
		writeError(w, r, http.StatusServiceUnavailable, "kms_unavailable", "KMS service not configured")
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		TargetScope string `json:"target_scope"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&in)
	job, err := s.kmsSvc.RotateOrgKey(r.Context(), orgID, scope.ActorUserID, in.TargetScope)
	if err != nil {
		_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "kms.key_rotated", "encryption_key", orgID, "failure", "{}")
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "kms.key_rotated", "encryption_key", job.ToKeyID, "success", `{"from":"`+job.FromKeyID+`"}`) {
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleDeleteEncryptionKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	kid := r.PathValue("keyId")
	if err := s.idComplianceRepo.DeleteEncryptionKey(r.Context(), orgID, kid); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "kms.key_deleted", "encryption_key", kid, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

func (s *Server) handleListRotationJobs(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	items, err := s.idComplianceRepo.ListRotationJobs(r.Context(), r.PathValue("orgId"), 25)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.EncryptionRotationJob{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// --- SIEM ---

func (s *Server) handleListSIEMDestinations(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	items, err := s.idComplianceRepo.ListSIEMDestinations(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.SIEMDestination{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleCreateSIEMDestination(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		Name               string `json:"name"`
		Kind               string `json:"kind"`
		Format             string `json:"format"`
		Endpoint           string `json:"endpoint"`
		AuthHeader         string `json:"auth_header"`
		SyslogNetwork      string `json:"syslog_network"`
		Enabled            *bool  `json:"enabled"`
		AllowInsecureLocal bool   `json:"allow_insecure_local"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if err := siem.ValidateEndpoint(in.Kind, in.Endpoint, in.AllowInsecureLocal); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	en := true
	if in.Enabled != nil {
		en = *in.Enabled
	}
	dest := repository.SIEMDestination{
		OrgID: orgID, Name: in.Name, Kind: in.Kind, Format: in.Format, Endpoint: in.Endpoint,
		SyslogNetwork: in.SyslogNetwork, Enabled: en, AllowInsecureLocal: in.AllowInsecureLocal, CreatedBy: scope.ActorUserID,
	}
	created, err := s.idComplianceRepo.CreateSIEMDestination(r.Context(), dest)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if in.AuthHeader != "" {
		enc := in.AuthHeader
		if s.kmsSvc != nil {
			enc, _ = s.kmsSvc.SealOrgSecret(r.Context(), orgID, in.AuthHeader, "siem:"+created.ID)
		}
		created.AuthHeaderEnc = enc
		created, _ = s.idComplianceRepo.UpdateSIEMDestination(r.Context(), created)
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "siem.destination_created", "siem_destination", created.ID, "success", "{}")
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateSIEMDestination(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	did := r.PathValue("destId")
	cur, err := s.idComplianceRepo.GetSIEMDestination(r.Context(), orgID, did)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	var in struct {
		Name               string `json:"name"`
		Format             string `json:"format"`
		Endpoint           string `json:"endpoint"`
		AuthHeader         string `json:"auth_header"`
		SyslogNetwork      string `json:"syslog_network"`
		Enabled            *bool  `json:"enabled"`
		AllowInsecureLocal *bool  `json:"allow_insecure_local"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if in.Name != "" {
		cur.Name = in.Name
	}
	if in.Format != "" {
		cur.Format = in.Format
	}
	if in.Endpoint != "" {
		cur.Endpoint = in.Endpoint
	}
	if in.SyslogNetwork != "" {
		cur.SyslogNetwork = in.SyslogNetwork
	}
	if in.Enabled != nil {
		cur.Enabled = *in.Enabled
	}
	if in.AllowInsecureLocal != nil {
		cur.AllowInsecureLocal = *in.AllowInsecureLocal
	}
	if err := siem.ValidateEndpoint(cur.Kind, cur.Endpoint, cur.AllowInsecureLocal); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if in.AuthHeader != "" {
		if s.kmsSvc != nil {
			cur.AuthHeaderEnc, _ = s.kmsSvc.SealOrgSecret(r.Context(), orgID, in.AuthHeader, "siem:"+cur.ID)
		} else {
			cur.AuthHeaderEnc = in.AuthHeader
		}
	}
	updated, err := s.idComplianceRepo.UpdateSIEMDestination(r.Context(), cur)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "siem.destination_updated", "siem_destination", did, "success", "{}")
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteSIEMDestination(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	did := r.PathValue("destId")
	if err := s.idComplianceRepo.DeleteSIEMDestination(r.Context(), orgID, did); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "siem.destination_deleted", "siem_destination", did, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

func (s *Server) handleListSIEMDeliveries(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	items, err := s.idComplianceRepo.ListSIEMDeliveries(r.Context(), r.PathValue("orgId"), r.PathValue("destId"), 50)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.SIEMDelivery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// --- Compliance & Audit ---

func (s *Server) handleComplianceStatus(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	st, err := siem.EvaluateComplianceStatus(r.Context(), s.idComplianceRepo, s.sec, r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleVerifyAuditChain(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	res, err := siem.VerifyAuditChain(r.Context(), s.idComplianceRepo, s.sec, r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetAuditRetention(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	pol, err := s.idComplianceRepo.GetAuditRetentionPolicy(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, pol)
}

func (s *Server) handleUpsertAuditRetention(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		RetentionDays      int  `json:"retention_days"`
		SIEMForwardEnabled bool `json:"siem_forward_enabled"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	saved, err := s.idComplianceRepo.UpsertAuditRetentionPolicy(r.Context(), repository.AuditRetentionPolicy{
		OrgID: orgID, RetentionDays: in.RetentionDays, SIEMForwardEnabled: in.SIEMForwardEnabled, UpdatedBy: scope.ActorUserID,
	})
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "compliance.retention_updated", "audit_retention", orgID, "success", "{}")
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleCreateAuditExport(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		Format    string `json:"format"`
		EventType string `json:"event_type"`
		Outcome   string `json:"outcome"`
		Limit     int    `json:"limit"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if in.Format == "" {
		in.Format = "json"
	}
	job, err := siem.ExportAudit(r.Context(), s.idComplianceRepo, orgID, in.Format, scope.ActorUserID, repository.AuditFilter{
		EventType: in.EventType, Outcome: in.Outcome, Limit: in.Limit,
	})
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "compliance.audit_exported", "audit_export", job.ID, "success", `{"format":"`+in.Format+`"}`)
	writeJSON(w, http.StatusCreated, job)
}

func (s *Server) handleListAuditExports(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	items, err := s.idComplianceRepo.ListAuditExportJobs(r.Context(), r.PathValue("orgId"), 25)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.AuditExportJob{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleGetAuditExport(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	job, err := s.idComplianceRepo.GetAuditExportJob(r.Context(), r.PathValue("orgId"), r.PathValue("exportId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleListSecurityEventsFiltered(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	pg := parsePageOpts(r)
	f := repository.AuditFilter{
		EventType: strings.TrimSpace(r.URL.Query().Get("event_type")),
		Outcome:   strings.TrimSpace(r.URL.Query().Get("outcome")),
		ActorID:   strings.TrimSpace(r.URL.Query().Get("actor_id")),
		Limit:     pg.Limit,
		Offset:    pg.Offset,
	}
	if sinceStr := r.URL.Query().Get("since"); sinceStr != "" {
		if t, err := time.Parse(time.RFC3339, sinceStr); err == nil {
			f.Since = &t
		}
	}
	page, err := s.idComplianceRepo.QueryAuditEventsFiltered(r.Context(), r.PathValue("orgId"), f)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}
