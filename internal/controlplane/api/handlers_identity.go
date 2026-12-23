package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"kvstore/internal/controlplane/identity"
	"kvstore/internal/controlplane/notify"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerIdentityRoutes() {
	// Org-scoped SSO configuration & connection checks
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/sso/providers", s.requireOrgPerm(rbac.PermSSORead, s.handleListSSOProviders))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/sso/providers", s.requireOrgPerm(rbac.PermSSOManage, s.handleCreateSSOProvider))
	s.mux.HandleFunc("PATCH /api/v2/orgs/{orgId}/sso/providers/{providerId}", s.requireOrgPerm(rbac.PermSSOManage, s.handleUpdateSSOProvider))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/sso/providers/{providerId}", s.requireOrgPerm(rbac.PermSSOManage, s.handleDeleteSSOProvider))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/sso/providers/{providerId}/test", s.requireOrgPerm(rbac.PermSSOManage, s.handleTestSSOProvider))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/sso/saml/parse-metadata", s.requireOrgPerm(rbac.PermSSOManage, s.handleParseSAMLMetadata))

	// Public/runtime SSO endpoints
	s.mux.HandleFunc("GET /api/v2/sso/oidc/{providerId}/login", s.handleOIDCLoginStart)
	s.mux.HandleFunc("POST /api/v2/sso/oidc/{providerId}/login", s.handleOIDCLoginStart)
	s.mux.HandleFunc("GET /api/v2/sso/oidc/{providerId}/callback", s.handleOIDCCallback)
	s.mux.HandleFunc("POST /api/v2/sso/oidc/{providerId}/callback", s.handleOIDCCallback)
	s.mux.HandleFunc("GET /api/v2/sso/saml/{providerId}/metadata", s.handleSAMLSPMetadata)
	s.mux.HandleFunc("GET /api/v2/sso/saml/{providerId}/login", s.handleSAMLLoginStart)
	s.mux.HandleFunc("POST /api/v2/sso/saml/{providerId}/acs", s.handleSAMLACS)
	s.mux.HandleFunc("POST /api/v2/sso/saml/{providerId}/slo", s.handleSAMLSLO)

	// SCIM Tokens (Org Admin / Security Admin)
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/scim/tokens", s.requireOrgPerm(rbac.PermSCIMRead, s.handleListSCIMTokens))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/scim/tokens", s.requireOrgPerm(rbac.PermSCIMManage, s.handleCreateSCIMToken))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/scim/tokens/{tokenId}/rotate", s.requireOrgPerm(rbac.PermSCIMManage, s.handleRotateSCIMToken))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/scim/tokens/{tokenId}", s.requireOrgPerm(rbac.PermSCIMManage, s.handleRevokeSCIMToken))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/scim/identities", s.requireOrgPerm(rbac.PermSCIMRead, s.handleListOrgSCIMIdentities))

	// SCIM 2.0 Protocol Endpoints (authenticated by SCIM Bearer provisioning token)
	s.mux.HandleFunc("GET /api/v2/scim/v2/ServiceProviderConfig", s.requireSCIMToken(s.handleSCIMServiceProviderConfig))
	s.mux.HandleFunc("GET /api/v2/scim/v2/Users", s.requireSCIMToken(s.handleSCIMListUsers))
	s.mux.HandleFunc("POST /api/v2/scim/v2/Users", s.requireSCIMToken(s.handleSCIMCreateUser))
	s.mux.HandleFunc("GET /api/v2/scim/v2/Users/{userId}", s.requireSCIMToken(s.handleSCIMGetUser))
	s.mux.HandleFunc("PUT /api/v2/scim/v2/Users/{userId}", s.requireSCIMToken(s.handleSCIMUpdateUser))
	s.mux.HandleFunc("PATCH /api/v2/scim/v2/Users/{userId}", s.requireSCIMToken(s.handleSCIMPatchUser))
	s.mux.HandleFunc("DELETE /api/v2/scim/v2/Users/{userId}", s.requireSCIMToken(s.handleSCIMDeleteUser))
	s.mux.HandleFunc("GET /api/v2/scim/v2/Groups", s.requireSCIMToken(s.handleSCIMListGroups))
	s.mux.HandleFunc("POST /api/v2/scim/v2/Groups", s.requireSCIMToken(s.handleSCIMCreateGroup))
	s.mux.HandleFunc("PUT /api/v2/scim/v2/Groups/{groupId}", s.requireSCIMToken(s.handleSCIMUpdateGroup))
	s.mux.HandleFunc("DELETE /api/v2/scim/v2/Groups/{groupId}", s.requireSCIMToken(s.handleSCIMDeleteGroup))

	// SMTP & Transactional Email Config
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/email/config", s.requireOrgPerm(rbac.PermSecurityRead, s.handleGetEmailConfig))
	s.mux.HandleFunc("PUT /api/v2/orgs/{orgId}/email/config", s.requireOrgPerm(rbac.PermEmailManage, s.handleUpsertEmailConfig))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/email/test", s.requireOrgPerm(rbac.PermEmailManage, s.handleTestEmailConfig))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/email/deliveries", s.requireOrgPerm(rbac.PermSecurityRead, s.handleListEmailDeliveries))
}

func (s *Server) requireIdentity(w http.ResponseWriter, r *http.Request) bool {
	if s.idComplianceRepo == nil || s.identitySvc == nil {
		writeError(w, r, http.StatusServiceUnavailable, "identity_unavailable", "enterprise identity subsystem not configured")
		return false
	}
	return true
}

func baseURLFromRequest(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	host := r.Host
	if host == "" {
		host = "127.0.0.1:8095"
	}
	return scheme + "://" + host
}

func (s *Server) handleListSSOProviders(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	items, err := s.idComplianceRepo.ListSSOProviders(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.SSOProvider{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

type ssoProviderInput struct {
	Name                  string `json:"name"`
	Protocol              string `json:"protocol"`
	ProviderType          string `json:"provider_type"`
	Enabled               *bool  `json:"enabled"`
	AllowInsecureLocal    bool   `json:"allow_insecure_local"`
	IssuerURL             string `json:"issuer_url"`
	ClientID              string `json:"client_id"`
	ClientSecret          string `json:"client_secret"`
	DiscoveryURL          string `json:"discovery_url"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	UserinfoEndpoint      string `json:"userinfo_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
	Scopes                string `json:"scopes"`
	SAMLIdPEntityID       string `json:"saml_idp_entity_id"`
	SAMLSSOURL            string `json:"saml_sso_url"`
	SAMLSLOURL            string `json:"saml_slo_url"`
	SAMLIdPCertPEM        string `json:"saml_idp_cert_pem"`
	SAMLIdPPrevCertPEM    string `json:"saml_idp_prev_cert_pem"`
	SAMLMetadataXML       string `json:"saml_metadata_xml"`
	AttributeMappingJSON  string `json:"attribute_mapping_json"`
	DefaultRole           string `json:"default_role"`
	AutoProvision         *bool  `json:"auto_provision"`
	AllowAccountLinking   bool   `json:"allow_account_linking"`
}

func (s *Server) handleCreateSSOProvider(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in ssoProviderInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	en := true
	if in.Enabled != nil {
		en = *in.Enabled
	}
	ap := true
	if in.AutoProvision != nil {
		ap = *in.AutoProvision
	}
	if in.Protocol == "saml" && strings.TrimSpace(in.SAMLMetadataXML) != "" && in.SAMLIdPCertPEM == "" {
		meta, err := identity.ParseSAMLIdPMetadata([]byte(in.SAMLMetadataXML))
		if err != nil {
			s.writeRepoError(w, r, err)
			return
		}
		in.SAMLIdPEntityID = meta.EntityID
		in.SAMLSSOURL = meta.SSOURL
		in.SAMLSLOURL = meta.SLOURL
		in.SAMLIdPCertPEM = meta.CertPEM
	}

	var idBytes [8]byte
	_, _ = rand.Read(idBytes[:])
	newID := "sso_" + hex.EncodeToString(idBytes[:])

	secretEnc := ""
	if strings.TrimSpace(in.ClientSecret) != "" {
		if s.kmsSvc != nil {
			enc, err := s.kmsSvc.SealOrgSecret(r.Context(), orgID, in.ClientSecret, "sso:"+newID)
			if err != nil {
				writeError(w, r, http.StatusInternalServerError, "kms_error", err.Error())
				return
			}
			secretEnc = enc
		} else {
			secretEnc = in.ClientSecret
		}
	}

	p := repository.SSOProvider{
		ID:                    newID,
		OrgID:                 orgID,
		Name:                  in.Name,
		Protocol:              in.Protocol,
		ProviderType:          in.ProviderType,
		Enabled:               en,
		AllowInsecureLocal:    in.AllowInsecureLocal,
		IssuerURL:             in.IssuerURL,
		ClientID:              in.ClientID,
		ClientSecretEnc:       secretEnc,
		DiscoveryURL:          in.DiscoveryURL,
		AuthorizationEndpoint: in.AuthorizationEndpoint,
		TokenEndpoint:         in.TokenEndpoint,
		UserinfoEndpoint:      in.UserinfoEndpoint,
		JWKSURI:               in.JWKSURI,
		Scopes:                in.Scopes,
		SAMLIdPEntityID:       in.SAMLIdPEntityID,
		SAMLSSOURL:            in.SAMLSSOURL,
		SAMLSLOURL:            in.SAMLSLOURL,
		SAMLIdPCertPEM:        in.SAMLIdPCertPEM,
		SAMLIdPPrevCertPEM:    in.SAMLIdPPrevCertPEM,
		SAMLMetadataXML:       in.SAMLMetadataXML,
		AttributeMappingJSON:  in.AttributeMappingJSON,
		DefaultRole:           in.DefaultRole,
		AutoProvision:         ap,
		AllowAccountLinking:   in.AllowAccountLinking,
		CreatedBy:             scope.ActorUserID,
	}
	created, err := s.idComplianceRepo.CreateSSOProvider(r.Context(), p)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "sso.provider_created", "sso_provider", created.ID, "success", `{"protocol":"`+created.Protocol+`"}`) {
		return
	}
	if s.emailSvc != nil {
		if usr, uErr := s.sec.GetUserByID(r.Context(), scope.ActorUserID); uErr == nil {
			_, _ = s.emailSvc.SendTransactional(r.Context(), notify.Message{
				OrgID: orgID, Recipient: usr.Email, Template: "sso_config_change",
				Vars: map[string]string{"provider": created.Name, "protocol": created.Protocol, "org_id": orgID, "actor": usr.Email},
			})
		}
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateSSOProvider(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	pid := r.PathValue("providerId")
	cur, err := s.idComplianceRepo.GetSSOProvider(r.Context(), orgID, pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	var in ssoProviderInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if in.Name != "" {
		cur.Name = in.Name
	}
	if in.Enabled != nil {
		cur.Enabled = *in.Enabled
	}
	cur.AllowInsecureLocal = in.AllowInsecureLocal
	if in.IssuerURL != "" {
		cur.IssuerURL = in.IssuerURL
	}
	if in.ClientID != "" {
		cur.ClientID = in.ClientID
	}
	if in.ClientSecret != "" {
		if s.kmsSvc != nil {
			enc, kErr := s.kmsSvc.SealOrgSecret(r.Context(), orgID, in.ClientSecret, "sso:"+cur.ID)
			if kErr != nil {
				writeError(w, r, http.StatusInternalServerError, "kms_error", kErr.Error())
				return
			}
			cur.ClientSecretEnc = enc
		} else {
			cur.ClientSecretEnc = in.ClientSecret
		}
	}
	if in.DiscoveryURL != "" {
		cur.DiscoveryURL = in.DiscoveryURL
	}
	if in.AuthorizationEndpoint != "" {
		cur.AuthorizationEndpoint = in.AuthorizationEndpoint
	}
	if in.TokenEndpoint != "" {
		cur.TokenEndpoint = in.TokenEndpoint
	}
	if in.JWKSURI != "" {
		cur.JWKSURI = in.JWKSURI
	}
	if in.Scopes != "" {
		cur.Scopes = in.Scopes
	}
	if in.SAMLIdPEntityID != "" {
		cur.SAMLIdPEntityID = in.SAMLIdPEntityID
	}
	if in.SAMLSSOURL != "" {
		cur.SAMLSSOURL = in.SAMLSSOURL
	}
	if in.SAMLSLOURL != "" {
		cur.SAMLSLOURL = in.SAMLSLOURL
	}
	if in.SAMLIdPCertPEM != "" {
		if cur.SAMLIdPCertPEM != "" && cur.SAMLIdPCertPEM != in.SAMLIdPCertPEM {
			cur.SAMLIdPPrevCertPEM = cur.SAMLIdPCertPEM
		}
		cur.SAMLIdPCertPEM = in.SAMLIdPCertPEM
	}
	if in.DefaultRole != "" {
		cur.DefaultRole = in.DefaultRole
	}
	if in.AutoProvision != nil {
		cur.AutoProvision = *in.AutoProvision
	}
	cur.AllowAccountLinking = in.AllowAccountLinking
	if in.AttributeMappingJSON != "" {
		cur.AttributeMappingJSON = in.AttributeMappingJSON
	}

	updated, err := s.idComplianceRepo.UpdateSSOProvider(r.Context(), cur)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "sso.provider_updated", "sso_provider", pid, "success", "{}")
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteSSOProvider(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	pid := r.PathValue("providerId")
	if err := s.idComplianceRepo.DeleteSSOProvider(r.Context(), orgID, pid); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "sso.provider_deleted", "sso_provider", pid, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

func (s *Server) handleTestSSOProvider(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	orgID := r.PathValue("orgId")
	pid := r.PathValue("providerId")
	p, err := s.idComplianceRepo.GetSSOProvider(r.Context(), orgID, pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if p.Protocol == "oidc" {
		disc, dErr := s.identitySvc.DiscoverOIDC(r.Context(), p)
		if dErr != nil {
			writeJSON(w, http.StatusOK, map[string]any{"healthy": false, "status": "unavailable", "error": dErr.Error()})
			return
		}
		_, _ = s.idComplianceRepo.UpdateSSOProvider(r.Context(), disc)
		writeJSON(w, http.StatusOK, map[string]any{"healthy": true, "status": "healthy", "provider": disc})
		return
	}
	if p.SAMLSSOURL == "" || p.SAMLIdPCertPEM == "" {
		_ = s.idComplianceRepo.UpdateSSOHealth(r.Context(), pid, "error", "missing SAML SSO URL or IdP certificate PEM")
		writeJSON(w, http.StatusOK, map[string]any{"healthy": false, "status": "error", "error": "missing SAML SSO URL or IdP certificate PEM"})
		return
	}
	_ = s.idComplianceRepo.UpdateSSOHealth(r.Context(), pid, "healthy", "")
	writeJSON(w, http.StatusOK, map[string]any{"healthy": true, "status": "healthy"})
}

func (s *Server) handleParseSAMLMetadata(w http.ResponseWriter, r *http.Request) {
	var in struct {
		MetadataXML string `json:"metadata_xml"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	sum, err := identity.ParseSAMLIdPMetadata([]byte(in.MetadataXML))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sum)
}

func (s *Server) handleOIDCLoginStart(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	pid := r.PathValue("providerId")
	p, err := s.idComplianceRepo.GetSSOProviderByID(r.Context(), pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	cbURL := baseURLFromRequest(r) + "/api/v2/sso/oidc/" + pid + "/callback"
	start, err := s.identitySvc.StartOIDCLogin(r.Context(), p, cbURL, r.URL.Query().Get("redirect_after"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, start)
}

func (s *Server) handleOIDCCallback(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) || !s.requireSecurity(w, r) {
		return
	}
	pid := r.PathValue("providerId")
	p, err := s.idComplianceRepo.GetSSOProviderByID(r.Context(), pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	state := r.URL.Query().Get("state")
	code := r.URL.Query().Get("code")
	if r.Method == http.MethodPost {
		var in struct {
			State string `json:"state"`
			Code  string `json:"code"`
		}
		if decodeJSONBody(w, r, &in) {
			if state == "" {
				state = in.State
			}
			if code == "" {
				code = in.Code
			}
		} else {
			return
		}
	}
	cbURL := baseURLFromRequest(r) + "/api/v2/sso/oidc/" + pid + "/callback"
	res, err := s.identitySvc.CompleteOIDCCallback(r.Context(), p, state, code, cbURL)
	if err != nil {
		_ = s.audit(r, p.OrgID, "", "", "sso.oidc_login", "sso_provider", pid, "failure", `{"reason":"`+strings.ReplaceAll(err.Error(), `"`, `'`) +`"}`)
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, p.OrgID, res.User.ID, "", "sso.oidc_login", "sso_provider", pid, "success", "{}")
	s.issueSessionResponse(w, r, res.User)
}

func (s *Server) handleSAMLSPMetadata(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	pid := r.PathValue("providerId")
	p, err := s.idComplianceRepo.GetSSOProviderByID(r.Context(), pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	base := baseURLFromRequest(r)
	xmlStr := identity.BuildSAMLSPMetadata(base+"/api/v2/sso/saml/"+pid+"/metadata", base+"/api/v2/sso/saml/"+pid+"/acs", base+"/api/v2/sso/saml/"+pid+"/slo", p.SAMLSPCertPEM)
	w.Header().Set("Content-Type", "application/samlmetadata+xml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xmlStr))
}

func (s *Server) handleSAMLLoginStart(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	pid := r.PathValue("providerId")
	p, err := s.idComplianceRepo.GetSSOProviderByID(r.Context(), pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	base := baseURLFromRequest(r)
	res, err := s.identitySvc.StartSAMLLogin(r.Context(), p, base+"/api/v2/sso/saml/"+pid+"/metadata", base+"/api/v2/sso/saml/"+pid+"/acs", r.URL.Query().Get("redirect_after"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSAMLACS(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) || !s.requireSecurity(w, r) {
		return
	}
	pid := r.PathValue("providerId")
	p, err := s.idComplianceRepo.GetSSOProviderByID(r.Context(), pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	var samlResp, relayState string
	if strings.Contains(r.Header.Get("Content-Type"), "application/json") {
		var in struct {
			SAMLResponse string `json:"saml_response"`
			RelayState   string `json:"relay_state"`
		}
		if !decodeJSONBody(w, r, &in) {
			return
		}
		samlResp = in.SAMLResponse
		relayState = in.RelayState
	} else {
		_ = r.ParseForm()
		samlResp = r.FormValue("SAMLResponse")
		relayState = r.FormValue("RelayState")
	}
	base := baseURLFromRequest(r)
	res, err := s.identitySvc.ProcessSAMLACS(r.Context(), p, samlResp, relayState, base+"/api/v2/sso/saml/"+pid+"/metadata", base+"/api/v2/sso/saml/"+pid+"/acs")
	if err != nil {
		_ = s.audit(r, p.OrgID, "", "", "sso.saml_login", "sso_provider", pid, "failure", `{"reason":"`+strings.ReplaceAll(err.Error(), `"`, `'`) +`"}`)
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, p.OrgID, res.User.ID, "", "sso.saml_login", "sso_provider", pid, "success", "{}")
	s.issueSessionResponse(w, r, res.User)
}

func (s *Server) handleSAMLSLO(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) || !s.requireSecurity(w, r) {
		return
	}
	pid := r.PathValue("providerId")
	p, err := s.idComplianceRepo.GetSSOProviderByID(r.Context(), pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	var in struct {
		Subject string `json:"subject"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if ident, err := s.idComplianceRepo.GetSSOIdentity(r.Context(), pid, in.Subject); err == nil {
		_ = s.sec.RevokeAllUserSessions(r.Context(), ident.UserID)
		_ = s.audit(r, p.OrgID, ident.UserID, "", "sso.saml_slo", "sso_provider", pid, "success", "{}")
	}
	s.clearAuthCookies(w)
	writeJSON(w, http.StatusOK, map[string]bool{"logged_out": true})
}

// --- SCIM 2.0 ---

type scimCtxKey int

const scimTokenCtxKey scimCtxKey = 1

func (s *Server) requireSCIMToken(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.requireIdentity(w, r) {
			return
		}
		authz := strings.TrimSpace(r.Header.Get("Authorization"))
		rawTok := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
		if !strings.HasPrefix(authz, "Bearer ") || rawTok == "" {
			writeSCIMError(w, http.StatusUnauthorized, "missing SCIM bearer token")
			return
		}
		tok, err := s.idComplianceRepo.VerifySCIMToken(r.Context(), security.HashToken(rawTok))
		if err != nil {
			writeSCIMError(w, http.StatusUnauthorized, "invalid or expired SCIM bearer token")
			return
		}
		ctx := r.Context()
		next(w, r.WithContext(withSCIMToken(ctx, tok)))
	}
}

func withSCIMToken(ctx interface{ Value(any) any }, tok repository.SCIMToken) contextWithSCIM {
	return contextWithSCIM{ctx: ctx, tok: tok}
}

type contextWithSCIM struct {
	ctx interface{ Value(any) any }
	tok repository.SCIMToken
}

func (c contextWithSCIM) Deadline() (time.Time, bool) {
	if dc, ok := c.ctx.(interface{ Deadline() (time.Time, bool) }); ok {
		return dc.Deadline()
	}
	return time.Time{}, false
}
func (c contextWithSCIM) Done() <-chan struct{} {
	if dc, ok := c.ctx.(interface{ Done() <-chan struct{} }); ok {
		return dc.Done()
	}
	return nil
}
func (c contextWithSCIM) Err() error {
	if dc, ok := c.ctx.(interface{ Err() error }); ok {
		return dc.Err()
	}
	return nil
}
func (c contextWithSCIM) Value(key any) any {
	if key == scimTokenCtxKey {
		return c.tok
	}
	return c.ctx.Value(key)
}

func scimTokenFromRequest(r *http.Request) repository.SCIMToken {
	tok, _ := r.Context().Value(scimTokenCtxKey).(repository.SCIMToken)
	return tok
}

func writeSCIMError(w http.ResponseWriter, status int, detail string) {
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"schemas": []string{"urn:ietf:params:scim:api:messages:2.0:Error"},
		"status":  fmt.Sprintf("%d", status),
		"detail":  detail,
	})
}

func (s *Server) handleListSCIMTokens(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	items, err := s.idComplianceRepo.ListSCIMTokens(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.SCIMToken{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleCreateSCIMToken(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		Name        string            `json:"name"`
		DefaultRole string            `json:"default_role"`
		RoleMapping map[string]string `json:"role_mapping"`
		ExpiresDays int               `json:"expires_days"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	rawTok, hash, err := security.RandomToken(32)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	plainToken := "scim_" + rawTok
	tokHash := security.HashToken(plainToken)
	_ = hash
	var exp *time.Time
	if in.ExpiresDays > 0 {
		t := time.Now().UTC().Add(time.Duration(in.ExpiresDays) * 24 * time.Hour)
		exp = &t
	}
	mapB, _ := json.Marshal(in.RoleMapping)
	created, err := s.idComplianceRepo.CreateSCIMToken(r.Context(), repository.SCIMToken{
		OrgID:           orgID,
		Name:            in.Name,
		TokenPrefix:     plainToken[:min(12, len(plainToken))],
		TokenHash:       tokHash,
		RoleMappingJSON: string(mapB),
		DefaultRole:     in.DefaultRole,
		CreatedBy:       scope.ActorUserID,
		ExpiresAt:       exp,
	})
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "scim.token_created", "scim_token", created.ID, "success", "{}") {
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"token": created, "secret_token": plainToken})
}

func (s *Server) handleRotateSCIMToken(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	tid := r.PathValue("tokenId")
	rawTok, _, err := security.RandomToken(32)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	plainToken := "scim_" + rawTok
	rot, err := s.idComplianceRepo.RotateSCIMToken(r.Context(), orgID, tid, plainToken[:min(12, len(plainToken))], security.HashToken(plainToken))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "scim.token_rotated", "scim_token", rot.ID, "success", `{"old_token_id":"`+tid+`"}`)
	writeJSON(w, http.StatusOK, map[string]any{"token": rot, "secret_token": plainToken})
}

func (s *Server) handleRevokeSCIMToken(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	tid := r.PathValue("tokenId")
	if err := s.idComplianceRepo.RevokeSCIMToken(r.Context(), orgID, tid); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "scim.token_revoked", "scim_token", tid, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"revoked": true})
}

func (s *Server) handleListOrgSCIMIdentities(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	page, err := s.idComplianceRepo.ListSCIMIdentities(r.Context(), r.PathValue("orgId"), "", "", parsePageOpts(r))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleSCIMServiceProviderConfig(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusOK, map[string]any{
		"schemas":       []string{"urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig"},
		"patch":         map[string]bool{"supported": true},
		"bulk":          map[string]any{"supported": false},
		"filter":        map[string]any{"supported": true, "maxResults": 100},
		"changePassword": map[string]bool{"supported": false},
		"sort":          map[string]bool{"supported": false},
		"etag":          map[string]bool{"supported": false},
	})
}

func (s *Server) handleSCIMListUsers(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	uname, extID := identity.ParseSCIMFilter(r.URL.Query().Get("filter"))
	page, err := s.idComplianceRepo.ListSCIMIdentities(r.Context(), tok.OrgID, uname, extID, parsePageOpts(r))
	if err != nil {
		writeSCIMError(w, http.StatusInternalServerError, err.Error())
		return
	}
	resources := make([]identity.SCIMUserResource, 0, len(page.Items))
	for _, u := range page.Items {
		resources = append(resources, identity.ToSCIMUserResource(u))
	}
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusOK, map[string]any{
		"schemas":      []string{identity.SCIMSchemaList},
		"totalResults": page.Total,
		"startIndex":   page.Offset + 1,
		"itemsPerPage": len(resources),
		"Resources":    resources,
	})
}

func (s *Server) handleSCIMCreateUser(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	var in identity.SCIMUserResource
	if !decodeJSONBody(w, r, &in) {
		return
	}
	res, err := s.identitySvc.CreateOrUpdateSCIMUser(r.Context(), tok, in)
	if err != nil {
		writeSCIMError(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = s.audit(r, tok.OrgID, "", tok.ID, "scim.user_provisioned", "scim_user", res.ID, "success", `{"userName":"`+res.UserName+`"}`)
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusCreated, res)
}

func (s *Server) handleSCIMGetUser(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	u, err := s.idComplianceRepo.GetSCIMIdentity(r.Context(), tok.OrgID, r.PathValue("userId"))
	if err != nil {
		writeSCIMError(w, http.StatusNotFound, "SCIM user not found")
		return
	}
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusOK, identity.ToSCIMUserResource(u))
}

func (s *Server) handleSCIMUpdateUser(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	var in identity.SCIMUserResource
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if existing, err := s.idComplianceRepo.GetSCIMIdentity(r.Context(), tok.OrgID, r.PathValue("userId")); err == nil && in.ExternalID == "" {
		in.ExternalID = existing.ExternalID
	}
	res, err := s.identitySvc.CreateOrUpdateSCIMUser(r.Context(), tok, in)
	if err != nil {
		writeSCIMError(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = s.audit(r, tok.OrgID, "", tok.ID, "scim.user_updated", "scim_user", res.ID, "success", `{"active":`+fmt.Sprint(res.Active)+`}`)
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSCIMPatchUser(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	var in struct {
		Operations []map[string]any `json:"Operations"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	res, err := s.identitySvc.PatchSCIMUser(r.Context(), tok, r.PathValue("userId"), in.Operations)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			writeSCIMError(w, http.StatusNotFound, "SCIM user not found")
			return
		}
		writeSCIMError(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = s.audit(r, tok.OrgID, "", tok.ID, "scim.user_patched", "scim_user", res.ID, "success", `{"active":`+fmt.Sprint(res.Active)+`}`)
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSCIMDeleteUser(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	res, err := s.identitySvc.PatchSCIMUser(r.Context(), tok, r.PathValue("userId"), []map[string]any{
		{"op": "replace", "path": "active", "value": false},
	})
	if err != nil {
		writeSCIMError(w, http.StatusNotFound, "SCIM user not found")
		return
	}
	_ = s.audit(r, tok.OrgID, "", tok.ID, "scim.user_deactivated", "scim_user", res.ID, "success", "{}")
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleSCIMListGroups(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	page, err := s.idComplianceRepo.ListSCIMGroups(r.Context(), tok.OrgID, parsePageOpts(r))
	if err != nil {
		writeSCIMError(w, http.StatusInternalServerError, err.Error())
		return
	}
	res := make([]identity.SCIMGroupResource, 0, len(page.Items))
	for _, g := range page.Items {
		res = append(res, identity.ToSCIMGroupResource(g))
	}
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusOK, map[string]any{
		"schemas":      []string{identity.SCIMSchemaList},
		"totalResults": page.Total,
		"startIndex":   page.Offset + 1,
		"itemsPerPage": len(res),
		"Resources":    res,
	})
}

func (s *Server) handleSCIMCreateGroup(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	var in struct {
		identity.SCIMGroupResource
		MappedRole string `json:"mappedRole"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	res, err := s.identitySvc.UpsertSCIMGroupAndSyncRoles(r.Context(), tok, in.SCIMGroupResource, in.MappedRole)
	if err != nil {
		writeSCIMError(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = s.audit(r, tok.OrgID, "", tok.ID, "scim.group_synced", "scim_group", res.ID, "success", `{"displayName":"`+res.DisplayName+`"}`)
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusCreated, res)
}

func (s *Server) handleSCIMUpdateGroup(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	var in struct {
		identity.SCIMGroupResource
		MappedRole string `json:"mappedRole"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	in.ID = r.PathValue("groupId")
	res, err := s.identitySvc.UpsertSCIMGroupAndSyncRoles(r.Context(), tok, in.SCIMGroupResource, in.MappedRole)
	if err != nil {
		writeSCIMError(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = s.audit(r, tok.OrgID, "", tok.ID, "scim.group_updated", "scim_group", res.ID, "success", "{}")
	w.Header().Set("Content-Type", "application/scim+json; charset=utf-8")
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSCIMDeleteGroup(w http.ResponseWriter, r *http.Request) {
	tok := scimTokenFromRequest(r)
	gid := r.PathValue("groupId")
	if err := s.idComplianceRepo.DeleteSCIMGroup(r.Context(), tok.OrgID, gid); err != nil {
		writeSCIMError(w, http.StatusNotFound, "SCIM group not found")
		return
	}
	_ = s.audit(r, tok.OrgID, "", tok.ID, "scim.group_deleted", "scim_group", gid, "success", "{}")
	w.WriteHeader(http.StatusNoContent)
}

// --- SMTP / Email ---

func (s *Server) handleGetEmailConfig(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	cfg, err := s.idComplianceRepo.GetEmailConfiguration(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, cfg)
}

func (s *Server) handleUpsertEmailConfig(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		Enabled            bool   `json:"enabled"`
		Host               string `json:"host"`
		Port               int    `json:"port"`
		TLSMode            string `json:"tls_mode"`
		Username           string `json:"username"`
		Password           string `json:"password"`
		FromAddress        string `json:"from_address"`
		FromName           string `json:"from_name"`
		ConnectTimeoutSec  int    `json:"connect_timeout_sec"`
		DeliveryTimeoutSec int    `json:"delivery_timeout_sec"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	passEnc := ""
	if in.Password != "" {
		if s.kmsSvc != nil {
			enc, err := s.kmsSvc.SealOrgSecret(r.Context(), orgID, in.Password, "smtp:"+orgID)
			if err != nil {
				writeError(w, r, http.StatusInternalServerError, "kms_error", err.Error())
				return
			}
			passEnc = enc
		} else {
			passEnc = in.Password
		}
	}
	saved, err := s.idComplianceRepo.UpsertEmailConfiguration(r.Context(), repository.EmailConfiguration{
		OrgID: orgID, Enabled: in.Enabled, Host: in.Host, Port: in.Port, TLSMode: in.TLSMode,
		Username: in.Username, PasswordEnc: passEnc, FromAddress: in.FromAddress, FromName: in.FromName,
		ConnectTimeoutSec: in.ConnectTimeoutSec, DeliveryTimeoutSec: in.DeliveryTimeoutSec,
	})
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "email.config_updated", "email_config", orgID, "success", "{}")
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleTestEmailConfig(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) || s.emailSvc == nil {
		writeError(w, r, http.StatusServiceUnavailable, "email_unavailable", "email service unavailable")
		return
	}
	orgID := r.PathValue("orgId")
	var in struct {
		Recipient string `json:"recipient"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&in)
	err := s.emailSvc.TestConnection(r.Context(), orgID, in.Recipient)
	if err != nil {
		status := "error"
		if errors.Is(err, notify.ErrEmailUnconfigured) {
			status = "unconfigured"
		}
		writeJSON(w, http.StatusOK, map[string]any{"healthy": false, "status": status, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"healthy": true, "status": "healthy"})
}

func (s *Server) handleListEmailDeliveries(w http.ResponseWriter, r *http.Request) {
	if !s.requireIdentity(w, r) {
		return
	}
	items, err := s.idComplianceRepo.ListEmailDeliveries(r.Context(), r.PathValue("orgId"), 50)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.EmailDelivery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}
