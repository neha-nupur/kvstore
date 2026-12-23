// Package identity implements enterprise Single Sign-On (OIDC with PKCE & JWKS,
// SAML 2.0 SP with X.509 XML signature verification) and SCIM 2.0 provisioning.
package identity

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/kms"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
)

const oidcClockSkew = 60 * time.Second

type Service struct {
	repo   repository.IdentityComplianceRepository
	sec    repository.SecurityRepository
	kmsSvc *kms.Service
	http   *http.Client
}

func NewService(repo repository.IdentityComplianceRepository, sec repository.SecurityRepository, kmsSvc *kms.Service) *Service {
	return &Service{
		repo:   repo,
		sec:    sec,
		kmsSvc: kmsSvc,
		http:   &http.Client{Timeout: 10 * time.Second},
	}
}

type oidcDiscoveryDoc struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	UserinfoEndpoint      string `json:"userinfo_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
}

type jwkKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type jwksDoc struct {
	Keys []jwkKey `json:"keys"`
}

type OIDCLoginStart struct {
	ProviderID       string `json:"provider_id"`
	AuthorizationURL string `json:"authorization_url"`
	State            string `json:"state"`
}

type SSOCallbackResult struct {
	User       repository.AuthUser      `json:"user"`
	Membership repository.OrgMembership `json:"membership"`
	Identity   repository.SSOIdentity   `json:"identity"`
	Redirect   string                   `json:"redirect_after,omitempty"`
}

func (s *Service) httpClient(allowLocal bool) *http.Client {
	policy := dataplane.NetworkPolicy{AllowLoopback: allowLocal}
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DialContext: dataplane.SafeDialContext(policy, 5*time.Second),
		},
	}
}

// DiscoverOIDC fetches and SSRF-validates an OIDC discovery document.
func (s *Service) DiscoverOIDC(ctx context.Context, provider repository.SSOProvider) (repository.SSOProvider, error) {
	target := strings.TrimSpace(provider.DiscoveryURL)
	if target == "" && strings.TrimSpace(provider.IssuerURL) != "" {
		target = strings.TrimRight(strings.TrimSpace(provider.IssuerURL), "/") + "/.well-known/openid-configuration"
	}
	if target == "" {
		return provider, fmt.Errorf("%w: discovery_url or issuer_url required for OIDC", repository.ErrValidation)
	}
	if err := s.validateExternalURL(target, provider.AllowInsecureLocal); err != nil {
		return provider, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return provider, err
	}
	resp, err := s.httpClient(provider.AllowInsecureLocal).Do(req)
	if err != nil {
		_ = s.repo.UpdateSSOHealth(ctx, provider.ID, "unavailable", err.Error())
		return provider, fmt.Errorf("oidc discovery failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = s.repo.UpdateSSOHealth(ctx, provider.ID, "error", fmt.Sprintf("discovery HTTP %d", resp.StatusCode))
		return provider, fmt.Errorf("oidc discovery returned HTTP %d", resp.StatusCode)
	}
	var doc oidcDiscoveryDoc
	if err := json.NewDecoder(io.LimitReader(resp.Body, 256<<10)).Decode(&doc); err != nil {
		_ = s.repo.UpdateSSOHealth(ctx, provider.ID, "error", err.Error())
		return provider, fmt.Errorf("invalid OIDC discovery JSON: %w", err)
	}
	if doc.Issuer != "" {
		provider.IssuerURL = doc.Issuer
	}
	if doc.AuthorizationEndpoint != "" {
		provider.AuthorizationEndpoint = doc.AuthorizationEndpoint
	}
	if doc.TokenEndpoint != "" {
		provider.TokenEndpoint = doc.TokenEndpoint
	}
	if doc.UserinfoEndpoint != "" {
		provider.UserinfoEndpoint = doc.UserinfoEndpoint
	}
	if doc.JWKSURI != "" {
		provider.JWKSURI = doc.JWKSURI
	}
	provider.HealthStatus = "healthy"
	provider.LastError = ""
	if provider.ID != "" {
		_ = s.repo.UpdateSSOHealth(ctx, provider.ID, "healthy", "")
	}
	return provider, nil
}

// StartOIDCLogin creates state, nonce, PKCE verifier, persists them, and builds the redirect URL.
func (s *Service) StartOIDCLogin(ctx context.Context, provider repository.SSOProvider, redirectURI, redirectAfter string) (OIDCLoginStart, error) {
	if !provider.Enabled || provider.Protocol != "oidc" {
		return OIDCLoginStart{}, fmt.Errorf("%w: OIDC provider is disabled", repository.ErrForbidden)
	}
	if provider.AuthorizationEndpoint == "" {
		var err error
		provider, err = s.DiscoverOIDC(ctx, provider)
		if err != nil {
			return OIDCLoginStart{}, err
		}
	}
	if provider.AuthorizationEndpoint == "" || provider.ClientID == "" {
		return OIDCLoginStart{}, fmt.Errorf("%w: authorization_endpoint and client_id are required", repository.ErrValidation)
	}

	statePlain, stateHash, err := security.RandomToken(24)
	if err != nil {
		return OIDCLoginStart{}, err
	}
	noncePlain, _, err := security.RandomToken(20)
	if err != nil {
		return OIDCLoginStart{}, err
	}
	verifierPlain, _, err := security.RandomToken(32)
	if err != nil {
		return OIDCLoginStart{}, err
	}
	challengeSum := sha256.Sum256([]byte(verifierPlain))
	codeChallenge := base64.RawURLEncoding.EncodeToString(challengeSum[:])

	verifierEnc := verifierPlain
	if s.kmsSvc != nil {
		if enc, eErr := s.kmsSvc.SealOrgSecret(ctx, provider.OrgID, verifierPlain, "sso_state:"+provider.ID); eErr == nil {
			verifierEnc = enc
		}
	}

	if err := s.repo.SaveSSOAuthState(ctx, repository.SSOAuthState{
		ProviderID:      provider.ID,
		OrgID:           provider.OrgID,
		StateHash:       stateHash,
		Nonce:           noncePlain,
		PKCEVerifierEnc: verifierEnc,
		RedirectAfter:   redirectAfter,
		ExpiresAt:       time.Now().UTC().Add(10 * time.Minute),
	}); err != nil {
		return OIDCLoginStart{}, err
	}

	u, err := url.Parse(provider.AuthorizationEndpoint)
	if err != nil {
		return OIDCLoginStart{}, err
	}
	q := u.Query()
	q.Set("response_type", "code")
	q.Set("client_id", provider.ClientID)
	q.Set("redirect_uri", redirectURI)
	q.Set("scope", provider.Scopes)
	q.Set("state", statePlain)
	q.Set("nonce", noncePlain)
	q.Set("code_challenge", codeChallenge)
	q.Set("code_challenge_method", "S256")
	u.RawQuery = q.Encode()

	return OIDCLoginStart{
		ProviderID:       provider.ID,
		AuthorizationURL: u.String(),
		State:            statePlain,
	}, nil
}

// CompleteOIDCCallback validates single-use state/PKCE, exchanges code for tokens,
// verifies ID token signature via JWKS + iss/aud/exp/nbf/nonce, and links/provisions user.
func (s *Service) CompleteOIDCCallback(ctx context.Context, provider repository.SSOProvider, statePlain, code, redirectURI string) (SSOCallbackResult, error) {
	if !provider.Enabled || provider.Protocol != "oidc" {
		return SSOCallbackResult{}, fmt.Errorf("%w: OIDC provider is disabled", repository.ErrForbidden)
	}
	st, err := s.repo.ConsumeSSOAuthState(ctx, security.HashToken(statePlain))
	if err != nil || st.ProviderID != provider.ID || st.OrgID != provider.OrgID {
		return SSOCallbackResult{}, fmt.Errorf("%w: invalid, expired, or replayed SSO state", repository.ErrUnauthorized)
	}
	if provider.TokenEndpoint == "" || provider.JWKSURI == "" {
		provider, err = s.DiscoverOIDC(ctx, provider)
		if err != nil {
			return SSOCallbackResult{}, err
		}
	}
	if err := s.validateExternalURL(provider.TokenEndpoint, provider.AllowInsecureLocal); err != nil {
		return SSOCallbackResult{}, err
	}
	if err := s.validateExternalURL(provider.JWKSURI, provider.AllowInsecureLocal); err != nil {
		return SSOCallbackResult{}, err
	}

	verifier := st.PKCEVerifierEnc
	if s.kmsSvc != nil && verifier != "" {
		if plain, oErr := s.kmsSvc.OpenOrgSecret(ctx, provider.OrgID, verifier, "sso_state:"+provider.ID); oErr == nil {
			verifier = plain
		}
	}
	clientSecret := provider.ClientSecretEnc
	if s.kmsSvc != nil && clientSecret != "" {
		if plain, oErr := s.kmsSvc.OpenOrgSecret(ctx, provider.OrgID, clientSecret, "sso:"+provider.ID); oErr == nil {
			clientSecret = plain
		}
	}

	form := url.Values{}
	form.Set("grant_type", "authorization_code")
	form.Set("code", code)
	form.Set("redirect_uri", redirectURI)
	form.Set("client_id", provider.ClientID)
	form.Set("code_verifier", verifier)
	if clientSecret != "" {
		form.Set("client_secret", clientSecret)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, provider.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return SSOCallbackResult{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := s.httpClient(provider.AllowInsecureLocal).Do(req)
	if err != nil {
		_ = s.repo.UpdateSSOHealth(ctx, provider.ID, "unavailable", err.Error())
		return SSOCallbackResult{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = s.repo.UpdateSSOHealth(ctx, provider.ID, "error", fmt.Sprintf("token exchange HTTP %d", resp.StatusCode))
		return SSOCallbackResult{}, fmt.Errorf("%w: token endpoint returned HTTP %d", repository.ErrUnauthorized, resp.StatusCode)
	}
	var tokResp struct {
		IDToken      string `json:"id_token"`
		RefreshToken string `json:"refresh_token"`
		AccessToken  string `json:"access_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 512<<10)).Decode(&tokResp); err != nil || tokResp.IDToken == "" {
		return SSOCallbackResult{}, fmt.Errorf("%w: missing or invalid id_token from provider", repository.ErrUnauthorized)
	}

	claims, err := s.VerifyOIDCIDToken(ctx, provider, tokResp.IDToken, st.Nonce)
	if err != nil {
		return SSOCallbackResult{}, err
	}

	sub, _ := claims["sub"].(string)
	email, _ := claims["email"].(string)
	name, _ := claims["name"].(string)
	emailVerified, _ := claims["email_verified"].(bool)
	if sub == "" || email == "" {
		return SSOCallbackResult{}, fmt.Errorf("%w: OIDC token missing required sub or email claims", repository.ErrUnauthorized)
	}
	if _, hasEV := claims["email_verified"]; hasEV && !emailVerified && !provider.AllowInsecureLocal {
		return SSOCallbackResult{}, fmt.Errorf("%w: OIDC provider did not verify user email (account-takeover prevention)", repository.ErrForbidden)
	}

	groups := extractStringSliceClaim(claims, "groups")
	role := ResolveMappedRole(provider.AttributeMappingJSON, groups, provider.DefaultRole)

	refreshEnc := ""
	if tokResp.RefreshToken != "" && s.kmsSvc != nil {
		refreshEnc, _ = s.kmsSvc.SealOrgSecret(ctx, provider.OrgID, tokResp.RefreshToken, "sso_refresh:"+provider.ID)
	}

	// Check if subject already linked to prevent IdP-confusion/takeover.
	existingIdent, iErr := s.repo.GetSSOIdentity(ctx, provider.ID, sub)
	var usr repository.AuthUser
	var mem repository.OrgMembership
	if iErr == nil {
		usr, err = s.sec.GetUserByID(ctx, existingIdent.UserID)
		if err != nil {
			return SSOCallbackResult{}, err
		}
		mem, err = s.sec.GetOrgMembership(ctx, provider.OrgID, usr.ID)
		if err != nil {
			return SSOCallbackResult{}, fmt.Errorf("%w: organization membership not found", repository.ErrForbidden)
		}
		if mem.Status != "active" {
			return SSOCallbackResult{}, fmt.Errorf("%w: organization membership suspended", repository.ErrForbidden)
		}
	} else {
		usr, mem, err = s.repo.ProvisionOrLinkSSOUser(ctx, provider.OrgID, email, name, role, provider.AllowAccountLinking, provider.AutoProvision)
		if err != nil {
			return SSOCallbackResult{}, err
		}
	}

	groupsB, _ := json.Marshal(groups)
	ident, err := s.repo.UpsertSSOIdentity(ctx, repository.SSOIdentity{
		ProviderID:         provider.ID,
		OrgID:              provider.OrgID,
		UserID:             usr.ID,
		ExternalSubject:    sub,
		ExternalEmail:      email,
		ExternalGroupsJSON: string(groupsB),
		RefreshTokenEnc:    refreshEnc,
	})
	if err != nil {
		return SSOCallbackResult{}, err
	}
	_ = s.repo.UpdateSSOHealth(ctx, provider.ID, "healthy", "")
	return SSOCallbackResult{User: usr, Membership: mem, Identity: ident, Redirect: st.RedirectAfter}, nil
}

// VerifyOIDCIDToken fetches JWKS and cryptographically verifies RS256/ES256/EdDSA
// JWT signature and validates issuer, audience, expiration, nbf, and nonce.
func (s *Service) VerifyOIDCIDToken(ctx context.Context, provider repository.SSOProvider, idToken, expectedNonce string) (map[string]any, error) {
	parts := strings.Split(idToken, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("%w: malformed JWT id_token", repository.ErrUnauthorized)
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("%w: bad JWT header", repository.ErrUnauthorized)
	}
	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		return nil, fmt.Errorf("%w: invalid JWT header JSON", repository.ErrUnauthorized)
	}

	jwks, err := s.fetchJWKS(ctx, provider.JWKSURI, provider.AllowInsecureLocal)
	if err != nil {
		return nil, err
	}
	signingInput := []byte(parts[0] + "." + parts[1])
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("%w: bad JWT signature encoding", repository.ErrUnauthorized)
	}

	verified := false
	for _, key := range jwks.Keys {
		if hdr.Kid != "" && key.Kid != "" && hdr.Kid != key.Kid {
			continue
		}
		if verifyJWTSig(hdr.Alg, key, signingInput, sig) {
			verified = true
			break
		}
	}
	if !verified {
		return nil, fmt.Errorf("%w: ID token signature verification failed against provider JWKS", repository.ErrUnauthorized)
	}

	payBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("%w: bad JWT payload", repository.ErrUnauthorized)
	}
	var claims map[string]any
	if err := json.Unmarshal(payBytes, &claims); err != nil {
		return nil, fmt.Errorf("%w: invalid ID token claims", repository.ErrUnauthorized)
	}

	now := time.Now().UTC()
	iss, _ := claims["iss"].(string)
	if provider.IssuerURL != "" && strings.TrimRight(iss, "/") != strings.TrimRight(provider.IssuerURL, "/") {
		return nil, fmt.Errorf("%w: ID token issuer mismatch", repository.ErrUnauthorized)
	}
	if !claimMatchesAudience(claims["aud"], provider.ClientID) {
		return nil, fmt.Errorf("%w: ID token audience mismatch", repository.ErrUnauthorized)
	}
	exp, ok := numericClaim(claims["exp"])
	if !ok || now.Add(-oidcClockSkew).Unix() > exp {
		return nil, fmt.Errorf("%w: ID token expired", repository.ErrUnauthorized)
	}
	if nbf, ok := numericClaim(claims["nbf"]); ok && now.Add(oidcClockSkew).Unix() < nbf {
		return nil, fmt.Errorf("%w: ID token not yet valid", repository.ErrUnauthorized)
	}
	if expectedNonce != "" {
		gotNonce, _ := claims["nonce"].(string)
		if gotNonce == "" || gotNonce != expectedNonce {
			return nil, fmt.Errorf("%w: ID token nonce mismatch", repository.ErrUnauthorized)
		}
	}
	return claims, nil
}

func (s *Service) fetchJWKS(ctx context.Context, jwksURI string, allowLocal bool) (jwksDoc, error) {
	if err := s.validateExternalURL(jwksURI, allowLocal); err != nil {
		return jwksDoc{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jwksURI, nil)
	if err != nil {
		return jwksDoc{}, err
	}
	resp, err := s.httpClient(allowLocal).Do(req)
	if err != nil {
		return jwksDoc{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return jwksDoc{}, fmt.Errorf("jwks HTTP %d", resp.StatusCode)
	}
	var doc jwksDoc
	if err := json.NewDecoder(io.LimitReader(resp.Body, 512<<10)).Decode(&doc); err != nil {
		return jwksDoc{}, err
	}
	return doc, nil
}

func verifyJWTSig(alg string, key jwkKey, signingInput, sig []byte) bool {
	switch alg {
	case "RS256":
		if key.Kty != "RSA" || key.N == "" || key.E == "" {
			return false
		}
		nb, err1 := base64.RawURLEncoding.DecodeString(key.N)
		eb, err2 := base64.RawURLEncoding.DecodeString(key.E)
		if err1 != nil || err2 != nil {
			return false
		}
		pub := &rsa.PublicKey{
			N: new(big.Int).SetBytes(nb),
			E: int(new(big.Int).SetBytes(eb).Int64()),
		}
		if pub.N.BitLen() < 1024 || pub.E <= 1 {
			return false
		}
		sum := sha256.Sum256(signingInput)
		return rsa.VerifyPKCS1v15(pub, crypto.SHA256, sum[:], sig) == nil
	case "ES256":
		if key.Kty != "EC" || key.Crv != "P-256" || key.X == "" || key.Y == "" {
			return false
		}
		xb, err1 := base64.RawURLEncoding.DecodeString(key.X)
		yb, err2 := base64.RawURLEncoding.DecodeString(key.Y)
		if err1 != nil || err2 != nil {
			return false
		}
		pub := &ecdsa.PublicKey{
			Curve: elliptic.P256(),
			X:     new(big.Int).SetBytes(xb),
			Y:     new(big.Int).SetBytes(yb),
		}
		if len(sig) != 64 {
			return ecdsa.VerifyASN1(pub, sha256Hash(signingInput), sig)
		}
		r := new(big.Int).SetBytes(sig[:32])
		sVal := new(big.Int).SetBytes(sig[32:])
		return ecdsa.Verify(pub, sha256Hash(signingInput), r, sVal)
	case "EdDSA":
		if key.Kty != "OKP" || key.Crv != "Ed25519" || key.X == "" {
			return false
		}
		xb, err := base64.RawURLEncoding.DecodeString(key.X)
		if err != nil || len(xb) != ed25519.PublicKeySize {
			return false
		}
		return ed25519.Verify(ed25519.PublicKey(xb), signingInput, sig)
	default:
		return false
	}
}

func sha256Hash(in []byte) []byte {
	s := sha256.Sum256(in)
	return s[:]
}

func (s *Service) validateExternalURL(rawURL string, allowInsecureLocal bool) error {
	u, err := dataplane.ValidateEndpointURL(rawURL)
	if err != nil {
		return fmt.Errorf("%w: %v", repository.ErrValidation, err)
	}
	if u.Scheme != "https" && !(allowInsecureLocal && u.Scheme == "http") {
		return fmt.Errorf("%w: URL must use https (or http when allow_insecure_local=true)", repository.ErrValidation)
	}
	host := u.Hostname()
	if !allowInsecureLocal && (strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".local")) {
		return fmt.Errorf("%w: local hostnames are blocked without allow_insecure_local=true", repository.ErrValidation)
	}
	return nil
}

func claimMatchesAudience(rawAud any, expected string) bool {
	if expected == "" {
		return false
	}
	switch v := rawAud.(type) {
	case string:
		return v == expected
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s == expected {
				return true
			}
		}
	}
	return false
}

func numericClaim(v any) (int64, bool) {
	switch x := v.(type) {
	case float64:
		return int64(x), true
	case int64:
		return x, true
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	}
	return 0, false
}

func extractStringSliceClaim(claims map[string]any, key string) []string {
	raw, ok := claims[key]
	if !ok {
		return nil
	}
	switch v := raw.(type) {
	case []any:
		var out []string
		for _, item := range v {
			if str, ok := item.(string); ok && str != "" {
				out = append(out, str)
			}
		}
		return out
	case []string:
		return v
	case string:
		if v != "" {
			return []string{v}
		}
	}
	return nil
}

// ResolveMappedRole translates external groups against policy JSON safely, never
// elevating to org_owner/security_admin automatically unless explicitly configured
// under safe admin constraints.
func ResolveMappedRole(mappingJSON string, groups []string, defaultRole string) string {
	role := defaultRole
	if !rbac.IsValidRole(role) || role == rbac.RoleOrgOwner || role == rbac.RoleSecurityAdmin {
		role = rbac.RoleReadOnly
	}
	if strings.TrimSpace(mappingJSON) == "" || len(groups) == 0 {
		return role
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(mappingJSON), &m); err != nil {
		return role
	}
	for _, g := range groups {
		if candidate, ok := m[g]; ok && rbac.IsValidRole(candidate) && candidate != rbac.RoleOrgOwner && candidate != rbac.RoleSecurityAdmin {
			return candidate
		}
	}
	return role
}

var _ = errors.Is
var _ = rand.Reader
