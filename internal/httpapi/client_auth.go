package httpapi

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"kvstore/internal/dpauth"
)

func mintPeerStatusToken(cfg Config) string {
	if tok := strings.TrimSpace(cfg.PeerStatusToken); tok != "" {
		return tok
	}
	if cfg.ClientAuthAuthority != nil {
		if tok, _, _, err := cfg.ClientAuthAuthority.Issue(dpauth.IssueInput{
			Subject: fmt.Sprintf("kvnode-%d", cfg.SelfID),
			Scopes:  []string{dpauth.ScopeStatusRead},
			TTL:     2 * time.Minute,
		}); err == nil {
			return tok
		}
	}
	return ""
}

func (s *Server) requireClientScope(requiredScope string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.authorizeClientRequest(w, r, requiredScope) {
			return
		}
		next(w, r)
	}
}

func (s *Server) requireKVAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reqScope := dpauth.ScopeKVRead
		switch r.Method {
		case http.MethodGet:
			reqScope = dpauth.ScopeKVRead
		case http.MethodPut, http.MethodDelete:
			reqScope = dpauth.ScopeKVWrite
		default:
			reqScope = ""
		}
		if reqScope != "" && !s.authorizeClientRequest(w, r, reqScope) {
			return
		}
		next(w, r)
	}
}

func (s *Server) authorizeClientRequest(w http.ResponseWriter, r *http.Request, requiredScope string) bool {
	if s.cfg.ClientAuth == nil {
		if s.cfg.RequireClientAuth {
			writeJSONError(w, http.StatusServiceUnavailable, "client authentication is required but verifier is not configured")
			return false
		}
		return true
	}

	if r.TLS == nil && !s.cfg.ClientAllowInsecureHTTP && !isLoopbackRemoteAddr(r.RemoteAddr) {
		writeJSONError(w, http.StatusForbidden, "TLS is required for non-loopback Data Plane client requests")
		return false
	}

	if q := r.URL.Query(); q.Get("token") != "" || q.Get("secret") != "" || q.Get("signature") != "" {
		writeJSONError(w, http.StatusUnauthorized, "credentials must not be supplied via query parameters")
		return false
	}

	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authz, "Bearer ") {
		writeJSONError(w, http.StatusUnauthorized, "client authentication required")
		return false
	}
	token := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
	if token == "" {
		writeJSONError(w, http.StatusUnauthorized, "client authentication required")
		return false
	}

	// Never allow the administrative HMAC secret to act as a KV client credential.
	if s.cfg.AdminSecret != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.AdminSecret)) == 1 {
		writeJSONError(w, http.StatusUnauthorized, "admin secret cannot be used as a client credential")
		return false
	}

	if _, err := s.cfg.ClientAuth.Verify(token, requiredScope); err != nil {
		switch {
		case errors.Is(err, dpauth.ErrMissingScope), errors.Is(err, dpauth.ErrTenantMismatch):
			writeJSONError(w, http.StatusForbidden, err.Error())
		default:
			writeJSONError(w, http.StatusUnauthorized, err.Error())
		}
		return false
	}
	return true
}
