// Package api implements the versioned /api/v2/ HTTP interface for the
// KVStore Enterprise Control Plane.
package api

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/controlplane/tenancy"
)

type ctxKey int

const requestIDKey ctxKey = 1

// RequestIDFromContext extracts the correlation request ID if present.
func RequestIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(requestIDKey).(string); ok {
		return v
	}
	return ""
}

func newRequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func clientIP(r *http.Request) string {
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (s *Server) withMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := r.Header.Get("X-Request-ID")
		if reqID == "" || len(reqID) > 64 {
			reqID = newRequestID()
		}
		w.Header().Set("X-Request-ID", reqID)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:")

		ctx := context.WithValue(r.Context(), requestIDKey, reqID)
		r = r.WithContext(ctx)

		origin := r.Header.Get("Origin")
		if origin != "" && slices.Contains(s.corsOrigins, origin) {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Request-ID, X-CSRF-Token, X-API-Key")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			if p := recover(); p != nil {
				s.logger.Error("http panic recovered",
					slog.String("request_id", reqID),
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Any("panic", p),
				)
				writeError(rec, r, http.StatusInternalServerError, "internal_error", "an unexpected internal error occurred")
			}
			s.logger.Info("http request",
				slog.String("request_id", reqID),
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", rec.status),
				slog.Duration("duration", time.Since(start)),
			)
		}()

		next.ServeHTTP(rec, r)
	})
}

func (s *Server) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.sec == nil || s.jwt == nil {
			next(w, r)
			return
		}

		// 1. Check API Key first
		if rawKey := strings.TrimSpace(r.Header.Get("X-API-Key")); rawKey != "" {
			if !s.apiLimiter.Allow("key:" + clientIP(r)) {
				writeError(w, r, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
				return
			}
			k, err := s.sec.VerifyAPIKey(r.Context(), security.HashToken(rawKey))
			if err != nil {
				s.audit(r, "", "", "", "apikey.auth", "api_key", "", "failure", "{}")
				writeError(w, r, http.StatusUnauthorized, "unauthorized", "invalid or expired API key")
				return
			}
			scope := tenancy.Scope{
				OrgID:         k.OrgID,
				ActorAPIKeyID: k.ID,
				AuthType:      "apikey",
				Scopes:        k.Scopes,
			}
			next(w, r.WithContext(tenancy.WithScope(r.Context(), scope)))
			return
		}

		// 2. Check Bearer JWT or HttpOnly kv_access cookie
		var token string
		usedCookie := false
		if authz := r.Header.Get("Authorization"); strings.HasPrefix(authz, "Bearer ") {
			token = strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
		} else if c, err := r.Cookie("kv_access"); err == nil && c.Value != "" {
			token = c.Value
			usedCookie = true
		}
		if token == "" {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "authentication required")
			return
		}

		// CSRF protection on cookie-authenticated state-changing requests
		if usedCookie && r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions {
			csrfCookie, err := r.Cookie("kv_csrf")
			csrfHeader := r.Header.Get("X-CSRF-Token")
			if err != nil || csrfCookie.Value == "" || subtle.ConstantTimeCompare([]byte(csrfCookie.Value), []byte(csrfHeader)) != 1 {
				writeError(w, r, http.StatusForbidden, "csrf_invalid", "invalid or missing CSRF token")
				return
			}
		}

		claims, err := s.jwt.Verify(token)
		if err != nil {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "invalid or expired access token")
			return
		}

		ses, err := s.sec.GetSessionByID(r.Context(), claims.Sid)
		if err != nil || ses.RevokedAt != nil || time.Now().UTC().After(ses.ExpiresAt) {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "session revoked or expired")
			return
		}
		usr, err := s.sec.GetUserByID(r.Context(), claims.Sub)
		if err != nil || usr.Status != "active" {
			writeError(w, r, http.StatusUnauthorized, "unauthorized", "account unavailable")
			return
		}

		scope := tenancy.Scope{
			ActorUserID: usr.ID,
			SessionID:   claims.Sid,
			AuthType:    "jwt",
		}
		next(w, r.WithContext(tenancy.WithScope(r.Context(), scope)))
	}
}

func (s *Server) requireOrgPerm(perm string, next http.HandlerFunc) http.HandlerFunc {
	return s.requireAuth(func(w http.ResponseWriter, r *http.Request) {
		if s.sec == nil {
			next(w, r)
			return
		}
		orgID := r.PathValue("orgId")
		if orgID == "" {
			writeError(w, r, http.StatusBadRequest, "missing_org", "organization id is required")
			return
		}
		scope, _ := tenancy.FromContext(r.Context())

		if scope.AuthType == "apikey" {
			if scope.OrgID != orgID || !slices.Contains(scope.Scopes, perm) {
				s.audit(r, orgID, "", scope.ActorAPIKeyID, "authz.denied", "organization", orgID, "denied", `{"perm":"`+perm+`"}`)
				writeError(w, r, http.StatusForbidden, "forbidden", "insufficient API key scope or organization access")
				return
			}
			callerKey, err := s.sec.GetAPIKey(r.Context(), orgID, scope.ActorAPIKeyID)
			if err != nil || callerKey.RevokedAt != nil {
				s.audit(r, orgID, "", scope.ActorAPIKeyID, "authz.denied", "organization", orgID, "denied", `{"perm":"`+perm+`","reason":"key_unavailable"}`)
				writeError(w, r, http.StatusForbidden, "forbidden", "API key unavailable")
				return
			}
			mem, err := s.sec.GetOrgMembership(r.Context(), orgID, callerKey.CreatedBy)
			if err != nil || !rbac.HasPermission(mem.RoleName, perm) {
				s.audit(r, orgID, "", scope.ActorAPIKeyID, "authz.denied", "organization", orgID, "denied", `{"perm":"`+perm+`","reason":"creator_membership_insufficient"}`)
				writeError(w, r, http.StatusForbidden, "forbidden", "API key creator membership no longer grants requested permission")
				return
			}
			next(w, r.WithContext(tenancy.WithScope(r.Context(), scope)))
			return
		}

		mem, err := s.sec.GetOrgMembership(r.Context(), orgID, scope.ActorUserID)
		if err != nil {
			s.audit(r, orgID, scope.ActorUserID, "", "authz.denied", "organization", orgID, "denied", `{"perm":"`+perm+`"}`)
			writeError(w, r, http.StatusForbidden, "forbidden", "access to organization forbidden")
			return
		}
		if !rbac.HasPermission(mem.RoleName, perm) {
			s.audit(r, orgID, scope.ActorUserID, "", "authz.denied", "organization", orgID, "denied", `{"perm":"`+perm+`","role":"`+mem.RoleName+`"}`)
			writeError(w, r, http.StatusForbidden, "forbidden", "insufficient permissions")
			return
		}
		scope.OrgID = orgID
		scope.Role = mem.RoleName
		next(w, r.WithContext(tenancy.WithScope(r.Context(), scope)))
	})
}

func (s *Server) audit(r *http.Request, orgID, userID, keyID, eventType, resType, resID, outcome, meta string) error {
	if s.sec == nil {
		return nil
	}
	reqID := RequestIDFromContext(r.Context())
	ev := repository.AuditEvent{
		OrgID:         orgID,
		ActorUserID:   userID,
		ActorAPIKeyID: keyID,
		EventType:     eventType,
		ResourceType:  resType,
		ResourceID:    resID,
		Outcome:       outcome,
		RequestID:     reqID,
		IPAddr:        clientIP(r),
		MetadataJSON:  meta,
		CreatedAt:     time.Now().UTC(),
	}
	err := s.sec.AppendAuditEvent(r.Context(), ev)
	if err == nil && s.siemSvc != nil && orgID != "" {
		s.siemSvc.Emit(ev)
	}
	if err != nil && s.logger != nil {
		s.logger.Error("audit event persistence failed",
			"event_type", eventType,
			"resource_type", resType,
			"outcome", outcome,
			"request_id", reqID,
			"error", err,
		)
	}
	return err
}

// auditCritical persists a mandatory security audit event and fails closed (HTTP 500)
// if the audit log cannot be written.
func (s *Server) auditCritical(w http.ResponseWriter, r *http.Request, orgID, userID, keyID, eventType, resType, resID, outcome, meta string) bool {
	if err := s.audit(r, orgID, userID, keyID, eventType, resType, resID, outcome, meta); err != nil {
		writeError(w, r, http.StatusInternalServerError, "audit_unavailable", "security audit persistence failed")
		return false
	}
	return true
}
