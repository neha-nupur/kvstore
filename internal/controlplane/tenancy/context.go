// Package tenancy provides explicit tenant-scoping context and authorization
// guards for the KVStore Enterprise Control Plane.
package tenancy

import (
	"context"
	"errors"
)

// ErrForbidden is returned when a caller attempts to access a resource
// outside its authorized organization scope.
var ErrForbidden = errors.New("tenancy: access to organization forbidden")

// Scope represents the active tenant boundary on a request context.
// In Phase 2, OrgID may be populated via explicit dev-mode headers when
// DevMode is enabled; Phase 3 will populate Scope from verified JWT/session claims.
type Scope struct {
	OrgID         string
	ActorUserID   string
	ActorAPIKeyID string
	SessionID     string
	AuthType      string // "jwt" | "apikey"
	Role          string
	Scopes        []string
	DevMode       bool
}

type scopeKeyType struct{}

var scopeKey scopeKeyType

// WithScope attaches a Scope to ctx.
func WithScope(ctx context.Context, s Scope) context.Context {
	return context.WithValue(ctx, scopeKey, s)
}

// FromContext retrieves the Scope from ctx if present.
func FromContext(ctx context.Context) (Scope, bool) {
	s, ok := ctx.Value(scopeKey).(Scope)
	return s, ok
}

// AuthorizeOrg verifies that if the request context is bound to a specific
// organization (Scope.OrgID != ""), it matches targetOrgID.
func AuthorizeOrg(ctx context.Context, targetOrgID string) error {
	if targetOrgID == "" {
		return ErrForbidden
	}
	s, ok := FromContext(ctx)
	if !ok || s.OrgID == "" {
		return nil
	}
	if s.OrgID != targetOrgID {
		return ErrForbidden
	}
	return nil
}
