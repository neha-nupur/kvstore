package repository

import (
	"context"
	"time"
)

// AuthUser represents a user account. Sensitive fields carry json:"-" so they
// can never be serialized into API responses.
type AuthUser struct {
	ID            string     `json:"id"`
	Email         string     `json:"email"`
	Name          string     `json:"name"`
	Status        string     `json:"status"`
	PasswordHash  string     `json:"-"`
	EmailVerified bool       `json:"email_verified"`
	MFAEnabled    bool       `json:"mfa_enabled"`
	MFASecretEnc  string     `json:"-"`
	LastLoginAt   *time.Time `json:"last_login_at,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

// Session represents a server-managed refresh session.
type Session struct {
	ID          string     `json:"id"`
	UserID      string     `json:"user_id"`
	RefreshHash string     `json:"-"`
	UserAgent   string     `json:"user_agent"`
	IPAddr      string     `json:"ip_addr"`
	ExpiresAt   time.Time  `json:"expires_at"`
	RevokedAt   *time.Time `json:"revoked_at,omitempty"`
	LastUsedAt  time.Time  `json:"last_used_at"`
	CreatedAt   time.Time  `json:"created_at"`
}

// OrgMembership links a user to an organization with one of the 9 system roles.
type OrgMembership struct {
	ID        string    `json:"id"`
	OrgID     string    `json:"org_id"`
	UserID    string    `json:"user_id"`
	Email     string    `json:"email,omitempty"`
	Name      string    `json:"name,omitempty"`
	RoleName  string    `json:"role_name"`
	Status    string    `json:"status"` // active | suspended
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// OrgInvitation represents a pending email invitation to join an organization.
type OrgInvitation struct {
	ID         string     `json:"id"`
	OrgID      string     `json:"org_id"`
	Email      string     `json:"email"`
	RoleName   string     `json:"role_name"`
	TokenHash  string     `json:"-"`
	InvitedBy  string     `json:"invited_by"`
	ExpiresAt  time.Time  `json:"expires_at"`
	AcceptedAt *time.Time `json:"accepted_at,omitempty"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// APIKey represents an organization-scoped programmatic credential.
type APIKey struct {
	ID         string     `json:"id"`
	OrgID      string     `json:"org_id"`
	Name       string     `json:"name"`
	KeyPrefix  string     `json:"key_prefix"`
	KeyHash    string     `json:"-"`
	Scopes     []string   `json:"scopes"`
	CreatedBy  string     `json:"created_by"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// AuditEvent is an immutable security audit record.
type AuditEvent struct {
	ID            string    `json:"id"`
	OrgID         string    `json:"org_id,omitempty"`
	ActorUserID   string    `json:"actor_user_id,omitempty"`
	ActorAPIKeyID string    `json:"actor_api_key_id,omitempty"`
	EventType     string    `json:"event_type"`
	ResourceType  string    `json:"resource_type,omitempty"`
	ResourceID    string    `json:"resource_id,omitempty"`
	Outcome       string    `json:"outcome"` // success | failure | denied
	RequestID     string    `json:"request_id,omitempty"`
	IPAddr        string    `json:"ip_addr,omitempty"`
	MetadataJSON  string    `json:"metadata_json"`
	CreatedAt     time.Time `json:"created_at"`
}

// SecurityRepository manages authentication, sessions, MFA, RBAC memberships,
// invitations, API keys, and audit logs.
type SecurityRepository interface {
	RegisterUser(ctx context.Context, email, name, passwordHash string) (AuthUser, error)
	GetUserByEmail(ctx context.Context, email string) (AuthUser, error)
	GetUserByID(ctx context.Context, userID string) (AuthUser, error)
	UpdateUserProfile(ctx context.Context, userID, name string) (AuthUser, error)
	UpdateUserPassword(ctx context.Context, userID, passwordHash string) error
	UpdateUserPasswordAndRevokeOthers(ctx context.Context, userID, passwordHash, keepSessionID string) error
	RecordLogin(ctx context.Context, userID string) error

	CreateEmailVerification(ctx context.Context, userID, tokenHash string, expiresAt time.Time) error
	VerifyEmailToken(ctx context.Context, tokenHash string) (string, error)
	CreatePasswordReset(ctx context.Context, userID, tokenHash string, expiresAt time.Time) error
	ConsumePasswordReset(ctx context.Context, tokenHash, newPasswordHash string) (string, error)

	CreateSession(ctx context.Context, userID, refreshHash, ua, ip string, expiresAt time.Time) (Session, error)
	GetSessionByID(ctx context.Context, sessionID string) (Session, error)
	RotateSessionRefresh(ctx context.Context, oldRefreshHash, newRefreshHash string, newExpiresAt time.Time) (Session, bool, error)
	ListUserSessions(ctx context.Context, userID string) ([]Session, error)
	RevokeSession(ctx context.Context, userID, sessionID string) error
	RevokeAllUserSessions(ctx context.Context, userID string) error

	SetMFASecret(ctx context.Context, userID, secretEnc string, enable bool, recoveryHashes []string) error
	DisableMFA(ctx context.Context, userID string) error
	ConsumeRecoveryCode(ctx context.Context, userID, codeHash string) (bool, error)
	ReplaceRecoveryCodes(ctx context.Context, userID string, hashes []string) error

	GetOrgMembership(ctx context.Context, orgID, userID string) (OrgMembership, error)
	ListUserOrgIDs(ctx context.Context, userID string) ([]string, error)
	ListOrgMembers(ctx context.Context, orgID string, opts ListOptions) (Page[OrgMembership], error)
	UpsertOrgMembership(ctx context.Context, orgID, userID, roleName string) (OrgMembership, error)
	UpdateMemberRole(ctx context.Context, orgID, targetUserID, newRole string) (OrgMembership, error)
	RemoveOrgMember(ctx context.Context, orgID, targetUserID string) error
	TransferOrgOwnership(ctx context.Context, orgID, currentOwnerID, newOwnerID string) error

	CreateInvitation(ctx context.Context, orgID, email, roleName, tokenHash, invitedBy string, expiresAt time.Time) (OrgInvitation, error)
	ListInvitations(ctx context.Context, orgID string, opts ListOptions) (Page[OrgInvitation], error)
	AcceptInvitation(ctx context.Context, tokenHash, userID, userEmail string) (OrgMembership, error)
	RejectInvitation(ctx context.Context, tokenHash, userEmail string) error
	RevokeInvitation(ctx context.Context, orgID, invID string) error

	CreateAPIKey(ctx context.Context, orgID, name, prefix, keyHash string, scopes []string, createdBy string, expiresAt *time.Time) (APIKey, error)
	GetAPIKey(ctx context.Context, orgID, keyID string) (APIKey, error)
	ListAPIKeys(ctx context.Context, orgID string, opts ListOptions) (Page[APIKey], error)
	VerifyAPIKey(ctx context.Context, keyHash string) (APIKey, error)
	RevokeAPIKey(ctx context.Context, orgID, keyID string) error
	RotateAPIKey(ctx context.Context, orgID, keyID, newPrefix, newKeyHash string, actorID string) (APIKey, error)

	AppendAuditEvent(ctx context.Context, ev AuditEvent) error
	ListAuditEvents(ctx context.Context, orgID string, opts ListOptions) (Page[AuditEvent], error)
}
