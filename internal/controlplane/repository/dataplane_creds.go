package repository

import (
	"context"
	"time"
)

// DataPlaneCredential records hash-only Control Plane metadata for a scoped,
// expiring, revocable Data Plane KV client credential. Plaintext tokens are
// never stored after issuance/rotation.
type DataPlaneCredential struct {
	ID              string     `json:"id"`
	OrgID           string     `json:"org_id"`
	ClusterID       string     `json:"cluster_id"`
	Name            string     `json:"name"`
	KeyPrefix       string     `json:"key_prefix"`
	TokenHash       string     `json:"-"`
	JTI             string     `json:"jti"`
	KID             string     `json:"kid"`
	Scopes          []string   `json:"scopes"`
	ExpiresAt       time.Time  `json:"expires_at"`
	RevokedAt       *time.Time `json:"revoked_at,omitempty"`
	RevokedReason   string     `json:"revoked_reason,omitempty"`
	CreatedByUserID string     `json:"created_by_user_id,omitempty"`
	CreatedByKeyID  string     `json:"created_by_key_id,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
}

// CreateDataPlaneCredentialInput holds validated inputs for persisting a new credential hash.
type CreateDataPlaneCredentialInput struct {
	OrgID           string
	ClusterID       string
	Name            string
	KeyPrefix       string
	TokenHash       string
	JTI             string
	KID             string
	Scopes          []string
	ExpiresAt       time.Time
	CreatedByUserID string
	CreatedByKeyID  string
}

// DataPlaneCredentialRepository manages tenant-scoped Data Plane client credential records.
type DataPlaneCredentialRepository interface {
	CreateDataPlaneCredential(ctx context.Context, in CreateDataPlaneCredentialInput) (DataPlaneCredential, error)
	GetDataPlaneCredential(ctx context.Context, orgID, clusterID, credID string) (DataPlaneCredential, error)
	ListDataPlaneCredentials(ctx context.Context, orgID, clusterID string, opts ListOptions) (Page[DataPlaneCredential], error)
	RevokeDataPlaneCredential(ctx context.Context, orgID, clusterID, credID, reason string) (DataPlaneCredential, error)
}
