package repository

import (
	"context"
	"time"
)

// SSOProvider configures an enterprise OIDC or SAML 2.0 identity provider for an organization.
type SSOProvider struct {
	ID                    string     `json:"id"`
	OrgID                 string     `json:"org_id"`
	Name                  string     `json:"name"`
	Protocol              string     `json:"protocol"`      // oidc | saml
	ProviderType          string     `json:"provider_type"` // entra_id | google | okta | keycloak | generic_oidc | saml2
	Enabled               bool       `json:"enabled"`
	AllowInsecureLocal    bool       `json:"allow_insecure_local"`
	IssuerURL             string     `json:"issuer_url"`
	ClientID              string     `json:"client_id"`
	ClientSecretEnc       string     `json:"-"`
	HasClientSecret       bool       `json:"has_client_secret"`
	DiscoveryURL          string     `json:"discovery_url"`
	AuthorizationEndpoint string     `json:"authorization_endpoint"`
	TokenEndpoint         string     `json:"token_endpoint"`
	UserinfoEndpoint      string     `json:"userinfo_endpoint"`
	JWKSURI               string     `json:"jwks_uri"`
	Scopes                string     `json:"scopes"`
	SAMLIdPEntityID       string     `json:"saml_idp_entity_id"`
	SAMLSSOURL            string     `json:"saml_sso_url"`
	SAMLSLOURL            string     `json:"saml_slo_url"`
	SAMLIdPCertPEM        string     `json:"saml_idp_cert_pem,omitempty"`
	SAMLIdPPrevCertPEM    string     `json:"saml_idp_prev_cert_pem,omitempty"`
	SAMLSPCertPEM         string     `json:"saml_sp_cert_pem,omitempty"`
	SAMLSPKeyEnc          string     `json:"-"`
	SAMLMetadataXML       string     `json:"saml_metadata_xml,omitempty"`
	AttributeMappingJSON  string     `json:"attribute_mapping_json"`
	DefaultRole           string     `json:"default_role"`
	AutoProvision         bool       `json:"auto_provision"`
	AllowAccountLinking   bool       `json:"allow_account_linking"`
	HealthStatus          string     `json:"health_status"` // configured | healthy | unavailable | error
	LastError             string     `json:"last_error,omitempty"`
	LastCheckedAt         *time.Time `json:"last_checked_at,omitempty"`
	CreatedBy             string     `json:"created_by"`
	CreatedAt             time.Time  `json:"created_at"`
	UpdatedAt             time.Time  `json:"updated_at"`
}

// SSOAuthState tracks PKCE / state / nonce bindings during SSO login flows.
type SSOAuthState struct {
	ID              string     `json:"id"`
	ProviderID      string     `json:"provider_id"`
	OrgID           string     `json:"org_id"`
	StateHash       string     `json:"-"`
	Nonce           string     `json:"nonce"`
	PKCEVerifierEnc string     `json:"-"`
	RedirectAfter   string     `json:"redirect_after"`
	ExpiresAt       time.Time  `json:"expires_at"`
	UsedAt          *time.Time `json:"used_at,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
}

// SSOIdentity links a verified external IdP subject to a Control Plane user in an org.
type SSOIdentity struct {
	ID                 string     `json:"id"`
	ProviderID         string     `json:"provider_id"`
	OrgID              string     `json:"org_id"`
	UserID             string     `json:"user_id"`
	ExternalSubject    string     `json:"external_subject"`
	ExternalEmail      string     `json:"external_email"`
	ExternalGroupsJSON string     `json:"external_groups_json"`
	RefreshTokenEnc    string     `json:"-"`
	LastLoginAt        *time.Time `json:"last_login_at,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

// SCIMToken authenticates external SCIM 2.0 provisioning clients for one organization.
type SCIMToken struct {
	ID              string     `json:"id"`
	OrgID           string     `json:"org_id"`
	Name            string     `json:"name"`
	TokenPrefix     string     `json:"token_prefix"`
	TokenHash       string     `json:"-"`
	RoleMappingJSON string     `json:"role_mapping_json"`
	DefaultRole     string     `json:"default_role"`
	CreatedBy       string     `json:"created_by"`
	ExpiresAt       *time.Time `json:"expires_at,omitempty"`
	RevokedAt       *time.Time `json:"revoked_at,omitempty"`
	LastUsedAt      *time.Time `json:"last_used_at,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
}

// SCIMIdentity maps a SCIM User resource to a Control Plane user & org membership.
type SCIMIdentity struct {
	ID          string    `json:"id"`
	OrgID       string    `json:"org_id"`
	UserID      string    `json:"user_id"`
	ExternalID  string    `json:"external_id"`
	UserName    string    `json:"user_name"`
	DisplayName string    `json:"display_name"`
	Active      bool      `json:"active"`
	EmailsJSON  string    `json:"emails_json"`
	GroupsJSON  string    `json:"groups_json"`
	MetaJSON    string    `json:"meta_json"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// SCIMGroup represents a SCIM Group and optional RBAC role mapping within an org.
type SCIMGroup struct {
	ID          string    `json:"id"`
	OrgID       string    `json:"org_id"`
	DisplayName string    `json:"display_name"`
	ExternalID  string    `json:"external_id"`
	MappedRole  string    `json:"mapped_role"`
	MembersJSON string    `json:"members_json"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// EmailConfiguration stores org or system SMTP settings (never exposes password).
type EmailConfiguration struct {
	OrgID              string     `json:"org_id"`
	Enabled            bool       `json:"enabled"`
	Host               string     `json:"host"`
	Port               int        `json:"port"`
	TLSMode            string     `json:"tls_mode"` // starttls | implicit_tls | none
	Username           string     `json:"username"`
	PasswordEnc        string     `json:"-"`
	HasPassword        bool       `json:"has_password"`
	FromAddress        string     `json:"from_address"`
	FromName           string     `json:"from_name"`
	ConnectTimeoutSec  int        `json:"connect_timeout_sec"`
	DeliveryTimeoutSec int        `json:"delivery_timeout_sec"`
	Status             string     `json:"status"` // unconfigured | configured | healthy | error
	LastError          string     `json:"last_error,omitempty"`
	LastTestedAt       *time.Time `json:"last_tested_at,omitempty"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

// EmailDelivery tracks asynchronous transactional email send attempts.
type EmailDelivery struct {
	ID        string     `json:"id"`
	OrgID     string     `json:"org_id"`
	Recipient string     `json:"recipient"`
	Template  string     `json:"template"`
	Subject   string     `json:"subject"`
	Status    string     `json:"status"` // queued | sent | failed | unconfigured
	Attempts  int        `json:"attempts"`
	LastError string     `json:"last_error,omitempty"`
	SentAt    *time.Time `json:"sent_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
}

// KMSConfiguration describes an organization's active key-management configuration.
type KMSConfiguration struct {
	OrgID          string     `json:"org_id"`
	ProviderKind   string     `json:"provider_kind"` // local_dev | env | aws_kms | azure_key_vault | gcp_kms
	Enabled        bool       `json:"enabled"`
	ActiveKeyID    string     `json:"active_key_id"`
	KeyVersion     int        `json:"key_version"`
	Region         string     `json:"region"`
	Endpoint       string     `json:"endpoint"`
	KeyARNOrID     string     `json:"key_arn_or_id"`
	CredentialsEnc string     `json:"-"`
	HasCredentials bool       `json:"has_credentials"`
	Status         string     `json:"status"` // configured | unavailable | error | unconfigured
	LastError      string     `json:"last_error,omitempty"`
	LastRotatedAt  *time.Time `json:"last_rotated_at,omitempty"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// EncryptionKey represents a versioned wrapped DEK tracked for rotation & recovery.
type EncryptionKey struct {
	ID           string     `json:"id"`
	OrgID        string     `json:"org_id"`
	KeyID        string     `json:"key_id"`
	Version      int        `json:"version"`
	ProviderKind string     `json:"provider_kind"`
	WrappedDEK   string     `json:"-"`
	Algorithm    string     `json:"algorithm"`
	State        string     `json:"state"` // active | retained | rotating | retired
	Protected    bool       `json:"protected"`
	CreatedAt    time.Time  `json:"created_at"`
	RotatedAt    *time.Time `json:"rotated_at,omitempty"`
}

// EncryptionRotationJob records key rotation progress and recovery status.
type EncryptionRotationJob struct {
	ID             string     `json:"id"`
	OrgID          string     `json:"org_id"`
	FromKeyID      string     `json:"from_key_id"`
	ToKeyID        string     `json:"to_key_id"`
	TargetScope    string     `json:"target_scope"`
	Status         string     `json:"status"` // running | completed | failed | rolled_back
	TotalItems     int        `json:"total_items"`
	ProcessedItems int        `json:"processed_items"`
	LastError      string     `json:"last_error,omitempty"`
	StartedBy      string     `json:"started_by"`
	StartedAt      time.Time  `json:"started_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
}

// SIEMDestination defines an org's external HTTPS webhook or syslog event sink.
type SIEMDestination struct {
	ID                 string     `json:"id"`
	OrgID              string     `json:"org_id"`
	Name               string     `json:"name"`
	Kind               string     `json:"kind"`   // https_webhook | syslog
	Format             string     `json:"format"` // json | cef
	Endpoint           string     `json:"endpoint"`
	AuthHeaderEnc      string     `json:"-"`
	HasAuthHeader      bool       `json:"has_auth_header"`
	SyslogNetwork      string     `json:"syslog_network"`
	Enabled            bool       `json:"enabled"`
	AllowInsecureLocal bool       `json:"allow_insecure_local"`
	Status             string     `json:"status"` // configured | delivering | error | disabled
	LastSuccessAt      *time.Time `json:"last_success_at,omitempty"`
	LastError          string     `json:"last_error,omitempty"`
	DeliveredCount     int64      `json:"delivered_count"`
	FailedCount        int64      `json:"failed_count"`
	DroppedCount       int64      `json:"dropped_count"`
	CreatedBy          string     `json:"created_by"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

// SIEMDelivery records delivery attempts for security events.
type SIEMDelivery struct {
	ID            string     `json:"id"`
	OrgID         string     `json:"org_id"`
	DestinationID string     `json:"destination_id"`
	EventID       string     `json:"event_id"`
	DedupKey      string     `json:"dedup_key"`
	Status        string     `json:"status"` // delivered | failed | dropped
	Attempts      int        `json:"attempts"`
	LastError     string     `json:"last_error,omitempty"`
	DeliveredAt   *time.Time `json:"delivered_at,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
}

// AuditChainRecord proves cryptographic sequence linking of an audit_logs entry.
type AuditChainRecord struct {
	AuditID   string    `json:"audit_id"`
	OrgID     string    `json:"org_id"`
	SeqNum    int64     `json:"seq_num"`
	PrevHash  string    `json:"prev_hash"`
	EntryHash string    `json:"entry_hash"`
	CreatedAt time.Time `json:"created_at"`
}

// AuditRetentionPolicy defines per-organization audit retention & forwarding settings.
type AuditRetentionPolicy struct {
	OrgID              string    `json:"org_id"`
	RetentionDays      int       `json:"retention_days"`
	SIEMForwardEnabled bool      `json:"siem_forward_enabled"`
	UpdatedBy          string    `json:"updated_by"`
	UpdatedAt          time.Time `json:"updated_at"`
}

// AuditExportJob tracks compliance audit exports with integrity digest.
type AuditExportJob struct {
	ID           string     `json:"id"`
	OrgID        string     `json:"org_id"`
	Format       string     `json:"format"` // json | csv | cef
	FilterJSON   string     `json:"filter_json"`
	Status       string     `json:"status"`
	RecordCount  int        `json:"record_count"`
	DigestSHA256 string     `json:"digest_sha256"`
	PayloadText  string     `json:"payload_text,omitempty"`
	CreatedBy    string     `json:"created_by"`
	CreatedAt    time.Time  `json:"created_at"`
	CompletedAt  *time.Time `json:"completed_at,omitempty"`
}

// AuditFilter narrows audit and security-event queries.
type AuditFilter struct {
	EventType string
	Outcome   string
	ActorID   string
	Since     *time.Time
	Until     *time.Time
	Limit     int
	Offset    int
}

// IdentityComplianceRepository persists Phase 12 enterprise identity, encryption, SIEM, and compliance records.
type IdentityComplianceRepository interface {
	// SSO
	CreateSSOProvider(ctx context.Context, p SSOProvider) (SSOProvider, error)
	UpdateSSOProvider(ctx context.Context, p SSOProvider) (SSOProvider, error)
	GetSSOProvider(ctx context.Context, orgID, providerID string) (SSOProvider, error)
	GetSSOProviderByID(ctx context.Context, providerID string) (SSOProvider, error)
	ListSSOProviders(ctx context.Context, orgID string) ([]SSOProvider, error)
	DeleteSSOProvider(ctx context.Context, orgID, providerID string) error
	UpdateSSOHealth(ctx context.Context, providerID, status, lastErr string) error
	SaveSSOAuthState(ctx context.Context, s SSOAuthState) error
	ConsumeSSOAuthState(ctx context.Context, stateHash string) (SSOAuthState, error)
	UpsertSSOIdentity(ctx context.Context, ident SSOIdentity) (SSOIdentity, error)
	GetSSOIdentity(ctx context.Context, providerID, subject string) (SSOIdentity, error)
	RecordSAMLAssertionReplay(ctx context.Context, providerID, assertionHash string, expiresAt time.Time) (bool, error)

	// SCIM
	CreateSCIMToken(ctx context.Context, tok SCIMToken) (SCIMToken, error)
	ListSCIMTokens(ctx context.Context, orgID string) ([]SCIMToken, error)
	VerifySCIMToken(ctx context.Context, tokenHash string) (SCIMToken, error)
	RevokeSCIMToken(ctx context.Context, orgID, tokenID string) error
	RotateSCIMToken(ctx context.Context, orgID, tokenID, newPrefix, newHash string) (SCIMToken, error)
	UpsertSCIMIdentity(ctx context.Context, u SCIMIdentity) (SCIMIdentity, error)
	GetSCIMIdentity(ctx context.Context, orgID, id string) (SCIMIdentity, error)
	GetSCIMIdentityByExternalOrName(ctx context.Context, orgID, externalID, userName string) (SCIMIdentity, error)
	ListSCIMIdentities(ctx context.Context, orgID, filterUserName, filterExternalID string, opts ListOptions) (Page[SCIMIdentity], error)
	UpsertSCIMGroup(ctx context.Context, g SCIMGroup) (SCIMGroup, error)
	GetSCIMGroup(ctx context.Context, orgID, id string) (SCIMGroup, error)
	ListSCIMGroups(ctx context.Context, orgID string, opts ListOptions) (Page[SCIMGroup], error)
	DeleteSCIMGroup(ctx context.Context, orgID, id string) error

	// Email / SMTP
	UpsertEmailConfiguration(ctx context.Context, cfg EmailConfiguration) (EmailConfiguration, error)
	GetEmailConfiguration(ctx context.Context, orgID string) (EmailConfiguration, error)
	UpdateEmailStatus(ctx context.Context, orgID, status, lastErr string) error
	CreateEmailDelivery(ctx context.Context, d EmailDelivery) (EmailDelivery, error)
	UpdateEmailDelivery(ctx context.Context, id, status string, attempts int, lastErr string) error
	ListEmailDeliveries(ctx context.Context, orgID string, limit int) ([]EmailDelivery, error)

	// KMS & Encryption Keys
	UpsertKMSConfiguration(ctx context.Context, cfg KMSConfiguration) (KMSConfiguration, error)
	GetKMSConfiguration(ctx context.Context, orgID string) (KMSConfiguration, error)
	UpsertEncryptionKey(ctx context.Context, k EncryptionKey) (EncryptionKey, error)
	ListEncryptionKeys(ctx context.Context, orgID string) ([]EncryptionKey, error)
	GetEncryptionKey(ctx context.Context, orgID, keyID string) (EncryptionKey, error)
	MarkEncryptionKeyState(ctx context.Context, orgID, keyID, state string) error
	DeleteEncryptionKey(ctx context.Context, orgID, keyID string) error
	CreateRotationJob(ctx context.Context, job EncryptionRotationJob) (EncryptionRotationJob, error)
	UpdateRotationJob(ctx context.Context, job EncryptionRotationJob) error
	ListRotationJobs(ctx context.Context, orgID string, limit int) ([]EncryptionRotationJob, error)

	// SIEM & Compliance
	CreateSIEMDestination(ctx context.Context, d SIEMDestination) (SIEMDestination, error)
	UpdateSIEMDestination(ctx context.Context, d SIEMDestination) (SIEMDestination, error)
	GetSIEMDestination(ctx context.Context, orgID, destID string) (SIEMDestination, error)
	ListSIEMDestinations(ctx context.Context, orgID string) ([]SIEMDestination, error)
	DeleteSIEMDestination(ctx context.Context, orgID, destID string) error
	RecordSIEMDelivery(ctx context.Context, del SIEMDelivery) error
	ListSIEMDeliveries(ctx context.Context, orgID, destID string, limit int) ([]SIEMDelivery, error)

	QueryAuditEventsFiltered(ctx context.Context, orgID string, f AuditFilter) (Page[AuditEvent], error)
	ListAuditChainRecords(ctx context.Context, orgID string, limit int) ([]AuditChainRecord, error)
	UpsertAuditRetentionPolicy(ctx context.Context, p AuditRetentionPolicy) (AuditRetentionPolicy, error)
	GetAuditRetentionPolicy(ctx context.Context, orgID string) (AuditRetentionPolicy, error)
	PurgeAuditBefore(ctx context.Context, orgID string, cutoff time.Time) (int64, error)
	CreateAuditExportJob(ctx context.Context, job AuditExportJob) (AuditExportJob, error)
	GetAuditExportJob(ctx context.Context, orgID, jobID string) (AuditExportJob, error)
	ListAuditExportJobs(ctx context.Context, orgID string, limit int) ([]AuditExportJob, error)

	// Cross-cutting user lookup & deactivation helpers for SSO/SCIM
	ProvisionOrLinkSSOUser(ctx context.Context, orgID, email, name, roleName string, allowAccountLinking, autoProvision bool) (AuthUser, OrgMembership, error)
	SetUserStatusInOrg(ctx context.Context, orgID, userID string, active bool) error
	SetEmailVerified(ctx context.Context, userID string) error
}
