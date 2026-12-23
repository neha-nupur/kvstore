package kms

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	ProviderLocalDev = "local_dev"
	ProviderEnv      = "env"
	ProviderAWSKMS   = "aws_kms"
	ProviderAzureKV  = "azure_key_vault"
	ProviderGCPKMS   = "gcp_kms"
)

// ProviderStatus reports honest readiness metadata for one KMS backend.
type ProviderStatus struct {
	Kind      string `json:"kind"`
	Available bool   `json:"available"`
	Reason    string `json:"reason"`
}

// LocalAESKEKProvider implements KEK wrapping via a validated 32-byte key.
// Used for "local_dev" (explicit development key) and "env" (KVCONTROL_KMS_MASTER_KEY).
type LocalAESKEKProvider struct {
	kind   string
	kek    [32]byte
	reason string
}

// NewLocalDevProvider builds a deterministic or explicit development KEK provider.
// Never call without a persisted master key in production environments.
func NewLocalDevProvider(devMasterKey string) *LocalAESKEKProvider {
	var raw []byte
	if strings.TrimSpace(devMasterKey) != "" {
		raw = []byte(devMasterKey)
	} else if env := strings.TrimSpace(os.Getenv("KVCONTROL_KMS_DEV_KEY")); env != "" {
		raw = []byte(env)
	} else {
		raw = make([]byte, 32)
		_, _ = io.ReadFull(rand.Reader, raw)
	}
	return &LocalAESKEKProvider{
		kind:   ProviderLocalDev,
		kek:    DeriveKEK(raw),
		reason: "local development AES-256 KEK active (not suitable for production KMS hardware isolation)",
	}
}

// NewEnvProvider loads KVCONTROL_KMS_MASTER_KEY (hex 64 chars or base64 32 bytes).
func NewEnvProvider(rawConfig string) (*LocalAESKEKProvider, error) {
	val := strings.TrimSpace(rawConfig)
	if val == "" {
		val = strings.TrimSpace(os.Getenv("KVCONTROL_KMS_MASTER_KEY"))
	}
	if val == "" {
		return nil, fmt.Errorf("%w: KVCONTROL_KMS_MASTER_KEY is not set", ErrProviderUnavailable)
	}
	var decoded []byte
	if b, err := hex.DecodeString(val); err == nil && len(b) == 32 {
		decoded = b
	} else if b, err := base64.StdEncoding.DecodeString(val); err == nil && len(b) == 32 {
		decoded = b
	} else if len(val) >= 32 {
		decoded = []byte(val)
	} else {
		return nil, fmt.Errorf("%w: KVCONTROL_KMS_MASTER_KEY must be >=32 bytes (or 32-byte hex/base64)", ErrProviderUnavailable)
	}
	return &LocalAESKEKProvider{
		kind:   ProviderEnv,
		kek:    DeriveKEK(decoded),
		reason: "environment-configured AES-256 KEK active",
	}, nil
}

func (p *LocalAESKEKProvider) Kind() string { return p.kind }
func (p *LocalAESKEKProvider) Available() (bool, string) {
	return true, p.reason
}
func (p *LocalAESKEKProvider) WrapDEK(keyID string, dek []byte) (string, error) {
	return WrapWithKEK(p.kek, keyID, dek)
}
func (p *LocalAESKEKProvider) UnwrapDEK(keyID string, wrapped string) ([]byte, error) {
	return UnwrapWithKEK(p.kek, keyID, wrapped)
}

// CloudKMSStubProvider represents cloud KMS providers (AWS KMS, Azure Key Vault,
// GCP KMS) without external cloud SDKs bundled into the binary: it strictly
// verifies configuration presence and NEVER simulates successful cloud encryption.
type CloudKMSStubProvider struct {
	kind   string
	reason string
}

func NewCloudProvider(kind, region, endpoint, keyRef string) *CloudKMSStubProvider {
	switch kind {
	case ProviderAWSKMS:
		if os.Getenv("AWS_ACCESS_KEY_ID") == "" && os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE") == "" {
			return &CloudKMSStubProvider{kind: kind, reason: "AWS KMS credentials (AWS_ACCESS_KEY_ID / IRSA) not configured; AWS SDK KMS transport requires external KMS proxy or SDK build"}
		}
		return &CloudKMSStubProvider{kind: kind, reason: fmt.Sprintf("AWS KMS reference %q in %q requires live AWS KMS SigV4 transport (unavailable offline)", keyRef, region)}
	case ProviderAzureKV:
		if os.Getenv("AZURE_CLIENT_ID") == "" || os.Getenv("AZURE_TENANT_ID") == "" {
			return &CloudKMSStubProvider{kind: kind, reason: "Azure Key Vault service principal env (AZURE_TENANT_ID / AZURE_CLIENT_ID) not configured"}
		}
		return &CloudKMSStubProvider{kind: kind, reason: fmt.Sprintf("Azure Key Vault endpoint %q requires live Azure AD token & Key Vault transport (unavailable offline)", endpoint)}
	case ProviderGCPKMS:
		if os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") == "" {
			return &CloudKMSStubProvider{kind: kind, reason: "GCP Cloud KMS credentials (GOOGLE_APPLICATION_CREDENTIALS) not configured"}
		}
		return &CloudKMSStubProvider{kind: kind, reason: fmt.Sprintf("GCP KMS key %q requires live Cloud KMS gRPC/REST transport (unavailable offline)", keyRef)}
	default:
		return &CloudKMSStubProvider{kind: kind, reason: "unknown KMS provider"}
	}
}

func (c *CloudKMSStubProvider) Kind() string { return c.kind }
func (c *CloudKMSStubProvider) Available() (bool, string) {
	return false, c.reason
}
func (c *CloudKMSStubProvider) WrapDEK(string, []byte) (string, error) {
	return "", fmt.Errorf("%w: %s", ErrProviderUnavailable, c.reason)
}
func (c *CloudKMSStubProvider) UnwrapDEK(string, string) ([]byte, error) {
	return nil, fmt.Errorf("%w: %s", ErrProviderUnavailable, c.reason)
}

// InspectProviders reports real availability of all 5 supported KMS provider kinds.
func InspectProviders() []ProviderStatus {
	statuses := make([]ProviderStatus, 0, 5)
	local := NewLocalDevProvider("")
	ok, reason := local.Available()
	statuses = append(statuses, ProviderStatus{Kind: ProviderLocalDev, Available: ok, Reason: reason})

	if envP, err := NewEnvProvider(""); err != nil {
		statuses = append(statuses, ProviderStatus{Kind: ProviderEnv, Available: false, Reason: err.Error()})
	} else {
		eOK, eReason := envP.Available()
		statuses = append(statuses, ProviderStatus{Kind: ProviderEnv, Available: eOK, Reason: eReason})
	}

	for _, kind := range []string{ProviderAWSKMS, ProviderAzureKV, ProviderGCPKMS} {
		cp := NewCloudProvider(kind, "", "", "")
		cOK, cReason := cp.Available()
		statuses = append(statuses, ProviderStatus{Kind: kind, Available: cOK, Reason: cReason})
	}
	return statuses
}
