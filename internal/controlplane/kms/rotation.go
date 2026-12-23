package kms

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"kvstore/internal/backup"
	"kvstore/internal/controlplane/repository"
)

// Service orchestrates org KMS configuration, DEK wrapping, version tracking,
// and key rotation across encrypted integration credentials.
type Service struct {
	mu       sync.RWMutex
	repo     repository.IdentityComplianceRepository
	devFallback *LocalAESKEKProvider
}

// NewService constructs a KMS service backed by repo and an explicit fallback KEK
// derived from mfa/controlplane key material when configured in dev mode.
func NewService(repo repository.IdentityComplianceRepository, devMaster string) *Service {
	return &Service{
		repo:        repo,
		devFallback: NewLocalDevProvider(devMaster),
	}
}

// BackupProvider returns a backup.KeyProvider bound to orgID.
func (s *Service) BackupProvider(orgID string) backup.KeyProvider {
	return &BackupKeyAdapter{svc: s, orgID: orgID}
}

// ResolveProvider selects and validates the configured KMS backend for an org.
func (s *Service) ResolveProvider(cfg repository.KMSConfiguration) (KeyManagementProvider, error) {
	switch cfg.ProviderKind {
	case "", ProviderLocalDev:
		return s.devFallback, nil
	case ProviderEnv:
		return NewEnvProvider("")
	case ProviderAWSKMS, ProviderAzureKV, ProviderGCPKMS:
		cp := NewCloudProvider(cfg.ProviderKind, cfg.Region, cfg.Endpoint, cfg.KeyARNOrID)
		_, reason := cp.Available()
		return cp, fmt.Errorf("%w: %s", ErrProviderUnavailable, reason)
	default:
		return nil, fmt.Errorf("%w: unsupported provider %q", repository.ErrValidation, cfg.ProviderKind)
	}
}

// ConfigureOrg validates and stores an organization's KMS configuration.
func (s *Service) ConfigureOrg(ctx context.Context, cfg repository.KMSConfiguration) (repository.KMSConfiguration, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(cfg.OrgID) == "" {
		return repository.KMSConfiguration{}, fmt.Errorf("%w: org_id required", repository.ErrValidation)
	}
	prov, err := s.ResolveProvider(cfg)
	if err != nil {
		cfg.Status = "unavailable"
		cfg.LastError = err.Error()
		saved, sErr := s.repo.UpsertKMSConfiguration(ctx, cfg)
		if sErr != nil {
			return repository.KMSConfiguration{}, sErr
		}
		return saved, err
	}
	ok, reason := prov.Available()
	if !ok {
		cfg.Status = "unavailable"
		cfg.LastError = reason
	} else {
		cfg.Status = "configured"
		cfg.LastError = ""
		cfg.Enabled = true
	}
	_, err = s.repo.UpsertKMSConfiguration(ctx, cfg)
	if err != nil {
		return repository.KMSConfiguration{}, err
	}
	if ok {
		_, _, _ = s.EnsureOrgActiveKey(ctx, cfg.OrgID)
	}
	return s.repo.GetKMSConfiguration(ctx, cfg.OrgID)
}

// EnsureOrgActiveKey returns or creates the active wrapped DEK for orgID.
func (s *Service) EnsureOrgActiveKey(ctx context.Context, orgID string) (repository.EncryptionKey, []byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg, err := s.repo.GetKMSConfiguration(ctx, orgID)
	if err != nil {
		return repository.EncryptionKey{}, nil, err
	}
	prov, pErr := s.ResolveProvider(cfg)
	if pErr != nil {
		return repository.EncryptionKey{}, nil, pErr
	}
	if cfg.ActiveKeyID != "" {
		ek, err := s.repo.GetEncryptionKey(ctx, orgID, cfg.ActiveKeyID)
		if err == nil {
			dek, uErr := prov.UnwrapDEK(ek.KeyID, ek.WrappedDEK)
			if uErr != nil {
				return repository.EncryptionKey{}, nil, uErr
			}
			return ek, dek, nil
		}
	}
	dek, err := GenerateDEK()
	if err != nil {
		return repository.EncryptionKey{}, nil, err
	}
	ver := cfg.KeyVersion
	if ver <= 0 {
		ver = 1
	}
	keyID := fmt.Sprintf("dek-%s-v%d", sanitizePrefix(orgID), ver)
	wrapped, err := prov.WrapDEK(keyID, dek)
	if err != nil {
		return repository.EncryptionKey{}, nil, err
	}
	ek, err := s.repo.UpsertEncryptionKey(ctx, repository.EncryptionKey{
		OrgID:        orgID,
		KeyID:        keyID,
		Version:      ver,
		ProviderKind: prov.Kind(),
		WrappedDEK:   wrapped,
		Algorithm:    "AES-256-GCM",
		State:        "active",
		Protected:    true,
	})
	if err != nil {
		return repository.EncryptionKey{}, nil, err
	}
	cfg.ActiveKeyID = ek.KeyID
	cfg.KeyVersion = ek.Version
	cfg.ProviderKind = prov.Kind()
	cfg.Enabled = true
	cfg.Status = "configured"
	_, _ = s.repo.UpsertKMSConfiguration(ctx, cfg)
	return ek, dek, nil
}

// DecryptOrgKey unwraps a historical or active DEK version so old secrets and
// backups remain readable after rotation.
func (s *Service) DecryptOrgKey(ctx context.Context, orgID, keyID string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ek, err := s.repo.GetEncryptionKey(ctx, orgID, keyID)
	if err != nil {
		return nil, err
	}
	cfg, err := s.repo.GetKMSConfiguration(ctx, orgID)
	if err != nil {
		return nil, err
	}
	cfg.ProviderKind = ek.ProviderKind
	prov, err := s.ResolveProvider(cfg)
	if err != nil {
		return nil, err
	}
	return prov.UnwrapDEK(ek.KeyID, ek.WrappedDEK)
}

// SealOrgSecret encrypts a sensitive integration credential for orgID.
func (s *Service) SealOrgSecret(ctx context.Context, orgID, plaintext, aad string) (string, error) {
	if plaintext == "" {
		return "", nil
	}
	ek, dek, err := s.EnsureOrgActiveKey(ctx, orgID)
	if err != nil {
		return "", err
	}
	return SealEnvelope(ek.KeyID, ek.Version, dek, plaintext, aad)
}

// OpenOrgSecret decrypts an org secret using its recorded key version.
func (s *Service) OpenOrgSecret(ctx context.Context, orgID, encoded, aad string) (string, error) {
	if encoded == "" {
		return "", nil
	}
	plain, _, err := OpenEnvelope(encoded, aad, func(keyID string) ([]byte, error) {
		return s.DecryptOrgKey(ctx, orgID, keyID)
	}, true)
	return plain, err
}

// RotateOrgKey generates a new active key version, retains old keys in "retained"
// state (never deleting them), re-encrypts stored org credentials (SSO, SIEM, Email),
// and rolls back active pointer cleanly if key wrapping or persistence fails.
func (s *Service) RotateOrgKey(ctx context.Context, orgID, actorUserID, scope string) (repository.EncryptionRotationJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.TrimSpace(scope) == "" {
		scope = "all"
	}
	prevKey, _, err := s.EnsureOrgActiveKey(ctx, orgID)
	if err != nil {
		return repository.EncryptionRotationJob{}, err
	}
	cfg, err := s.repo.GetKMSConfiguration(ctx, orgID)
	if err != nil {
		return repository.EncryptionRotationJob{}, err
	}
	prov, err := s.ResolveProvider(cfg)
	if err != nil {
		return repository.EncryptionRotationJob{}, err
	}

	nextVer := prevKey.Version + 1
	newKeyID := fmt.Sprintf("dek-%s-v%d", sanitizePrefix(orgID), nextVer)
	newDEK, err := GenerateDEK()
	if err != nil {
		return repository.EncryptionRotationJob{}, err
	}
	wrapped, err := prov.WrapDEK(newKeyID, newDEK)
	if err != nil {
		return repository.EncryptionRotationJob{}, err
	}
	newKey, err := s.repo.UpsertEncryptionKey(ctx, repository.EncryptionKey{
		OrgID:        orgID,
		KeyID:        newKeyID,
		Version:      nextVer,
		ProviderKind: prov.Kind(),
		WrappedDEK:   wrapped,
		Algorithm:    "AES-256-GCM",
		State:        "rotating",
		Protected:    true,
	})
	if err != nil {
		return repository.EncryptionRotationJob{}, err
	}

	job, err := s.repo.CreateRotationJob(ctx, repository.EncryptionRotationJob{
		OrgID:       orgID,
		FromKeyID:   prevKey.KeyID,
		ToKeyID:     newKey.KeyID,
		TargetScope: scope,
		Status:      "running",
		StartedBy:   actorUserID,
	})
	if err != nil {
		return repository.EncryptionRotationJob{}, err
	}

	// Re-encrypt org integration secrets (SSO client/SP secrets, SMTP password, SIEM auth headers).
	total := 0
	processed := 0
	var rotErr error

	providers, err := s.repo.ListSSOProviders(ctx, orgID)
	if err != nil {
		rotErr = err
	} else {
		for _, p := range providers {
			if p.ClientSecretEnc == "" && p.SAMLSPKeyEnc == "" {
				continue
			}
			total++
			changed := false
			if p.ClientSecretEnc != "" {
				plain, oErr := s.OpenOrgSecret(ctx, orgID, p.ClientSecretEnc, "sso:"+p.ID)
				if oErr != nil {
					rotErr = oErr
					break
				}
				sealed, sErr := SealEnvelope(newKey.KeyID, newKey.Version, newDEK, plain, "sso:"+p.ID)
				if sErr != nil {
					rotErr = sErr
					break
				}
				p.ClientSecretEnc = sealed
				changed = true
			}
			if p.SAMLSPKeyEnc != "" {
				plain, oErr := s.OpenOrgSecret(ctx, orgID, p.SAMLSPKeyEnc, "saml_sp:"+p.ID)
				if oErr != nil {
					rotErr = oErr
					break
				}
				sealed, sErr := SealEnvelope(newKey.KeyID, newKey.Version, newDEK, plain, "saml_sp:"+p.ID)
				if sErr != nil {
					rotErr = sErr
					break
				}
				p.SAMLSPKeyEnc = sealed
				changed = true
			}
			if changed {
				if _, uErr := s.repo.UpdateSSOProvider(ctx, p); uErr != nil {
					rotErr = uErr
					break
				}
			}
			processed++
		}
	}

	if rotErr == nil {
		emCfg, eErr := s.repo.GetEmailConfiguration(ctx, orgID)
		if eErr == nil && emCfg.PasswordEnc != "" {
			total++
			plain, oErr := s.OpenOrgSecret(ctx, orgID, emCfg.PasswordEnc, "smtp:"+orgID)
			if oErr != nil {
				rotErr = oErr
			} else {
				sealed, sErr := SealEnvelope(newKey.KeyID, newKey.Version, newDEK, plain, "smtp:"+orgID)
				if sErr != nil {
					rotErr = sErr
				} else {
					emCfg.PasswordEnc = sealed
					if _, uErr := s.repo.UpsertEmailConfiguration(ctx, emCfg); uErr != nil {
						rotErr = uErr
					} else {
						processed++
					}
				}
			}
		}
	}

	if rotErr == nil {
		dests, dErr := s.repo.ListSIEMDestinations(ctx, orgID)
		if dErr == nil {
			for _, d := range dests {
				if d.AuthHeaderEnc == "" {
					continue
				}
				total++
				plain, oErr := s.OpenOrgSecret(ctx, orgID, d.AuthHeaderEnc, "siem:"+d.ID)
				if oErr != nil {
					rotErr = oErr
					break
				}
				sealed, sErr := SealEnvelope(newKey.KeyID, newKey.Version, newDEK, plain, "siem:"+d.ID)
				if sErr != nil {
					rotErr = sErr
					break
				}
				d.AuthHeaderEnc = sealed
				if _, uErr := s.repo.UpdateSIEMDestination(ctx, d); uErr != nil {
					rotErr = uErr
					break
				}
				processed++
			}
		}
	}

	now := time.Now().UTC()
	job.TotalItems = total
	job.ProcessedItems = processed
	job.CompletedAt = &now
	if rotErr != nil {
		// Safe rollback: keep previous key active, mark new key retired so no active writes break.
		_ = s.repo.MarkEncryptionKeyState(ctx, orgID, newKey.KeyID, "retired")
		job.Status = "rolled_back"
		job.LastError = rotErr.Error()
		_ = s.repo.UpdateRotationJob(ctx, job)
		return job, rotErr
	}

	_ = s.repo.MarkEncryptionKeyState(ctx, orgID, prevKey.KeyID, "retained")
	_ = s.repo.MarkEncryptionKeyState(ctx, orgID, newKey.KeyID, "active")
	cfg.ActiveKeyID = newKey.KeyID
	cfg.KeyVersion = newKey.Version
	cfg.LastRotatedAt = &now
	cfg.Status = "configured"
	_, _ = s.repo.UpsertKMSConfiguration(ctx, cfg)
	job.Status = "completed"
	_ = s.repo.UpdateRotationJob(ctx, job)
	return job, nil
}

func sanitizePrefix(s string) string {
	s = strings.TrimPrefix(s, "org_")
	if len(s) > 8 {
		return s[:8]
	}
	if s == "" {
		return "sys"
	}
	return s
}

// ValidateRotationError helper classifies unavailable KMS errors cleanly.
func IsUnavailable(err error) bool {
	return errors.Is(err, ErrProviderUnavailable)
}
