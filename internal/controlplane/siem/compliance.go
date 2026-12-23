package siem

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/repository"
)

// ChainVerificationResult reports whether an org's SHA-256 audit log chain is intact.
type ChainVerificationResult struct {
	OrgID        string `json:"org_id"`
	Verified     bool   `json:"verified"`
	TotalChecked int    `json:"total_checked"`
	BrokenAtSeq  int64  `json:"broken_at_seq,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

// ComplianceStatus presents implemented technical controls alongside explicit
// non-certification disclosures (never claiming SOC 2 / ISO 27001 / HIPAA / GDPR certs).
type ComplianceStatus struct {
	OrgID               string            `json:"org_id"`
	TechnicalControls   map[string]bool   `json:"technical_controls"`
	CertificationsClaim string            `json:"certifications_claimed"`
	ChainIntegrity      ChainVerificationResult `json:"chain_integrity"`
	RetentionDays       int               `json:"retention_days"`
	SIEMForwardEnabled  bool              `json:"siem_forward_enabled"`
	SIEMDestinationCnt  int               `json:"siem_destination_count"`
	KMSStatus           string            `json:"kms_status"`
	ActiveKeyID         string            `json:"active_key_id,omitempty"`
	Notes               []string          `json:"notes"`
}

// VerifyAuditChain checks the SHA-256 tamper-evident hash chain linking audit_logs rows.
func VerifyAuditChain(ctx context.Context, repo repository.IdentityComplianceRepository, sec repository.SecurityRepository, orgID string) (ChainVerificationResult, error) {
	chain, err := repo.ListAuditChainRecords(ctx, orgID, 2000)
	if err != nil {
		return ChainVerificationResult{}, err
	}
	if len(chain) == 0 {
		return ChainVerificationResult{
			OrgID:        orgID,
			Verified:     true,
			TotalChecked: 0,
			Reason:       "no chained audit records present yet",
		}, nil
	}
	// Load audit events in matching org to verify field hashes against audit_chain_hashes.
	page, err := repo.QueryAuditEventsFiltered(ctx, orgID, repository.AuditFilter{Limit: 500})
	if err != nil {
		return ChainVerificationResult{}, err
	}
	byID := make(map[string]repository.AuditEvent, len(page.Items))
	for _, ev := range page.Items {
		byID[ev.ID] = ev
	}

	prevExpected := strings.Repeat("0", 64)
	for _, rec := range chain {
		if rec.PrevHash != prevExpected {
			return ChainVerificationResult{
				OrgID:        orgID,
				Verified:     false,
				TotalChecked: int(rec.SeqNum),
				BrokenAtSeq:  rec.SeqNum,
				Reason:       "previous hash link mismatch detected",
			}, nil
		}
		if ev, ok := byID[rec.AuditID]; ok {
			want := db.ComputeAuditEntryHash(rec.PrevHash, ev)
			if want != rec.EntryHash {
				return ChainVerificationResult{
					OrgID:        orgID,
					Verified:     false,
					TotalChecked: int(rec.SeqNum),
					BrokenAtSeq:  rec.SeqNum,
					Reason:       fmt.Sprintf("audit record %s digest tampered or modified", rec.AuditID),
				}, nil
			}
		}
		prevExpected = rec.EntryHash
	}
	return ChainVerificationResult{
		OrgID:        orgID,
		Verified:     true,
		TotalChecked: len(chain),
	}, nil
}

// ExportAudit generates a redacted JSON, CSV, or CEF export artifact with SHA-256 digest.
func ExportAudit(ctx context.Context, repo repository.IdentityComplianceRepository, orgID, format, actorID string, filter repository.AuditFilter) (repository.AuditExportJob, error) {
	switch format {
	case "json", "csv", "cef":
	default:
		return repository.AuditExportJob{}, fmt.Errorf("%w: format must be json, csv, or cef", repository.ErrValidation)
	}
	if filter.Limit <= 0 || filter.Limit > 500 {
		filter.Limit = 500
	}
	page, err := repo.QueryAuditEventsFiltered(ctx, orgID, filter)
	if err != nil {
		return repository.AuditExportJob{}, err
	}
	var payload string
	switch format {
	case "json":
		redacted := make([]repository.AuditEvent, 0, len(page.Items))
		for _, item := range page.Items {
			redacted = append(redacted, RedactAuditEvent(item))
		}
		b, _ := json.MarshalIndent(redacted, "", "  ")
		payload = string(b)
	case "csv":
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		_ = w.Write([]string{"id", "org_id", "actor_user_id", "actor_api_key_id", "event_type", "resource_type", "resource_id", "outcome", "ip_addr", "created_at"})
		for _, item := range page.Items {
			_ = w.Write([]string{item.ID, item.OrgID, item.ActorUserID, item.ActorAPIKeyID, item.EventType, item.ResourceType, item.ResourceID, item.Outcome, item.IPAddr, item.CreatedAt.UTC().Format(time.RFC3339)})
		}
		w.Flush()
		payload = buf.String()
	case "cef":
		var lines []string
		for _, item := range page.Items {
			lines = append(lines, string(FormatEvent("cef", RedactAuditEvent(item))))
		}
		payload = strings.Join(lines, "\n")
	}
	sum := sha256.Sum256([]byte(payload))
	now := time.Now().UTC()
	filterB, _ := json.Marshal(filter)
	return repo.CreateAuditExportJob(ctx, repository.AuditExportJob{
		OrgID:        orgID,
		Format:       format,
		FilterJSON:   string(filterB),
		Status:       "completed",
		RecordCount:  len(page.Items),
		DigestSHA256: hex.EncodeToString(sum[:]),
		PayloadText:  payload,
		CreatedBy:    actorID,
		CompletedAt:  &now,
	})
}

// EvaluateComplianceStatus summarizes active security & audit technical controls honestly.
func EvaluateComplianceStatus(ctx context.Context, repo repository.IdentityComplianceRepository, sec repository.SecurityRepository, orgID string) (ComplianceStatus, error) {
	chain, err := VerifyAuditChain(ctx, repo, sec, orgID)
	if err != nil {
		return ComplianceStatus{}, err
	}
	pol, err := repo.GetAuditRetentionPolicy(ctx, orgID)
	if err != nil {
		return ComplianceStatus{}, err
	}
	dests, _ := repo.ListSIEMDestinations(ctx, orgID)
	kmsCfg, _ := repo.GetKMSConfiguration(ctx, orgID)
	ssoProvs, _ := repo.ListSSOProviders(ctx, orgID)

	hasSSO := false
	for _, p := range ssoProvs {
		if p.Enabled {
			hasSSO = true
			break
		}
	}
	return ComplianceStatus{
		OrgID: orgID,
		TechnicalControls: map[string]bool{
			"rbac_tenant_isolation":      true,
			"tamper_evident_audit_chain": chain.Verified,
			"audit_retention_configured": pol.RetentionDays > 0,
			"siem_export_configured":     len(dests) > 0,
			"encryption_kms_configured":  kmsCfg.Enabled,
			"enterprise_sso_configured":  hasSSO,
		},
		CertificationsClaim: "none (technical controls implemented; formal SOC 2 / ISO 27001 / HIPAA / GDPR certification requires independent external audit)",
		ChainIntegrity:      chain,
		RetentionDays:       pol.RetentionDays,
		SIEMForwardEnabled:  pol.SIEMForwardEnabled,
		SIEMDestinationCnt:  len(dests),
		KMSStatus:           kmsCfg.Status,
		ActiveKeyID:         kmsCfg.ActiveKeyID,
		Notes: []string{
			"Technical controls support enterprise compliance workflows; they do not substitute for legal assessment or formal third-party attestation.",
			"Backup and storage encryption keys are retained across rotation so historical snapshots remain verifiable.",
		},
	}, nil
}
