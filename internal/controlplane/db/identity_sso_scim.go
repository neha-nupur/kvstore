package db

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
)

var _ repository.IdentityComplianceRepository = (*DB)(nil)

func newEntID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b[:]))
}

func scanSSOProvider(row interface{ Scan(...any) error }) (repository.SSOProvider, error) {
	var p repository.SSOProvider
	var en, insec, autoProv, link int
	var lastChecked sql.NullTime
	err := row.Scan(
		&p.ID, &p.OrgID, &p.Name, &p.Protocol, &p.ProviderType,
		&en, &insec, &p.IssuerURL, &p.ClientID, &p.ClientSecretEnc,
		&p.DiscoveryURL, &p.AuthorizationEndpoint, &p.TokenEndpoint, &p.UserinfoEndpoint, &p.JWKSURI, &p.Scopes,
		&p.SAMLIdPEntityID, &p.SAMLSSOURL, &p.SAMLSLOURL, &p.SAMLIdPCertPEM, &p.SAMLIdPPrevCertPEM,
		&p.SAMLSPCertPEM, &p.SAMLSPKeyEnc, &p.SAMLMetadataXML,
		&p.AttributeMappingJSON, &p.DefaultRole, &autoProv, &link,
		&p.HealthStatus, &p.LastError, &lastChecked, &p.CreatedBy, &p.CreatedAt, &p.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.SSOProvider{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.SSOProvider{}, err
	}
	p.Enabled = en != 0
	p.AllowInsecureLocal = insec != 0
	p.AutoProvision = autoProv != 0
	p.AllowAccountLinking = link != 0
	p.HasClientSecret = p.ClientSecretEnc != ""
	if lastChecked.Valid {
		t := lastChecked.Time
		p.LastCheckedAt = &t
	}
	return p, nil
}

const ssoSelectCols = `id, org_id, name, protocol, provider_type,
	CASE WHEN enabled THEN 1 ELSE 0 END,
	CASE WHEN allow_insecure_local THEN 1 ELSE 0 END,
	issuer_url, client_id, client_secret_enc,
	discovery_url, authorization_endpoint, token_endpoint, userinfo_endpoint, jwks_uri, scopes,
	saml_idp_entity_id, saml_sso_url, saml_slo_url, saml_idp_cert_pem, saml_idp_prev_cert_pem,
	saml_sp_cert_pem, saml_sp_key_enc, saml_metadata_xml,
	attribute_mapping_json, default_role,
	CASE WHEN auto_provision THEN 1 ELSE 0 END,
	CASE WHEN allow_account_linking THEN 1 ELSE 0 END,
	health_status, last_error, last_checked_at, created_by, created_at, updated_at`

func (d *DB) CreateSSOProvider(ctx context.Context, p repository.SSOProvider) (repository.SSOProvider, error) {
	if strings.TrimSpace(p.OrgID) == "" || strings.TrimSpace(p.Name) == "" {
		return repository.SSOProvider{}, fmt.Errorf("%w: org_id and name are required", repository.ErrValidation)
	}
	if p.Protocol != "oidc" && p.Protocol != "saml" {
		return repository.SSOProvider{}, fmt.Errorf("%w: protocol must be oidc or saml", repository.ErrValidation)
	}
	if strings.TrimSpace(p.DefaultRole) == "" {
		p.DefaultRole = rbac.RoleReadOnly
	}
	if !rbac.IsValidRole(p.DefaultRole) || p.DefaultRole == rbac.RoleOrgOwner || p.DefaultRole == rbac.RoleSecurityAdmin {
		return repository.SSOProvider{}, fmt.Errorf("%w: invalid default_role %q (cannot default to privileged admin role)", repository.ErrValidation, p.DefaultRole)
	}
	if p.ID == "" {
		p.ID = newEntID("sso")
	}
	if p.Scopes == "" {
		p.Scopes = "openid profile email"
	}
	if p.AttributeMappingJSON == "" {
		p.AttributeMappingJSON = "{}"
	}
	if p.HealthStatus == "" {
		p.HealthStatus = "configured"
	}
	now := time.Now().UTC()
	p.CreatedAt = now
	p.UpdatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO sso_providers (
			id, org_id, name, protocol, provider_type, enabled, allow_insecure_local,
			issuer_url, client_id, client_secret_enc, discovery_url, authorization_endpoint,
			token_endpoint, userinfo_endpoint, jwks_uri, scopes,
			saml_idp_entity_id, saml_sso_url, saml_slo_url, saml_idp_cert_pem, saml_idp_prev_cert_pem,
			saml_sp_cert_pem, saml_sp_key_enc, saml_metadata_xml,
			attribute_mapping_json, default_role, auto_provision, allow_account_linking,
			health_status, last_error, created_by, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		p.ID, p.OrgID, strings.TrimSpace(p.Name), p.Protocol, p.ProviderType, p.Enabled, p.AllowInsecureLocal,
		p.IssuerURL, p.ClientID, p.ClientSecretEnc, p.DiscoveryURL, p.AuthorizationEndpoint,
		p.TokenEndpoint, p.UserinfoEndpoint, p.JWKSURI, p.Scopes,
		p.SAMLIdPEntityID, p.SAMLSSOURL, p.SAMLSLOURL, p.SAMLIdPCertPEM, p.SAMLIdPPrevCertPEM,
		p.SAMLSPCertPEM, p.SAMLSPKeyEnc, p.SAMLMetadataXML,
		p.AttributeMappingJSON, p.DefaultRole, p.AutoProvision, p.AllowAccountLinking,
		p.HealthStatus, p.LastError, p.CreatedBy, now, now,
	)
	if err != nil {
		return repository.SSOProvider{}, err
	}
	return d.GetSSOProvider(ctx, p.OrgID, p.ID)
}

func (d *DB) UpdateSSOProvider(ctx context.Context, p repository.SSOProvider) (repository.SSOProvider, error) {
	if !rbac.IsValidRole(p.DefaultRole) || p.DefaultRole == rbac.RoleOrgOwner || p.DefaultRole == rbac.RoleSecurityAdmin {
		return repository.SSOProvider{}, fmt.Errorf("%w: invalid default_role", repository.ErrValidation)
	}
	now := time.Now().UTC()
	res, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE sso_providers SET
			name = ?, enabled = ?, allow_insecure_local = ?,
			issuer_url = ?, client_id = ?, client_secret_enc = ?, discovery_url = ?,
			authorization_endpoint = ?, token_endpoint = ?, userinfo_endpoint = ?, jwks_uri = ?, scopes = ?,
			saml_idp_entity_id = ?, saml_sso_url = ?, saml_slo_url = ?, saml_idp_cert_pem = ?, saml_idp_prev_cert_pem = ?,
			saml_sp_cert_pem = ?, saml_sp_key_enc = ?, saml_metadata_xml = ?,
			attribute_mapping_json = ?, default_role = ?, auto_provision = ?, allow_account_linking = ?,
			health_status = ?, last_error = ?, updated_at = ?
		WHERE id = ? AND org_id = ?`),
		strings.TrimSpace(p.Name), p.Enabled, p.AllowInsecureLocal,
		p.IssuerURL, p.ClientID, p.ClientSecretEnc, p.DiscoveryURL,
		p.AuthorizationEndpoint, p.TokenEndpoint, p.UserinfoEndpoint, p.JWKSURI, p.Scopes,
		p.SAMLIdPEntityID, p.SAMLSSOURL, p.SAMLSLOURL, p.SAMLIdPCertPEM, p.SAMLIdPPrevCertPEM,
		p.SAMLSPCertPEM, p.SAMLSPKeyEnc, p.SAMLMetadataXML,
		p.AttributeMappingJSON, p.DefaultRole, p.AutoProvision, p.AllowAccountLinking,
		p.HealthStatus, p.LastError, now, p.ID, p.OrgID,
	)
	if err != nil {
		return repository.SSOProvider{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.SSOProvider{}, repository.ErrNotFound
	}
	return d.GetSSOProvider(ctx, p.OrgID, p.ID)
}

func (d *DB) GetSSOProvider(ctx context.Context, orgID, providerID string) (repository.SSOProvider, error) {
	return scanSSOProvider(d.SQL.QueryRowContext(ctx, d.q(`SELECT `+ssoSelectCols+` FROM sso_providers WHERE id = ? AND org_id = ?`), providerID, orgID))
}

func (d *DB) GetSSOProviderByID(ctx context.Context, providerID string) (repository.SSOProvider, error) {
	return scanSSOProvider(d.SQL.QueryRowContext(ctx, d.q(`SELECT `+ssoSelectCols+` FROM sso_providers WHERE id = ?`), providerID))
}

func (d *DB) ListSSOProviders(ctx context.Context, orgID string) ([]repository.SSOProvider, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`SELECT `+ssoSelectCols+` FROM sso_providers WHERE org_id = ? ORDER BY created_at DESC`), orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.SSOProvider
	for rows.Next() {
		p, err := scanSSOProvider(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (d *DB) DeleteSSOProvider(ctx context.Context, orgID, providerID string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM sso_providers WHERE id = ? AND org_id = ?`), providerID, orgID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) UpdateSSOHealth(ctx context.Context, providerID, status, lastErr string) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`UPDATE sso_providers SET health_status = ?, last_error = ?, last_checked_at = ?, updated_at = ? WHERE id = ?`),
		status, lastErr, now, now, providerID)
	return err
}

func (d *DB) SaveSSOAuthState(ctx context.Context, s repository.SSOAuthState) error {
	if s.ID == "" {
		s.ID = newEntID("st")
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO sso_auth_states (id, provider_id, org_id, state_hash, nonce, pkce_verifier_enc, redirect_after, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		s.ID, s.ProviderID, s.OrgID, s.StateHash, s.Nonce, s.PKCEVerifierEnc, s.RedirectAfter, s.ExpiresAt, now,
	)
	return err
}

func (d *DB) ConsumeSSOAuthState(ctx context.Context, stateHash string) (repository.SSOAuthState, error) {
	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.SSOAuthState{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var s repository.SSOAuthState
	var used sql.NullTime
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT id, provider_id, org_id, state_hash, nonce, pkce_verifier_enc, redirect_after, expires_at, used_at, created_at
		FROM sso_auth_states WHERE state_hash = ?`+d.forUpdateClause()), stateHash).
		Scan(&s.ID, &s.ProviderID, &s.OrgID, &s.StateHash, &s.Nonce, &s.PKCEVerifierEnc, &s.RedirectAfter, &s.ExpiresAt, &used, &s.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) || used.Valid || time.Now().UTC().After(s.ExpiresAt) {
		return repository.SSOAuthState{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.SSOAuthState{}, err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE sso_auth_states SET used_at = ? WHERE id = ?`), now, s.ID); err != nil {
		return repository.SSOAuthState{}, err
	}
	s.UsedAt = &now
	return s, tx.Commit()
}

func (d *DB) UpsertSSOIdentity(ctx context.Context, ident repository.SSOIdentity) (repository.SSOIdentity, error) {
	if ident.ID == "" {
		ident.ID = newEntID("sid")
	}
	if ident.ExternalGroupsJSON == "" {
		ident.ExternalGroupsJSON = "[]"
	}
	now := time.Now().UTC()
	ident.UpdatedAt = now
	ident.LastLoginAt = &now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO sso_identities (id, provider_id, org_id, user_id, external_subject, external_email, external_groups_json, refresh_token_enc, last_login_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(provider_id, external_subject) DO UPDATE SET
			external_email = excluded.external_email,
			external_groups_json = excluded.external_groups_json,
			refresh_token_enc = CASE WHEN excluded.refresh_token_enc <> '' THEN excluded.refresh_token_enc ELSE sso_identities.refresh_token_enc END,
			last_login_at = excluded.last_login_at,
			updated_at = excluded.updated_at`),
		ident.ID, ident.ProviderID, ident.OrgID, ident.UserID, ident.ExternalSubject, ident.ExternalEmail, ident.ExternalGroupsJSON, ident.RefreshTokenEnc, now, now, now,
	)
	if err != nil {
		return repository.SSOIdentity{}, err
	}
	return d.GetSSOIdentity(ctx, ident.ProviderID, ident.ExternalSubject)
}

func (d *DB) GetSSOIdentity(ctx context.Context, providerID, subject string) (repository.SSOIdentity, error) {
	var ident repository.SSOIdentity
	var lastLogin sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, provider_id, org_id, user_id, external_subject, external_email, external_groups_json, refresh_token_enc, last_login_at, created_at, updated_at
		FROM sso_identities WHERE provider_id = ? AND external_subject = ?`), providerID, subject).
		Scan(&ident.ID, &ident.ProviderID, &ident.OrgID, &ident.UserID, &ident.ExternalSubject, &ident.ExternalEmail, &ident.ExternalGroupsJSON, &ident.RefreshTokenEnc, &lastLogin, &ident.CreatedAt, &ident.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.SSOIdentity{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.SSOIdentity{}, err
	}
	if lastLogin.Valid {
		t := lastLogin.Time
		ident.LastLoginAt = &t
	}
	return ident, nil
}

func (d *DB) RecordSAMLAssertionReplay(ctx context.Context, providerID, assertionHash string, expiresAt time.Time) (bool, error) {
	now := time.Now().UTC()
	_, _ = d.SQL.ExecContext(ctx, d.q(`DELETE FROM saml_assertion_replays WHERE expires_at < ?`), now)
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO saml_assertion_replays (id, provider_id, assertion_id_hash, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?)`), newEntID("srp"), providerID, assertionHash, expiresAt, now)
	if err != nil {
		if isUniqueErr(err) {
			return false, nil // replay detected
		}
		return false, err
	}
	return true, nil
}

// --- SCIM ---

func (d *DB) CreateSCIMToken(ctx context.Context, tok repository.SCIMToken) (repository.SCIMToken, error) {
	if strings.TrimSpace(tok.OrgID) == "" || strings.TrimSpace(tok.Name) == "" || tok.TokenHash == "" {
		return repository.SCIMToken{}, fmt.Errorf("%w: org_id, name, and token hash required", repository.ErrValidation)
	}
	if tok.DefaultRole == "" {
		tok.DefaultRole = rbac.RoleReadOnly
	}
	if !rbac.IsValidRole(tok.DefaultRole) || tok.DefaultRole == rbac.RoleOrgOwner || tok.DefaultRole == rbac.RoleSecurityAdmin {
		return repository.SCIMToken{}, fmt.Errorf("%w: invalid SCIM default_role", repository.ErrValidation)
	}
	if tok.RoleMappingJSON == "" {
		tok.RoleMappingJSON = "{}"
	}
	if tok.ID == "" {
		tok.ID = newEntID("scimtok")
	}
	now := time.Now().UTC()
	tok.CreatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO scim_tokens (id, org_id, name, token_prefix, token_hash, role_mapping_json, default_role, created_by, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		tok.ID, tok.OrgID, strings.TrimSpace(tok.Name), tok.TokenPrefix, tok.TokenHash, tok.RoleMappingJSON, tok.DefaultRole, tok.CreatedBy, tok.ExpiresAt, now,
	)
	return tok, err
}

func (d *DB) ListSCIMTokens(ctx context.Context, orgID string) ([]repository.SCIMToken, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, name, token_prefix, role_mapping_json, default_role, created_by, expires_at, revoked_at, last_used_at, created_at
		FROM scim_tokens WHERE org_id = ? ORDER BY created_at DESC`), orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.SCIMToken
	for rows.Next() {
		var t repository.SCIMToken
		var exp, rev, lu sql.NullTime
		if err := rows.Scan(&t.ID, &t.OrgID, &t.Name, &t.TokenPrefix, &t.RoleMappingJSON, &t.DefaultRole, &t.CreatedBy, &exp, &rev, &lu, &t.CreatedAt); err != nil {
			return nil, err
		}
		if exp.Valid {
			v := exp.Time
			t.ExpiresAt = &v
		}
		if rev.Valid {
			v := rev.Time
			t.RevokedAt = &v
		}
		if lu.Valid {
			v := lu.Time
			t.LastUsedAt = &v
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (d *DB) VerifySCIMToken(ctx context.Context, tokenHash string) (repository.SCIMToken, error) {
	var t repository.SCIMToken
	var exp, rev, lu sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, name, token_prefix, role_mapping_json, default_role, created_by, expires_at, revoked_at, last_used_at, created_at
		FROM scim_tokens WHERE token_hash = ?`), tokenHash).
		Scan(&t.ID, &t.OrgID, &t.Name, &t.TokenPrefix, &t.RoleMappingJSON, &t.DefaultRole, &t.CreatedBy, &exp, &rev, &lu, &t.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) || rev.Valid {
		return repository.SCIMToken{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.SCIMToken{}, err
	}
	if exp.Valid && time.Now().UTC().After(exp.Time) {
		return repository.SCIMToken{}, repository.ErrNotFound
	}
	now := time.Now().UTC()
	_, _ = d.SQL.ExecContext(ctx, d.q(`UPDATE scim_tokens SET last_used_at = ? WHERE id = ?`), now, t.ID)
	t.LastUsedAt = &now
	return t, nil
}

func (d *DB) RevokeSCIMToken(ctx context.Context, orgID, tokenID string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`UPDATE scim_tokens SET revoked_at = ? WHERE id = ? AND org_id = ? AND revoked_at IS NULL`), time.Now().UTC(), tokenID, orgID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) RotateSCIMToken(ctx context.Context, orgID, tokenID, newPrefix, newHash string) (repository.SCIMToken, error) {
	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.SCIMToken{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var old repository.SCIMToken
	var exp, rev sql.NullTime
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT id, name, role_mapping_json, default_role, created_by, expires_at, revoked_at
		FROM scim_tokens WHERE id = ? AND org_id = ?`), tokenID, orgID).
		Scan(&old.ID, &old.Name, &old.RoleMappingJSON, &old.DefaultRole, &old.CreatedBy, &exp, &rev)
	if errors.Is(err, sql.ErrNoRows) || rev.Valid {
		return repository.SCIMToken{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.SCIMToken{}, err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE scim_tokens SET revoked_at = ? WHERE id = ?`), now, tokenID); err != nil {
		return repository.SCIMToken{}, err
	}
	var expPtr *time.Time
	if exp.Valid {
		v := exp.Time
		expPtr = &v
	}
	nt := repository.SCIMToken{
		ID:              newEntID("scimtok"),
		OrgID:           orgID,
		Name:            old.Name,
		TokenPrefix:     newPrefix,
		TokenHash:       newHash,
		RoleMappingJSON: old.RoleMappingJSON,
		DefaultRole:     old.DefaultRole,
		CreatedBy:       old.CreatedBy,
		ExpiresAt:       expPtr,
		CreatedAt:       now,
	}
	if _, err := tx.ExecContext(ctx, d.q(`
		INSERT INTO scim_tokens (id, org_id, name, token_prefix, token_hash, role_mapping_json, default_role, created_by, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		nt.ID, nt.OrgID, nt.Name, nt.TokenPrefix, nt.TokenHash, nt.RoleMappingJSON, nt.DefaultRole, nt.CreatedBy, nt.ExpiresAt, now,
	); err != nil {
		return repository.SCIMToken{}, err
	}
	return nt, tx.Commit()
}

func (d *DB) UpsertSCIMIdentity(ctx context.Context, u repository.SCIMIdentity) (repository.SCIMIdentity, error) {
	if u.ID == "" {
		u.ID = newEntID("scimu")
	}
	if u.EmailsJSON == "" {
		u.EmailsJSON = "[]"
	}
	if u.GroupsJSON == "" {
		u.GroupsJSON = "[]"
	}
	if u.MetaJSON == "" {
		u.MetaJSON = "{}"
	}
	now := time.Now().UTC()
	u.UpdatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO scim_identities (id, org_id, user_id, external_id, user_name, display_name, active, emails_json, groups_json, meta_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id, external_id) DO UPDATE SET
			user_name = excluded.user_name,
			display_name = excluded.display_name,
			active = excluded.active,
			emails_json = excluded.emails_json,
			groups_json = excluded.groups_json,
			meta_json = excluded.meta_json,
			updated_at = excluded.updated_at`),
		u.ID, u.OrgID, u.UserID, u.ExternalID, strings.ToLower(strings.TrimSpace(u.UserName)), u.DisplayName, u.Active, u.EmailsJSON, u.GroupsJSON, u.MetaJSON, now, now,
	)
	if err != nil {
		return repository.SCIMIdentity{}, err
	}
	return d.GetSCIMIdentityByExternalOrName(ctx, u.OrgID, u.ExternalID, u.UserName)
}

func scanSCIMIdentity(row interface{ Scan(...any) error }) (repository.SCIMIdentity, error) {
	var u repository.SCIMIdentity
	var active int
	err := row.Scan(&u.ID, &u.OrgID, &u.UserID, &u.ExternalID, &u.UserName, &u.DisplayName, &active, &u.EmailsJSON, &u.GroupsJSON, &u.MetaJSON, &u.CreatedAt, &u.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.SCIMIdentity{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.SCIMIdentity{}, err
	}
	u.Active = active != 0
	return u, nil
}

func (d *DB) GetSCIMIdentity(ctx context.Context, orgID, id string) (repository.SCIMIdentity, error) {
	return scanSCIMIdentity(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, user_id, external_id, user_name, display_name, CASE WHEN active THEN 1 ELSE 0 END, emails_json, groups_json, meta_json, created_at, updated_at
		FROM scim_identities WHERE org_id = ? AND id = ?`), orgID, id))
}

func (d *DB) GetSCIMIdentityByExternalOrName(ctx context.Context, orgID, externalID, userName string) (repository.SCIMIdentity, error) {
	return scanSCIMIdentity(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, user_id, external_id, user_name, display_name, CASE WHEN active THEN 1 ELSE 0 END, emails_json, groups_json, meta_json, created_at, updated_at
		FROM scim_identities WHERE org_id = ? AND (external_id = ? OR LOWER(user_name) = LOWER(?)) LIMIT 1`), orgID, externalID, userName))
}

func (d *DB) ListSCIMIdentities(ctx context.Context, orgID, filterUserName, filterExternalID string, opts repository.ListOptions) (repository.Page[repository.SCIMIdentity], error) {
	limit, offset := normalizePage(opts)
	where := "org_id = ?"
	args := []any{orgID}
	if strings.TrimSpace(filterUserName) != "" {
		where += " AND LOWER(user_name) = LOWER(?)"
		args = append(args, strings.TrimSpace(filterUserName))
	}
	if strings.TrimSpace(filterExternalID) != "" {
		where += " AND external_id = ?"
		args = append(args, strings.TrimSpace(filterExternalID))
	}
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q("SELECT COUNT(*) FROM scim_identities WHERE "+where), args...).Scan(&total); err != nil {
		return repository.Page[repository.SCIMIdentity]{}, err
	}
	qArgs := append(append([]any{}, args...), limit, offset)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, user_id, external_id, user_name, display_name, CASE WHEN active THEN 1 ELSE 0 END, emails_json, groups_json, meta_json, created_at, updated_at
		FROM scim_identities WHERE `+where+` ORDER BY created_at DESC LIMIT ? OFFSET ?`), qArgs...)
	if err != nil {
		return repository.Page[repository.SCIMIdentity]{}, err
	}
	defer rows.Close()
	items := make([]repository.SCIMIdentity, 0)
	for rows.Next() {
		u, err := scanSCIMIdentity(rows)
		if err != nil {
			return repository.Page[repository.SCIMIdentity]{}, err
		}
		items = append(items, u)
	}
	return repository.Page[repository.SCIMIdentity]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) UpsertSCIMGroup(ctx context.Context, g repository.SCIMGroup) (repository.SCIMGroup, error) {
	if strings.TrimSpace(g.OrgID) == "" || strings.TrimSpace(g.DisplayName) == "" {
		return repository.SCIMGroup{}, fmt.Errorf("%w: org_id and display_name required", repository.ErrValidation)
	}
	if g.MappedRole != "" && (!rbac.IsValidRole(g.MappedRole) || g.MappedRole == rbac.RoleOrgOwner || g.MappedRole == rbac.RoleSecurityAdmin) {
		return repository.SCIMGroup{}, fmt.Errorf("%w: invalid mapped_role %q", repository.ErrValidation, g.MappedRole)
	}
	if g.ID == "" {
		g.ID = newEntID("scimg")
	}
	if g.MembersJSON == "" {
		g.MembersJSON = "[]"
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO scim_groups (id, org_id, display_name, external_id, mapped_role, members_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id, display_name) DO UPDATE SET
			external_id = excluded.external_id,
			mapped_role = excluded.mapped_role,
			members_json = excluded.members_json,
			updated_at = excluded.updated_at`),
		g.ID, g.OrgID, strings.TrimSpace(g.DisplayName), g.ExternalID, g.MappedRole, g.MembersJSON, now, now,
	)
	if err != nil {
		return repository.SCIMGroup{}, err
	}
	return d.GetSCIMGroupByName(ctx, g.OrgID, g.DisplayName)
}

func (d *DB) GetSCIMGroupByName(ctx context.Context, orgID, name string) (repository.SCIMGroup, error) {
	var g repository.SCIMGroup
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, display_name, external_id, mapped_role, members_json, created_at, updated_at
		FROM scim_groups WHERE org_id = ? AND display_name = ?`), orgID, strings.TrimSpace(name)).
		Scan(&g.ID, &g.OrgID, &g.DisplayName, &g.ExternalID, &g.MappedRole, &g.MembersJSON, &g.CreatedAt, &g.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.SCIMGroup{}, repository.ErrNotFound
	}
	return g, err
}

func (d *DB) GetSCIMGroup(ctx context.Context, orgID, id string) (repository.SCIMGroup, error) {
	var g repository.SCIMGroup
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, display_name, external_id, mapped_role, members_json, created_at, updated_at
		FROM scim_groups WHERE org_id = ? AND id = ?`), orgID, id).
		Scan(&g.ID, &g.OrgID, &g.DisplayName, &g.ExternalID, &g.MappedRole, &g.MembersJSON, &g.CreatedAt, &g.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.SCIMGroup{}, repository.ErrNotFound
	}
	return g, err
}

func (d *DB) ListSCIMGroups(ctx context.Context, orgID string, opts repository.ListOptions) (repository.Page[repository.SCIMGroup], error) {
	limit, offset := normalizePage(opts)
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM scim_groups WHERE org_id = ?`), orgID).Scan(&total); err != nil {
		return repository.Page[repository.SCIMGroup]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, display_name, external_id, mapped_role, members_json, created_at, updated_at
		FROM scim_groups WHERE org_id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?`), orgID, limit, offset)
	if err != nil {
		return repository.Page[repository.SCIMGroup]{}, err
	}
	defer rows.Close()
	items := make([]repository.SCIMGroup, 0)
	for rows.Next() {
		var g repository.SCIMGroup
		if err := rows.Scan(&g.ID, &g.OrgID, &g.DisplayName, &g.ExternalID, &g.MappedRole, &g.MembersJSON, &g.CreatedAt, &g.UpdatedAt); err != nil {
			return repository.Page[repository.SCIMGroup]{}, err
		}
		items = append(items, g)
	}
	return repository.Page[repository.SCIMGroup]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) DeleteSCIMGroup(ctx context.Context, orgID, id string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM scim_groups WHERE org_id = ? AND id = ?`), orgID, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

// --- User Provisioning & Account Safety ---

func (d *DB) ProvisionOrLinkSSOUser(ctx context.Context, orgID, email, name, roleName string, allowAccountLinking, autoProvision bool) (repository.AuthUser, repository.OrgMembership, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	if email == "" || !strings.Contains(email, "@") {
		return repository.AuthUser{}, repository.OrgMembership{}, fmt.Errorf("%w: verified email required", repository.ErrValidation)
	}
	if strings.TrimSpace(name) == "" {
		name = strings.Split(email, "@")[0]
	}
	if !rbac.IsValidRole(roleName) || roleName == rbac.RoleOrgOwner || roleName == rbac.RoleSecurityAdmin {
		roleName = rbac.RoleReadOnly
	}
	existing, err := d.GetUserByEmail(ctx, email)
	if errors.Is(err, repository.ErrNotFound) {
		if !autoProvision {
			return repository.AuthUser{}, repository.OrgMembership{}, fmt.Errorf("%w: user not provisioned and auto-provisioning is disabled", repository.ErrUnauthorized)
		}
		// Random unguessable placeholder password hash so local password login fails unless explicitly reset.
		existing, err = d.RegisterUser(ctx, email, name, "sso-federated-disabled-password")
		if err != nil {
			return repository.AuthUser{}, repository.OrgMembership{}, err
		}
		_ = d.SetEmailVerified(ctx, existing.ID)
		existing.EmailVerified = true
	} else if err != nil {
		return repository.AuthUser{}, repository.OrgMembership{}, err
	} else if !allowAccountLinking {
		// Prevent unsafe account takeover when an IdP subject is unlinked and linking is disabled.
		return repository.AuthUser{}, repository.OrgMembership{}, fmt.Errorf("%w: existing local account requires explicit account-linking approval", repository.ErrConflict)
	}

	mem, err := d.GetOrgMembership(ctx, orgID, existing.ID)
	if errors.Is(err, repository.ErrNotFound) {
		if !autoProvision {
			return repository.AuthUser{}, repository.OrgMembership{}, fmt.Errorf("%w: user is not an active member of organization", repository.ErrForbidden)
		}
		mem, err = d.UpsertOrgMembership(ctx, orgID, existing.ID, roleName)
		if err != nil {
			return repository.AuthUser{}, repository.OrgMembership{}, err
		}
	} else if err != nil {
		return repository.AuthUser{}, repository.OrgMembership{}, err
	}
	if mem.Status != "active" {
		return repository.AuthUser{}, repository.OrgMembership{}, fmt.Errorf("%w: organization membership is suspended", repository.ErrForbidden)
	}
	return existing, mem, nil
}

func (d *DB) SetUserStatusInOrg(ctx context.Context, orgID, userID string, active bool) error {
	status := "suspended"
	if active {
		status = "active"
	}
	res, err := d.SQL.ExecContext(ctx, d.q(`UPDATE org_memberships SET status = ?, updated_at = ? WHERE org_id = ? AND user_id = ?`),
		status, time.Now().UTC(), orgID, userID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	if !active {
		_ = d.RevokeAllUserSessions(ctx, userID)
	}
	return nil
}

func (d *DB) SetEmailVerified(ctx context.Context, userID string) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`UPDATE users SET email_verified = ?, updated_at = ? WHERE id = ?`), true, time.Now().UTC(), userID)
	return err
}
