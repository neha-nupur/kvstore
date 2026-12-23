package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
)

func (d *DB) GetOrgMembership(ctx context.Context, orgID, userID string) (repository.OrgMembership, error) {
	var m repository.OrgMembership
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT om.id, om.org_id, om.user_id, u.email, u.name, om.role_name, om.status, om.created_at, om.updated_at
		FROM org_memberships om
		JOIN users u ON u.id = om.user_id
		WHERE om.org_id = ? AND om.user_id = ? AND om.status = 'active'`),
		orgID, userID,
	).Scan(&m.ID, &m.OrgID, &m.UserID, &m.Email, &m.Name, &m.RoleName, &m.Status, &m.CreatedAt, &m.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.OrgMembership{}, repository.ErrNotFound
	}
	return m, err
}

func (d *DB) ListUserOrgIDs(ctx context.Context, userID string) ([]string, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT org_id FROM org_memberships WHERE user_id = ? AND status = 'active' ORDER BY created_at ASC`),
		userID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (d *DB) ListOrgMembers(ctx context.Context, orgID string, opts repository.ListOptions) (repository.Page[repository.OrgMembership], error) {
	limit, offset := normalizePage(opts)
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM org_memberships WHERE org_id = ?`), orgID).Scan(&total); err != nil {
		return repository.Page[repository.OrgMembership]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT om.id, om.org_id, om.user_id, u.email, u.name, om.role_name, om.status, om.created_at, om.updated_at
		FROM org_memberships om
		JOIN users u ON u.id = om.user_id
		WHERE om.org_id = ? ORDER BY om.created_at ASC LIMIT ? OFFSET ?`),
		orgID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.OrgMembership]{}, err
	}
	defer rows.Close()
	items := make([]repository.OrgMembership, 0)
	for rows.Next() {
		var m repository.OrgMembership
		if err := rows.Scan(&m.ID, &m.OrgID, &m.UserID, &m.Email, &m.Name, &m.RoleName, &m.Status, &m.CreatedAt, &m.UpdatedAt); err != nil {
			return repository.Page[repository.OrgMembership]{}, err
		}
		items = append(items, m)
	}
	return repository.Page[repository.OrgMembership]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) UpsertOrgMembership(ctx context.Context, orgID, userID, roleName string) (repository.OrgMembership, error) {
	if !rbac.IsValidRole(roleName) {
		return repository.OrgMembership{}, fmt.Errorf("%w: invalid role %q", repository.ErrValidation, roleName)
	}
	now := time.Now().UTC()
	id := newID("mem")
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO org_memberships (id, org_id, user_id, role_name, status, created_at, updated_at)
		VALUES (?, ?, ?, ?, 'active', ?, ?)
		ON CONFLICT(org_id, user_id) DO UPDATE SET role_name = excluded.role_name, status = 'active', updated_at = excluded.updated_at`),
		id, orgID, userID, roleName, now, now,
	)
	if err != nil {
		return repository.OrgMembership{}, err
	}
	return d.GetOrgMembership(ctx, orgID, userID)
}

func (d *DB) lockAndCountOwners(ctx context.Context, tx *sql.Tx, orgID string) (int, error) {
	rows, err := tx.QueryContext(ctx, d.q(`
		SELECT id FROM org_memberships WHERE org_id = ? AND role_name = ? AND status = 'active' ORDER BY id`+d.forUpdateClause()),
		orgID, rbac.RoleOrgOwner,
	)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return 0, err
		}
		count++
	}
	return count, rows.Err()
}

func (d *DB) UpdateMemberRole(ctx context.Context, orgID, targetUserID, newRole string) (repository.OrgMembership, error) {
	if !rbac.IsValidRole(newRole) {
		return repository.OrgMembership{}, fmt.Errorf("%w: invalid role %q", repository.ErrValidation, newRole)
	}
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var curRole string
		err = tx.QueryRowContext(ctx, d.q(`
			SELECT role_name FROM org_memberships WHERE org_id = ? AND user_id = ? AND status = 'active'`+d.forUpdateClause()),
			orgID, targetUserID,
		).Scan(&curRole)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ErrNotFound
		}
		if err != nil {
			return err
		}
		if curRole == rbac.RoleOrgOwner && newRole != rbac.RoleOrgOwner {
			ownerCount, err := d.lockAndCountOwners(ctx, tx, orgID)
			if err != nil {
				return err
			}
			if ownerCount <= 1 {
				return fmt.Errorf("%w: cannot demote the last organization owner", repository.ErrPreconditionFailed)
			}
		}
		if _, err := tx.ExecContext(ctx, d.q(`
			UPDATE org_memberships SET role_name = ?, updated_at = ? WHERE org_id = ? AND user_id = ?`),
			newRole, time.Now().UTC(), orgID, targetUserID,
		); err != nil {
			return err
		}
		return tx.Commit()
	})
	if err != nil {
		return repository.OrgMembership{}, err
	}
	return d.GetOrgMembership(ctx, orgID, targetUserID)
}

func (d *DB) RemoveOrgMember(ctx context.Context, orgID, targetUserID string) error {
	return runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var curRole string
		err = tx.QueryRowContext(ctx, d.q(`
			SELECT role_name FROM org_memberships WHERE org_id = ? AND user_id = ? AND status = 'active'`+d.forUpdateClause()),
			orgID, targetUserID,
		).Scan(&curRole)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ErrNotFound
		}
		if err != nil {
			return err
		}
		if curRole == rbac.RoleOrgOwner {
			ownerCount, err := d.lockAndCountOwners(ctx, tx, orgID)
			if err != nil {
				return err
			}
			if ownerCount <= 1 {
				return fmt.Errorf("%w: cannot remove the last organization owner", repository.ErrPreconditionFailed)
			}
		}
		if _, err := tx.ExecContext(ctx, d.q(`DELETE FROM org_memberships WHERE org_id = ? AND user_id = ?`), orgID, targetUserID); err != nil {
			return err
		}
		return tx.Commit()
	})
}

func (d *DB) TransferOrgOwnership(ctx context.Context, orgID, currentOwnerID, newOwnerID string) error {
	if currentOwnerID == newOwnerID {
		return fmt.Errorf("%w: target user is already owner", repository.ErrValidation)
	}
	return runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		// Lock both memberships in deterministic user_id order to prevent deadlocks.
		rows, err := tx.QueryContext(ctx, d.q(`
			SELECT user_id, role_name FROM org_memberships
			WHERE org_id = ? AND user_id IN (?, ?) AND status = 'active'
			ORDER BY user_id`+d.forUpdateClause()), orgID, currentOwnerID, newOwnerID)
		if err != nil {
			return err
		}
		roles := make(map[string]string, 2)
		for rows.Next() {
			var uid, role string
			if err := rows.Scan(&uid, &role); err != nil {
				_ = rows.Close()
				return err
			}
			roles[uid] = role
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()

		curRole, ok := roles[currentOwnerID]
		if !ok {
			return repository.ErrNotFound
		}
		if curRole != rbac.RoleOrgOwner {
			return fmt.Errorf("%w: actor is not an organization owner", repository.ErrPreconditionFailed)
		}
		if _, ok := roles[newOwnerID]; !ok {
			return repository.ErrNotFound
		}

		now := time.Now().UTC()
		if _, err := tx.ExecContext(ctx, d.q(`UPDATE org_memberships SET role_name = ?, updated_at = ? WHERE org_id = ? AND user_id = ?`), rbac.RoleOrgOwner, now, orgID, newOwnerID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, d.q(`UPDATE org_memberships SET role_name = ?, updated_at = ? WHERE org_id = ? AND user_id = ?`), rbac.RoleOrgAdmin, now, orgID, currentOwnerID); err != nil {
			return err
		}
		return tx.Commit()
	})
}

func (d *DB) CreateInvitation(ctx context.Context, orgID, email, roleName, tokenHash, invitedBy string, expiresAt time.Time) (repository.OrgInvitation, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	if email == "" || !strings.Contains(email, "@") {
		return repository.OrgInvitation{}, fmt.Errorf("%w: valid email is required", repository.ErrValidation)
	}
	if !rbac.IsValidRole(roleName) {
		return repository.OrgInvitation{}, fmt.Errorf("%w: invalid role %q", repository.ErrValidation, roleName)
	}
	// Reject if already an active member.
	var existing int
	if err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT COUNT(*) FROM org_memberships om JOIN users u ON u.id = om.user_id
		WHERE om.org_id = ? AND LOWER(u.email) = ? AND om.status = 'active'`), orgID, email).Scan(&existing); err != nil {
		return repository.OrgInvitation{}, err
	}
	if existing > 0 {
		return repository.OrgInvitation{}, fmt.Errorf("%w: user is already an active member of this organization", repository.ErrConflict)
	}

	now := time.Now().UTC()
	inv := repository.OrgInvitation{
		ID:        newID("inv"),
		OrgID:     orgID,
		Email:     email,
		RoleName:  roleName,
		TokenHash: tokenHash,
		InvitedBy: invitedBy,
		ExpiresAt: expiresAt.UTC(),
		CreatedAt: now,
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO org_invitations (id, org_id, email, role_name, token_hash, invited_by, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`),
		inv.ID, inv.OrgID, inv.Email, inv.RoleName, inv.TokenHash, inv.InvitedBy, inv.ExpiresAt, now,
	)
	return inv, err
}

func (d *DB) ListInvitations(ctx context.Context, orgID string, opts repository.ListOptions) (repository.Page[repository.OrgInvitation], error) {
	limit, offset := normalizePage(opts)
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM org_invitations WHERE org_id = ?`), orgID).Scan(&total); err != nil {
		return repository.Page[repository.OrgInvitation]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, email, role_name, invited_by, expires_at, accepted_at, revoked_at, created_at
		FROM org_invitations WHERE org_id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?`),
		orgID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.OrgInvitation]{}, err
	}
	defer rows.Close()
	items := make([]repository.OrgInvitation, 0)
	for rows.Next() {
		var inv repository.OrgInvitation
		var acc, rev sql.NullTime
		if err := rows.Scan(&inv.ID, &inv.OrgID, &inv.Email, &inv.RoleName, &inv.InvitedBy, &inv.ExpiresAt, &acc, &rev, &inv.CreatedAt); err != nil {
			return repository.Page[repository.OrgInvitation]{}, err
		}
		if acc.Valid {
			t := acc.Time
			inv.AcceptedAt = &t
		}
		if rev.Valid {
			t := rev.Time
			inv.RevokedAt = &t
		}
		items = append(items, inv)
	}
	return repository.Page[repository.OrgInvitation]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) AcceptInvitation(ctx context.Context, tokenHash, userID, userEmail string) (repository.OrgMembership, error) {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return repository.OrgMembership{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var inv repository.OrgInvitation
	var acc, rev sql.NullTime
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, email, role_name, expires_at, accepted_at, revoked_at
		FROM org_invitations WHERE token_hash = ?`), tokenHash).
		Scan(&inv.ID, &inv.OrgID, &inv.Email, &inv.RoleName, &inv.ExpiresAt, &acc, &rev)
	if errors.Is(err, sql.ErrNoRows) || acc.Valid || rev.Valid || time.Now().UTC().After(inv.ExpiresAt) {
		return repository.OrgMembership{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.OrgMembership{}, err
	}
	if !strings.EqualFold(inv.Email, strings.TrimSpace(userEmail)) {
		return repository.OrgMembership{}, fmt.Errorf("%w: invitation email does not match authenticated user", repository.ErrValidation)
	}

	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE org_invitations SET accepted_at = ? WHERE id = ?`), now, inv.ID); err != nil {
		return repository.OrgMembership{}, err
	}
	if _, err := tx.ExecContext(ctx, d.q(`
		INSERT INTO org_memberships (id, org_id, user_id, role_name, status, created_at, updated_at)
		VALUES (?, ?, ?, ?, 'active', ?, ?)
		ON CONFLICT(org_id, user_id) DO UPDATE SET role_name = excluded.role_name, status = 'active', updated_at = excluded.updated_at`),
		newID("mem"), inv.OrgID, userID, inv.RoleName, now, now,
	); err != nil {
		return repository.OrgMembership{}, err
	}
	if err := tx.Commit(); err != nil {
		return repository.OrgMembership{}, err
	}
	return d.GetOrgMembership(ctx, inv.OrgID, userID)
}

func (d *DB) RejectInvitation(ctx context.Context, tokenHash, userEmail string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE org_invitations SET revoked_at = ?
		WHERE token_hash = ? AND LOWER(email) = LOWER(?) AND accepted_at IS NULL AND revoked_at IS NULL`),
		time.Now().UTC(), tokenHash, strings.TrimSpace(userEmail),
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) RevokeInvitation(ctx context.Context, orgID, invID string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE org_invitations SET revoked_at = ? WHERE id = ? AND org_id = ? AND accepted_at IS NULL AND revoked_at IS NULL`),
		time.Now().UTC(), invID, orgID,
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) CreateAPIKey(ctx context.Context, orgID, name, prefix, keyHash string, scopes []string, createdBy string, expiresAt *time.Time) (repository.APIKey, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > 100 {
		return repository.APIKey{}, fmt.Errorf("%w: API key name must be 1-100 characters", repository.ErrValidation)
	}
	if len(scopes) == 0 {
		return repository.APIKey{}, fmt.Errorf("%w: at least one scope is required", repository.ErrValidation)
	}
	scopesBytes, err := json.Marshal(scopes)
	if err != nil {
		return repository.APIKey{}, err
	}
	now := time.Now().UTC()
	k := repository.APIKey{
		ID:        newID("key"),
		OrgID:     orgID,
		Name:      name,
		KeyPrefix: prefix,
		KeyHash:   keyHash,
		Scopes:    scopes,
		CreatedBy: createdBy,
		ExpiresAt: expiresAt,
		CreatedAt: now,
	}
	_, err = d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO api_keys (id, org_id, name, key_prefix, key_hash, scopes_json, created_by, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		k.ID, k.OrgID, k.Name, k.KeyPrefix, k.KeyHash, string(scopesBytes), k.CreatedBy, expiresAt, now,
	)
	return k, err
}

func (d *DB) GetAPIKey(ctx context.Context, orgID, keyID string) (repository.APIKey, error) {
	var k repository.APIKey
	var scopesStr string
	var exp, rev, used sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, name, key_prefix, scopes_json, created_by, expires_at, revoked_at, last_used_at, created_at
		FROM api_keys WHERE id = ? AND org_id = ?`), keyID, orgID).
		Scan(&k.ID, &k.OrgID, &k.Name, &k.KeyPrefix, &scopesStr, &k.CreatedBy, &exp, &rev, &used, &k.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.APIKey{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.APIKey{}, err
	}
	_ = json.Unmarshal([]byte(scopesStr), &k.Scopes)
	if exp.Valid {
		t := exp.Time
		k.ExpiresAt = &t
	}
	if rev.Valid {
		t := rev.Time
		k.RevokedAt = &t
	}
	if used.Valid {
		t := used.Time
		k.LastUsedAt = &t
	}
	return k, nil
}

func (d *DB) ListAPIKeys(ctx context.Context, orgID string, opts repository.ListOptions) (repository.Page[repository.APIKey], error) {
	limit, offset := normalizePage(opts)
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM api_keys WHERE org_id = ?`), orgID).Scan(&total); err != nil {
		return repository.Page[repository.APIKey]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, name, key_prefix, scopes_json, created_by, expires_at, revoked_at, last_used_at, created_at
		FROM api_keys WHERE org_id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?`),
		orgID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.APIKey]{}, err
	}
	defer rows.Close()
	items := make([]repository.APIKey, 0)
	for rows.Next() {
		var k repository.APIKey
		var scopesStr string
		var exp, rev, used sql.NullTime
		if err := rows.Scan(&k.ID, &k.OrgID, &k.Name, &k.KeyPrefix, &scopesStr, &k.CreatedBy, &exp, &rev, &used, &k.CreatedAt); err != nil {
			return repository.Page[repository.APIKey]{}, err
		}
		_ = json.Unmarshal([]byte(scopesStr), &k.Scopes)
		if exp.Valid {
			t := exp.Time
			k.ExpiresAt = &t
		}
		if rev.Valid {
			t := rev.Time
			k.RevokedAt = &t
		}
		if used.Valid {
			t := used.Time
			k.LastUsedAt = &t
		}
		items = append(items, k)
	}
	return repository.Page[repository.APIKey]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) VerifyAPIKey(ctx context.Context, keyHash string) (repository.APIKey, error) {
	var k repository.APIKey
	var scopesStr string
	var exp, rev, used sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, name, key_prefix, scopes_json, created_by, expires_at, revoked_at, last_used_at, created_at
		FROM api_keys WHERE key_hash = ?`), keyHash).
		Scan(&k.ID, &k.OrgID, &k.Name, &k.KeyPrefix, &scopesStr, &k.CreatedBy, &exp, &rev, &used, &k.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) || rev.Valid {
		return repository.APIKey{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.APIKey{}, err
	}
	if exp.Valid {
		t := exp.Time
		k.ExpiresAt = &t
		if time.Now().UTC().After(t) {
			return repository.APIKey{}, repository.ErrNotFound
		}
	}
	_ = json.Unmarshal([]byte(scopesStr), &k.Scopes)
	now := time.Now().UTC()
	_, _ = d.SQL.ExecContext(ctx, d.q(`UPDATE api_keys SET last_used_at = ? WHERE id = ?`), now, k.ID)
	return k, nil
}

func (d *DB) RevokeAPIKey(ctx context.Context, orgID, keyID string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE api_keys SET revoked_at = ? WHERE id = ? AND org_id = ? AND revoked_at IS NULL`),
		time.Now().UTC(), keyID, orgID,
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) RotateAPIKey(ctx context.Context, orgID, keyID, newPrefix, newKeyHash, actorID string) (repository.APIKey, error) {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return repository.APIKey{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var name, scopesStr string
	var exp, rev sql.NullTime
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT name, scopes_json, expires_at, revoked_at FROM api_keys WHERE id = ? AND org_id = ?`),
		keyID, orgID,
	).Scan(&name, &scopesStr, &exp, &rev)
	if errors.Is(err, sql.ErrNoRows) || rev.Valid {
		return repository.APIKey{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.APIKey{}, err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE api_keys SET revoked_at = ? WHERE id = ?`), now, keyID); err != nil {
		return repository.APIKey{}, err
	}
	var expPtr *time.Time
	if exp.Valid {
		t := exp.Time
		expPtr = &t
	}
	newKey := repository.APIKey{
		ID:        newID("key"),
		OrgID:     orgID,
		Name:      name,
		KeyPrefix: newPrefix,
		KeyHash:   newKeyHash,
		CreatedBy: actorID,
		ExpiresAt: expPtr,
		CreatedAt: now,
	}
	_ = json.Unmarshal([]byte(scopesStr), &newKey.Scopes)
	if _, err := tx.ExecContext(ctx, d.q(`
		INSERT INTO api_keys (id, org_id, name, key_prefix, key_hash, scopes_json, created_by, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		newKey.ID, newKey.OrgID, newKey.Name, newKey.KeyPrefix, newKey.KeyHash, scopesStr, actorID, expPtr, now,
	); err != nil {
		return repository.APIKey{}, err
	}
	return newKey, tx.Commit()
}

func (d *DB) AppendAuditEvent(ctx context.Context, ev repository.AuditEvent) error {
	if ev.ID == "" {
		ev.ID = newID("aud")
	}
	if ev.MetadataJSON == "" {
		ev.MetadataJSON = "{}"
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	return runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, d.q(`
			INSERT INTO audit_logs (id, org_id, actor_user_id, actor_api_key_id, event_type, resource_type, resource_id, outcome, request_id, ip_addr, metadata_json, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			ev.ID, ev.OrgID, ev.ActorUserID, ev.ActorAPIKeyID, ev.EventType, ev.ResourceType, ev.ResourceID, ev.Outcome, ev.RequestID, ev.IPAddr, ev.MetadataJSON, ev.CreatedAt,
		); err != nil {
			return err
		}
		// Maintain tamper-evident SHA-256 chain when migration 0011 table exists.
		_, _ = tx.ExecContext(ctx, "SAVEPOINT sp_audit_chain")
		var seq int64
		var prevHash string
		err = tx.QueryRowContext(ctx, d.q(`
			SELECT seq_num, entry_hash FROM audit_chain_hashes WHERE org_id = ? ORDER BY seq_num DESC LIMIT 1`+d.forUpdateClause()),
			ev.OrgID,
		).Scan(&seq, &prevHash)
		if err == nil || errors.Is(err, sql.ErrNoRows) {
			if errors.Is(err, sql.ErrNoRows) {
				prevHash = strings.Repeat("0", 64)
				seq = 0
			}
			nextSeq := seq + 1
			entryHash := ComputeAuditEntryHash(prevHash, ev)
			if _, err := tx.ExecContext(ctx, d.q(`
				INSERT INTO audit_chain_hashes (audit_id, org_id, seq_num, prev_hash, entry_hash, created_at)
				VALUES (?, ?, ?, ?, ?, ?)`),
				ev.ID, ev.OrgID, nextSeq, prevHash, entryHash, ev.CreatedAt,
			); err != nil {
				return err
			}
			_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT sp_audit_chain")
		} else {
			_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT sp_audit_chain")
			_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT sp_audit_chain")
		}
		return tx.Commit()
	})
}

func (d *DB) ListAuditEvents(ctx context.Context, orgID string, opts repository.ListOptions) (repository.Page[repository.AuditEvent], error) {
	limit, offset := normalizePage(opts)
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM audit_logs WHERE org_id = ?`), orgID).Scan(&total); err != nil {
		return repository.Page[repository.AuditEvent]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, actor_user_id, actor_api_key_id, event_type, resource_type, resource_id, outcome, request_id, ip_addr, metadata_json, created_at
		FROM audit_logs WHERE org_id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?`),
		orgID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.AuditEvent]{}, err
	}
	defer rows.Close()
	items := make([]repository.AuditEvent, 0)
	for rows.Next() {
		var ev repository.AuditEvent
		if err := rows.Scan(&ev.ID, &ev.OrgID, &ev.ActorUserID, &ev.ActorAPIKeyID, &ev.EventType, &ev.ResourceType, &ev.ResourceID, &ev.Outcome, &ev.RequestID, &ev.IPAddr, &ev.MetadataJSON, &ev.CreatedAt); err != nil {
			return repository.Page[repository.AuditEvent]{}, err
		}
		items = append(items, ev)
	}
	return repository.Page[repository.AuditEvent]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}
