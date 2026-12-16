package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

func (d *DB) RegisterUser(ctx context.Context, email, name, passwordHash string) (repository.AuthUser, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	name = strings.TrimSpace(name)
	if email == "" || !strings.Contains(email, "@") || len(email) > 200 {
		return repository.AuthUser{}, fmt.Errorf("%w: valid email is required", repository.ErrValidation)
	}
	if name == "" || len(name) > 120 {
		return repository.AuthUser{}, fmt.Errorf("%w: name must be 1-120 characters", repository.ErrValidation)
	}
	if passwordHash == "" {
		return repository.AuthUser{}, fmt.Errorf("%w: password hash required", repository.ErrValidation)
	}

	now := time.Now().UTC()
	u := repository.AuthUser{
		ID:           newID("usr"),
		Email:        email,
		Name:         name,
		Status:       "active",
		PasswordHash: passwordHash,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO users (id, email, name, status, password_hash, email_verified, mfa_enabled, mfa_secret_enc, created_at, updated_at)
		VALUES (?, ?, ?, 'active', ?, ?, ?, '', ?, ?)`),
		u.ID, u.Email, u.Name, u.PasswordHash, false, false, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.AuthUser{}, fmt.Errorf("%w: email already registered", repository.ErrConflict)
		}
		return repository.AuthUser{}, err
	}
	return u, nil
}

func scanAuthUser(row interface{ Scan(...any) error }) (repository.AuthUser, error) {
	var u repository.AuthUser
	var ev, mfa int
	var lastLogin sql.NullTime
	err := row.Scan(&u.ID, &u.Email, &u.Name, &u.Status, &u.PasswordHash, &ev, &mfa, &u.MFASecretEnc, &lastLogin, &u.CreatedAt, &u.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.AuthUser{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.AuthUser{}, err
	}
	u.EmailVerified = ev != 0
	u.MFAEnabled = mfa != 0
	if lastLogin.Valid {
		t := lastLogin.Time
		u.LastLoginAt = &t
	}
	return u, nil
}

func (d *DB) GetUserByEmail(ctx context.Context, email string) (repository.AuthUser, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	return scanAuthUser(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, email, name, status, password_hash,
		       CASE WHEN email_verified THEN 1 ELSE 0 END,
		       CASE WHEN mfa_enabled THEN 1 ELSE 0 END,
		       mfa_secret_enc, last_login_at, created_at, updated_at
		FROM users WHERE LOWER(email) = ?`), email))
}

func (d *DB) GetUserByID(ctx context.Context, userID string) (repository.AuthUser, error) {
	return scanAuthUser(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, email, name, status, password_hash,
		       CASE WHEN email_verified THEN 1 ELSE 0 END,
		       CASE WHEN mfa_enabled THEN 1 ELSE 0 END,
		       mfa_secret_enc, last_login_at, created_at, updated_at
		FROM users WHERE id = ?`), userID))
}

func (d *DB) UpdateUserProfile(ctx context.Context, userID, name string) (repository.AuthUser, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > 120 {
		return repository.AuthUser{}, fmt.Errorf("%w: name must be 1-120 characters", repository.ErrValidation)
	}
	now := time.Now().UTC()
	res, err := d.SQL.ExecContext(ctx, d.q(`UPDATE users SET name = ?, updated_at = ? WHERE id = ?`), name, now, userID)
	if err != nil {
		return repository.AuthUser{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.AuthUser{}, repository.ErrNotFound
	}
	return d.GetUserByID(ctx, userID)
}

func (d *DB) UpdateUserPassword(ctx context.Context, userID, passwordHash string) error {
	now := time.Now().UTC()
	res, err := d.SQL.ExecContext(ctx, d.q(`UPDATE users SET password_hash = ?, updated_at = ? WHERE id = ?`), passwordHash, now, userID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

// UpdateUserPasswordAndRevokeOthers atomically updates the user's password hash
// and revokes all active sessions except keepSessionID (if non-empty).
func (d *DB) UpdateUserPasswordAndRevokeOthers(ctx context.Context, userID, passwordHash, keepSessionID string) error {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	res, err := tx.ExecContext(ctx, d.q(`UPDATE users SET password_hash = ?, updated_at = ? WHERE id = ?`), passwordHash, now, userID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	if keepSessionID != "" {
		if _, err := tx.ExecContext(ctx, d.q(`UPDATE sessions SET revoked_at = ? WHERE user_id = ? AND id <> ? AND revoked_at IS NULL`), now, userID, keepSessionID); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx, d.q(`UPDATE sessions SET revoked_at = ? WHERE user_id = ? AND revoked_at IS NULL`), now, userID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (d *DB) RecordLogin(ctx context.Context, userID string) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`UPDATE users SET last_login_at = ?, updated_at = ? WHERE id = ?`), now, now, userID)
	return err
}

func (d *DB) CreateEmailVerification(ctx context.Context, userID, tokenHash string, expiresAt time.Time) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO email_verifications (id, user_id, token_hash, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?)`),
		newID("ev"), userID, tokenHash, expiresAt.UTC(), time.Now().UTC(),
	)
	return err
}

func (d *DB) VerifyEmailToken(ctx context.Context, tokenHash string) (string, error) {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	var id, userID string
	var exp time.Time
	var used sql.NullTime
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT id, user_id, expires_at, used_at FROM email_verifications WHERE token_hash = ?`), tokenHash).
		Scan(&id, &userID, &exp, &used)
	if errors.Is(err, sql.ErrNoRows) || used.Valid || time.Now().UTC().After(exp) {
		return "", repository.ErrNotFound
	}
	if err != nil {
		return "", err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE email_verifications SET used_at = ? WHERE id = ?`), now, id); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE users SET email_verified = ?, updated_at = ? WHERE id = ?`), true, now, userID); err != nil {
		return "", err
	}
	return userID, tx.Commit()
}

func (d *DB) CreatePasswordReset(ctx context.Context, userID, tokenHash string, expiresAt time.Time) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO password_resets (id, user_id, token_hash, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?)`),
		newID("pr"), userID, tokenHash, expiresAt.UTC(), time.Now().UTC(),
	)
	return err
}

func (d *DB) ConsumePasswordReset(ctx context.Context, tokenHash, newPasswordHash string) (string, error) {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	var id, userID string
	var exp time.Time
	var used sql.NullTime
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT id, user_id, expires_at, used_at FROM password_resets WHERE token_hash = ?`), tokenHash).
		Scan(&id, &userID, &exp, &used)
	if errors.Is(err, sql.ErrNoRows) || used.Valid || time.Now().UTC().After(exp) {
		return "", repository.ErrNotFound
	}
	if err != nil {
		return "", err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE password_resets SET used_at = ? WHERE id = ?`), now, id); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE users SET password_hash = ?, updated_at = ? WHERE id = ?`), newPasswordHash, now, userID); err != nil {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE sessions SET revoked_at = ? WHERE user_id = ? AND revoked_at IS NULL`), now, userID); err != nil {
		return "", err
	}
	return userID, tx.Commit()
}

func (d *DB) CreateSession(ctx context.Context, userID, refreshHash, ua, ip string, expiresAt time.Time) (repository.Session, error) {
	now := time.Now().UTC()
	s := repository.Session{
		ID:          newID("ses"),
		UserID:      userID,
		RefreshHash: refreshHash,
		UserAgent:   ua,
		IPAddr:      ip,
		ExpiresAt:   expiresAt.UTC(),
		LastUsedAt:  now,
		CreatedAt:   now,
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO sessions (id, user_id, refresh_hash, user_agent, ip_addr, expires_at, last_used_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`),
		s.ID, s.UserID, s.RefreshHash, s.UserAgent, s.IPAddr, s.ExpiresAt, now, now,
	)
	return s, err
}

func (d *DB) GetSessionByID(ctx context.Context, sessionID string) (repository.Session, error) {
	var s repository.Session
	var rev sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, user_id, refresh_hash, user_agent, ip_addr, expires_at, revoked_at, last_used_at, created_at
		FROM sessions WHERE id = ?`), sessionID).
		Scan(&s.ID, &s.UserID, &s.RefreshHash, &s.UserAgent, &s.IPAddr, &s.ExpiresAt, &rev, &s.LastUsedAt, &s.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Session{}, repository.ErrNotFound
	}
	if rev.Valid {
		t := rev.Time
		s.RevokedAt = &t
	}
	return s, err
}

// RotateSessionRefresh rotates a refresh token. If an already-revoked session's
// refresh token is presented (token reuse), all sessions for that user are revoked
// and reuseDetected=true is returned.
func (d *DB) RotateSessionRefresh(ctx context.Context, oldRefreshHash, newRefreshHash string, newExpiresAt time.Time) (repository.Session, bool, error) {
	var out repository.Session
	var reuseDetected bool
	err := runTxRetry(ctx, func() error {
		reuseDetected = false
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var s repository.Session
		var rev sql.NullTime
		err = tx.QueryRowContext(ctx, d.q(`
			SELECT id, user_id, refresh_hash, user_agent, ip_addr, expires_at, revoked_at, last_used_at, created_at
			FROM sessions WHERE refresh_hash = ? OR prev_refresh_hash = ?`+d.forUpdateClause()), oldRefreshHash, oldRefreshHash).
			Scan(&s.ID, &s.UserID, &s.RefreshHash, &s.UserAgent, &s.IPAddr, &s.ExpiresAt, &rev, &s.LastUsedAt, &s.CreatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ErrNotFound
		}
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if rev.Valid || s.RefreshHash != oldRefreshHash {
			// Refresh token reuse detected (revoked session OR already-rotated token)
			// — revoke all active sessions for this user.
			if _, rerr := tx.ExecContext(ctx, d.q(`UPDATE sessions SET revoked_at = ? WHERE user_id = ? AND revoked_at IS NULL`), now, s.UserID); rerr != nil {
				return rerr
			}
			if cerr := tx.Commit(); cerr != nil {
				return cerr
			}
			reuseDetected = true
			return repository.ErrNotFound
		}
		if now.After(s.ExpiresAt) {
			return repository.ErrNotFound
		}

		s.RefreshHash = newRefreshHash
		s.ExpiresAt = newExpiresAt.UTC()
		s.LastUsedAt = now
		if _, err := tx.ExecContext(ctx, d.q(`
			UPDATE sessions SET prev_refresh_hash = ?, refresh_hash = ?, expires_at = ?, last_used_at = ? WHERE id = ?`),
			oldRefreshHash, s.RefreshHash, s.ExpiresAt, now, s.ID,
		); err != nil {
			return err
		}
		if cerr := tx.Commit(); cerr != nil {
			return cerr
		}
		out = s
		return nil
	})
	return out, reuseDetected, err
}

func (d *DB) ListUserSessions(ctx context.Context, userID string) ([]repository.Session, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, user_id, user_agent, ip_addr, expires_at, revoked_at, last_used_at, created_at
		FROM sessions WHERE user_id = ? ORDER BY created_at DESC LIMIT 50`), userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.Session
	for rows.Next() {
		var s repository.Session
		var rev sql.NullTime
		if err := rows.Scan(&s.ID, &s.UserID, &s.UserAgent, &s.IPAddr, &s.ExpiresAt, &rev, &s.LastUsedAt, &s.CreatedAt); err != nil {
			return nil, err
		}
		if rev.Valid {
			t := rev.Time
			s.RevokedAt = &t
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (d *DB) RevokeSession(ctx context.Context, userID, sessionID string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE sessions SET revoked_at = ? WHERE id = ? AND user_id = ? AND revoked_at IS NULL`),
		time.Now().UTC(), sessionID, userID,
	)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) RevokeAllUserSessions(ctx context.Context, userID string) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE sessions SET revoked_at = ? WHERE user_id = ? AND revoked_at IS NULL`),
		time.Now().UTC(), userID,
	)
	return err
}

func (d *DB) SetMFASecret(ctx context.Context, userID, secretEnc string, enable bool, recoveryHashes []string) error {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, d.q(`
		UPDATE users SET mfa_secret_enc = ?, mfa_enabled = ?, updated_at = ? WHERE id = ?`),
		secretEnc, enable, now, userID,
	); err != nil {
		return err
	}
	if len(recoveryHashes) > 0 {
		if _, err := tx.ExecContext(ctx, d.q(`DELETE FROM mfa_recovery_codes WHERE user_id = ?`), userID); err != nil {
			return err
		}
		for _, h := range recoveryHashes {
			if _, err := tx.ExecContext(ctx, d.q(`
				INSERT INTO mfa_recovery_codes (id, user_id, code_hash, created_at) VALUES (?, ?, ?, ?)`),
				newID("rc"), userID, h, now,
			); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (d *DB) DisableMFA(ctx context.Context, userID string) error {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().UTC()
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE users SET mfa_enabled = ?, mfa_secret_enc = '', updated_at = ? WHERE id = ?`), false, now, userID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, d.q(`DELETE FROM mfa_recovery_codes WHERE user_id = ?`), userID); err != nil {
		return err
	}
	return tx.Commit()
}

func (d *DB) ConsumeRecoveryCode(ctx context.Context, userID, codeHash string) (bool, error) {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	var id string
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT id FROM mfa_recovery_codes WHERE user_id = ? AND code_hash = ? AND used_at IS NULL LIMIT 1`),
		userID, codeHash,
	).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, d.q(`UPDATE mfa_recovery_codes SET used_at = ? WHERE id = ?`), time.Now().UTC(), id); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (d *DB) ReplaceRecoveryCodes(ctx context.Context, userID string, hashes []string) error {
	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, d.q(`DELETE FROM mfa_recovery_codes WHERE user_id = ?`), userID); err != nil {
		return err
	}
	now := time.Now().UTC()
	for _, h := range hashes {
		if _, err := tx.ExecContext(ctx, d.q(`
			INSERT INTO mfa_recovery_codes (id, user_id, code_hash, created_at) VALUES (?, ?, ?, ?)`),
			newID("rc"), userID, h, now,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}
