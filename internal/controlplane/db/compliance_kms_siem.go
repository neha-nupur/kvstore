package db

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

// --- Email / SMTP ---

func (d *DB) UpsertEmailConfiguration(ctx context.Context, cfg repository.EmailConfiguration) (repository.EmailConfiguration, error) {
	if strings.TrimSpace(cfg.OrgID) == "" {
		return repository.EmailConfiguration{}, fmt.Errorf("%w: org_id required", repository.ErrValidation)
	}
	if cfg.Port <= 0 || cfg.Port > 65535 {
		cfg.Port = 587
	}
	switch cfg.TLSMode {
	case "starttls", "implicit_tls", "none":
	default:
		cfg.TLSMode = "starttls"
	}
	if cfg.ConnectTimeoutSec <= 0 {
		cfg.ConnectTimeoutSec = 10
	}
	if cfg.DeliveryTimeoutSec <= 0 {
		cfg.DeliveryTimeoutSec = 15
	}
	if cfg.FromName == "" {
		cfg.FromName = "KVStore Enterprise"
	}
	if cfg.Status == "" {
		if cfg.Enabled && strings.TrimSpace(cfg.Host) != "" {
			cfg.Status = "configured"
		} else {
			cfg.Status = "unconfigured"
		}
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO email_configurations (org_id, enabled, host, port, tls_mode, username, password_enc, from_address, from_name, connect_timeout_sec, delivery_timeout_sec, status, last_error, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id) DO UPDATE SET
			enabled = excluded.enabled,
			host = excluded.host,
			port = excluded.port,
			tls_mode = excluded.tls_mode,
			username = excluded.username,
			password_enc = CASE WHEN excluded.password_enc <> '' THEN excluded.password_enc ELSE email_configurations.password_enc END,
			from_address = excluded.from_address,
			from_name = excluded.from_name,
			connect_timeout_sec = excluded.connect_timeout_sec,
			delivery_timeout_sec = excluded.delivery_timeout_sec,
			status = excluded.status,
			last_error = excluded.last_error,
			updated_at = excluded.updated_at`),
		cfg.OrgID, cfg.Enabled, strings.TrimSpace(cfg.Host), cfg.Port, cfg.TLSMode, cfg.Username, cfg.PasswordEnc,
		strings.TrimSpace(cfg.FromAddress), strings.TrimSpace(cfg.FromName), cfg.ConnectTimeoutSec, cfg.DeliveryTimeoutSec,
		cfg.Status, cfg.LastError, now,
	)
	if err != nil {
		return repository.EmailConfiguration{}, err
	}
	return d.GetEmailConfiguration(ctx, cfg.OrgID)
}

func (d *DB) GetEmailConfiguration(ctx context.Context, orgID string) (repository.EmailConfiguration, error) {
	var c repository.EmailConfiguration
	var en int
	var tested sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT org_id, CASE WHEN enabled THEN 1 ELSE 0 END, host, port, tls_mode, username, password_enc, from_address, from_name, connect_timeout_sec, delivery_timeout_sec, status, last_error, last_tested_at, updated_at
		FROM email_configurations WHERE org_id = ?`), orgID).
		Scan(&c.OrgID, &en, &c.Host, &c.Port, &c.TLSMode, &c.Username, &c.PasswordEnc, &c.FromAddress, &c.FromName, &c.ConnectTimeoutSec, &c.DeliveryTimeoutSec, &c.Status, &c.LastError, &tested, &c.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.EmailConfiguration{OrgID: orgID, Status: "unconfigured", Port: 587, TLSMode: "starttls", ConnectTimeoutSec: 10, DeliveryTimeoutSec: 15, FromName: "KVStore Enterprise"}, nil
	}
	if err != nil {
		return repository.EmailConfiguration{}, err
	}
	c.Enabled = en != 0
	c.HasPassword = c.PasswordEnc != ""
	if tested.Valid {
		t := tested.Time
		c.LastTestedAt = &t
	}
	return c, nil
}

func (d *DB) UpdateEmailStatus(ctx context.Context, orgID, status, lastErr string) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`UPDATE email_configurations SET status = ?, last_error = ?, last_tested_at = ?, updated_at = ? WHERE org_id = ?`),
		status, lastErr, now, now, orgID)
	return err
}

func (d *DB) CreateEmailDelivery(ctx context.Context, del repository.EmailDelivery) (repository.EmailDelivery, error) {
	if del.ID == "" {
		del.ID = newEntID("eml")
	}
	now := time.Now().UTC()
	del.CreatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO email_deliveries (id, org_id, recipient, template, subject, status, attempts, last_error, sent_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		del.ID, del.OrgID, del.Recipient, del.Template, del.Subject, del.Status, del.Attempts, del.LastError, del.SentAt, now,
	)
	return del, err
}

func (d *DB) UpdateEmailDelivery(ctx context.Context, id, status string, attempts int, lastErr string) error {
	var sentAt *time.Time
	if status == "sent" {
		now := time.Now().UTC()
		sentAt = &now
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`UPDATE email_deliveries SET status = ?, attempts = ?, last_error = ?, sent_at = COALESCE(?, sent_at) WHERE id = ?`),
		status, attempts, lastErr, sentAt, id)
	return err
}

func (d *DB) ListEmailDeliveries(ctx context.Context, orgID string, limit int) ([]repository.EmailDelivery, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, recipient, template, subject, status, attempts, last_error, sent_at, created_at
		FROM email_deliveries WHERE org_id = ? ORDER BY created_at DESC LIMIT ?`), orgID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.EmailDelivery
	for rows.Next() {
		var x repository.EmailDelivery
		var s sql.NullTime
		if err := rows.Scan(&x.ID, &x.OrgID, &x.Recipient, &x.Template, &x.Subject, &x.Status, &x.Attempts, &x.LastError, &s, &x.CreatedAt); err != nil {
			return nil, err
		}
		if s.Valid {
			t := s.Time
			x.SentAt = &t
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

// --- KMS & Encryption Keys ---

func (d *DB) UpsertKMSConfiguration(ctx context.Context, cfg repository.KMSConfiguration) (repository.KMSConfiguration, error) {
	if strings.TrimSpace(cfg.OrgID) == "" {
		return repository.KMSConfiguration{}, fmt.Errorf("%w: org_id required", repository.ErrValidation)
	}
	if cfg.KeyVersion <= 0 {
		cfg.KeyVersion = 1
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO kms_configurations (org_id, provider_kind, enabled, active_key_id, key_version, region, endpoint, key_arn_or_id, credentials_enc, status, last_error, last_rotated_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id) DO UPDATE SET
			provider_kind = excluded.provider_kind,
			enabled = excluded.enabled,
			active_key_id = excluded.active_key_id,
			key_version = excluded.key_version,
			region = excluded.region,
			endpoint = excluded.endpoint,
			key_arn_or_id = excluded.key_arn_or_id,
			credentials_enc = CASE WHEN excluded.credentials_enc <> '' THEN excluded.credentials_enc ELSE kms_configurations.credentials_enc END,
			status = excluded.status,
			last_error = excluded.last_error,
			last_rotated_at = COALESCE(excluded.last_rotated_at, kms_configurations.last_rotated_at),
			updated_at = excluded.updated_at`),
		cfg.OrgID, cfg.ProviderKind, cfg.Enabled, cfg.ActiveKeyID, cfg.KeyVersion, cfg.Region, cfg.Endpoint,
		cfg.KeyARNOrID, cfg.CredentialsEnc, cfg.Status, cfg.LastError, cfg.LastRotatedAt, now,
	)
	if err != nil {
		return repository.KMSConfiguration{}, err
	}
	return d.GetKMSConfiguration(ctx, cfg.OrgID)
}

func (d *DB) GetKMSConfiguration(ctx context.Context, orgID string) (repository.KMSConfiguration, error) {
	var c repository.KMSConfiguration
	var en int
	var rot sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT org_id, provider_kind, CASE WHEN enabled THEN 1 ELSE 0 END, active_key_id, key_version, region, endpoint, key_arn_or_id, credentials_enc, status, last_error, last_rotated_at, updated_at
		FROM kms_configurations WHERE org_id = ?`), orgID).
		Scan(&c.OrgID, &c.ProviderKind, &en, &c.ActiveKeyID, &c.KeyVersion, &c.Region, &c.Endpoint, &c.KeyARNOrID, &c.CredentialsEnc, &c.Status, &c.LastError, &rot, &c.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.KMSConfiguration{OrgID: orgID, ProviderKind: "local_dev", Status: "unconfigured", KeyVersion: 1}, nil
	}
	if err != nil {
		return repository.KMSConfiguration{}, err
	}
	c.Enabled = en != 0
	c.HasCredentials = c.CredentialsEnc != ""
	if rot.Valid {
		t := rot.Time
		c.LastRotatedAt = &t
	}
	return c, nil
}

func (d *DB) UpsertEncryptionKey(ctx context.Context, k repository.EncryptionKey) (repository.EncryptionKey, error) {
	if k.ID == "" {
		k.ID = newEntID("ek")
	}
	if k.Algorithm == "" {
		k.Algorithm = "AES-256-GCM"
	}
	if k.State == "" {
		k.State = "active"
	}
	now := time.Now().UTC()
	k.CreatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO encryption_keys (id, org_id, key_id, version, provider_kind, wrapped_dek, algorithm, state, protected, created_at, rotated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id, key_id) DO UPDATE SET
			version = excluded.version,
			wrapped_dek = excluded.wrapped_dek,
			state = excluded.state,
			protected = excluded.protected,
			rotated_at = excluded.rotated_at`),
		k.ID, k.OrgID, k.KeyID, k.Version, k.ProviderKind, k.WrappedDEK, k.Algorithm, k.State, k.Protected, now, k.RotatedAt,
	)
	if err != nil {
		return repository.EncryptionKey{}, err
	}
	return d.GetEncryptionKey(ctx, k.OrgID, k.KeyID)
}

func scanEncryptionKey(row interface{ Scan(...any) error }) (repository.EncryptionKey, error) {
	var k repository.EncryptionKey
	var prot int
	var rot sql.NullTime
	err := row.Scan(&k.ID, &k.OrgID, &k.KeyID, &k.Version, &k.ProviderKind, &k.WrappedDEK, &k.Algorithm, &k.State, &prot, &k.CreatedAt, &rot)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.EncryptionKey{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.EncryptionKey{}, err
	}
	k.Protected = prot != 0
	if rot.Valid {
		t := rot.Time
		k.RotatedAt = &t
	}
	return k, nil
}

func (d *DB) GetEncryptionKey(ctx context.Context, orgID, keyID string) (repository.EncryptionKey, error) {
	return scanEncryptionKey(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, key_id, version, provider_kind, wrapped_dek, algorithm, state, CASE WHEN protected THEN 1 ELSE 0 END, created_at, rotated_at
		FROM encryption_keys WHERE org_id = ? AND key_id = ?`), orgID, keyID))
}

func (d *DB) ListEncryptionKeys(ctx context.Context, orgID string) ([]repository.EncryptionKey, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, key_id, version, provider_kind, wrapped_dek, algorithm, state, CASE WHEN protected THEN 1 ELSE 0 END, created_at, rotated_at
		FROM encryption_keys WHERE org_id = ? ORDER BY version DESC, created_at DESC`), orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.EncryptionKey
	for rows.Next() {
		k, err := scanEncryptionKey(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

func (d *DB) MarkEncryptionKeyState(ctx context.Context, orgID, keyID, state string) error {
	now := time.Now().UTC()
	res, err := d.SQL.ExecContext(ctx, d.q(`UPDATE encryption_keys SET state = ?, rotated_at = ? WHERE org_id = ? AND key_id = ?`), state, now, orgID, keyID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) DeleteEncryptionKey(ctx context.Context, orgID, keyID string) error {
	k, err := d.GetEncryptionKey(ctx, orgID, keyID)
	if err != nil {
		return err
	}
	if k.Protected || k.State == "active" || k.State == "retained" {
		return fmt.Errorf("%w: active, retained, or protected encryption key cannot be deleted", repository.ErrConflict)
	}
	_, err = d.SQL.ExecContext(ctx, d.q(`DELETE FROM encryption_keys WHERE org_id = ? AND key_id = ?`), orgID, keyID)
	return err
}

func (d *DB) CreateRotationJob(ctx context.Context, job repository.EncryptionRotationJob) (repository.EncryptionRotationJob, error) {
	if job.ID == "" {
		job.ID = newEntID("krot")
	}
	now := time.Now().UTC()
	job.StartedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO encryption_rotation_jobs (id, org_id, from_key_id, to_key_id, target_scope, status, total_items, processed_items, last_error, started_by, started_at, completed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		job.ID, job.OrgID, job.FromKeyID, job.ToKeyID, job.TargetScope, job.Status, job.TotalItems, job.ProcessedItems, job.LastError, job.StartedBy, now, job.CompletedAt,
	)
	return job, err
}

func (d *DB) UpdateRotationJob(ctx context.Context, job repository.EncryptionRotationJob) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE encryption_rotation_jobs SET status = ?, total_items = ?, processed_items = ?, last_error = ?, completed_at = ?
		WHERE id = ? AND org_id = ?`),
		job.Status, job.TotalItems, job.ProcessedItems, job.LastError, job.CompletedAt, job.ID, job.OrgID,
	)
	return err
}

func (d *DB) ListRotationJobs(ctx context.Context, orgID string, limit int) ([]repository.EncryptionRotationJob, error) {
	if limit <= 0 || limit > 100 {
		limit = 25
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, from_key_id, to_key_id, target_scope, status, total_items, processed_items, last_error, started_by, started_at, completed_at
		FROM encryption_rotation_jobs WHERE org_id = ? ORDER BY started_at DESC LIMIT ?`), orgID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.EncryptionRotationJob
	for rows.Next() {
		var j repository.EncryptionRotationJob
		var c sql.NullTime
		if err := rows.Scan(&j.ID, &j.OrgID, &j.FromKeyID, &j.ToKeyID, &j.TargetScope, &j.Status, &j.TotalItems, &j.ProcessedItems, &j.LastError, &j.StartedBy, &j.StartedAt, &c); err != nil {
			return nil, err
		}
		if c.Valid {
			t := c.Time
			j.CompletedAt = &t
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// --- SIEM & Compliance ---

func (d *DB) CreateSIEMDestination(ctx context.Context, dest repository.SIEMDestination) (repository.SIEMDestination, error) {
	if strings.TrimSpace(dest.OrgID) == "" || strings.TrimSpace(dest.Name) == "" || strings.TrimSpace(dest.Endpoint) == "" {
		return repository.SIEMDestination{}, fmt.Errorf("%w: org_id, name, and endpoint are required", repository.ErrValidation)
	}
	if dest.Kind != "https_webhook" && dest.Kind != "syslog" {
		return repository.SIEMDestination{}, fmt.Errorf("%w: kind must be https_webhook or syslog", repository.ErrValidation)
	}
	if dest.Format == "" {
		dest.Format = "json"
	}
	if dest.SyslogNetwork == "" {
		dest.SyslogNetwork = "tcp"
	}
	if dest.ID == "" {
		dest.ID = newEntID("siem")
	}
	if dest.Status == "" {
		dest.Status = "configured"
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO siem_destinations (id, org_id, name, kind, format, endpoint, auth_header_enc, syslog_network, enabled, allow_insecure_local, status, last_error, created_by, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		dest.ID, dest.OrgID, strings.TrimSpace(dest.Name), dest.Kind, dest.Format, strings.TrimSpace(dest.Endpoint),
		dest.AuthHeaderEnc, dest.SyslogNetwork, dest.Enabled, dest.AllowInsecureLocal, dest.Status, dest.LastError, dest.CreatedBy, now, now,
	)
	if err != nil {
		return repository.SIEMDestination{}, err
	}
	return d.GetSIEMDestination(ctx, dest.OrgID, dest.ID)
}

func (d *DB) UpdateSIEMDestination(ctx context.Context, dest repository.SIEMDestination) (repository.SIEMDestination, error) {
	now := time.Now().UTC()
	res, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE siem_destinations SET name = ?, format = ?, endpoint = ?, auth_header_enc = ?, syslog_network = ?, enabled = ?, allow_insecure_local = ?, status = ?, updated_at = ?
		WHERE id = ? AND org_id = ?`),
		strings.TrimSpace(dest.Name), dest.Format, strings.TrimSpace(dest.Endpoint), dest.AuthHeaderEnc, dest.SyslogNetwork, dest.Enabled, dest.AllowInsecureLocal, dest.Status, now, dest.ID, dest.OrgID)
	if err != nil {
		return repository.SIEMDestination{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.SIEMDestination{}, repository.ErrNotFound
	}
	return d.GetSIEMDestination(ctx, dest.OrgID, dest.ID)
}

func scanSIEMDest(row interface{ Scan(...any) error }) (repository.SIEMDestination, error) {
	var s repository.SIEMDestination
	var en, insec int
	var ls sql.NullTime
	err := row.Scan(&s.ID, &s.OrgID, &s.Name, &s.Kind, &s.Format, &s.Endpoint, &s.AuthHeaderEnc, &s.SyslogNetwork,
		&en, &insec, &s.Status, &ls, &s.LastError, &s.DeliveredCount, &s.FailedCount, &s.DroppedCount, &s.CreatedBy, &s.CreatedAt, &s.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.SIEMDestination{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.SIEMDestination{}, err
	}
	s.Enabled = en != 0
	s.AllowInsecureLocal = insec != 0
	s.HasAuthHeader = s.AuthHeaderEnc != ""
	if ls.Valid {
		t := ls.Time
		s.LastSuccessAt = &t
	}
	return s, nil
}

const siemDestCols = `id, org_id, name, kind, format, endpoint, auth_header_enc, syslog_network,
	CASE WHEN enabled THEN 1 ELSE 0 END, CASE WHEN allow_insecure_local THEN 1 ELSE 0 END,
	status, last_success_at, last_error, delivered_count, failed_count, dropped_count, created_by, created_at, updated_at`

func (d *DB) GetSIEMDestination(ctx context.Context, orgID, destID string) (repository.SIEMDestination, error) {
	return scanSIEMDest(d.SQL.QueryRowContext(ctx, d.q(`SELECT `+siemDestCols+` FROM siem_destinations WHERE id = ? AND org_id = ?`), destID, orgID))
}

func (d *DB) ListSIEMDestinations(ctx context.Context, orgID string) ([]repository.SIEMDestination, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`SELECT `+siemDestCols+` FROM siem_destinations WHERE org_id = ? ORDER BY created_at DESC`), orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.SIEMDestination
	for rows.Next() {
		s, err := scanSIEMDest(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (d *DB) DeleteSIEMDestination(ctx context.Context, orgID, destID string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM siem_destinations WHERE id = ? AND org_id = ?`), destID, orgID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) RecordSIEMDelivery(ctx context.Context, del repository.SIEMDelivery) error {
	if del.ID == "" {
		del.ID = newEntID("sdel")
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO siem_deliveries (id, org_id, destination_id, event_id, dedup_key, status, attempts, last_error, delivered_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		del.ID, del.OrgID, del.DestinationID, del.EventID, del.DedupKey, del.Status, del.Attempts, del.LastError, del.DeliveredAt, now,
	)
	if err != nil {
		return err
	}
	switch del.Status {
	case "delivered":
		_, _ = d.SQL.ExecContext(ctx, d.q(`UPDATE siem_destinations SET delivered_count = delivered_count + 1, status = 'delivering', last_success_at = ?, last_error = '', updated_at = ? WHERE id = ?`), now, now, del.DestinationID)
	case "dropped":
		_, _ = d.SQL.ExecContext(ctx, d.q(`UPDATE siem_destinations SET dropped_count = dropped_count + 1, last_error = ?, updated_at = ? WHERE id = ?`), del.LastError, now, del.DestinationID)
	default:
		_, _ = d.SQL.ExecContext(ctx, d.q(`UPDATE siem_destinations SET failed_count = failed_count + 1, status = 'error', last_error = ?, updated_at = ? WHERE id = ?`), del.LastError, now, del.DestinationID)
	}
	return nil
}

func (d *DB) ListSIEMDeliveries(ctx context.Context, orgID, destID string, limit int) ([]repository.SIEMDelivery, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, destination_id, event_id, dedup_key, status, attempts, last_error, delivered_at, created_at
		FROM siem_deliveries WHERE org_id = ? AND destination_id = ? ORDER BY created_at DESC LIMIT ?`), orgID, destID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.SIEMDelivery
	for rows.Next() {
		var x repository.SIEMDelivery
		var dt sql.NullTime
		if err := rows.Scan(&x.ID, &x.OrgID, &x.DestinationID, &x.EventID, &x.DedupKey, &x.Status, &x.Attempts, &x.LastError, &dt, &x.CreatedAt); err != nil {
			return nil, err
		}
		if dt.Valid {
			t := dt.Time
			x.DeliveredAt = &t
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

func (d *DB) QueryAuditEventsFiltered(ctx context.Context, orgID string, f repository.AuditFilter) (repository.Page[repository.AuditEvent], error) {
	limit := f.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}
	where := "org_id = ?"
	args := []any{orgID}
	if strings.TrimSpace(f.EventType) != "" {
		where += " AND event_type LIKE ?"
		args = append(args, strings.TrimSpace(f.EventType)+"%")
	}
	if strings.TrimSpace(f.Outcome) != "" {
		where += " AND outcome = ?"
		args = append(args, strings.TrimSpace(f.Outcome))
	}
	if strings.TrimSpace(f.ActorID) != "" {
		where += " AND (actor_user_id = ? OR actor_api_key_id = ?)"
		args = append(args, strings.TrimSpace(f.ActorID), strings.TrimSpace(f.ActorID))
	}
	if f.Since != nil {
		where += " AND created_at >= ?"
		args = append(args, f.Since.UTC())
	}
	if f.Until != nil {
		where += " AND created_at <= ?"
		args = append(args, f.Until.UTC())
	}
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q("SELECT COUNT(*) FROM audit_logs WHERE "+where), args...).Scan(&total); err != nil {
		return repository.Page[repository.AuditEvent]{}, err
	}
	qArgs := append(append([]any{}, args...), limit, offset)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, actor_user_id, actor_api_key_id, event_type, resource_type, resource_id, outcome, request_id, ip_addr, metadata_json, created_at
		FROM audit_logs WHERE `+where+` ORDER BY created_at DESC LIMIT ? OFFSET ?`), qArgs...)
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

func (d *DB) ListAuditChainRecords(ctx context.Context, orgID string, limit int) ([]repository.AuditChainRecord, error) {
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT audit_id, org_id, seq_num, prev_hash, entry_hash, created_at
		FROM audit_chain_hashes WHERE org_id = ? ORDER BY seq_num ASC LIMIT ?`), orgID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.AuditChainRecord
	for rows.Next() {
		var r repository.AuditChainRecord
		if err := rows.Scan(&r.AuditID, &r.OrgID, &r.SeqNum, &r.PrevHash, &r.EntryHash, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) UpsertAuditRetentionPolicy(ctx context.Context, p repository.AuditRetentionPolicy) (repository.AuditRetentionPolicy, error) {
	if p.RetentionDays < 1 || p.RetentionDays > 3650 {
		return repository.AuditRetentionPolicy{}, fmt.Errorf("%w: retention_days must be between 1 and 3650", repository.ErrValidation)
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO audit_retention_policies (org_id, retention_days, siem_forward_enabled, updated_by, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(org_id) DO UPDATE SET
			retention_days = excluded.retention_days,
			siem_forward_enabled = excluded.siem_forward_enabled,
			updated_by = excluded.updated_by,
			updated_at = excluded.updated_at`),
		p.OrgID, p.RetentionDays, p.SIEMForwardEnabled, p.UpdatedBy, now,
	)
	if err != nil {
		return repository.AuditRetentionPolicy{}, err
	}
	return d.GetAuditRetentionPolicy(ctx, p.OrgID)
}

func (d *DB) GetAuditRetentionPolicy(ctx context.Context, orgID string) (repository.AuditRetentionPolicy, error) {
	var p repository.AuditRetentionPolicy
	var fwd int
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT org_id, retention_days, CASE WHEN siem_forward_enabled THEN 1 ELSE 0 END, updated_by, updated_at
		FROM audit_retention_policies WHERE org_id = ?`), orgID).
		Scan(&p.OrgID, &p.RetentionDays, &fwd, &p.UpdatedBy, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.AuditRetentionPolicy{OrgID: orgID, RetentionDays: 365, SIEMForwardEnabled: true}, nil
	}
	if err != nil {
		return repository.AuditRetentionPolicy{}, err
	}
	p.SIEMForwardEnabled = fwd != 0
	return p, nil
}

func (d *DB) PurgeAuditBefore(ctx context.Context, orgID string, cutoff time.Time) (int64, error) {
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM audit_logs WHERE org_id = ? AND created_at < ?`), orgID, cutoff.UTC())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (d *DB) CreateAuditExportJob(ctx context.Context, job repository.AuditExportJob) (repository.AuditExportJob, error) {
	if job.ID == "" {
		job.ID = newEntID("aexp")
	}
	now := time.Now().UTC()
	job.CreatedAt = now
	if job.Status == "" {
		job.Status = "completed"
	}
	if job.DigestSHA256 == "" && job.PayloadText != "" {
		sum := sha256.Sum256([]byte(job.PayloadText))
		job.DigestSHA256 = hex.EncodeToString(sum[:])
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO audit_export_jobs (id, org_id, format, filter_json, status, record_count, digest_sha256, payload_text, created_by, created_at, completed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		job.ID, job.OrgID, job.Format, job.FilterJSON, job.Status, job.RecordCount, job.DigestSHA256, job.PayloadText, job.CreatedBy, now, job.CompletedAt,
	)
	return job, err
}

func (d *DB) GetAuditExportJob(ctx context.Context, orgID, jobID string) (repository.AuditExportJob, error) {
	var j repository.AuditExportJob
	var c sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, format, filter_json, status, record_count, digest_sha256, payload_text, created_by, created_at, completed_at
		FROM audit_export_jobs WHERE org_id = ? AND id = ?`), orgID, jobID).
		Scan(&j.ID, &j.OrgID, &j.Format, &j.FilterJSON, &j.Status, &j.RecordCount, &j.DigestSHA256, &j.PayloadText, &j.CreatedBy, &j.CreatedAt, &c)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.AuditExportJob{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.AuditExportJob{}, err
	}
	if c.Valid {
		t := c.Time
		j.CompletedAt = &t
	}
	return j, nil
}

func (d *DB) ListAuditExportJobs(ctx context.Context, orgID string, limit int) ([]repository.AuditExportJob, error) {
	if limit <= 0 || limit > 100 {
		limit = 25
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, format, filter_json, status, record_count, digest_sha256, '', created_by, created_at, completed_at
		FROM audit_export_jobs WHERE org_id = ? ORDER BY created_at DESC LIMIT ?`), orgID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.AuditExportJob
	for rows.Next() {
		var j repository.AuditExportJob
		var c sql.NullTime
		if err := rows.Scan(&j.ID, &j.OrgID, &j.Format, &j.FilterJSON, &j.Status, &j.RecordCount, &j.DigestSHA256, &j.PayloadText, &j.CreatedBy, &j.CreatedAt, &c); err != nil {
			return nil, err
		}
		if c.Valid {
			t := c.Time
			j.CompletedAt = &t
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// ComputeAuditEntryHash computes the canonical SHA-256 link hash for tamper-evident audit chains.
func ComputeAuditEntryHash(prevHash string, ev repository.AuditEvent) string {
	payload := fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s|%s|%s",
		prevHash, ev.ID, ev.OrgID, ev.ActorUserID, ev.EventType, ev.ResourceType, ev.ResourceID, ev.Outcome, ev.MetadataJSON)
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:])
}
