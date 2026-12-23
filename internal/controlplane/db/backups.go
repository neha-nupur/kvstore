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

	"kvstore/internal/controlplane/repository"
)

var _ repository.BackupRepository = (*DB)(nil)

func newBackupPrefixedID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b[:]))
}

const backupSelectCols = `id, org_id, cluster_id, shard_id, backup_type, status,
	base_backup_id, parent_backup_id, sequence_num, format_version, engine_version,
	snapshot_index, snapshot_term, wal_start_index, wal_end_index, max_committed_hlc,
	storage_backend, manifest_key, size_bytes, plain_sha256, encryption_key_id,
	compression_algo, consistency_model, pitr_min_index, pitr_max_index, manifest_json,
	idempotency_key, request_hash, failure_reason, verified_at, retained_until, deleted_at,
	created_by_user_id, created_by_key_id, started_at, completed_at, created_at, updated_at`

func scanBackupRecord(scanner interface{ Scan(...any) error }) (repository.BackupRecord, error) {
	var rec repository.BackupRecord
	var snapIdx, snapTerm, walStart, walEnd, pitrMin, pitrMax int64
	var verAt, retUntil, delAt, compAt sql.NullTime
	err := scanner.Scan(
		&rec.ID, &rec.OrgID, &rec.ClusterID, &rec.ShardID, &rec.BackupType, &rec.Status,
		&rec.BaseBackupID, &rec.ParentBackupID, &rec.SequenceNum, &rec.FormatVersion, &rec.EngineVersion,
		&snapIdx, &snapTerm, &walStart, &walEnd, &rec.MaxCommittedHLC,
		&rec.StorageBackend, &rec.ManifestKey, &rec.SizeBytes, &rec.PlainSHA256, &rec.EncryptionKeyID,
		&rec.CompressionAlgo, &rec.ConsistencyModel, &pitrMin, &pitrMax, &rec.ManifestJSON,
		&rec.IdempotencyKey, &rec.RequestHash, &rec.FailureReason, &verAt, &retUntil, &delAt,
		&rec.CreatedByUserID, &rec.CreatedByKeyID, &rec.StartedAt, &compAt, &rec.CreatedAt, &rec.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.BackupRecord{}, repository.ErrNotFound
		}
		return repository.BackupRecord{}, err
	}
	if snapIdx >= 0 {
		rec.SnapshotIndex = uint64(snapIdx)
	}
	if snapTerm >= 0 {
		rec.SnapshotTerm = uint64(snapTerm)
	}
	if walStart >= 0 {
		rec.WALStartIndex = uint64(walStart)
	}
	if walEnd >= 0 {
		rec.WALEndIndex = uint64(walEnd)
	}
	if pitrMin >= 0 {
		rec.PITRMinIndex = uint64(pitrMin)
	}
	if pitrMax >= 0 {
		rec.PITRMaxIndex = uint64(pitrMax)
	}
	if verAt.Valid {
		t := verAt.Time.UTC()
		rec.VerifiedAt = &t
	}
	if retUntil.Valid {
		t := retUntil.Time.UTC()
		rec.RetainedUntil = &t
	}
	if delAt.Valid {
		t := delAt.Time.UTC()
		rec.DeletedAt = &t
	}
	if compAt.Valid {
		t := compAt.Time.UTC()
		rec.CompletedAt = &t
	}
	return rec, nil
}

func (d *DB) CreateBackupIdempotent(ctx context.Context, in repository.CreateBackupInput) (repository.BackupRecord, bool, error) {
	if strings.TrimSpace(in.OrgID) == "" || strings.TrimSpace(in.ClusterID) == "" || strings.TrimSpace(in.BackupType) == "" {
		return repository.BackupRecord{}, false, fmt.Errorf("%w: org_id, cluster_id, and backup_type are required", repository.ErrValidation)
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = newBackupPrefixedID("bkp")
	}
	backend := strings.TrimSpace(in.StorageBackend)
	if backend == "" {
		backend = "local"
	}
	idemKey := strings.TrimSpace(in.IdempotencyKey)
	reqHash := strings.TrimSpace(in.RequestHash)

	var out repository.BackupRecord
	var created bool
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var exists int
		err = tx.QueryRowContext(ctx, d.q(`SELECT 1 FROM clusters WHERE id = ? AND org_id = ?`+d.forUpdateClause()), in.ClusterID, in.OrgID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ErrNotFound
		}
		if err != nil {
			return err
		}

		if idemKey != "" {
			existing, err := scanBackupRecord(tx.QueryRowContext(ctx, d.q(`
				SELECT `+backupSelectCols+` FROM backups WHERE cluster_id = ? AND idempotency_key = ?`+d.forUpdateClause()),
				in.ClusterID, idemKey,
			))
			if err == nil {
				if existing.OrgID != in.OrgID {
					return repository.ErrNotFound
				}
				if existing.BackupType != in.BackupType || (reqHash != "" && existing.RequestHash != "" && existing.RequestHash != reqHash) {
					return fmt.Errorf("%w: idempotency_key %q reused with different parameters", repository.ErrConflict, idemKey)
				}
				out = existing
				created = false
				return tx.Commit()
			}
			if !errors.Is(err, repository.ErrNotFound) {
				return err
			}
		}

		now := time.Now().UTC()
		var retainedArg any
		if in.RetainedUntil != nil {
			retainedArg = in.RetainedUntil.UTC()
		}
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO backups (
				id, org_id, cluster_id, shard_id, backup_type, status,
				base_backup_id, parent_backup_id, sequence_num, storage_backend,
				idempotency_key, request_hash, retained_until, created_by_user_id, created_by_key_id,
				started_at, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			id, in.OrgID, in.ClusterID, in.ShardID, in.BackupType, repository.BackupStatusPending,
			in.BaseBackupID, in.ParentBackupID, in.SequenceNum, backend,
			idemKey, reqHash, retainedArg, in.CreatedByUserID, in.CreatedByKeyID,
			now, now, now,
		)
		if err != nil {
			if isUniqueErr(err) {
				return fmt.Errorf("%w: duplicate backup id or idempotency_key", repository.ErrConflict)
			}
			return err
		}
		rec, err := scanBackupRecord(tx.QueryRowContext(ctx, d.q(`SELECT `+backupSelectCols+` FROM backups WHERE id = ?`), id))
		if err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		out = rec
		created = true
		return nil
	})
	return out, created, err
}

func (d *DB) GetBackup(ctx context.Context, orgID, clusterID, backupID string) (repository.BackupRecord, error) {
	return scanBackupRecord(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT `+backupSelectCols+` FROM backups WHERE org_id = ? AND cluster_id = ? AND id = ?`),
		orgID, clusterID, backupID,
	))
}

func (d *DB) ListBackups(ctx context.Context, orgID, clusterID string, limit int) ([]repository.BackupRecord, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var rows *sql.Rows
	var err error
	if strings.TrimSpace(clusterID) != "" {
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT `+backupSelectCols+` FROM backups
			WHERE org_id = ? AND cluster_id = ? AND status <> ?
			ORDER BY created_at DESC LIMIT ?`),
			orgID, clusterID, repository.BackupStatusDeleted, limit,
		)
	} else {
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT `+backupSelectCols+` FROM backups
			WHERE org_id = ? AND status <> ?
			ORDER BY created_at DESC LIMIT ?`),
			orgID, repository.BackupStatusDeleted, limit,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.BackupRecord, 0)
	for rows.Next() {
		rec, err := scanBackupRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func isValidBackupStatusTransition(from, to string) bool {
	if from == to {
		return true
	}
	switch from {
	case repository.BackupStatusPending:
		return to == repository.BackupStatusRunning || to == repository.BackupStatusFailed || to == repository.BackupStatusDeleted
	case repository.BackupStatusRunning:
		return to == repository.BackupStatusVerifying || to == repository.BackupStatusVerified || to == repository.BackupStatusFailed
	case repository.BackupStatusVerifying:
		return to == repository.BackupStatusVerified || to == repository.BackupStatusFailed
	case repository.BackupStatusVerified:
		return to == repository.BackupStatusVerifying || to == repository.BackupStatusExpired || to == repository.BackupStatusDeleted
	case repository.BackupStatusFailed, repository.BackupStatusExpired:
		return to == repository.BackupStatusDeleted || to == repository.BackupStatusVerifying
	default:
		return false
	}
}

func (d *DB) UpdateBackupStatus(ctx context.Context, orgID, clusterID, backupID, status, failureReason string) (repository.BackupRecord, error) {
	var out repository.BackupRecord
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		cur, err := scanBackupRecord(tx.QueryRowContext(ctx, d.q(`
			SELECT `+backupSelectCols+` FROM backups WHERE org_id = ? AND cluster_id = ? AND id = ?`+d.forUpdateClause()),
			orgID, clusterID, backupID,
		))
		if err != nil {
			return err
		}
		if !isValidBackupStatusTransition(cur.Status, status) {
			return fmt.Errorf("%w: invalid backup state transition %q -> %q", repository.ErrConflict, cur.Status, status)
		}
		now := time.Now().UTC()
		var compAt any
		if status == repository.BackupStatusFailed {
			compAt = now
		} else if cur.CompletedAt != nil {
			compAt = *cur.CompletedAt
		}
		_, err = tx.ExecContext(ctx, d.q(`
			UPDATE backups SET status = ?, failure_reason = ?, completed_at = ?, updated_at = ?
			WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			status, failureReason, compAt, now, orgID, clusterID, backupID,
		)
		if err != nil {
			return err
		}
		out, err = scanBackupRecord(tx.QueryRowContext(ctx, d.q(`
			SELECT `+backupSelectCols+` FROM backups WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			orgID, clusterID, backupID,
		))
		if err != nil {
			return err
		}
		return tx.Commit()
	})
	return out, err
}

func (d *DB) MarkBackupVerified(ctx context.Context, orgID, clusterID, backupID string, in repository.UpdateBackupVerifiedInput) (repository.BackupRecord, error) {
	var out repository.BackupRecord
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		cur, err := scanBackupRecord(tx.QueryRowContext(ctx, d.q(`
			SELECT `+backupSelectCols+` FROM backups WHERE org_id = ? AND cluster_id = ? AND id = ?`+d.forUpdateClause()),
			orgID, clusterID, backupID,
		))
		if err != nil {
			return err
		}
		if cur.Status == repository.BackupStatusDeleted {
			return fmt.Errorf("%w: cannot mark deleted backup verified", repository.ErrConflict)
		}
		now := time.Now().UTC()
		_, err = tx.ExecContext(ctx, d.q(`
			UPDATE backups SET
				status = ?,
				base_backup_id = COALESCE(NULLIF(?, ''), base_backup_id),
				parent_backup_id = COALESCE(NULLIF(?, ''), parent_backup_id),
				sequence_num = CASE WHEN ? > 0 THEN ? ELSE sequence_num END,
				format_version = ?, engine_version = ?,
				snapshot_index = ?, snapshot_term = ?, wal_start_index = ?, wal_end_index = ?,
				max_committed_hlc = ?, manifest_key = ?, size_bytes = ?, plain_sha256 = ?,
				encryption_key_id = ?, compression_algo = ?, consistency_model = ?,
				pitr_min_index = ?, pitr_max_index = ?, manifest_json = ?,
				failure_reason = '', verified_at = ?, completed_at = ?, updated_at = ?
			WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			repository.BackupStatusVerified,
			in.BaseBackupID, in.ParentBackupID, in.SequenceNum, in.SequenceNum,
			in.FormatVersion, in.EngineVersion,
			int64(in.SnapshotIndex), int64(in.SnapshotTerm), int64(in.WALStartIndex), int64(in.WALEndIndex),
			in.MaxCommittedHLC, in.ManifestKey, in.SizeBytes, in.PlainSHA256,
			in.EncryptionKeyID, in.CompressionAlgo, in.ConsistencyModel,
			int64(in.PITRMinIndex), int64(in.PITRMaxIndex), in.ManifestJSON,
			in.VerifiedAt.UTC(), in.CompletedAt.UTC(), now,
			orgID, clusterID, backupID,
		)
		if err != nil {
			return err
		}
		out, err = scanBackupRecord(tx.QueryRowContext(ctx, d.q(`
			SELECT `+backupSelectCols+` FROM backups WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			orgID, clusterID, backupID,
		))
		if err != nil {
			return err
		}
		return tx.Commit()
	})
	return out, err
}

func (d *DB) HasDependentBackups(ctx context.Context, orgID, clusterID, backupID string) (bool, error) {
	var cnt int
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT COUNT(*) FROM backups
		WHERE org_id = ? AND cluster_id = ? AND id <> ?
		  AND status NOT IN (?, ?)
		  AND (base_backup_id = ? OR parent_backup_id = ?)`),
		orgID, clusterID, backupID,
		repository.BackupStatusDeleted, repository.BackupStatusExpired,
		backupID, backupID,
	).Scan(&cnt)
	if err != nil {
		return false, err
	}
	return cnt > 0, nil
}

func (d *DB) MarkBackupDeleted(ctx context.Context, orgID, clusterID, backupID string, deletedAt time.Time) (repository.BackupRecord, error) {
	var out repository.BackupRecord
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		_, err = scanBackupRecord(tx.QueryRowContext(ctx, d.q(`
			SELECT `+backupSelectCols+` FROM backups WHERE org_id = ? AND cluster_id = ? AND id = ?`+d.forUpdateClause()),
			orgID, clusterID, backupID,
		))
		if err != nil {
			return err
		}
		var deps int
		if err := tx.QueryRowContext(ctx, d.q(`
			SELECT COUNT(*) FROM backups
			WHERE org_id = ? AND cluster_id = ? AND id <> ?
			  AND status NOT IN (?, ?)
			  AND (base_backup_id = ? OR parent_backup_id = ?)`),
			orgID, clusterID, backupID,
			repository.BackupStatusDeleted, repository.BackupStatusExpired,
			backupID, backupID,
		).Scan(&deps); err != nil {
			return err
		}
		if deps > 0 {
			return fmt.Errorf("%w: backup %q still has %d active dependent incremental backups", repository.ErrConflict, backupID, deps)
		}

		now := time.Now().UTC()
		_, err = tx.ExecContext(ctx, d.q(`
			UPDATE backups SET status = ?, deleted_at = ?, updated_at = ?
			WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			repository.BackupStatusDeleted, deletedAt.UTC(), now, orgID, clusterID, backupID,
		)
		if err != nil {
			return err
		}
		out, err = scanBackupRecord(tx.QueryRowContext(ctx, d.q(`
			SELECT `+backupSelectCols+` FROM backups WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			orgID, clusterID, backupID,
		))
		if err != nil {
			return err
		}
		return tx.Commit()
	})
	return out, err
}

const policySelectCols = `id, org_id, cluster_id, name, enabled,
	full_interval_minutes, incremental_interval_minutes, verify_interval_minutes,
	retention_days, keep_last_full, rpo_target_seconds, rto_target_seconds, storage_backend,
	last_full_backup_at, last_incremental_at, last_verified_at, next_full_due_at, next_incremental_due_at,
	last_run_error, created_at, updated_at`

func scanBackupPolicy(scanner interface{ Scan(...any) error }) (repository.BackupPolicy, error) {
	var p repository.BackupPolicy
	var lf, li, lv, nf, ni sql.NullTime
	err := scanner.Scan(
		&p.ID, &p.OrgID, &p.ClusterID, &p.Name, &p.Enabled,
		&p.FullIntervalMinutes, &p.IncrementalIntervalMinutes, &p.VerifyIntervalMinutes,
		&p.RetentionDays, &p.KeepLastFull, &p.RPOTargetSeconds, &p.RTOTargetSeconds, &p.StorageBackend,
		&lf, &li, &lv, &nf, &ni,
		&p.LastRunError, &p.CreatedAt, &p.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.BackupPolicy{}, repository.ErrNotFound
		}
		return repository.BackupPolicy{}, err
	}
	if lf.Valid {
		t := lf.Time.UTC()
		p.LastFullBackupAt = &t
	}
	if li.Valid {
		t := li.Time.UTC()
		p.LastIncrementalAt = &t
	}
	if lv.Valid {
		t := lv.Time.UTC()
		p.LastVerifiedAt = &t
	}
	if nf.Valid {
		t := nf.Time.UTC()
		p.NextFullDueAt = &t
	}
	if ni.Valid {
		t := ni.Time.UTC()
		p.NextIncrementalDueAt = &t
	}
	return p, nil
}

func (d *DB) UpsertBackupPolicy(ctx context.Context, orgID, clusterID string, in repository.UpsertBackupPolicyInput) (repository.BackupPolicy, error) {
	if strings.TrimSpace(orgID) == "" || strings.TrimSpace(clusterID) == "" {
		return repository.BackupPolicy{}, repository.ErrValidation
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		name = "default"
	}
	if in.FullIntervalMinutes <= 0 {
		in.FullIntervalMinutes = 1440
	}
	if in.IncrementalIntervalMinutes <= 0 {
		in.IncrementalIntervalMinutes = 60
	}
	if in.VerifyIntervalMinutes <= 0 {
		in.VerifyIntervalMinutes = 360
	}
	if in.RetentionDays <= 0 {
		in.RetentionDays = 30
	}
	if in.KeepLastFull <= 0 {
		in.KeepLastFull = 3
	}
	if in.RPOTargetSeconds <= 0 {
		in.RPOTargetSeconds = 3600
	}
	if in.RTOTargetSeconds <= 0 {
		in.RTOTargetSeconds = 900
	}
	backend := strings.TrimSpace(in.StorageBackend)
	if backend == "" {
		backend = "local"
	}

	var out repository.BackupPolicy
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var exists int
		err = tx.QueryRowContext(ctx, d.q(`SELECT 1 FROM clusters WHERE id = ? AND org_id = ?`), clusterID, orgID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ErrNotFound
		}
		if err != nil {
			return err
		}

		now := time.Now().UTC()
		nextFull := now.Add(time.Duration(in.FullIntervalMinutes) * time.Minute)
		nextInc := now.Add(time.Duration(in.IncrementalIntervalMinutes) * time.Minute)
		id := newBackupPrefixedID("bpol")
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO backup_policies (
				id, org_id, cluster_id, name, enabled,
				full_interval_minutes, incremental_interval_minutes, verify_interval_minutes,
				retention_days, keep_last_full, rpo_target_seconds, rto_target_seconds, storage_backend,
				next_full_due_at, next_incremental_due_at, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(cluster_id) DO UPDATE SET
				name = excluded.name,
				enabled = excluded.enabled,
				full_interval_minutes = excluded.full_interval_minutes,
				incremental_interval_minutes = excluded.incremental_interval_minutes,
				verify_interval_minutes = excluded.verify_interval_minutes,
				retention_days = excluded.retention_days,
				keep_last_full = excluded.keep_last_full,
				rpo_target_seconds = excluded.rpo_target_seconds,
				rto_target_seconds = excluded.rto_target_seconds,
				storage_backend = excluded.storage_backend,
				next_full_due_at = COALESCE(backup_policies.next_full_due_at, excluded.next_full_due_at),
				next_incremental_due_at = COALESCE(backup_policies.next_incremental_due_at, excluded.next_incremental_due_at),
				updated_at = excluded.updated_at`),
			id, orgID, clusterID, name, in.Enabled,
			in.FullIntervalMinutes, in.IncrementalIntervalMinutes, in.VerifyIntervalMinutes,
			in.RetentionDays, in.KeepLastFull, in.RPOTargetSeconds, in.RTOTargetSeconds, backend,
			nextFull, nextInc, now, now,
		)
		if err != nil {
			return err
		}
		out, err = scanBackupPolicy(tx.QueryRowContext(ctx, d.q(`
			SELECT `+policySelectCols+` FROM backup_policies WHERE org_id = ? AND cluster_id = ?`),
			orgID, clusterID,
		))
		if err != nil {
			return err
		}
		return tx.Commit()
	})
	return out, err
}

func (d *DB) GetBackupPolicy(ctx context.Context, orgID, clusterID string) (repository.BackupPolicy, error) {
	return scanBackupPolicy(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT `+policySelectCols+` FROM backup_policies WHERE org_id = ? AND cluster_id = ?`),
		orgID, clusterID,
	))
}

func (d *DB) ListEnabledBackupPolicies(ctx context.Context) ([]repository.BackupPolicy, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT `+policySelectCols+` FROM backup_policies WHERE enabled = ? ORDER BY updated_at ASC`),
		true,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.BackupPolicy, 0)
	for rows.Next() {
		p, err := scanBackupPolicy(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (d *DB) UpdatePolicyRunTimes(ctx context.Context, clusterID string, fullAt, incAt, verifyAt, nextFull, nextInc *time.Time, runErr string) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE backup_policies SET
			last_full_backup_at = COALESCE(?, last_full_backup_at),
			last_incremental_at = COALESCE(?, last_incremental_at),
			last_verified_at = COALESCE(?, last_verified_at),
			next_full_due_at = COALESCE(?, next_full_due_at),
			next_incremental_due_at = COALESCE(?, next_incremental_due_at),
			last_run_error = ?,
			updated_at = ?
		WHERE cluster_id = ?`),
		fullAt, incAt, verifyAt, nextFull, nextInc, runErr, now, clusterID,
	)
	return err
}

const restoreSelectCols = `id, org_id, cluster_id, backup_id, mode, status,
	target_dir, target_node_id, target_index, target_hlc, idempotency_key, request_hash,
	plan_json, report_json, failure_reason, worker_id, fence_token, lease_expires_at,
	initiated_by_user_id, initiated_by_key_id, started_at, completed_at, created_at, updated_at`

func scanRestoreOperation(scanner interface{ Scan(...any) error }) (repository.RestoreOperation, error) {
	var r repository.RestoreOperation
	var nodeID, targetIdx int64
	var leaseExp, compAt sql.NullTime
	err := scanner.Scan(
		&r.ID, &r.OrgID, &r.ClusterID, &r.BackupID, &r.Mode, &r.Status,
		&r.TargetDir, &nodeID, &targetIdx, &r.TargetHLC, &r.IdempotencyKey, &r.RequestHash,
		&r.PlanJSON, &r.ReportJSON, &r.FailureReason, &r.WorkerID, &r.FenceToken, &leaseExp,
		&r.InitiatedByUserID, &r.InitiatedByKeyID, &r.StartedAt, &compAt, &r.CreatedAt, &r.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.RestoreOperation{}, repository.ErrNotFound
		}
		return repository.RestoreOperation{}, err
	}
	if nodeID >= 0 {
		r.TargetNodeID = uint64(nodeID)
	}
	if targetIdx >= 0 {
		r.TargetIndex = uint64(targetIdx)
	}
	if leaseExp.Valid {
		t := leaseExp.Time.UTC()
		r.LeaseExpiresAt = &t
	}
	if compAt.Valid {
		t := compAt.Time.UTC()
		r.CompletedAt = &t
	}
	return r, nil
}

func (d *DB) CreateRestoreIdempotent(ctx context.Context, in repository.CreateRestoreInput) (repository.RestoreOperation, bool, error) {
	if strings.TrimSpace(in.OrgID) == "" || strings.TrimSpace(in.ClusterID) == "" || strings.TrimSpace(in.BackupID) == "" {
		return repository.RestoreOperation{}, false, repository.ErrValidation
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = newBackupPrefixedID("rst")
	}
	idemKey := strings.TrimSpace(in.IdempotencyKey)
	reqHash := strings.TrimSpace(in.RequestHash)

	var out repository.RestoreOperation
	var created bool
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var bStatus string
		err = tx.QueryRowContext(ctx, d.q(`SELECT status FROM backups WHERE id = ? AND org_id = ? AND cluster_id = ?`), in.BackupID, in.OrgID, in.ClusterID).Scan(&bStatus)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ErrNotFound
		}
		if err != nil {
			return err
		}
		if bStatus != repository.BackupStatusVerified {
			return fmt.Errorf("%w: backup %q status is %q (must be verified before restore)", repository.ErrPreconditionFailed, in.BackupID, bStatus)
		}

		if idemKey != "" {
			existing, err := scanRestoreOperation(tx.QueryRowContext(ctx, d.q(`
				SELECT `+restoreSelectCols+` FROM restore_operations WHERE cluster_id = ? AND idempotency_key = ?`+d.forUpdateClause()),
				in.ClusterID, idemKey,
			))
			if err == nil {
				if existing.OrgID != in.OrgID {
					return repository.ErrNotFound
				}
				if existing.Mode != in.Mode || (reqHash != "" && existing.RequestHash != "" && existing.RequestHash != reqHash) {
					return fmt.Errorf("%w: restore idempotency_key %q reused with different parameters", repository.ErrConflict, idemKey)
				}
				out = existing
				created = false
				return tx.Commit()
			}
			if !errors.Is(err, repository.ErrNotFound) {
				return err
			}
		}

		now := time.Now().UTC()
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO restore_operations (
				id, org_id, cluster_id, backup_id, mode, status,
				target_dir, target_node_id, target_index, target_hlc,
				idempotency_key, request_hash, initiated_by_user_id, initiated_by_key_id,
				started_at, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			id, in.OrgID, in.ClusterID, in.BackupID, in.Mode, repository.RestoreStatusRequested,
			in.TargetDir, int64(in.TargetNodeID), int64(in.TargetIndex), in.TargetHLC,
			idemKey, reqHash, in.InitiatedByUserID, in.InitiatedByKeyID,
			now, now, now,
		)
		if err != nil {
			if isUniqueErr(err) {
				return fmt.Errorf("%w: duplicate backup id or idempotency_key", repository.ErrConflict)
			}
			return err
		}
		out, err = scanRestoreOperation(tx.QueryRowContext(ctx, d.q(`SELECT `+restoreSelectCols+` FROM restore_operations WHERE id = ?`), id))
		if err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		created = true
		return nil
	})
	return out, created, err
}

func (d *DB) GetRestoreOperation(ctx context.Context, orgID, clusterID, restoreID string) (repository.RestoreOperation, error) {
	return scanRestoreOperation(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT `+restoreSelectCols+` FROM restore_operations WHERE org_id = ? AND cluster_id = ? AND id = ?`),
		orgID, clusterID, restoreID,
	))
}

func (d *DB) ListRestoreOperations(ctx context.Context, orgID, clusterID string, limit int) ([]repository.RestoreOperation, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var rows *sql.Rows
	var err error
	if strings.TrimSpace(clusterID) != "" {
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT `+restoreSelectCols+` FROM restore_operations WHERE org_id = ? AND cluster_id = ? ORDER BY created_at DESC LIMIT ?`),
			orgID, clusterID, limit,
		)
	} else {
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT `+restoreSelectCols+` FROM restore_operations WHERE org_id = ? ORDER BY created_at DESC LIMIT ?`),
			orgID, limit,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.RestoreOperation, 0)
	for rows.Next() {
		r, err := scanRestoreOperation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func isValidRestoreTransition(from, to string) bool {
	switch from {
	case repository.RestoreStatusCompleted, repository.RestoreStatusFailed, repository.RestoreStatusCancelled:
		return false
	case repository.RestoreStatusRequested:
		return to == repository.RestoreStatusValidating || to == repository.RestoreStatusValidated || to == repository.RestoreStatusStaging || to == repository.RestoreStatusRestoring || to == repository.RestoreStatusFailed || to == repository.RestoreStatusCancelled
	case repository.RestoreStatusValidating:
		return to == repository.RestoreStatusValidated || to == repository.RestoreStatusFailed || to == repository.RestoreStatusCancelled
	case repository.RestoreStatusValidated:
		return to == repository.RestoreStatusStaging || to == repository.RestoreStatusRestoring || to == repository.RestoreStatusCompleted || to == repository.RestoreStatusFailed || to == repository.RestoreStatusCancelled
	case repository.RestoreStatusStaging:
		return to == repository.RestoreStatusRestoring || to == repository.RestoreStatusVerifying || to == repository.RestoreStatusFailed
	case repository.RestoreStatusRestoring:
		return to == repository.RestoreStatusVerifying || to == repository.RestoreStatusCompleted || to == repository.RestoreStatusFailed
	case repository.RestoreStatusVerifying:
		return to == repository.RestoreStatusCompleted || to == repository.RestoreStatusFailed
	default:
		return false
	}
}

func (d *DB) TransitionRestoreState(ctx context.Context, orgID, clusterID, restoreID, fromStatus, toStatus, planJSON, reportJSON, failureReason string, fenceToken int64) (repository.RestoreOperation, error) {
	if planJSON == "" {
		planJSON = "{}"
	}
	if reportJSON == "" {
		reportJSON = "{}"
	}
	var out repository.RestoreOperation
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		cur, err := scanRestoreOperation(tx.QueryRowContext(ctx, d.q(`
			SELECT `+restoreSelectCols+` FROM restore_operations WHERE org_id = ? AND cluster_id = ? AND id = ?`+d.forUpdateClause()),
			orgID, clusterID, restoreID,
		))
		if err != nil {
			return err
		}
		if cur.FenceToken > 0 && fenceToken > 0 && cur.FenceToken > fenceToken {
			return repository.ErrStaleWorker
		}
		if fromStatus != "" && cur.Status != fromStatus {
			return fmt.Errorf("%w: restore state changed concurrently (%q != %q)", repository.ErrConflict, cur.Status, fromStatus)
		}
		if !isValidRestoreTransition(cur.Status, toStatus) {
			return fmt.Errorf("%w: invalid restore transition %q -> %q", repository.ErrConflict, cur.Status, toStatus)
		}
		now := time.Now().UTC()
		var compAt any
		if toStatus == repository.RestoreStatusCompleted || toStatus == repository.RestoreStatusFailed || toStatus == repository.RestoreStatusCancelled {
			compAt = now
		}
		nextFence := cur.FenceToken
		if fenceToken > nextFence {
			nextFence = fenceToken
		}
		_, err = tx.ExecContext(ctx, d.q(`
			UPDATE restore_operations SET
				status = ?, plan_json = COALESCE(NULLIF(?, '{}'), plan_json),
				report_json = COALESCE(NULLIF(?, '{}'), report_json),
				failure_reason = ?, fence_token = ?, completed_at = ?, updated_at = ?
			WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			toStatus, planJSON, reportJSON, failureReason, nextFence, compAt, now,
			orgID, clusterID, restoreID,
		)
		if err != nil {
			return err
		}
		out, err = scanRestoreOperation(tx.QueryRowContext(ctx, d.q(`
			SELECT `+restoreSelectCols+` FROM restore_operations WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			orgID, clusterID, restoreID,
		))
		if err != nil {
			return err
		}
		return tx.Commit()
	})
	return out, err
}

func (d *DB) AcquireBackupLock(ctx context.Context, lockKey, workerID string, ttl time.Duration) (repository.BackupWorkerLock, error) {
	if strings.TrimSpace(lockKey) == "" || strings.TrimSpace(workerID) == "" {
		return repository.BackupWorkerLock{}, repository.ErrValidation
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	var out repository.BackupWorkerLock
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		now := time.Now().UTC()
		var curOwner string
		var curFence int64
		var curExp time.Time
		scanErr := tx.QueryRowContext(ctx, d.q(`
			SELECT owner_worker_id, fence_token, lease_expires_at
			FROM backup_worker_locks WHERE lock_key = ?`+d.forUpdateClause()),
			lockKey,
		).Scan(&curOwner, &curFence, &curExp)

		nextFence := int64(1)
		switch {
		case errors.Is(scanErr, sql.ErrNoRows):
		case scanErr != nil:
			return scanErr
		default:
			if curExp.After(now) && curOwner != workerID {
				return fmt.Errorf("%w: backup lock %q held by %s until %s", repository.ErrClusterLocked, lockKey, curOwner, curExp.UTC().Format(time.RFC3339))
			}
			nextFence = curFence + 1
		}

		exp := now.Add(ttl)
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO backup_worker_locks (lock_key, owner_worker_id, fence_token, lease_expires_at, acquired_at, renewed_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(lock_key) DO UPDATE SET
				owner_worker_id = excluded.owner_worker_id,
				fence_token = excluded.fence_token,
				lease_expires_at = excluded.lease_expires_at,
				renewed_at = excluded.renewed_at`),
			lockKey, workerID, nextFence, exp, now, now,
		)
		if err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		out = repository.BackupWorkerLock{
			LockKey:        lockKey,
			OwnerWorkerID:  workerID,
			FenceToken:     nextFence,
			LeaseExpiresAt: exp,
		}
		return nil
	})
	return out, err
}

func (d *DB) RenewBackupLock(ctx context.Context, lockKey, workerID string, fenceToken int64, ttl time.Duration) (repository.BackupWorkerLock, error) {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	var out repository.BackupWorkerLock
	err := runTxRetry(ctx, func() error {
		now := time.Now().UTC()
		exp := now.Add(ttl)
		res, err := d.SQL.ExecContext(ctx, d.q(`
			UPDATE backup_worker_locks
			SET lease_expires_at = ?, renewed_at = ?
			WHERE lock_key = ? AND owner_worker_id = ? AND fence_token = ? AND lease_expires_at > ?`),
			exp, now, lockKey, workerID, fenceToken, now,
		)
		if err != nil {
			return err
		}
		aff, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if aff == 0 {
			return repository.ErrStaleWorker
		}
		out = repository.BackupWorkerLock{
			LockKey:        lockKey,
			OwnerWorkerID:  workerID,
			FenceToken:     fenceToken,
			LeaseExpiresAt: exp,
		}
		return nil
	})
	return out, err
}

func (d *DB) ReleaseBackupLock(ctx context.Context, lockKey, workerID string, fenceToken int64) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		DELETE FROM backup_worker_locks
		WHERE lock_key = ? AND owner_worker_id = ? AND fence_token = ?`),
		lockKey, workerID, fenceToken,
	)
	return err
}

func (d *DB) GetBackupObservability(ctx context.Context, orgID, clusterID string) (repository.BackupObservabilitySummary, error) {
	summary := repository.BackupObservabilitySummary{
		ClusterID:     clusterID,
		StorageStatus: "configured",
	}
	backups, err := d.ListBackups(ctx, orgID, clusterID, 200)
	if err != nil {
		return summary, err
	}
	now := time.Now().UTC()
	for _, b := range backups {
		summary.TotalBackups++
		summary.TotalStoredBytes += b.SizeBytes
		switch b.Status {
		case repository.BackupStatusVerified:
			summary.VerifiedBackups++
			if summary.LatestVerifiedID == "" && b.CompletedAt != nil {
				t := *b.CompletedAt
				summary.LatestVerifiedID = b.ID
				summary.LatestVerifiedAt = &t
				summary.LatestSnapshotIndex = b.SnapshotIndex
				summary.LatestWALEndIndex = b.WALEndIndex
				lag := int64(now.Sub(t).Seconds())
				if lag < 0 {
					lag = 0
				}
				summary.MeasuredRPOLagSeconds = &lag
			}
			if b.BackupType == "full" && summary.LatestFullAt == nil && b.CompletedAt != nil {
				t := *b.CompletedAt
				summary.LatestFullAt = &t
			}
		case repository.BackupStatusFailed:
			summary.FailedBackups++
		}
	}

	if pol, err := d.GetBackupPolicy(ctx, orgID, clusterID); err == nil {
		summary.ActivePolicyEnabled = pol.Enabled
		summary.RPOTargetSeconds = &pol.RPOTargetSeconds
		summary.RTOTargetSeconds = &pol.RTOTargetSeconds
		if summary.MeasuredRPOLagSeconds != nil && *summary.MeasuredRPOLagSeconds > int64(pol.RPOTargetSeconds) {
			summary.RPOBreached = true
			summary.Alerts = append(summary.Alerts, fmt.Sprintf("RPO breached: last verified backup lag (%ds) exceeds target (%ds)", *summary.MeasuredRPOLagSeconds, pol.RPOTargetSeconds))
		} else if pol.Enabled && summary.LatestVerifiedAt == nil {
			summary.RPOBreached = true
			summary.Alerts = append(summary.Alerts, "RPO unfulfilled: policy enabled but no verified backup exists")
		}
		if pol.LastRunError != "" {
			summary.Alerts = append(summary.Alerts, "Scheduled policy error: "+pol.LastRunError)
		}
	}

	restores, err := d.ListRestoreOperations(ctx, orgID, clusterID, 20)
	if err == nil {
		for _, r := range restores {
			if r.Status == repository.RestoreStatusCompleted && r.CompletedAt != nil {
				rto := r.CompletedAt.Sub(r.StartedAt).Seconds()
				if rto < 0 {
					rto = 0
				}
				summary.LastRestoreRTOSeconds = &rto
				break
			}
		}
	}
	if summary.FailedBackups > 0 {
		summary.Alerts = append(summary.Alerts, fmt.Sprintf("%d failed backup(s) recorded", summary.FailedBackups))
	}
	return summary, nil
}
