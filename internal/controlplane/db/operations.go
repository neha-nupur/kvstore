package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

var errRetryIdempotency = errors.New("retry idempotency lookup")

func isRetryableTxErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errRetryIdempotency) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "40001") ||
		strings.Contains(msg, "could not serialize access") ||
		strings.Contains(msg, "deadlock detected") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database is locked")
}

func runTxRetry(ctx context.Context, fn func() error) error {
	const maxAttempts = 10
	backoff := 8 * time.Millisecond
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := fn()
		if err == nil || !isRetryableTxErr(err) {
			return err
		}
		lastErr = err
		if attempt == maxAttempts-1 {
			break
		}
		jitter := time.Duration(attempt%3+1) * time.Millisecond
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff + jitter):
			if backoff < 50*time.Millisecond {
				backoff *= 2
			}
		}
	}
	return lastErr
}

var _ repository.OperationRepository = (*DB)(nil)

const operationSelectCols = `id, org_id, project_id, environment_id, cluster_id,
	COALESCE(target_node_id, ''), target_raft_node_id, op_type, requested_json, request_hash,
	idempotency_key, idempotency_expires_at, state, attempt, fence_token, worker_id,
	deadline_at, result_json, failure_code, failure_message, reconcile_reason,
	reconciled_at, raft_term, observed_config_json, initiated_by_user_id,
	initiated_by_key_id, started_at, completed_at, created_at, updated_at`

func scanClusterOperation(row interface{ Scan(dest ...any) error }) (repository.ClusterOperation, error) {
	var op repository.ClusterOperation
	var reconciledAt, startedAt, completedAt sql.NullTime
	var raftTerm int64
	err := row.Scan(
		&op.ID, &op.OrgID, &op.ProjectID, &op.EnvironmentID, &op.ClusterID,
		&op.TargetNodeID, &op.TargetRaftNodeID, &op.OpType, &op.RequestedJSON, &op.RequestHash,
		&op.IdempotencyKey, &op.IdempotencyExpiresAt, &op.State, &op.Attempt, &op.FenceToken, &op.WorkerID,
		&op.DeadlineAt, &op.ResultJSON, &op.FailureCode, &op.FailureMessage, &op.ReconcileReason,
		&reconciledAt, &raftTerm, &op.ObservedConfigJSON, &op.InitiatedByUserID,
		&op.InitiatedByKeyID, &startedAt, &completedAt, &op.CreatedAt, &op.UpdatedAt,
	)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	if raftTerm > 0 {
		op.RaftTerm = uint64(raftTerm)
	}
	if reconciledAt.Valid {
		t := reconciledAt.Time.UTC()
		op.ReconciledAt = &t
	}
	if startedAt.Valid {
		t := startedAt.Time.UTC()
		op.StartedAt = &t
	}
	if completedAt.Valid {
		t := completedAt.Time.UTC()
		op.CompletedAt = &t
	}
	return op, nil
}

func validateJSONObject(raw, field string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "{}", nil
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || obj == nil {
		return "", fmt.Errorf("%w: %s must be a valid JSON object", repository.ErrValidation, field)
	}
	return trimmed, nil
}

func (d *DB) CreateOrGetClusterOperation(ctx context.Context, orgID, clusterID string, in repository.CreateClusterOperationInput) (repository.ClusterOperation, bool, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterOperation{}, false, err
	}
	if !repository.IsValidClusterOpType(in.OpType) {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: unsupported operation type %q", repository.ErrValidation, in.OpType)
	}
	idemKey := strings.TrimSpace(in.IdempotencyKey)
	if idemKey == "" || len(idemKey) > 128 {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: idempotency_key must be 1-128 characters", repository.ErrValidation)
	}
	reqHash := strings.TrimSpace(in.RequestHash)
	if len(reqHash) != 64 {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: request_hash must be a 64-char SHA-256 hex digest", repository.ErrValidation)
	}
	reqJSON, err := validateJSONObject(in.RequestedJSON, "requested_json")
	if err != nil {
		return repository.ClusterOperation{}, false, err
	}
	if in.DeadlineAt.IsZero() {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: deadline_at is required", repository.ErrValidation)
	}
	idemTTL := in.IdempotencyTTL
	if idemTTL <= 0 {
		idemTTL = 24 * time.Hour
	}

	var outOp repository.ClusterOperation
	var outCreated bool
	err = runTxRetry(ctx, func() error {
		var txErr error
		outOp, outCreated, txErr = d.createOrGetClusterOperationTx(ctx, orgID, clusterID, in, idemKey, reqHash, reqJSON, idemTTL)
		return txErr
	})
	if errors.Is(err, errRetryIdempotency) {
		err = fmt.Errorf("%w: duplicate idempotency_key or concurrent active cluster operation", repository.ErrConflict)
	}
	return outOp, outCreated, err
}

func (d *DB) createOrGetClusterOperationTx(
	ctx context.Context,
	orgID, clusterID string,
	in repository.CreateClusterOperationInput,
	idemKey, reqHash, reqJSON string,
	idemTTL time.Duration,
) (repository.ClusterOperation, bool, error) {
	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.ClusterOperation{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	// Verify tenant-owned cluster exists and is not archived.
	var projectID, envID, clStatus string
	var archivedAt sql.NullTime
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT project_id, environment_id, archived_at, status
		FROM clusters
		WHERE id = ? AND org_id = ?`+d.forUpdateClause()),
		clusterID, orgID,
	).Scan(&projectID, &envID, &archivedAt, &clStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterOperation{}, false, repository.ErrNotFound
	}
	if err != nil {
		return repository.ClusterOperation{}, false, err
	}
	if archivedAt.Valid || clStatus == "archived" {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: cluster is archived", repository.ErrPreconditionFailed)
	}

	// Verify target_node_id ownership if specified.
	var targetNodeArg any
	if strings.TrimSpace(in.TargetNodeID) != "" {
		var foundID string
		var raftID int64
		err = tx.QueryRowContext(ctx, d.q(`
			SELECT id, raft_node_id FROM nodes WHERE id = ? AND cluster_id = ?`),
			strings.TrimSpace(in.TargetNodeID), clusterID,
		).Scan(&foundID, &raftID)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ClusterOperation{}, false, repository.ErrNotFound
		}
		if err != nil {
			return repository.ClusterOperation{}, false, err
		}
		targetNodeArg = foundID
		if in.TargetRaftNodeID == 0 {
			in.TargetRaftNodeID = raftID
		}
	}

	now := time.Now().UTC()

	// Check existing idempotency record scoped to (cluster_id, idempotency_key).
	existing, err := scanClusterOperation(tx.QueryRowContext(ctx, d.q(`
		SELECT `+operationSelectCols+`
		FROM cluster_operations
		WHERE cluster_id = ? AND idempotency_key = ?`+d.forUpdateClause()),
		clusterID, idemKey,
	))
	if err == nil {
		if existing.OpType != in.OpType || existing.RequestHash != reqHash {
			return repository.ClusterOperation{}, false, fmt.Errorf("%w: idempotency_key %q was already used with different operation parameters", repository.ErrConflict, idemKey)
		}
		if now.After(existing.IdempotencyExpiresAt) && existing.State.IsTerminal() {
			return repository.ClusterOperation{}, false, fmt.Errorf("%w: idempotency_key %q has expired; supply a new idempotency_key", repository.ErrConflict, idemKey)
		}
		return existing, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterOperation{}, false, err
	}

	// Enforce single active/pending_reconciliation operation per cluster.
	var activeID string
	var activeState string
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT id, state FROM cluster_operations
		WHERE cluster_id = ? AND state IN (
			'accepted', 'running', 'waiting_for_catchup', 'transferring_leadership',
			'applying_membership_change', 'verifying', 'pending_reconciliation'
		)
		LIMIT 1`+d.forUpdateClause()),
		clusterID,
	).Scan(&activeID, &activeState)
	if err == nil {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: cluster already has unresolved operation %s in state %s", repository.ErrConflict, activeID, activeState)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterOperation{}, false, err
	}

	op := repository.ClusterOperation{
		ID:                   newID("op"),
		OrgID:                orgID,
		ProjectID:            projectID,
		EnvironmentID:        envID,
		ClusterID:            clusterID,
		TargetNodeID:         strings.TrimSpace(in.TargetNodeID),
		TargetRaftNodeID:     in.TargetRaftNodeID,
		OpType:               in.OpType,
		RequestedJSON:        reqJSON,
		RequestHash:          reqHash,
		IdempotencyKey:       idemKey,
		IdempotencyExpiresAt: now.Add(idemTTL),
		State:                repository.OpStateAccepted,
		Attempt:              0,
		FenceToken:           0,
		DeadlineAt:           in.DeadlineAt.UTC(),
		ResultJSON:           "{}",
		ObservedConfigJSON:   "{}",
		InitiatedByUserID:    strings.TrimSpace(in.InitiatedByUserID),
		InitiatedByKeyID:     strings.TrimSpace(in.InitiatedByKeyID),
		CreatedAt:            now,
		UpdatedAt:            now,
	}

	_, err = tx.ExecContext(ctx, d.q(`
		INSERT INTO cluster_operations (
			id, org_id, project_id, environment_id, cluster_id,
			target_node_id, target_raft_node_id, op_type, requested_json, request_hash,
			idempotency_key, idempotency_expires_at, state, attempt, fence_token, worker_id,
			deadline_at, result_json, failure_code, failure_message, reconcile_reason,
			raft_term, observed_config_json, initiated_by_user_id, initiated_by_key_id,
			created_at, updated_at
		) VALUES (
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?,
			?, ?, ?, ?, ?, '',
			?, ?, '', '', '',
			0, ?, ?, ?,
			?, ?
		)`),
		op.ID, op.OrgID, op.ProjectID, op.EnvironmentID, op.ClusterID,
		targetNodeArg, op.TargetRaftNodeID, string(op.OpType), op.RequestedJSON, op.RequestHash,
		op.IdempotencyKey, op.IdempotencyExpiresAt, string(op.State), op.Attempt, op.FenceToken,
		op.DeadlineAt, op.ResultJSON,
		op.ObservedConfigJSON, op.InitiatedByUserID, op.InitiatedByKeyID,
		op.CreatedAt, op.UpdatedAt,
	)
	if err != nil {
		if isUniqueErr(err) {
			// Under PostgreSQL Serializable isolation, a concurrent transaction may commit
			// while FOR UPDATE blocked on clusters, leaving our snapshot stale; retry once
			// with a fresh snapshot so idempotency / active-op checks inspect committed rows.
			return repository.ClusterOperation{}, false, errRetryIdempotency
		}
		return repository.ClusterOperation{}, false, err
	}

	if err := tx.Commit(); err != nil {
		return repository.ClusterOperation{}, false, err
	}
	return op, true, nil
}

func (d *DB) GetClusterOperation(ctx context.Context, orgID, clusterID, opID string) (repository.ClusterOperation, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterOperation{}, err
	}
	op, err := scanClusterOperation(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT `+operationSelectCols+`
		FROM cluster_operations
		WHERE id = ? AND cluster_id = ? AND org_id = ?`),
		opID, clusterID, orgID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterOperation{}, repository.ErrNotFound
	}
	return op, err
}

func (d *DB) ListClusterOperations(ctx context.Context, orgID, clusterID string, filter repository.OperationFilter, opts repository.ListOptions) (repository.Page[repository.ClusterOperation], error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Page[repository.ClusterOperation]{}, err
	}
	var exists string
	err := d.SQL.QueryRowContext(ctx, d.q(`SELECT id FROM clusters WHERE id = ? AND org_id = ?`), clusterID, orgID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Page[repository.ClusterOperation]{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.Page[repository.ClusterOperation]{}, err
	}

	limit, offset := normalizePage(opts)
	where := "cluster_id = ? AND org_id = ?"
	args := []any{clusterID, orgID}
	if filter.State != "" {
		where += " AND state = ?"
		args = append(args, string(filter.State))
	}

	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM cluster_operations WHERE `+where), args...).Scan(&total); err != nil {
		return repository.Page[repository.ClusterOperation]{}, err
	}

	queryArgs := append(append([]any{}, args...), limit, offset)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT `+operationSelectCols+`
		FROM cluster_operations
		WHERE `+where+`
		ORDER BY created_at DESC, id DESC
		LIMIT ? OFFSET ?`),
		queryArgs...,
	)
	if err != nil {
		return repository.Page[repository.ClusterOperation]{}, err
	}
	defer rows.Close()

	items := make([]repository.ClusterOperation, 0)
	for rows.Next() {
		op, err := scanClusterOperation(rows)
		if err != nil {
			return repository.Page[repository.ClusterOperation]{}, err
		}
		items = append(items, op)
	}
	return repository.Page[repository.ClusterOperation]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) ListRecoverableOperations(ctx context.Context, limit int) ([]repository.ClusterOperation, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT `+operationSelectCols+`
		FROM cluster_operations
		WHERE state IN (
			'accepted', 'running', 'waiting_for_catchup', 'transferring_leadership',
			'applying_membership_change', 'verifying', 'pending_reconciliation'
		)
		ORDER BY created_at ASC
		LIMIT ?`),
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []repository.ClusterOperation
	for rows.Next() {
		op, err := scanClusterOperation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, op)
	}
	return out, rows.Err()
}

func (d *DB) TransitionClusterOperation(ctx context.Context, orgID, clusterID, opID string, tr repository.OperationTransition) (repository.ClusterOperation, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterOperation{}, err
	}
	var out repository.ClusterOperation
	err := runTxRetry(ctx, func() error {
		var txErr error
		out, txErr = d.transitionClusterOperationTx(ctx, orgID, clusterID, opID, tr)
		return txErr
	})
	return out, err
}

func (d *DB) transitionClusterOperationTx(ctx context.Context, orgID, clusterID, opID string, tr repository.OperationTransition) (repository.ClusterOperation, error) {
	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := scanClusterOperation(tx.QueryRowContext(ctx, d.q(`
		SELECT `+operationSelectCols+`
		FROM cluster_operations
		WHERE id = ? AND cluster_id = ? AND org_id = ?`+d.forUpdateClause()),
		opID, clusterID, orgID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterOperation{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.ClusterOperation{}, err
	}

	if tr.RequireFenceMatch && cur.FenceToken != tr.ExpectedFenceToken {
		return repository.ClusterOperation{}, fmt.Errorf("%w: expected fence_token %d, current is %d", repository.ErrStaleWorker, tr.ExpectedFenceToken, cur.FenceToken)
	}
	if err := repository.ValidateOperationTransition(cur.State, tr.NextState); err != nil {
		return repository.ClusterOperation{}, err
	}

	now := time.Now().UTC()
	cur.State = tr.NextState
	if tr.IncrementAttempt {
		cur.Attempt++
	}
	if tr.RequestedJSON != nil {
		val, err := validateJSONObject(*tr.RequestedJSON, "requested_json")
		if err != nil {
			return repository.ClusterOperation{}, err
		}
		cur.RequestedJSON = val
	}
	if tr.ResultJSON != nil {
		val, err := validateJSONObject(*tr.ResultJSON, "result_json")
		if err != nil {
			return repository.ClusterOperation{}, err
		}
		cur.ResultJSON = val
	}
	if tr.FailureCode != nil {
		cur.FailureCode = strings.TrimSpace(*tr.FailureCode)
	}
	if tr.FailureMessage != nil {
		cur.FailureMessage = strings.TrimSpace(*tr.FailureMessage)
	}
	if tr.ReconcileReason != nil {
		cur.ReconcileReason = strings.TrimSpace(*tr.ReconcileReason)
	}
	if tr.ReconciledAt != nil {
		t := tr.ReconciledAt.UTC()
		cur.ReconciledAt = &t
	}
	if tr.RaftTerm != nil {
		cur.RaftTerm = *tr.RaftTerm
	}
	if tr.ObservedConfigJSON != nil {
		val, err := validateJSONObject(*tr.ObservedConfigJSON, "observed_config_json")
		if err != nil {
			return repository.ClusterOperation{}, err
		}
		cur.ObservedConfigJSON = val
	}
	if tr.SetStartedAt && cur.StartedAt == nil {
		cur.StartedAt = &now
	}
	if tr.SetCompletedAt || tr.NextState.IsTerminal() {
		cur.CompletedAt = &now
	}
	cur.UpdatedAt = now

	_, err = tx.ExecContext(ctx, d.q(`
		UPDATE cluster_operations SET
			state = ?, attempt = ?, requested_json = ?, result_json = ?,
			failure_code = ?, failure_message = ?, reconcile_reason = ?,
			reconciled_at = ?, raft_term = ?, observed_config_json = ?,
			started_at = ?, completed_at = ?, updated_at = ?
		WHERE id = ? AND cluster_id = ? AND org_id = ?`),
		string(cur.State), cur.Attempt, cur.RequestedJSON, cur.ResultJSON,
		cur.FailureCode, cur.FailureMessage, cur.ReconcileReason,
		cur.ReconciledAt, int64(cur.RaftTerm), cur.ObservedConfigJSON,
		cur.StartedAt, cur.CompletedAt, cur.UpdatedAt,
		opID, clusterID, orgID,
	)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	if err := tx.Commit(); err != nil {
		return repository.ClusterOperation{}, err
	}
	return cur, nil
}

func (d *DB) AcquireOperationLease(ctx context.Context, clusterID, opID, workerID string, ttl time.Duration) (repository.OperationLease, error) {
	workerID = strings.TrimSpace(workerID)
	if workerID == "" {
		return repository.OperationLease{}, fmt.Errorf("%w: workerID is required", repository.ErrValidation)
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	var lease repository.OperationLease
	err := runTxRetry(ctx, func() error {
		var txErr error
		lease, txErr = d.acquireOperationLeaseTx(ctx, clusterID, opID, workerID, ttl)
		return txErr
	})
	return lease, err
}

func (d *DB) acquireOperationLeaseTx(ctx context.Context, clusterID, opID, workerID string, ttl time.Duration) (repository.OperationLease, error) {
	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.OperationLease{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var opState string
	var opFence int64
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT state, fence_token FROM cluster_operations
		WHERE id = ? AND cluster_id = ?`+d.forUpdateClause()),
		opID, clusterID,
	).Scan(&opState, &opFence)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.OperationLease{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.OperationLease{}, err
	}
	if repository.OperationState(opState).IsTerminal() {
		return repository.OperationLease{}, fmt.Errorf("%w: cannot acquire lease for terminal operation in state %s", repository.ErrInvalidTransition, opState)
	}

	now := time.Now().UTC()
	var lockOpID, lockWorker string
	var lockFence int64
	var lockExpires time.Time
	lockErr := tx.QueryRowContext(ctx, d.q(`
		SELECT operation_id, owner_worker_id, fence_token, lease_expires_at
		FROM cluster_operation_locks
		WHERE cluster_id = ?`+d.forUpdateClause()),
		clusterID,
	).Scan(&lockOpID, &lockWorker, &lockFence, &lockExpires)

	nextFence := opFence + 1
	switch {
	case errors.Is(lockErr, sql.ErrNoRows):
		if nextFence < 1 {
			nextFence = 1
		}
	case lockErr != nil:
		return repository.OperationLease{}, lockErr
	default:
		if lockExpires.After(now) && !(lockOpID == opID && lockWorker == workerID) {
			return repository.OperationLease{}, fmt.Errorf("%w: held by operation %s worker %s until %s", repository.ErrClusterLocked, lockOpID, lockWorker, lockExpires.UTC().Format(time.RFC3339))
		}
		if lockFence >= nextFence {
			nextFence = lockFence + 1
		}
	}

	expiresAt := now.Add(ttl)
	_, err = tx.ExecContext(ctx, d.q(`
		INSERT INTO cluster_operation_locks (
			cluster_id, operation_id, owner_worker_id, fence_token, lease_expires_at, acquired_at, renewed_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(cluster_id) DO UPDATE SET
			operation_id = excluded.operation_id,
			owner_worker_id = excluded.owner_worker_id,
			fence_token = excluded.fence_token,
			lease_expires_at = excluded.lease_expires_at,
			renewed_at = excluded.renewed_at`),
		clusterID, opID, workerID, nextFence, expiresAt, now, now,
	)
	if err != nil {
		return repository.OperationLease{}, err
	}

	_, err = tx.ExecContext(ctx, d.q(`
		UPDATE cluster_operations SET fence_token = ?, worker_id = ?, updated_at = ?
		WHERE id = ? AND cluster_id = ?`),
		nextFence, workerID, now, opID, clusterID,
	)
	if err != nil {
		return repository.OperationLease{}, err
	}

	if err := tx.Commit(); err != nil {
		return repository.OperationLease{}, err
	}
	return repository.OperationLease{
		ClusterID:      clusterID,
		OperationID:    opID,
		OwnerWorkerID:  workerID,
		FenceToken:     nextFence,
		LeaseExpiresAt: expiresAt,
	}, nil
}

func (d *DB) RenewOperationLease(ctx context.Context, clusterID, opID, workerID string, fenceToken int64, ttl time.Duration) (repository.OperationLease, error) {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	now := time.Now().UTC()
	var err error
	var expiresAt time.Time
	// On PostgreSQL under SERIALIZABLE contention, retry transient 40001 errors cleanly;
	// expired leases never match lease_expires_at > now and return ErrStaleWorker.
	err = runTxRetry(ctx, func() error {
		now = time.Now().UTC()
		expiresAt = now.Add(ttl)
		res, execErr := d.SQL.ExecContext(ctx, d.q(`
			UPDATE cluster_operation_locks
			SET lease_expires_at = ?, renewed_at = ?
			WHERE cluster_id = ? AND operation_id = ? AND owner_worker_id = ? AND fence_token = ? AND lease_expires_at > ?`),
			expiresAt, now, clusterID, opID, workerID, fenceToken, now,
		)
		if execErr != nil {
			return execErr
		}
		affected, affErr := res.RowsAffected()
		if affErr != nil {
			return affErr
		}
		if affected == 0 {
			return repository.ErrStaleWorker
		}
		return nil
	})
	if err != nil {
		return repository.OperationLease{}, err
	}
	return repository.OperationLease{
		ClusterID:      clusterID,
		OperationID:    opID,
		OwnerWorkerID:  workerID,
		FenceToken:     fenceToken,
		LeaseExpiresAt: expiresAt,
	}, nil
}

func (d *DB) ReleaseOperationLease(ctx context.Context, clusterID, opID string, fenceToken int64) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		DELETE FROM cluster_operation_locks
		WHERE cluster_id = ? AND operation_id = ? AND fence_token = ?`),
		clusterID, opID, fenceToken,
	)
	return err
}
