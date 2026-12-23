package db

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/shard"
)

var _ repository.ShardingRepository = (*DB)(nil)

func newShardID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b[:]))
}

const shardSelectCols = `id, org_id, cluster_id, shard_id, raft_group,
	key_range_start, key_range_end, state, owner_epoch, topology_version,
	tcp_addrs_json, http_addrs_json, observed_keys, observed_bytes, leader_node_id,
	last_verified_at, created_at, updated_at`

func scanShardRecord(scanner interface{ Scan(...any) error }) (repository.ShardRecord, error) {
	var rec repository.ShardRecord
	var stateStr, tcpJSON, httpJSON string
	var ownerEpoch, topoVer int64
	var obsKeys, obsBytes, leaderID sql.NullInt64
	var verifiedAt sql.NullTime
	err := scanner.Scan(
		&rec.ID, &rec.OrgID, &rec.ClusterID, &rec.ShardID, &rec.RaftGroup,
		&rec.KeyRangeStart, &rec.KeyRangeEnd, &stateStr, &ownerEpoch, &topoVer,
		&tcpJSON, &httpJSON, &obsKeys, &obsBytes, &leaderID,
		&verifiedAt, &rec.CreatedAt, &rec.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ShardRecord{}, repository.ErrNotFound
		}
		return repository.ShardRecord{}, err
	}
	rec.State = shard.ShardState(stateStr)
	if ownerEpoch >= 0 {
		rec.OwnerEpoch = uint64(ownerEpoch)
	}
	if topoVer >= 0 {
		rec.TopologyVersion = uint64(topoVer)
	}
	_ = json.Unmarshal([]byte(tcpJSON), &rec.TCPAddrs)
	_ = json.Unmarshal([]byte(httpJSON), &rec.HTTPAddrs)
	if rec.TCPAddrs == nil {
		rec.TCPAddrs = []string{}
	}
	if obsKeys.Valid {
		v := obsKeys.Int64
		rec.ObservedKeys = &v
	}
	if obsBytes.Valid {
		v := obsBytes.Int64
		rec.ObservedBytes = &v
	}
	if leaderID.Valid {
		v := leaderID.Int64
		rec.LeaderNodeID = &v
	}
	if verifiedAt.Valid {
		t := verifiedAt.Time.UTC()
		rec.LastVerifiedAt = &t
	}
	return rec, nil
}

func (d *DB) UpsertShard(ctx context.Context, in repository.UpsertShardInput) (repository.ShardRecord, error) {
	if strings.TrimSpace(in.OrgID) == "" || strings.TrimSpace(in.ClusterID) == "" || strings.TrimSpace(in.ShardID) == "" {
		return repository.ShardRecord{}, fmt.Errorf("%w: org_id, cluster_id, and shard_id are required", repository.ErrValidation)
	}
	state := in.State
	if state == "" {
		state = shard.StateCreating
	}
	if !shard.IsValidShardState(state) {
		return repository.ShardRecord{}, fmt.Errorf("%w: invalid shard state %q", repository.ErrValidation, state)
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = newShardID("shd")
	}
	epoch := in.OwnerEpoch
	if epoch == 0 {
		epoch = 1
	}
	ver := in.TopologyVersion
	if ver == 0 {
		ver = 1
	}
	tcpRaw, _ := json.Marshal(in.TCPAddrs)
	httpRaw, _ := json.Marshal(in.HTTPAddrs)

	var out repository.ShardRecord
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

		cur, curErr := scanShardRecord(tx.QueryRowContext(ctx, d.q(`
			SELECT `+shardSelectCols+` FROM shards WHERE cluster_id = ? AND shard_id = ?`+d.forUpdateClause()),
			in.ClusterID, in.ShardID,
		))
		if curErr == nil {
			if err := shard.ValidateShardTransition(cur.State, state); err != nil {
				return fmt.Errorf("%w: %v", repository.ErrConflict, err)
			}
			now := time.Now().UTC()
			_, err = tx.ExecContext(ctx, d.q(`
				UPDATE shards SET
					raft_group = ?, key_range_start = ?, key_range_end = ?,
					state = ?, owner_epoch = ?, topology_version = ?,
					tcp_addrs_json = ?, http_addrs_json = ?, updated_at = ?
				WHERE cluster_id = ? AND shard_id = ? AND org_id = ?`),
				in.RaftGroup, in.KeyRangeStart, in.KeyRangeEnd,
				string(state), int64(epoch), int64(ver),
				string(tcpRaw), string(httpRaw), now,
				in.ClusterID, in.ShardID, in.OrgID,
			)
			if err != nil {
				return err
			}
		} else if errors.Is(curErr, repository.ErrNotFound) {
			now := time.Now().UTC()
			_, err = tx.ExecContext(ctx, d.q(`
				INSERT INTO shards (
					id, org_id, cluster_id, shard_id, raft_group,
					key_range_start, key_range_end, state, owner_epoch, topology_version,
					tcp_addrs_json, http_addrs_json, created_at, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
				id, in.OrgID, in.ClusterID, in.ShardID, in.RaftGroup,
				in.KeyRangeStart, in.KeyRangeEnd, string(state), int64(epoch), int64(ver),
				string(tcpRaw), string(httpRaw), now, now,
			)
			if err != nil {
				return err
			}
		} else {
			return curErr
		}

		out, err = scanShardRecord(tx.QueryRowContext(ctx, d.q(`
			SELECT `+shardSelectCols+` FROM shards WHERE cluster_id = ? AND shard_id = ?`),
			in.ClusterID, in.ShardID,
		))
		if err != nil {
			return err
		}
		return tx.Commit()
	})
	return out, err
}

func (d *DB) GetShard(ctx context.Context, orgID, clusterID, shardID string) (repository.ShardRecord, error) {
	return scanShardRecord(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT `+shardSelectCols+` FROM shards WHERE org_id = ? AND cluster_id = ? AND shard_id = ?`),
		orgID, clusterID, shardID,
	))
}

func (d *DB) ListShards(ctx context.Context, orgID, clusterID string) ([]repository.ShardRecord, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT `+shardSelectCols+` FROM shards WHERE org_id = ? AND cluster_id = ? ORDER BY shard_id ASC`),
		orgID, clusterID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.ShardRecord, 0)
	for rows.Next() {
		rec, err := scanShardRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (d *DB) UpdateShardObservedStats(ctx context.Context, orgID, clusterID, shardID string, keys, bytes, leaderID *int64, verifiedAt *time.Time) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE shards SET
			observed_keys = COALESCE(?, observed_keys),
			observed_bytes = COALESCE(?, observed_bytes),
			leader_node_id = COALESCE(?, leader_node_id),
			last_verified_at = COALESCE(?, last_verified_at),
			updated_at = ?
		WHERE org_id = ? AND cluster_id = ? AND shard_id = ?`),
		keys, bytes, leaderID, verifiedAt, now, orgID, clusterID, shardID,
	)
	return err
}

func (d *DB) UpsertShardPlacement(ctx context.Context, in repository.UpsertShardPlacementInput) (repository.ShardPlacement, error) {
	if strings.TrimSpace(in.OrgID) == "" || strings.TrimSpace(in.ClusterID) == "" || strings.TrimSpace(in.ShardID) == "" {
		return repository.ShardPlacement{}, repository.ErrValidation
	}
	role := strings.TrimSpace(in.DesiredRole)
	if role == "" {
		role = "voter"
	}
	status := strings.TrimSpace(in.Status)
	if status == "" {
		status = "placed"
	}
	var nodeArg any
	if strings.TrimSpace(in.NodeID) != "" {
		nodeArg = strings.TrimSpace(in.NodeID)
	}
	id := newShardID("plc")
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO shard_placements (
			id, org_id, cluster_id, shard_id, node_id, raft_node_id, desired_role,
			failure_domain, cpu_capacity, mem_capacity_mb, disk_capacity_mb, status, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(cluster_id, shard_id, raft_node_id) DO UPDATE SET
			node_id = excluded.node_id,
			desired_role = excluded.desired_role,
			failure_domain = excluded.failure_domain,
			cpu_capacity = excluded.cpu_capacity,
			mem_capacity_mb = excluded.mem_capacity_mb,
			disk_capacity_mb = excluded.disk_capacity_mb,
			status = excluded.status,
			updated_at = excluded.updated_at`),
		id, in.OrgID, in.ClusterID, in.ShardID, nodeArg, in.RaftNodeID, role,
		in.FailureDomain, in.CPUCapacity, in.MemCapacityMB, in.DiskCapacityMB, status, now, now,
	)
	if err != nil {
		return repository.ShardPlacement{}, err
	}
	rows, err := d.ListShardPlacements(ctx, in.OrgID, in.ClusterID, in.ShardID)
	if err != nil {
		return repository.ShardPlacement{}, err
	}
	for _, r := range rows {
		if r.RaftNodeID == in.RaftNodeID {
			return r, nil
		}
	}
	return repository.ShardPlacement{}, repository.ErrNotFound
}

func (d *DB) ListShardPlacements(ctx context.Context, orgID, clusterID, shardID string) ([]repository.ShardPlacement, error) {
	var rows *sql.Rows
	var err error
	if strings.TrimSpace(shardID) != "" {
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT id, org_id, cluster_id, shard_id, COALESCE(node_id, ''), raft_node_id,
			       desired_role, failure_domain, cpu_capacity, mem_capacity_mb, disk_capacity_mb, status,
			       created_at, updated_at
			FROM shard_placements
			WHERE org_id = ? AND cluster_id = ? AND shard_id = ?
			ORDER BY raft_node_id ASC`),
			orgID, clusterID, shardID,
		)
	} else {
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT id, org_id, cluster_id, shard_id, COALESCE(node_id, ''), raft_node_id,
			       desired_role, failure_domain, cpu_capacity, mem_capacity_mb, disk_capacity_mb, status,
			       created_at, updated_at
			FROM shard_placements
			WHERE org_id = ? AND cluster_id = ?
			ORDER BY shard_id ASC, raft_node_id ASC`),
			orgID, clusterID,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.ShardPlacement, 0)
	for rows.Next() {
		var p repository.ShardPlacement
		var cpu sql.NullFloat64
		var mem, disk sql.NullInt64
		if err := rows.Scan(
			&p.ID, &p.OrgID, &p.ClusterID, &p.ShardID, &p.NodeID, &p.RaftNodeID,
			&p.DesiredRole, &p.FailureDomain, &cpu, &mem, &disk, &p.Status,
			&p.CreatedAt, &p.UpdatedAt,
		); err != nil {
			return nil, err
		}
		if cpu.Valid {
			v := cpu.Float64
			p.CPUCapacity = &v
		}
		if mem.Valid {
			v := mem.Int64
			p.MemCapacityMB = &v
		}
		if disk.Valid {
			v := disk.Int64
			p.DiskCapacityMB = &v
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (d *DB) PublishTopology(ctx context.Context, orgID, clusterID string, snap shard.TopologySnapshot, publishedBy string) (shard.TopologySnapshot, error) {
	if err := snap.Validate(); err != nil {
		return shard.TopologySnapshot{}, fmt.Errorf("%w: %v", repository.ErrValidation, err)
	}
	var out shard.TopologySnapshot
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

		var curVer int64
		err = tx.QueryRowContext(ctx, d.q(`SELECT version FROM shard_topologies WHERE cluster_id = ?`+d.forUpdateClause()), clusterID).Scan(&curVer)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		next := snap.Clone()
		next.ClusterID = clusterID
		if next.Strategy == "" {
			next.Strategy = shard.StrategyHRW
		}
		if next.Version == 0 {
			next.Version = uint64(curVer) + 1
		} else if int64(next.Version) <= curVer {
			return fmt.Errorf("%w: topology version %d <= current %d", repository.ErrConflict, next.Version, curVer)
		}
		next.UpdatedAt = time.Now().UTC()
		next.Digest = next.ComputeDigest()

		raw, _ := json.Marshal(next)
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO shard_topologies (cluster_id, org_id, version, strategy, digest, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(cluster_id) DO UPDATE SET
				version = excluded.version,
				strategy = excluded.strategy,
				digest = excluded.digest,
				updated_at = excluded.updated_at`),
			clusterID, orgID, int64(next.Version), string(next.Strategy), next.Digest, next.UpdatedAt,
		)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO shard_topology_versions (id, cluster_id, org_id, version, strategy, digest, snapshot_json, published_by, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			newShardID("tver"), clusterID, orgID, int64(next.Version), string(next.Strategy), next.Digest, string(raw), publishedBy, next.UpdatedAt,
		)
		if err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		out = next
		return nil
	})
	return out, err
}

func (d *DB) GetCurrentTopology(ctx context.Context, orgID, clusterID string) (shard.TopologySnapshot, error) {
	var raw string
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT tv.snapshot_json
		FROM shard_topologies st
		JOIN shard_topology_versions tv ON tv.cluster_id = st.cluster_id AND tv.version = st.version
		WHERE st.org_id = ? AND st.cluster_id = ?`),
		orgID, clusterID,
	).Scan(&raw)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return shard.TopologySnapshot{}, repository.ErrNotFound
		}
		return shard.TopologySnapshot{}, err
	}
	var snap shard.TopologySnapshot
	if err := json.Unmarshal([]byte(raw), &snap); err != nil {
		return shard.TopologySnapshot{}, err
	}
	return snap, nil
}

func (d *DB) ListTopologyHistory(ctx context.Context, orgID, clusterID string, limit int) ([]repository.TopologyVersionRecord, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, cluster_id, org_id, version, strategy, digest, snapshot_json, published_by, created_at
		FROM shard_topology_versions
		WHERE org_id = ? AND cluster_id = ?
		ORDER BY version DESC LIMIT ?`),
		orgID, clusterID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.TopologyVersionRecord, 0)
	for rows.Next() {
		var r repository.TopologyVersionRecord
		var v int64
		if err := rows.Scan(&r.ID, &r.ClusterID, &r.OrgID, &v, &r.Strategy, &r.Digest, &r.SnapshotJSON, &r.PublishedBy, &r.CreatedAt); err != nil {
			return nil, err
		}
		if v >= 0 {
			r.Version = uint64(v)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) RecordOwnershipEvent(ctx context.Context, ev repository.ShardOwnershipEvent) error {
	if strings.TrimSpace(ev.ID) == "" {
		ev.ID = newShardID("sown")
	}
	if strings.TrimSpace(ev.DetailsJSON) == "" {
		ev.DetailsJSON = "{}"
	}
	if ev.RecordedAt.IsZero() {
		ev.RecordedAt = time.Now().UTC()
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO shard_ownership_history (
			id, org_id, cluster_id, shard_id, key_range_start, key_range_end,
			owner_epoch, topology_version, migration_id, event_kind, details_json, recorded_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		ev.ID, ev.OrgID, ev.ClusterID, ev.ShardID, ev.KeyRangeStart, ev.KeyRangeEnd,
		int64(ev.OwnerEpoch), int64(ev.TopologyVersion), ev.MigrationID, ev.EventKind, ev.DetailsJSON, ev.RecordedAt.UTC(),
	)
	return err
}

func (d *DB) ListOwnershipHistory(ctx context.Context, orgID, clusterID string, limit int) ([]repository.ShardOwnershipEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, shard_id, key_range_start, key_range_end,
		       owner_epoch, topology_version, migration_id, event_kind, details_json, recorded_at
		FROM shard_ownership_history
		WHERE org_id = ? AND cluster_id = ?
		ORDER BY recorded_at DESC LIMIT ?`),
		orgID, clusterID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.ShardOwnershipEvent, 0)
	for rows.Next() {
		var e repository.ShardOwnershipEvent
		var ep, ver int64
		if err := rows.Scan(&e.ID, &e.OrgID, &e.ClusterID, &e.ShardID, &e.KeyRangeStart, &e.KeyRangeEnd, &ep, &ver, &e.MigrationID, &e.EventKind, &e.DetailsJSON, &e.RecordedAt); err != nil {
			return nil, err
		}
		if ep >= 0 {
			e.OwnerEpoch = uint64(ep)
		}
		if ver >= 0 {
			e.TopologyVersion = uint64(ver)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (d *DB) CreateCapacityReservation(ctx context.Context, res repository.CapacityReservation) (repository.CapacityReservation, error) {
	if res.ID == "" {
		res.ID = newShardID("res")
	}
	if res.Status == "" {
		res.Status = "active"
	}
	if res.ReservedShards <= 0 {
		res.ReservedShards = 1
	}
	now := time.Now().UTC()
	if res.ExpiresAt.IsZero() {
		res.ExpiresAt = now.Add(30 * time.Minute)
	}
	res.CreatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO shard_capacity_reservations (
			id, org_id, cluster_id, migration_id, target_node_id,
			reserved_shards, reserved_bytes, status, expires_at, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		res.ID, res.OrgID, res.ClusterID, res.MigrationID, res.TargetNodeID,
		res.ReservedShards, res.ReservedBytes, res.Status, res.ExpiresAt.UTC(), now,
	)
	return res, err
}

func (d *DB) ReleaseCapacityReservation(ctx context.Context, migrationID string) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE shard_capacity_reservations SET status = 'released', released_at = ?
		WHERE migration_id = ? AND status = 'active'`),
		now, migrationID,
	)
	return err
}

func (d *DB) ListActiveReservations(ctx context.Context, orgID, clusterID string) ([]repository.CapacityReservation, error) {
	now := time.Now().UTC()
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, migration_id, target_node_id,
		       reserved_shards, reserved_bytes, status, expires_at, created_at
		FROM shard_capacity_reservations
		WHERE org_id = ? AND cluster_id = ? AND status = 'active' AND expires_at > ?`),
		orgID, clusterID, now,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.CapacityReservation, 0)
	for rows.Next() {
		var r repository.CapacityReservation
		if err := rows.Scan(&r.ID, &r.OrgID, &r.ClusterID, &r.MigrationID, &r.TargetNodeID, &r.ReservedShards, &r.ReservedBytes, &r.Status, &r.ExpiresAt, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

const migrationSelectCols = `id, org_id, cluster_id, source_shard_id, target_shard_id,
	strategy, key_range_start, key_range_end, state, current_step,
	cutover_started, paused, cancel_requested, progress_pct,
	snapshot_index, wal_index, verify_digest, records_transferred, bytes_transferred,
	topology_version_from, topology_version_to, fence_token, worker_id, lease_expires_at,
	blocked_reason, failure_code, failure_message, idempotency_key, request_hash,
	initiated_by_user_id, initiated_by_key_id, started_at, cutover_at, completed_at, created_at, updated_at`

func scanShardMigration(scanner interface{ Scan(...any) error }) (repository.ShardMigration, error) {
	var m repository.ShardMigration
	var snapIdx, walIdx, vFrom, vTo int64
	var leaseExp, cutAt, compAt sql.NullTime
	err := scanner.Scan(
		&m.ID, &m.OrgID, &m.ClusterID, &m.SourceShardID, &m.TargetShardID,
		&m.Strategy, &m.KeyRangeStart, &m.KeyRangeEnd, &m.State, &m.CurrentStep,
		&m.CutoverStarted, &m.Paused, &m.CancelRequested, &m.ProgressPct,
		&snapIdx, &walIdx, &m.VerifyDigest, &m.RecordsTransferred, &m.BytesTransferred,
		&vFrom, &vTo, &m.FenceToken, &m.WorkerID, &leaseExp,
		&m.BlockedReason, &m.FailureCode, &m.FailureMessage, &m.IdempotencyKey, &m.RequestHash,
		&m.InitiatedByUserID, &m.InitiatedByKeyID, &m.StartedAt, &cutAt, &compAt, &m.CreatedAt, &m.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ShardMigration{}, repository.ErrNotFound
		}
		return repository.ShardMigration{}, err
	}
	if snapIdx >= 0 {
		m.SnapshotIndex = uint64(snapIdx)
	}
	if walIdx >= 0 {
		m.WALIndex = uint64(walIdx)
	}
	if vFrom >= 0 {
		m.TopologyVersionFrom = uint64(vFrom)
	}
	if vTo >= 0 {
		m.TopologyVersionTo = uint64(vTo)
	}
	if leaseExp.Valid {
		t := leaseExp.Time.UTC()
		m.LeaseExpiresAt = &t
	}
	if cutAt.Valid {
		t := cutAt.Time.UTC()
		m.CutoverAt = &t
	}
	if compAt.Valid {
		t := compAt.Time.UTC()
		m.CompletedAt = &t
	}
	return m, nil
}

func (d *DB) CreateMigrationIdempotent(ctx context.Context, in repository.CreateMigrationInput) (repository.ShardMigration, bool, error) {
	if strings.TrimSpace(in.OrgID) == "" || strings.TrimSpace(in.ClusterID) == "" || strings.TrimSpace(in.SourceShardID) == "" || strings.TrimSpace(in.TargetShardID) == "" {
		return repository.ShardMigration{}, false, fmt.Errorf("%w: source_shard_id and target_shard_id are required", repository.ErrValidation)
	}
	if in.SourceShardID == in.TargetShardID {
		return repository.ShardMigration{}, false, fmt.Errorf("%w: source and target shard cannot match", repository.ErrValidation)
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		id = newShardID("mig")
	}
	strategy := strings.TrimSpace(in.Strategy)
	if strategy == "" {
		strategy = string(shard.StrategyHRW)
	}
	idemKey := strings.TrimSpace(in.IdempotencyKey)

	var out repository.ShardMigration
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
			existing, err := scanShardMigration(tx.QueryRowContext(ctx, d.q(`
				SELECT `+migrationSelectCols+` FROM shard_migrations WHERE cluster_id = ? AND idempotency_key = ?`+d.forUpdateClause()),
				in.ClusterID, idemKey,
			))
			if err == nil {
				if existing.OrgID != in.OrgID {
					return repository.ErrNotFound
				}
				if existing.RequestHash != in.RequestHash || existing.SourceShardID != in.SourceShardID || existing.TargetShardID != in.TargetShardID {
					return fmt.Errorf("%w: idempotency_key %q reused with conflicting migration parameters", repository.ErrConflict, idemKey)
				}
				out = existing
				created = false
				return tx.Commit()
			}
			if !errors.Is(err, repository.ErrNotFound) {
				return err
			}
		}

		// Prevent concurrent overlapping active migrations involving the same shard in this cluster.
		var conflictCnt int
		if err := tx.QueryRowContext(ctx, d.q(`
			SELECT COUNT(*) FROM shard_migrations
			WHERE cluster_id = ? AND state NOT IN (?, ?, ?)
			  AND (source_shard_id IN (?, ?) OR target_shard_id IN (?, ?))`),
			in.ClusterID, repository.MigrationStateCompleted, repository.MigrationStateCancelled, repository.MigrationStateFailed,
			in.SourceShardID, in.TargetShardID, in.SourceShardID, in.TargetShardID,
		).Scan(&conflictCnt); err != nil {
			return err
		}
		if conflictCnt > 0 {
			return fmt.Errorf("%w: shard already has an active migration in progress", repository.ErrConflict)
		}

		now := time.Now().UTC()
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO shard_migrations (
				id, org_id, cluster_id, source_shard_id, target_shard_id,
				strategy, key_range_start, key_range_end, state, current_step,
				topology_version_from, idempotency_key, request_hash,
				initiated_by_user_id, initiated_by_key_id, started_at, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			id, in.OrgID, in.ClusterID, in.SourceShardID, in.TargetShardID,
			strategy, in.KeyRangeStart, in.KeyRangeEnd, repository.MigrationStatePlanned, "analyze_plan",
			int64(in.TopologyVersionFrom), idemKey, in.RequestHash,
			in.InitiatedByUserID, in.InitiatedByKeyID, now, now, now,
		)
		if err != nil {
			if isUniqueErr(err) {
				return fmt.Errorf("%w: duplicate migration idempotency_key", repository.ErrConflict)
			}
			return err
		}
		out, err = scanShardMigration(tx.QueryRowContext(ctx, d.q(`SELECT `+migrationSelectCols+` FROM shard_migrations WHERE id = ?`), id))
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

func (d *DB) GetMigration(ctx context.Context, orgID, clusterID, migrationID string) (repository.ShardMigration, error) {
	return scanShardMigration(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT `+migrationSelectCols+` FROM shard_migrations WHERE org_id = ? AND cluster_id = ? AND id = ?`),
		orgID, clusterID, migrationID,
	))
}

func (d *DB) ListMigrations(ctx context.Context, orgID, clusterID string, limit int) ([]repository.ShardMigration, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT `+migrationSelectCols+` FROM shard_migrations WHERE org_id = ? AND cluster_id = ? ORDER BY created_at DESC LIMIT ?`),
		orgID, clusterID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.ShardMigration, 0)
	for rows.Next() {
		m, err := scanShardMigration(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (d *DB) ListIncompleteMigrations(ctx context.Context) ([]repository.ShardMigration, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT `+migrationSelectCols+` FROM shard_migrations
		WHERE state NOT IN (?, ?, ?)
		ORDER BY created_at ASC`),
		repository.MigrationStateCompleted, repository.MigrationStateCancelled, repository.MigrationStateFailed,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.ShardMigration, 0)
	for rows.Next() {
		m, err := scanShardMigration(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func isValidMigrationTransition(cur, next string) bool {
	if cur == next {
		return true
	}
	switch cur {
	case repository.MigrationStateCompleted, repository.MigrationStateCancelled, repository.MigrationStateFailed:
		return false
	case repository.MigrationStatePlanned:
		return next == repository.MigrationStateRunning || next == repository.MigrationStatePaused || next == repository.MigrationStateCancelled || next == repository.MigrationStateFailed
	case repository.MigrationStateRunning:
		return next == repository.MigrationStatePaused || next == repository.MigrationStateBlocked || next == repository.MigrationStateCuttingOver || next == repository.MigrationStateCancelled || next == repository.MigrationStateFailed || next == repository.MigrationStateCompleted
	case repository.MigrationStatePaused:
		return next == repository.MigrationStateRunning || next == repository.MigrationStateCancelled || next == repository.MigrationStateFailed
	case repository.MigrationStateBlocked:
		return next == repository.MigrationStateRunning || next == repository.MigrationStatePaused || next == repository.MigrationStateCancelled || next == repository.MigrationStateFailed
	case repository.MigrationStateCuttingOver:
		// Cancellation rejected once irreversible cutover begins!
		return next == repository.MigrationStateCompleted || next == repository.MigrationStateFailed
	default:
		return false
	}
}

func (d *DB) UpdateMigration(ctx context.Context, orgID, clusterID, migrationID string, upd repository.MigrationUpdate) (repository.ShardMigration, error) {
	var out repository.ShardMigration
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		cur, err := scanShardMigration(tx.QueryRowContext(ctx, d.q(`
			SELECT `+migrationSelectCols+` FROM shard_migrations WHERE org_id = ? AND cluster_id = ? AND id = ?`+d.forUpdateClause()),
			orgID, clusterID, migrationID,
		))
		if err != nil {
			return err
		}
		if upd.RequireFenceMatch && cur.FenceToken != upd.ExpectedFenceToken {
			return repository.ErrStaleWorker
		}
		state := cur.State
		if upd.State != nil {
			if cur.CutoverStarted && *upd.State == repository.MigrationStateCancelled {
				return fmt.Errorf("%w: cannot cancel migration after irreversible cutover has started", repository.ErrConflict)
			}
			if !isValidMigrationTransition(cur.State, *upd.State) {
				return fmt.Errorf("%w: invalid migration transition %q -> %q", repository.ErrConflict, cur.State, *upd.State)
			}
			state = *upd.State
		}
		step := cur.CurrentStep
		if upd.CurrentStep != nil {
			step = *upd.CurrentStep
		}
		cutoverStarted := cur.CutoverStarted
		if upd.CutoverStarted != nil {
			cutoverStarted = *upd.CutoverStarted
		}
		paused := cur.Paused
		if upd.Paused != nil {
			paused = *upd.Paused
		}
		cancelReq := cur.CancelRequested
		if upd.CancelRequested != nil {
			cancelReq = *upd.CancelRequested
		}
		prog := cur.ProgressPct
		if upd.ProgressPct != nil {
			prog = *upd.ProgressPct
		}
		snapIdx := cur.SnapshotIndex
		if upd.SnapshotIndex != nil {
			snapIdx = *upd.SnapshotIndex
		}
		walIdx := cur.WALIndex
		if upd.WALIndex != nil {
			walIdx = *upd.WALIndex
		}
		digest := cur.VerifyDigest
		if upd.VerifyDigest != nil {
			digest = *upd.VerifyDigest
		}
		recs := cur.RecordsTransferred
		if upd.RecordsTransferred != nil {
			recs = *upd.RecordsTransferred
		}
		bytesT := cur.BytesTransferred
		if upd.BytesTransferred != nil {
			bytesT = *upd.BytesTransferred
		}
		vTo := cur.TopologyVersionTo
		if upd.TopologyVersionTo != nil {
			vTo = *upd.TopologyVersionTo
		}
		blocked := cur.BlockedReason
		if upd.BlockedReason != nil {
			blocked = *upd.BlockedReason
		}
		fCode := cur.FailureCode
		if upd.FailureCode != nil {
			fCode = *upd.FailureCode
		}
		fMsg := cur.FailureMessage
		if upd.FailureMessage != nil {
			fMsg = *upd.FailureMessage
		}
		now := time.Now().UTC()
		var cutAt, compAt any
		if cur.CutoverAt != nil {
			cutAt = *cur.CutoverAt
		}
		if upd.SetCutoverAt && cur.CutoverAt == nil {
			cutAt = now
		}
		if cur.CompletedAt != nil {
			compAt = *cur.CompletedAt
		}
		if upd.SetCompletedAt {
			compAt = now
		}

		_, err = tx.ExecContext(ctx, d.q(`
			UPDATE shard_migrations SET
				state = ?, current_step = ?, cutover_started = ?, paused = ?, cancel_requested = ?,
				progress_pct = ?, snapshot_index = ?, wal_index = ?, verify_digest = ?,
				records_transferred = ?, bytes_transferred = ?, topology_version_to = ?,
				blocked_reason = ?, failure_code = ?, failure_message = ?,
				cutover_at = ?, completed_at = ?, updated_at = ?
			WHERE org_id = ? AND cluster_id = ? AND id = ?`),
			state, step, cutoverStarted, paused, cancelReq,
			prog, int64(snapIdx), int64(walIdx), digest,
			recs, bytesT, int64(vTo),
			blocked, fCode, fMsg,
			cutAt, compAt, now,
			orgID, clusterID, migrationID,
		)
		if err != nil {
			return err
		}
		out, err = scanShardMigration(tx.QueryRowContext(ctx, d.q(`
			SELECT `+migrationSelectCols+` FROM shard_migrations WHERE id = ?`), migrationID))
		if err != nil {
			return err
		}
		return tx.Commit()
	})
	return out, err
}

func (d *DB) RecordMigrationStep(ctx context.Context, migrationID, stepName, status, detail string) error {
	now := time.Now().UTC()
	var compAt any
	if status == "completed" || status == "failed" || status == "skipped" {
		compAt = now
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO shard_migration_steps (id, migration_id, step_name, status, detail, started_at, completed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`),
		newShardID("mst"), migrationID, stepName, status, detail, now, compAt,
	)
	return err
}

func (d *DB) ListMigrationSteps(ctx context.Context, migrationID string) ([]repository.ShardMigrationStep, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, migration_id, step_name, status, detail, started_at, completed_at
		FROM shard_migration_steps WHERE migration_id = ? ORDER BY started_at ASC`),
		migrationID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]repository.ShardMigrationStep, 0)
	for rows.Next() {
		var s repository.ShardMigrationStep
		var compAt sql.NullTime
		if err := rows.Scan(&s.ID, &s.MigrationID, &s.StepName, &s.Status, &s.Detail, &s.StartedAt, &compAt); err != nil {
			return nil, err
		}
		if compAt.Valid {
			t := compAt.Time.UTC()
			s.CompletedAt = &t
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (d *DB) AcquireShardLock(ctx context.Context, lockKey, workerID string, ttl time.Duration) (repository.ShardWorkerLock, error) {
	if strings.TrimSpace(lockKey) == "" || strings.TrimSpace(workerID) == "" {
		return repository.ShardWorkerLock{}, repository.ErrValidation
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	var out repository.ShardWorkerLock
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
			FROM shard_worker_locks WHERE lock_key = ?`+d.forUpdateClause()),
			lockKey,
		).Scan(&curOwner, &curFence, &curExp)

		nextFence := int64(1)
		switch {
		case errors.Is(scanErr, sql.ErrNoRows):
		case scanErr != nil:
			return scanErr
		default:
			if curExp.After(now) && curOwner != workerID {
				return fmt.Errorf("%w: shard lock %q held by %s until %s", repository.ErrClusterLocked, lockKey, curOwner, curExp.UTC().Format(time.RFC3339))
			}
			nextFence = curFence + 1
		}

		exp := now.Add(ttl)
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO shard_worker_locks (lock_key, owner_worker_id, fence_token, lease_expires_at, acquired_at, renewed_at)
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
		out = repository.ShardWorkerLock{
			LockKey:        lockKey,
			OwnerWorkerID:  workerID,
			FenceToken:     nextFence,
			LeaseExpiresAt: exp,
		}
		return nil
	})
	return out, err
}

func (d *DB) RenewShardLock(ctx context.Context, lockKey, workerID string, fenceToken int64, ttl time.Duration) (repository.ShardWorkerLock, error) {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	var out repository.ShardWorkerLock
	err := runTxRetry(ctx, func() error {
		now := time.Now().UTC()
		exp := now.Add(ttl)
		res, err := d.SQL.ExecContext(ctx, d.q(`
			UPDATE shard_worker_locks SET lease_expires_at = ?, renewed_at = ?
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
		out = repository.ShardWorkerLock{
			LockKey:        lockKey,
			OwnerWorkerID:  workerID,
			FenceToken:     fenceToken,
			LeaseExpiresAt: exp,
		}
		return nil
	})
	return out, err
}

func (d *DB) ReleaseShardLock(ctx context.Context, lockKey, workerID string, fenceToken int64) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		DELETE FROM shard_worker_locks WHERE lock_key = ? AND owner_worker_id = ? AND fence_token = ?`),
		lockKey, workerID, fenceToken,
	)
	return err
}

func (d *DB) AssignMigrationFence(ctx context.Context, orgID, clusterID, migrationID, workerID string, fenceToken int64, leaseExp time.Time) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE shard_migrations SET worker_id = ?, fence_token = ?, lease_expires_at = ?, updated_at = ?
		WHERE org_id = ? AND cluster_id = ? AND id = ? AND fence_token < ?`),
		workerID, fenceToken, leaseExp.UTC(), time.Now().UTC(), orgID, clusterID, migrationID, fenceToken,
	)
	return err
}
