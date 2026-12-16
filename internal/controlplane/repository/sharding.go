package repository

import (
	"context"
	"time"

	"kvstore/internal/shard"
)

const (
	MigrationStatePlanned     = "planned"
	MigrationStateRunning     = "running"
	MigrationStatePaused      = "paused"
	MigrationStateBlocked     = "blocked"
	MigrationStateCuttingOver = "cutting_over"
	MigrationStateCompleted   = "completed"
	MigrationStateCancelled   = "cancelled"
	MigrationStateFailed      = "failed"
)

// ShardRecord represents Control Plane metadata for a cluster shard. Authoritative
// Raft membership remains on the Data Plane.
type ShardRecord struct {
	ID              string           `json:"id"`
	OrgID           string           `json:"org_id"`
	ClusterID       string           `json:"cluster_id"`
	ShardID         string           `json:"shard_id"`
	RaftGroup       string           `json:"raft_group,omitempty"`
	KeyRangeStart   string           `json:"key_range_start"`
	KeyRangeEnd     string           `json:"key_range_end"`
	State           shard.ShardState `json:"state"`
	OwnerEpoch      uint64           `json:"owner_epoch"`
	TopologyVersion uint64           `json:"topology_version"`
	TCPAddrs        []string         `json:"tcp_addrs"`
	HTTPAddrs       []string         `json:"http_addrs,omitempty"`
	ObservedKeys    *int64           `json:"observed_keys,omitempty"`
	ObservedBytes   *int64           `json:"observed_bytes,omitempty"`
	LeaderNodeID    *int64           `json:"leader_node_id,omitempty"`
	LastVerifiedAt  *time.Time       `json:"last_verified_at,omitempty"`
	CreatedAt       time.Time        `json:"created_at"`
	UpdatedAt       time.Time        `json:"updated_at"`
}

type UpsertShardInput struct {
	ID              string
	OrgID           string
	ClusterID       string
	ShardID         string
	RaftGroup       string
	KeyRangeStart   string
	KeyRangeEnd     string
	State           shard.ShardState
	OwnerEpoch      uint64
	TopologyVersion uint64
	TCPAddrs        []string
	HTTPAddrs       []string
}

type ShardPlacement struct {
	ID             string    `json:"id"`
	OrgID          string    `json:"org_id"`
	ClusterID      string    `json:"cluster_id"`
	ShardID        string    `json:"shard_id"`
	NodeID         string    `json:"node_id,omitempty"`
	RaftNodeID     int64     `json:"raft_node_id"`
	DesiredRole    string    `json:"desired_role"`
	FailureDomain  string    `json:"failure_domain,omitempty"`
	CPUCapacity    *float64  `json:"cpu_capacity,omitempty"`
	MemCapacityMB  *int64    `json:"mem_capacity_mb,omitempty"`
	DiskCapacityMB *int64    `json:"disk_capacity_mb,omitempty"`
	Status         string    `json:"status"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

type UpsertShardPlacementInput struct {
	OrgID          string   `json:"org_id,omitempty"`
	ClusterID      string   `json:"cluster_id,omitempty"`
	ShardID        string   `json:"shard_id"`
	NodeID         string   `json:"node_id,omitempty"`
	RaftNodeID     int64    `json:"raft_node_id"`
	DesiredRole    string   `json:"desired_role"`
	FailureDomain  string   `json:"failure_domain,omitempty"`
	CPUCapacity    *float64 `json:"cpu_capacity,omitempty"`
	MemCapacityMB  *int64   `json:"mem_capacity_mb,omitempty"`
	DiskCapacityMB *int64   `json:"disk_capacity_mb,omitempty"`
	Status         string   `json:"status,omitempty"`
}

type TopologyVersionRecord struct {
	ID           string    `json:"id"`
	ClusterID    string    `json:"cluster_id"`
	OrgID        string    `json:"org_id"`
	Version      uint64    `json:"version"`
	Strategy     string    `json:"strategy"`
	Digest       string    `json:"digest"`
	SnapshotJSON string    `json:"snapshot_json"`
	PublishedBy  string    `json:"published_by,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

type ShardOwnershipEvent struct {
	ID              string    `json:"id"`
	OrgID           string    `json:"org_id"`
	ClusterID       string    `json:"cluster_id"`
	ShardID         string    `json:"shard_id"`
	KeyRangeStart   string    `json:"key_range_start"`
	KeyRangeEnd     string    `json:"key_range_end"`
	OwnerEpoch      uint64    `json:"owner_epoch"`
	TopologyVersion uint64    `json:"topology_version"`
	MigrationID     string    `json:"migration_id,omitempty"`
	EventKind       string    `json:"event_kind"`
	DetailsJSON     string    `json:"details_json"`
	RecordedAt      time.Time `json:"recorded_at"`
}

type CapacityReservation struct {
	ID             string     `json:"id"`
	OrgID          string     `json:"org_id"`
	ClusterID      string     `json:"cluster_id"`
	MigrationID    string     `json:"migration_id"`
	TargetNodeID   string     `json:"target_node_id,omitempty"`
	ReservedShards int        `json:"reserved_shards"`
	ReservedBytes  int64      `json:"reserved_bytes"`
	Status         string     `json:"status"`
	ExpiresAt      time.Time  `json:"expires_at"`
	CreatedAt      time.Time  `json:"created_at"`
	ReleasedAt     *time.Time `json:"released_at,omitempty"`
}

type ShardMigration struct {
	ID                  string     `json:"id"`
	OrgID               string     `json:"org_id"`
	ClusterID           string     `json:"cluster_id"`
	SourceShardID       string     `json:"source_shard_id"`
	TargetShardID       string     `json:"target_shard_id"`
	Strategy            string     `json:"strategy"`
	KeyRangeStart       string     `json:"key_range_start"`
	KeyRangeEnd         string     `json:"key_range_end"`
	State               string     `json:"state"`
	CurrentStep         string     `json:"current_step"`
	CutoverStarted      bool       `json:"cutover_started"`
	Paused              bool       `json:"paused"`
	CancelRequested     bool       `json:"cancel_requested"`
	ProgressPct         int        `json:"progress_pct"`
	SnapshotIndex       uint64     `json:"snapshot_index"`
	WALIndex            uint64     `json:"wal_index"`
	VerifyDigest        string     `json:"verify_digest,omitempty"`
	RecordsTransferred  int64      `json:"records_transferred"`
	BytesTransferred    int64      `json:"bytes_transferred"`
	TopologyVersionFrom uint64     `json:"topology_version_from"`
	TopologyVersionTo   uint64     `json:"topology_version_to"`
	FenceToken          int64      `json:"fence_token"`
	WorkerID            string     `json:"worker_id,omitempty"`
	LeaseExpiresAt      *time.Time `json:"lease_expires_at,omitempty"`
	BlockedReason       string     `json:"blocked_reason,omitempty"`
	FailureCode         string     `json:"failure_code,omitempty"`
	FailureMessage      string     `json:"failure_message,omitempty"`
	IdempotencyKey      string     `json:"idempotency_key,omitempty"`
	RequestHash         string     `json:"request_hash,omitempty"`
	InitiatedByUserID   string     `json:"initiated_by_user_id,omitempty"`
	InitiatedByKeyID    string     `json:"initiated_by_key_id,omitempty"`
	StartedAt           time.Time  `json:"started_at"`
	CutoverAt           *time.Time `json:"cutover_at,omitempty"`
	CompletedAt         *time.Time `json:"completed_at,omitempty"`
	CreatedAt           time.Time  `json:"created_at"`
	UpdatedAt           time.Time  `json:"updated_at"`
}

type ShardMigrationStep struct {
	ID          string     `json:"id"`
	MigrationID string     `json:"migration_id"`
	StepName    string     `json:"step_name"`
	Status      string     `json:"status"`
	Detail      string     `json:"detail,omitempty"`
	StartedAt   time.Time  `json:"started_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

type CreateMigrationInput struct {
	ID                  string
	OrgID               string
	ClusterID           string
	SourceShardID       string
	TargetShardID       string
	Strategy            string
	KeyRangeStart       string
	KeyRangeEnd         string
	TopologyVersionFrom uint64
	IdempotencyKey      string
	RequestHash         string
	InitiatedByUserID   string
	InitiatedByKeyID    string
}

type MigrationUpdate struct {
	ExpectedFenceToken int64
	RequireFenceMatch  bool
	State              *string
	CurrentStep        *string
	CutoverStarted     *bool
	Paused             *bool
	CancelRequested    *bool
	ProgressPct        *int
	SnapshotIndex      *uint64
	WALIndex           *uint64
	VerifyDigest       *string
	RecordsTransferred *int64
	BytesTransferred   *int64
	TopologyVersionTo  *uint64
	BlockedReason      *string
	FailureCode        *string
	FailureMessage     *string
	SetCutoverAt       bool
	SetCompletedAt     bool
}

type ShardWorkerLock struct {
	LockKey        string
	OwnerWorkerID  string
	FenceToken     int64
	LeaseExpiresAt time.Time
}

type ShardingRepository interface {
	UpsertShard(ctx context.Context, in UpsertShardInput) (ShardRecord, error)
	GetShard(ctx context.Context, orgID, clusterID, shardID string) (ShardRecord, error)
	ListShards(ctx context.Context, orgID, clusterID string) ([]ShardRecord, error)
	UpdateShardObservedStats(ctx context.Context, orgID, clusterID, shardID string, keys, bytes, leaderID *int64, verifiedAt *time.Time) error

	UpsertShardPlacement(ctx context.Context, in UpsertShardPlacementInput) (ShardPlacement, error)
	ListShardPlacements(ctx context.Context, orgID, clusterID, shardID string) ([]ShardPlacement, error)

	PublishTopology(ctx context.Context, orgID, clusterID string, snap shard.TopologySnapshot, publishedBy string) (shard.TopologySnapshot, error)
	GetCurrentTopology(ctx context.Context, orgID, clusterID string) (shard.TopologySnapshot, error)
	ListTopologyHistory(ctx context.Context, orgID, clusterID string, limit int) ([]TopologyVersionRecord, error)

	RecordOwnershipEvent(ctx context.Context, ev ShardOwnershipEvent) error
	ListOwnershipHistory(ctx context.Context, orgID, clusterID string, limit int) ([]ShardOwnershipEvent, error)

	CreateCapacityReservation(ctx context.Context, res CapacityReservation) (CapacityReservation, error)
	ReleaseCapacityReservation(ctx context.Context, migrationID string) error
	ListActiveReservations(ctx context.Context, orgID, clusterID string) ([]CapacityReservation, error)

	CreateMigrationIdempotent(ctx context.Context, in CreateMigrationInput) (ShardMigration, bool, error)
	GetMigration(ctx context.Context, orgID, clusterID, migrationID string) (ShardMigration, error)
	ListMigrations(ctx context.Context, orgID, clusterID string, limit int) ([]ShardMigration, error)
	ListIncompleteMigrations(ctx context.Context) ([]ShardMigration, error)
	UpdateMigration(ctx context.Context, orgID, clusterID, migrationID string, upd MigrationUpdate) (ShardMigration, error)
	RecordMigrationStep(ctx context.Context, migrationID, stepName, status, detail string) error
	ListMigrationSteps(ctx context.Context, migrationID string) ([]ShardMigrationStep, error)

	AcquireShardLock(ctx context.Context, lockKey, workerID string, ttl time.Duration) (ShardWorkerLock, error)
	RenewShardLock(ctx context.Context, lockKey, workerID string, fenceToken int64, ttl time.Duration) (ShardWorkerLock, error)
	ReleaseShardLock(ctx context.Context, lockKey, workerID string, fenceToken int64) error
	AssignMigrationFence(ctx context.Context, orgID, clusterID, migrationID, workerID string, fenceToken int64, leaseExp time.Time) error
}
