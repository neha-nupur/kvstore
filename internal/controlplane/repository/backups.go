package repository

import (
	"context"
	"time"
)

const (
	BackupStatusPending   = "pending"
	BackupStatusRunning   = "running"
	BackupStatusVerifying = "verifying"
	BackupStatusVerified  = "verified"
	BackupStatusFailed    = "failed"
	BackupStatusExpired   = "expired"
	BackupStatusDeleted   = "deleted"
)

const (
	RestoreStatusRequested  = "requested"
	RestoreStatusValidating = "validating"
	RestoreStatusValidated  = "validated"
	RestoreStatusStaging    = "staging"
	RestoreStatusRestoring  = "restoring"
	RestoreStatusVerifying  = "verifying"
	RestoreStatusCompleted  = "completed"
	RestoreStatusFailed     = "failed"
	RestoreStatusCancelled  = "cancelled"
)

// BackupRecord is the tenant-scoped catalog record for one Data Plane backup.
type BackupRecord struct {
	ID               string     `json:"id"`
	OrgID            string     `json:"org_id"`
	ClusterID        string     `json:"cluster_id"`
	ShardID          string     `json:"shard_id,omitempty"`
	BackupType       string     `json:"backup_type"`
	Status           string     `json:"status"`
	BaseBackupID     string     `json:"base_backup_id,omitempty"`
	ParentBackupID   string     `json:"parent_backup_id,omitempty"`
	SequenceNum      int64      `json:"sequence_num"`
	FormatVersion    int        `json:"format_version"`
	EngineVersion    string     `json:"engine_version"`
	SnapshotIndex    uint64     `json:"snapshot_index"`
	SnapshotTerm     uint64     `json:"snapshot_term"`
	WALStartIndex    uint64     `json:"wal_start_index"`
	WALEndIndex      uint64     `json:"wal_end_index"`
	MaxCommittedHLC  string     `json:"max_committed_hlc,omitempty"`
	StorageBackend   string     `json:"storage_backend"`
	ManifestKey      string     `json:"manifest_key,omitempty"`
	SizeBytes        int64      `json:"size_bytes"`
	PlainSHA256      string     `json:"plain_sha256,omitempty"`
	EncryptionKeyID  string     `json:"encryption_key_id,omitempty"`
	CompressionAlgo  string     `json:"compression_algo"`
	ConsistencyModel string     `json:"consistency_model,omitempty"`
	PITRMinIndex     uint64     `json:"pitr_min_index"`
	PITRMaxIndex     uint64     `json:"pitr_max_index"`
	ManifestJSON     string     `json:"manifest_json,omitempty"`
	IdempotencyKey   string     `json:"idempotency_key,omitempty"`
	RequestHash      string     `json:"request_hash,omitempty"`
	FailureReason    string     `json:"failure_reason,omitempty"`
	VerifiedAt       *time.Time `json:"verified_at,omitempty"`
	RetainedUntil    *time.Time `json:"retained_until,omitempty"`
	DeletedAt        *time.Time `json:"deleted_at,omitempty"`
	CreatedByUserID  string     `json:"created_by_user_id,omitempty"`
	CreatedByKeyID   string     `json:"created_by_key_id,omitempty"`
	StartedAt        time.Time  `json:"started_at"`
	CompletedAt      *time.Time `json:"completed_at,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

type CreateBackupInput struct {
	ID              string
	OrgID           string
	ClusterID       string
	ShardID         string
	BackupType      string
	BaseBackupID    string
	ParentBackupID  string
	SequenceNum     int64
	StorageBackend  string
	IdempotencyKey  string
	RequestHash     string
	CreatedByUserID string
	CreatedByKeyID  string
	RetainedUntil   *time.Time
}

type UpdateBackupVerifiedInput struct {
	BaseBackupID     string
	ParentBackupID   string
	SequenceNum      int64
	FormatVersion    int
	EngineVersion    string
	SnapshotIndex    uint64
	SnapshotTerm     uint64
	WALStartIndex    uint64
	WALEndIndex      uint64
	MaxCommittedHLC  string
	ManifestKey      string
	SizeBytes        int64
	PlainSHA256      string
	EncryptionKeyID  string
	CompressionAlgo  string
	ConsistencyModel string
	PITRMinIndex     uint64
	PITRMaxIndex     uint64
	ManifestJSON     string
	VerifiedAt       time.Time
	CompletedAt      time.Time
}

// BackupPolicy defines automated schedule, verification, retention, and RPO/RTO SLA goals.
type BackupPolicy struct {
	ID                         string     `json:"id"`
	OrgID                      string     `json:"org_id"`
	ClusterID                  string     `json:"cluster_id"`
	Name                       string     `json:"name"`
	Enabled                    bool       `json:"enabled"`
	FullIntervalMinutes        int        `json:"full_interval_minutes"`
	IncrementalIntervalMinutes int        `json:"incremental_interval_minutes"`
	VerifyIntervalMinutes      int        `json:"verify_interval_minutes"`
	RetentionDays              int        `json:"retention_days"`
	KeepLastFull               int        `json:"keep_last_full"`
	RPOTargetSeconds           int        `json:"rpo_target_seconds"`
	RTOTargetSeconds           int        `json:"rto_target_seconds"`
	StorageBackend             string     `json:"storage_backend"`
	LastFullBackupAt           *time.Time `json:"last_full_backup_at,omitempty"`
	LastIncrementalAt          *time.Time `json:"last_incremental_at,omitempty"`
	LastVerifiedAt             *time.Time `json:"last_verified_at,omitempty"`
	NextFullDueAt              *time.Time `json:"next_full_due_at,omitempty"`
	NextIncrementalDueAt       *time.Time `json:"next_incremental_due_at,omitempty"`
	LastRunError               string     `json:"last_run_error,omitempty"`
	CreatedAt                  time.Time  `json:"created_at"`
	UpdatedAt                  time.Time  `json:"updated_at"`
}

type UpsertBackupPolicyInput struct {
	Name                       string `json:"name"`
	Enabled                    bool   `json:"enabled"`
	FullIntervalMinutes        int    `json:"full_interval_minutes"`
	IncrementalIntervalMinutes int    `json:"incremental_interval_minutes"`
	VerifyIntervalMinutes      int    `json:"verify_interval_minutes"`
	RetentionDays              int    `json:"retention_days"`
	KeepLastFull               int    `json:"keep_last_full"`
	RPOTargetSeconds           int    `json:"rpo_target_seconds"`
	RTOTargetSeconds           int    `json:"rto_target_seconds"`
	StorageBackend             string `json:"storage_backend"`
}

// RestoreOperation tracks a durable validate-only or isolated restore workflow.
type RestoreOperation struct {
	ID                string     `json:"id"`
	OrgID             string     `json:"org_id"`
	ClusterID         string     `json:"cluster_id"`
	BackupID          string     `json:"backup_id"`
	Mode              string     `json:"mode"`
	Status            string     `json:"status"`
	TargetDir         string     `json:"target_dir,omitempty"`
	TargetNodeID      uint64     `json:"target_node_id,omitempty"`
	TargetIndex       uint64     `json:"target_index,omitempty"`
	TargetHLC         string     `json:"target_hlc,omitempty"`
	IdempotencyKey    string     `json:"idempotency_key,omitempty"`
	RequestHash       string     `json:"request_hash,omitempty"`
	PlanJSON          string     `json:"plan_json,omitempty"`
	ReportJSON        string     `json:"report_json,omitempty"`
	FailureReason     string     `json:"failure_reason,omitempty"`
	WorkerID          string     `json:"worker_id,omitempty"`
	FenceToken        int64      `json:"fence_token"`
	LeaseExpiresAt    *time.Time `json:"lease_expires_at,omitempty"`
	InitiatedByUserID string     `json:"initiated_by_user_id,omitempty"`
	InitiatedByKeyID  string     `json:"initiated_by_key_id,omitempty"`
	StartedAt         time.Time  `json:"started_at"`
	CompletedAt       *time.Time `json:"completed_at,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

type CreateRestoreInput struct {
	ID                string
	OrgID             string
	ClusterID         string
	BackupID          string
	Mode              string
	TargetDir         string
	TargetNodeID      uint64
	TargetIndex       uint64
	TargetHLC         string
	IdempotencyKey    string
	RequestHash       string
	InitiatedByUserID string
	InitiatedByKeyID  string
}

type BackupWorkerLock struct {
	LockKey        string    `json:"lock_key"`
	OwnerWorkerID  string    `json:"owner_worker_id"`
	FenceToken     int64     `json:"fence_token"`
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
}

// RetentionCandidate describes one backup evaluated by dry-run or live retention pruning.
type RetentionCandidate struct {
	BackupID   string `json:"backup_id"`
	BackupType string `json:"backup_type"`
	Action     string `json:"action"` // "keep" | "prune" | "protected"
	Reason     string `json:"reason"`
}

type RetentionResult struct {
	ClusterID   string               `json:"cluster_id"`
	DryRun      bool                 `json:"dry_run"`
	PrunedIDs   []string             `json:"pruned_ids"`
	KeptCount   int                  `json:"kept_count"`
	Candidates  []RetentionCandidate `json:"candidates"`
	EvaluatedAt time.Time            `json:"evaluated_at"`
}

// BackupObservabilitySummary exposes genuine RPO/RTO measurements without fabrication.
type BackupObservabilitySummary struct {
	ClusterID             string     `json:"cluster_id"`
	TotalBackups          int        `json:"total_backups"`
	VerifiedBackups       int        `json:"verified_backups"`
	FailedBackups         int        `json:"failed_backups"`
	LatestVerifiedID      string     `json:"latest_verified_id,omitempty"`
	LatestVerifiedAt      *time.Time `json:"latest_verified_at,omitempty"`
	LatestFullAt          *time.Time `json:"latest_full_at,omitempty"`
	LatestSnapshotIndex   uint64     `json:"latest_snapshot_index,omitempty"`
	LatestWALEndIndex     uint64     `json:"latest_wal_end_index,omitempty"`
	TotalStoredBytes      int64      `json:"total_stored_bytes"`
	MeasuredRPOLagSeconds *int64     `json:"measured_rpo_lag_seconds,omitempty"`
	RPOTargetSeconds      *int       `json:"rpo_target_seconds,omitempty"`
	RPOBreached           bool       `json:"rpo_breached"`
	LastRestoreRTOSeconds *float64   `json:"last_restore_rto_seconds,omitempty"`
	RTOTargetSeconds      *int       `json:"rto_target_seconds,omitempty"`
	ActivePolicyEnabled   bool       `json:"active_policy_enabled"`
	StorageHealthy        bool       `json:"storage_healthy"`
	StorageStatus         string     `json:"storage_status"`
	Alerts                []string   `json:"alerts,omitempty"`
}

type BackupRepository interface {
	CreateBackupIdempotent(ctx context.Context, in CreateBackupInput) (BackupRecord, bool, error)
	GetBackup(ctx context.Context, orgID, clusterID, backupID string) (BackupRecord, error)
	ListBackups(ctx context.Context, orgID, clusterID string, limit int) ([]BackupRecord, error)
	UpdateBackupStatus(ctx context.Context, orgID, clusterID, backupID, status, failureReason string) (BackupRecord, error)
	MarkBackupVerified(ctx context.Context, orgID, clusterID, backupID string, in UpdateBackupVerifiedInput) (BackupRecord, error)
	MarkBackupDeleted(ctx context.Context, orgID, clusterID, backupID string, deletedAt time.Time) (BackupRecord, error)
	HasDependentBackups(ctx context.Context, orgID, clusterID, backupID string) (bool, error)

	UpsertBackupPolicy(ctx context.Context, orgID, clusterID string, in UpsertBackupPolicyInput) (BackupPolicy, error)
	GetBackupPolicy(ctx context.Context, orgID, clusterID string) (BackupPolicy, error)
	ListEnabledBackupPolicies(ctx context.Context) ([]BackupPolicy, error)
	UpdatePolicyRunTimes(ctx context.Context, clusterID string, fullAt, incAt, verifyAt, nextFull, nextInc *time.Time, runErr string) error

	CreateRestoreIdempotent(ctx context.Context, in CreateRestoreInput) (RestoreOperation, bool, error)
	GetRestoreOperation(ctx context.Context, orgID, clusterID, restoreID string) (RestoreOperation, error)
	ListRestoreOperations(ctx context.Context, orgID, clusterID string, limit int) ([]RestoreOperation, error)
	TransitionRestoreState(ctx context.Context, orgID, clusterID, restoreID, fromStatus, toStatus, planJSON, reportJSON, failureReason string, fenceToken int64) (RestoreOperation, error)

	AcquireBackupLock(ctx context.Context, lockKey, workerID string, ttl time.Duration) (BackupWorkerLock, error)
	RenewBackupLock(ctx context.Context, lockKey, workerID string, fenceToken int64, ttl time.Duration) (BackupWorkerLock, error)
	ReleaseBackupLock(ctx context.Context, lockKey, workerID string, fenceToken int64) error

	GetBackupObservability(ctx context.Context, orgID, clusterID string) (BackupObservabilitySummary, error)
}
