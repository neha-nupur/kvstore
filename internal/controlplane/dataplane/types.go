// Package dataplane provides a read-only, SSRF-hardened HTTP connector and
// bounded health/observation aggregator for KVStore Data Plane nodes and gateways.
package dataplane

import (
	"time"

	"kvstore/internal/backup"
	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/shard"
)

// NodeStatus mirrors kvnode's GET /api/v1/status payload (internal/httpapi/adapter.go).
type NodeStatus struct {
	NodeID       uint64  `json:"node_id"`
	Role         string  `json:"role"`
	Term         uint64  `json:"term"`
	Leader       uint64  `json:"leader"`
	HasLeader    bool    `json:"has_leader"`
	CommitIndex  uint64  `json:"commit_index"`
	LastApplied  uint64  `json:"last_applied"`
	LastLogIdx   uint64  `json:"last_log_index"`
	SnapshotIdx  uint64  `json:"snapshot_index"`
	Config       string  `json:"config"`
	VersionCount int     `json:"version_count"`
	KeyCount     int     `json:"key_count"`
	Uptime       float64 `json:"uptime_seconds"`

	LatencyEWMAms       float64                    `json:"latency_ewma_ms"`
	ErrorRate           float64                    `json:"error_rate"`
	QueueDepth          float64                    `json:"queue_depth"`
	LogLag              uint64                     `json:"log_lag"`
	Membership          *MembershipInfo            `json:"membership,omitempty"`
	ReplicationProgress []ReplicationProgressEntry `json:"replication_progress,omitempty"`
}

// MembershipMember mirrors httpapi's structured member entry.
type MembershipMember struct {
	NodeID uint64 `json:"node_id"`
	Addr   string `json:"addr"`
	Role   string `json:"role"`
}

// MembershipInfo mirrors httpapi's structured Raft membership block.
type MembershipInfo struct {
	Voters    []MembershipMember `json:"voters"`
	OldVoters []MembershipMember `json:"old_voters,omitempty"`
	Learners  []MembershipMember `json:"learners"`
	Joint     bool               `json:"joint"`
}

// ReplicationProgressEntry mirrors httpapi's leader replication progress entry.
type ReplicationProgressEntry struct {
	NodeID     uint64 `json:"node_id"`
	Addr       string `json:"addr"`
	Role       string `json:"role"`
	MatchIndex uint64 `json:"match_index"`
	NextIndex  uint64 `json:"next_index"`
	Lag        uint64 `json:"lag"`
}

// AdminClusterResult mirrors authenticated Data Plane cluster administration responses.
type AdminClusterResult struct {
	OK                     bool            `json:"ok"`
	OperationID            string          `json:"operation_id,omitempty"`
	NodeID                 uint64          `json:"node_id,omitempty"`
	Role                   string          `json:"role,omitempty"`
	NewLeader              uint64          `json:"new_leader,omitempty"`
	Term                   uint64          `json:"term,omitempty"`
	LeadershipTransferred  bool            `json:"leadership_transferred,omitempty"`
	Removed                bool            `json:"removed,omitempty"`
	RequiresReconciliation bool            `json:"requires_reconciliation,omitempty"`
	Status                 string          `json:"status,omitempty"`
	NextStep               string          `json:"next_step,omitempty"`
	PeerRemovalError       string          `json:"peer_removal_error,omitempty"`
	Membership             *MembershipInfo `json:"membership,omitempty"`
}

// HistogramStat mirrors internal/metrics.Stat.
type HistogramStat struct {
	Count  uint64  `json:"Count"`
	Sum    float64 `json:"Sum"`
	Min    float64 `json:"Min"`
	Max    float64 `json:"Max"`
	Mean   float64 `json:"Mean"`
	StdDev float64 `json:"StdDev"`
	EWMA   float64 `json:"EWMA"`
	P50    float64 `json:"P50"`
	P90    float64 `json:"P90"`
	P99    float64 `json:"P99"`
}

// MetricsSnapshot mirrors kvnode's GET /api/v1/metrics.json payload (internal/metrics/metrics.go).
type MetricsSnapshot struct {
	Timestamp  time.Time                `json:"timestamp"`
	UptimeSec  float64                  `json:"uptime_seconds"`
	Counters   map[string]uint64        `json:"counters"`
	Gauges     map[string]float64       `json:"gauges"`
	Histograms map[string]HistogramStat `json:"histograms"`
}

// GatewayMemberStatus describes one observed Raft member of a gateway shard.
type GatewayMemberStatus struct {
	NodeID   uint64 `json:"node_id"`
	Addr     string `json:"addr"`
	Role     string `json:"role"`      // "voter" | "old_voter" | "learner"
	RaftRole string `json:"raft_role"` // "leader" | "follower" | "learner" | "unknown"
	IsLeader bool   `json:"is_leader,omitempty"`
}

// GatewayShardInfo mirrors shardInfo in cmd/kvgateway/main.go.
type GatewayShardInfo struct {
	ID         string                `json:"id"`
	Members    []string              `json:"members"`
	Details    []GatewayMemberStatus `json:"details,omitempty"`
	LeaderID   uint64                `json:"leader_id,omitempty"`
	Term       uint64                `json:"term,omitempty"`
	Joint      bool                  `json:"joint,omitempty"`
	Available  *bool                 `json:"available,omitempty"`
	Stale      bool                  `json:"stale,omitempty"`
	ObservedAt *time.Time            `json:"observed_at,omitempty"`
	Error      string                `json:"error,omitempty"`
}

// GatewayStatus mirrors kvgateway's GET /api/v1/status payload.
type GatewayStatus struct {
	Shards               []GatewayShardInfo `json:"shards"`
	ShardCount           int                `json:"shard_count"`
	CrossShardTxnEnabled bool               `json:"cross_shard_txn_enabled"`
}

// ClusterHealthState represents aggregated live Data Plane health.
type ClusterHealthState string

const (
	HealthHealthy     ClusterHealthState = "healthy"
	HealthDegraded    ClusterHealthState = "degraded"
	HealthUnavailable ClusterHealthState = "unavailable"
	HealthUnknown     ClusterHealthState = "unknown"
)

// NodeHealth captures live observed state for one registered Raft node.
// Pointer fields distinguish unavailable metrics (nil) from measured zero.
type NodeHealth struct {
	NodeID              string                     `json:"node_id"`
	RaftNodeID          int64                      `json:"raft_node_id"`
	Reachable           bool                       `json:"reachable"`
	Role                string                     `json:"role"`
	IsVoter             bool                       `json:"is_voter"`
	IsLearner           bool                       `json:"is_learner,omitempty"`
	Term                *uint64                    `json:"term,omitempty"`
	Leader              *uint64                    `json:"leader,omitempty"`
	HasLeader           *bool                      `json:"has_leader,omitempty"`
	CommitIndex         *uint64                    `json:"commit_index,omitempty"`
	AppliedIndex        *uint64                    `json:"applied_index,omitempty"`
	LastLogIndex        *uint64                    `json:"last_log_index,omitempty"`
	SnapshotIndex       *uint64                    `json:"snapshot_index,omitempty"`
	LogLag              *uint64                    `json:"log_lag,omitempty"`
	KeyCount            *int                       `json:"key_count,omitempty"`
	VersionCount        *int                       `json:"version_count,omitempty"`
	LatencyEWMAms       *float64                   `json:"latency_ewma_ms,omitempty"`
	ErrorRate           *float64                   `json:"error_rate,omitempty"`
	QueueDepth          *float64                   `json:"queue_depth,omitempty"`
	OpsTotal            *uint64                    `json:"ops_total,omitempty"`
	OpsErrorsTotal      *uint64                    `json:"ops_errors_total,omitempty"`
	Membership          *MembershipInfo            `json:"membership,omitempty"`
	ReplicationProgress []ReplicationProgressEntry `json:"replication_progress,omitempty"`
	ObservedAt          time.Time                  `json:"observed_at"`
	LastSuccessAt       *time.Time                 `json:"last_success_at,omitempty"`
	Error               string                     `json:"error,omitempty"`
}

// GatewayHealth captures live observed state for a cluster's gateway endpoint.
type GatewayHealth struct {
	Reachable            bool               `json:"reachable"`
	ShardCount           *int               `json:"shard_count,omitempty"`
	Shards               []GatewayShardInfo `json:"shards,omitempty"`
	CrossShardTxnEnabled *bool              `json:"cross_shard_txn_enabled,omitempty"`
	ObservedAt           time.Time          `json:"observed_at"`
	LastSuccessAt        *time.Time         `json:"last_success_at,omitempty"`
	Error                string             `json:"error,omitempty"`
}

// ClusterHealthReport is the aggregated live health view for a registered cluster.
type ClusterHealthReport struct {
	ClusterID          string             `json:"cluster_id"`
	Health             ClusterHealthState `json:"health"`
	Reasons            []string           `json:"reasons,omitempty"`
	LeaderNodeID       *int64             `json:"leader_node_id,omitempty"`
	Term               *uint64            `json:"term,omitempty"`
	CommitIndex        *uint64            `json:"commit_index,omitempty"`
	AppliedIndex       *uint64            `json:"applied_index,omitempty"`
	MaxLogLag          *uint64            `json:"max_log_lag,omitempty"`
	ObservedMembership *MembershipInfo    `json:"observed_membership,omitempty"`
	Nodes              []NodeHealth       `json:"nodes"`
	Gateway            *GatewayHealth     `json:"gateway,omitempty"`
	ObservedAt         time.Time          `json:"observed_at"`
	LastSuccessAt      *time.Time         `json:"last_success_at,omitempty"`
	Stale              bool               `json:"stale"`
	PollingError       string             `json:"polling_error,omitempty"`
}

// SnapshotCatalogEntry mirrors raft.SnapshotCatalogEntry returned by Data Plane snapshot endpoints.
type SnapshotCatalogEntry struct {
	Index        uint64    `json:"index"`
	Term         uint64    `json:"term"`
	VoterCount   int       `json:"voter_count"`
	LearnerCount int       `json:"learner_count"`
	Joint        bool      `json:"joint"`
	DataBytes    int       `json:"data_bytes"`
	SHA256       string    `json:"sha256"`
	Verified     bool      `json:"verified"`
	CreatedAt    time.Time `json:"created_at"`
}

// SnapshotActionResult mirrors POST /api/v1/cluster/snapshots.
type SnapshotActionResult struct {
	OK            bool                   `json:"ok"`
	NodeID        uint64                 `json:"node_id"`
	SnapshotIndex uint64                 `json:"snapshot_index"`
	Term          uint64                 `json:"term"`
	Latest        *SnapshotCatalogEntry  `json:"latest,omitempty"`
	Catalog       []SnapshotCatalogEntry `json:"catalog,omitempty"`
}

// SnapshotListResult mirrors GET /api/v1/cluster/snapshots.
type SnapshotListResult struct {
	OK            bool                   `json:"ok"`
	NodeID        uint64                 `json:"node_id"`
	SnapshotIndex uint64                 `json:"snapshot_index"`
	Catalog       []SnapshotCatalogEntry `json:"catalog,omitempty"`
}

// BackupExportResult mirrors POST /api/v1/cluster/backup/export.
type BackupExportResult struct {
	OK     bool                `json:"ok"`
	Bundle backup.ExportBundle `json:"bundle"`
}

// WALExportResult mirrors POST /api/v1/cluster/wal/export.
type WALExportResult struct {
	OK                  bool            `json:"ok"`
	NodeID              uint64          `json:"node_id"`
	SnapshotIndex       uint64          `json:"snapshot_index"`
	CommitIndex         uint64          `json:"commit_index"`
	AfterIndex          uint64          `json:"after_index"`
	Entries             []raft.LogEntry `json:"entries,omitempty"`
	PendingIntentsCount int             `json:"pending_intents_count"`
	AppliedTxnsCount    int             `json:"applied_txns_count"`
	MaxCommittedTs      hlc.Timestamp   `json:"max_committed_ts"`
}

// CoordinatorWALResult mirrors GET /api/v1/cluster/coordinator-wal on kvgateway.
type CoordinatorWALResult struct {
	OK             bool   `json:"ok"`
	CoordinatorWAL []byte `json:"coordinator_wal,omitempty"`
	SizeBytes      int    `json:"size_bytes"`
}

// PartitionExportResult mirrors POST /api/v1/cluster/shard/export.
type PartitionExportResult struct {
	OK             bool                       `json:"ok"`
	NodeID         uint64                     `json:"node_id"`
	Term           uint64                     `json:"term"`
	CommitIndex    uint64                     `json:"commit_index"`
	AppliedIndex   uint64                     `json:"applied_index"`
	LiveKeyCount   int                        `json:"live_key_count"`
	PendingIntents int                        `json:"pending_intents"`
	MaxCommittedTs hlc.Timestamp              `json:"max_committed_ts"`
	Digest         string                     `json:"digest"`
	Keys           []mvcc.PartitionKeyData    `json:"keys,omitempty"`
	Intents        []mvcc.Intent              `json:"intents,omitempty"`
	AppliedTxns    map[uint64]hlc.Timestamp   `json:"applied_txns,omitempty"`
}

// PartitionImportResult mirrors POST /api/v1/cluster/shard/import.
type PartitionImportResult struct {
	OK           bool   `json:"ok"`
	NodeID       uint64 `json:"node_id"`
	ImportedKeys int    `json:"imported_keys"`
	CommitIndex  uint64 `json:"commit_index"`
	Term         uint64 `json:"term"`
}

// PartitionReplayResult mirrors POST /api/v1/cluster/shard/replay.
type PartitionReplayResult struct {
	OK              bool   `json:"ok"`
	ReplayedEntries int    `json:"replayed_entries"`
	CommitIndex     uint64 `json:"commit_index"`
	Term            uint64 `json:"term"`
}

// PartitionFenceResult mirrors POST /api/v1/cluster/shard/fence.
type PartitionFenceResult struct {
	OK          bool   `json:"ok"`
	Fenced      bool   `json:"fenced"`
	MigrationID string `json:"migration_id"`
	CommitIndex uint64 `json:"commit_index"`
	Term        uint64 `json:"term"`
}

// PartitionVerifyResult mirrors POST /api/v1/cluster/shard/verify.
type PartitionVerifyResult struct {
	OK             bool   `json:"ok"`
	NodeID         uint64 `json:"node_id"`
	CommitIndex    uint64 `json:"commit_index"`
	AppliedIndex   uint64 `json:"applied_index"`
	Term           uint64 `json:"term"`
	LiveKeyCount   int    `json:"live_key_count"`
	TotalVersions  int    `json:"total_versions"`
	PendingIntents int    `json:"pending_intents"`
	Digest         string `json:"digest"`
}

// PartitionPurgeResult mirrors POST /api/v1/cluster/shard/purge.
type PartitionPurgeResult struct {
	OK          bool   `json:"ok"`
	PurgedKeys  int    `json:"purged_keys"`
	CommitIndex uint64 `json:"commit_index"`
	Term        uint64 `json:"term"`
}

// GatewayPendingTxn summarizes one unresolved 2PC transaction observed in kvgateway's WAL.
type GatewayPendingTxn struct {
	TxnID    uint64     `json:"txn_id"`
	Decision string     `json:"decision"` // "undecided" | "commit" | "abort"
	Shards   []shard.ID `json:"shards"`
}

// GatewayPendingTxnsResult mirrors GET /api/v1/cluster/xtxn/pending.
type GatewayPendingTxnsResult struct {
	OK          bool                `json:"ok"`
	Enabled     bool                `json:"enabled"`
	PendingCnt  int                 `json:"pending_count"`
	PendingTxns []GatewayPendingTxn `json:"pending_txns,omitempty"`
}

// GatewayTopologyReloadResult mirrors POST /api/v1/cluster/topology/reload.
type GatewayTopologyReloadResult struct {
	OK              bool   `json:"ok"`
	TopologyVersion uint64 `json:"topology_version"`
	Strategy        string `json:"strategy"`
	ShardCount      int    `json:"shard_count"`
	Digest          string `json:"digest"`
}
