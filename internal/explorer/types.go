// Package explorer provides shared, dependency-light read-only Data Explorer
// models, bounded safe value serialization, and topology-bound pagination cursors
// shared across internal/mvcc, internal/storage, internal/httpapi, cmd/kvgateway,
// and internal/controlplane.
package explorer

import (
	"time"

	"kvstore/internal/hlc"
)

const (
	DefaultPageSize     = 50
	MaxPageSize         = 200
	DefaultPreviewBytes = 4096
	MaxPreviewBytes     = 16384
	MaxFullValueBytes   = 64 * 1024
	DefaultScanCapKeys  = 10000
	DefaultCursorTTL    = 5 * time.Minute
	MaxExportItems      = 1000
	MaxExportBytes      = 2 * 1024 * 1024
	DefaultHistoryLimit = 50
	MaxHistoryLimit     = 200
)

// ConsistencyMode identifies the actual read consistency guarantee provided by a query.
type ConsistencyMode string

const (
	ConsistencyLinearizable ConsistencyMode = "linearizable"
	ConsistencySnapshot     ConsistencyMode = "snapshot"
	ConsistencyHistorical   ConsistencyMode = "historical"
	ConsistencyLocal        ConsistencyMode = "local"
)

// KeyStatus distinguishes live values, tombstones, uncollected expired keys, and missing keys.
type KeyStatus string

const (
	StatusPresent   KeyStatus = "present"
	StatusTombstone KeyStatus = "tombstone"
	StatusExpired   KeyStatus = "expired"
	StatusMissing   KeyStatus = "missing"
)

// TTLState describes expiration posture without mutating the underlying key.
type TTLState string

const (
	TTLNone                  TTLState = "none"
	TTLActive                TTLState = "active"
	TTLExpiredPendingCleanup TTLState = "expired_pending_cleanup"
	TTLTombstone             TTLState = "tombstone"
)

// ValueEncoding classifies value payload bytes without trusting MIME headers.
type ValueEncoding string

const (
	EncodingEmpty  ValueEncoding = "empty"
	EncodingUTF8   ValueEncoding = "utf-8"
	EncodingJSON   ValueEncoding = "json"
	EncodingBinary ValueEncoding = "binary"
)

// RenderedValue captures exact lengths, digests, and bounded safe previews.
type RenderedValue struct {
	Encoding       ValueEncoding `json:"encoding"`
	ByteLength     int           `json:"byte_length"`
	ChecksumSHA256 string        `json:"checksum_sha256,omitempty"`
	Preview        string        `json:"preview,omitempty"`
	Text           string        `json:"text,omitempty"`
	Base64         string        `json:"base64,omitempty"`
	HexPreview     string        `json:"hex_preview,omitempty"`
	Truncated      bool          `json:"truncated"`
}

// TTLMetadata exposes read-only key expiration details.
type TTLMetadata struct {
	HasTTL                bool     `json:"has_ttl"`
	State                 TTLState `json:"state"`
	ExpiresAtNs           int64    `json:"expires_at_ns,omitempty"`
	ExpiresAt             string   `json:"expires_at,omitempty"`
	RemainingMS           int64    `json:"remaining_ms,omitempty"`
	Expired               bool     `json:"expired"`
	ExpiredPendingCleanup bool     `json:"expired_pending_cleanup"`
	VisibleToNormalReads  bool     `json:"visible_to_normal_reads"`
}

// VersionSummary describes one committed MVCC version of a key.
type VersionSummary struct {
	VersionID      string        `json:"version_id"`
	CommitTs       hlc.Timestamp `json:"commit_ts"`
	CommitTsText   string        `json:"commit_ts_text"`
	TxnID          uint64        `json:"txn_id"`
	Deleted        bool          `json:"deleted"`
	CurrentVisible bool          `json:"current_visible"`
	Value          RenderedValue `json:"value"`
	TTL            TTLMetadata   `json:"ttl"`
}

// KeyMetadata summarizes shard/commit/MVCC metadata without returning full value payloads.
type KeyMetadata struct {
	Key                   string          `json:"key"`
	KeyBase64             string          `json:"key_base64"`
	Exists                bool            `json:"exists"`
	Status                KeyStatus       `json:"status"`
	ShardID               string          `json:"shard_id,omitempty"`
	TopologyVersion       uint64          `json:"topology_version,omitempty"`
	Consistency           ConsistencyMode `json:"consistency"`
	ReadIndex             uint64          `json:"read_index,omitempty"`
	AppliedIndex          uint64          `json:"applied_index,omitempty"`
	Term                  uint64          `json:"term,omitempty"`
	AsOf                  hlc.Timestamp   `json:"as_of,omitempty"`
	AsOfText              string          `json:"as_of_text,omitempty"`
	CurrentVersionID      string          `json:"current_version_id,omitempty"`
	CommitTs              hlc.Timestamp   `json:"commit_ts,omitempty"`
	CommitTsText          string          `json:"commit_ts_text,omitempty"`
	TxnID                 uint64          `json:"txn_id,omitempty"`
	ByteLength            int             `json:"byte_length"`
	ChecksumSHA256        string          `json:"checksum_sha256,omitempty"`
	Encoding              ValueEncoding   `json:"encoding"`
	TTL                   TTLMetadata     `json:"ttl"`
	RetainedVersionCount  int             `json:"retained_version_count"`
	GCCollectedTotal      uint64          `json:"gc_collected_total"`
	HistoryMayBeCompacted bool            `json:"history_may_be_compacted"`
	HasPendingIntent      bool            `json:"has_pending_intent"`
	FencedByMigration     string          `json:"fenced_by_migration,omitempty"`
}

// KeyInspection is the complete exact-key inspection response.
type KeyInspection struct {
	KeyMetadata
	Value    *RenderedValue   `json:"value,omitempty"`
	Versions []VersionSummary `json:"versions,omitempty"`
	Note     string           `json:"note,omitempty"`
}

// KeyListItem is a single bounded entry in key listing responses.
type KeyListItem struct {
	Key          string        `json:"key"`
	KeyBase64    string        `json:"key_base64"`
	ShardID      string        `json:"shard_id,omitempty"`
	Status       KeyStatus     `json:"status"`
	VersionID    string        `json:"version_id,omitempty"`
	CommitTs     hlc.Timestamp `json:"commit_ts,omitempty"`
	CommitTsText string        `json:"commit_ts_text,omitempty"`
	TxnID        uint64        `json:"txn_id,omitempty"`
	Value        RenderedValue `json:"value"`
	TTL          TTLMetadata   `json:"ttl"`
	VersionCount int           `json:"version_count"`
}

// ShardQueryStatus identifies per-shard participation and partial-failure state.
type ShardQueryStatus struct {
	ShardID   string `json:"shard_id"`
	Available bool   `json:"available"`
	Scanned   int    `json:"scanned"`
	Returned  int    `json:"returned"`
	Error     string `json:"error,omitempty"`
}

// KeyListResult holds paginated keys, explicit cursor/consistency/partial metadata.
type KeyListResult struct {
	Items              []KeyListItem      `json:"items"`
	Prefix             string             `json:"prefix,omitempty"`
	StartKey           string             `json:"start_key,omitempty"`
	EndKey             string             `json:"end_key,omitempty"`
	IncludeStart       bool               `json:"include_start"`
	IncludeEnd         bool               `json:"include_end"`
	Limit              int                `json:"limit"`
	Returned           int                `json:"returned"`
	KeysScanned        int                `json:"keys_scanned"`
	HasMore            bool               `json:"has_more"`
	NextCursor         string             `json:"next_cursor,omitempty"`
	CursorModel        string             `json:"cursor_model"`
	Consistency        ConsistencyMode    `json:"consistency"`
	TopologyVersion    uint64             `json:"topology_version,omitempty"`
	AsOf               hlc.Timestamp      `json:"as_of,omitempty"`
	AsOfText           string             `json:"as_of_text,omitempty"`
	Partial            bool               `json:"partial"`
	TruncatedByScanCap bool               `json:"truncated_by_scan_cap,omitempty"`
	UnavailableShards  []string           `json:"unavailable_shards,omitempty"`
	ShardStatuses      []ShardQueryStatus `json:"shard_statuses,omitempty"`
	Warnings           []string           `json:"warnings,omitempty"`
}

// VersionComparison compares two committed versions without mutating MVCC state.
type VersionComparison struct {
	Key              string         `json:"key"`
	Left             VersionSummary `json:"left"`
	Right            VersionSummary `json:"right"`
	IdenticalBytes   bool           `json:"identical_bytes"`
	SameDeletionFlag bool           `json:"same_deletion_flag"`
	SameTTL          bool           `json:"same_ttl"`
	ByteDelta        int            `json:"byte_delta"`
}

// ShardStatistics summarizes storage & MVCC statistics on one shard/node.
type ShardStatistics struct {
	ShardID             string        `json:"shard_id,omitempty"`
	NodeID              uint64        `json:"node_id"`
	Role                string        `json:"role"`
	Term                uint64        `json:"term"`
	CommitIndex         uint64        `json:"commit_index"`
	LastApplied         uint64        `json:"last_applied"`
	KeyCount            int           `json:"key_count"`
	LiveKeyCount        int           `json:"live_key_count"`
	TombstoneKeyCount   int           `json:"tombstone_key_count"`
	ExpiredPendingCount int           `json:"expired_pending_count"`
	VersionCount        int           `json:"version_count"`
	TotalValueBytes     int64         `json:"total_value_bytes"`
	PendingIntents      int           `json:"pending_intents"`
	AppliedTxnsCount    int           `json:"applied_txns_count"`
	GCCollectedTotal    uint64        `json:"gc_collected_total"`
	MaxCommittedTs      hlc.Timestamp `json:"max_committed_ts,omitempty"`
	MaxCommittedTsText  string        `json:"max_committed_ts_text,omitempty"`
}

// TransactionInspection represents read-only coordinator or participant transaction metadata.
// It never exposes uncommitted write values as readable KV data.
type TransactionInspection struct {
	TxnID                uint64   `json:"txn_id"`
	State                string   `json:"state"`
	Decision             string   `json:"decision,omitempty"`
	Source               string   `json:"source"` // "coordinator_wal" | "shard_participant_only"
	CoordinatorAvailable bool     `json:"coordinator_available"`
	ParticipatingShards  []string `json:"participating_shards,omitempty"`
	IntentKeyCount       int      `json:"intent_key_count,omitempty"`
	BeginTsText          string   `json:"begin_ts_text,omitempty"`
	CommitTsText         string   `json:"commit_ts_text,omitempty"`
	RecoveryStatus       string   `json:"recovery_status,omitempty"`
	UpdatedAt            string   `json:"updated_at,omitempty"`
	Note                 string   `json:"note,omitempty"`
}
