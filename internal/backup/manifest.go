// Package backup implements enterprise snapshot staging, full and incremental
// backups, WAL archival, AES-256-GCM encryption, bounded compression,
// local/S3-compatible object storage, PITR boundary enforcement, and isolated
// verified cluster/shard restore workflows.
package backup

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/raft"
)

const (
	FormatVersion = 1
	EngineVersion = "kvstore-v1"
)

type BackupType string

const (
	TypeFull           BackupType = "full"
	TypeIncremental    BackupType = "incremental"
	TypeWALArchive     BackupType = "wal_archive"
	TypeShardedCluster BackupType = "sharded_cluster"
)

type ManifestStatus string

const (
	ManifestCompleted  ManifestStatus = "completed"
	ManifestIncomplete ManifestStatus = "incomplete"
)

type CompressionAlgo string

const (
	CompressionNone CompressionAlgo = "none"
	CompressionGzip CompressionAlgo = "gzip"
)

const DefaultMaxDecompressedBytes int64 = 128 << 20 // 128 MiB cap against zip bombs

var (
	ErrInvalidManifest     = errors.New("backup: invalid manifest")
	ErrUnsupportedFormat   = errors.New("backup: unsupported backup format version")
	ErrIncompleteBackup    = errors.New("backup: backup manifest is incomplete")
	ErrChainBroken         = errors.New("backup: incremental/WAL backup chain is broken or gapped")
	ErrChecksumMismatch    = errors.New("backup: checksum verification failed")
	ErrInvalidTarget       = errors.New("backup: invalid recovery target")
	ErrDestinationNotEmpty = errors.New("backup: restore destination already exists and is non-empty")
)

var sha256HexRe = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ArtifactMeta describes one stored backup object and its plaintext/ciphertext integrity.
type ArtifactMeta struct {
	Name            string          `json:"name"`
	ObjectKey       string          `json:"object_key"`
	PlainSize       int64           `json:"plain_size"`
	StoredSize      int64           `json:"stored_size"`
	PlainSHA256     string          `json:"plain_sha256"`
	CipherSHA256    string          `json:"cipher_sha256"`
	CompressionAlgo CompressionAlgo `json:"compression_algo"`
	Encrypted       bool            `json:"encrypted"`
	KeyID           string          `json:"key_id,omitempty"`
}

// WALSegmentMeta records exact Raft index and HLC boundaries for an archived WAL object.
type WALSegmentMeta struct {
	Seq         uint64        `json:"seq"`
	StartIndex  uint64        `json:"start_index"`
	EndIndex    uint64        `json:"end_index"`
	RecordCount int           `json:"record_count"`
	ObjectKey   string        `json:"object_key"`
	PlainSHA256 string        `json:"plain_sha256"`
	SizeBytes   int64         `json:"size_bytes"`
	MinHLC      hlc.Timestamp `json:"min_hlc"`
	MaxHLC      hlc.Timestamp `json:"max_hlc"`
}

// MembershipSnapshot preserves Raft voters, old voters (if joint), and learners.
type MembershipSnapshot struct {
	Voters    map[raft.NodeID]string `json:"voters"`
	OldVoters map[raft.NodeID]string `json:"old_voters,omitempty"`
	Learners  map[raft.NodeID]string `json:"learners,omitempty"`
	Joint     bool                   `json:"joint"`
}

// HLCState captures clock state preserved alongside a backup.
type HLCState struct {
	MaxCommittedTs hlc.Timestamp `json:"max_committed_ts"`
	ClockNodeID    uint64        `json:"clock_node_id"`
	MaxSkewNs      int64         `json:"max_skew_ns"`
}

// TransactionMetadata summarizes committed and 2PC prepared intent state at capture time.
type TransactionMetadata struct {
	PendingIntentsCount    int  `json:"pending_intents_count"`
	AppliedTxnsCount       int  `json:"applied_txns_count"`
	CoordinatorLogIncluded bool `json:"coordinator_log_included"`
}

// PITRBoundary states the exact, honest recovery bounds supported by a backup chain.
type PITRBoundary struct {
	MinRecoverableIndex   uint64        `json:"min_recoverable_index"`
	MaxRecoverableIndex   uint64        `json:"max_recoverable_index"`
	MaxCommittedHLC       hlc.Timestamp `json:"max_committed_hlc"`
	SupportsIndexPITR     bool          `json:"supports_index_pitr"`
	SupportsTimestampPITR bool          `json:"supports_timestamp_pitr"`
	PrecisionNote         string        `json:"precision_note"`
}

// ShardRecoveryRef binds one shard's verified backup inside a cluster-wide sharded backup.
type ShardRecoveryRef struct {
	ShardID       string `json:"shard_id"`
	BackupID      string `json:"backup_id"`
	ManifestKey   string `json:"manifest_key"`
	SnapshotIndex uint64 `json:"snapshot_index"`
	SnapshotTerm  uint64 `json:"snapshot_term"`
	WALStartIndex uint64 `json:"wal_start_index"`
	WALEndIndex   uint64 `json:"wal_end_index"`
	KeyRangeStart string `json:"key_range_start,omitempty"`
	KeyRangeEnd   string `json:"key_range_end,omitempty"`
	OwnerEpoch    uint64 `json:"owner_epoch,omitempty"`
	Required      bool   `json:"required"`
	Verified      bool   `json:"verified"`
}

// Manifest is the versioned, self-describing metadata document for a backup artifact set.
type Manifest struct {
	BackupID           string              `json:"backup_id"`
	Type               BackupType          `json:"type"`
	ClusterID          string              `json:"cluster_id"`
	OrgID              string              `json:"org_id,omitempty"`
	ShardID            string              `json:"shard_id,omitempty"`
	TopologyVersion    uint64              `json:"topology_version,omitempty"`
	RoutingStrategy    string              `json:"routing_strategy,omitempty"`
	KeyRangeStart      string              `json:"key_range_start,omitempty"`
	KeyRangeEnd        string              `json:"key_range_end,omitempty"`
	OwnerEpoch         uint64              `json:"owner_epoch,omitempty"`
	NodeID             uint64              `json:"node_id"`
	FormatVersion      int                 `json:"format_version"`
	EngineVersion      string              `json:"engine_version"`
	BaseBackupID       string              `json:"base_backup_id,omitempty"`
	ParentBackupID     string              `json:"parent_backup_id,omitempty"`
	Sequence           uint64              `json:"sequence"`
	SnapshotIndex      uint64              `json:"snapshot_index"`
	SnapshotTerm       uint64              `json:"snapshot_term"`
	WALStartIndex      uint64              `json:"wal_start_index"`
	WALEndIndex        uint64              `json:"wal_end_index"`
	WALSegments        []WALSegmentMeta    `json:"wal_segments,omitempty"`
	Membership         MembershipSnapshot  `json:"membership"`
	HardState          raft.HardState      `json:"hard_state"`
	HLC                HLCState            `json:"hlc"`
	TransactionMeta    TransactionMetadata `json:"transaction_meta"`
	PITR               PITRBoundary        `json:"pitr"`
	Artifacts          []ArtifactMeta      `json:"artifacts"`
	EncryptionAlgo     string              `json:"encryption_algo"`
	EncryptionKeyID    string              `json:"encryption_key_id"`
	CompressionAlgo    CompressionAlgo     `json:"compression_algo"`
	MaxDecompressBytes int64               `json:"max_decompress_bytes"`
	ShardManifests     []ShardRecoveryRef  `json:"shard_manifests,omitempty"`
	ConsistencyModel   string              `json:"consistency_model,omitempty"`
	Status             ManifestStatus      `json:"status"`
	CreatedAt          time.Time           `json:"created_at"`
	CompletedAt        time.Time           `json:"completed_at"`
}

// ValidateManifest enforces strict structural, format, checksum, and completeness invariants.
func ValidateManifest(m Manifest) error {
	if m.FormatVersion != FormatVersion {
		return fmt.Errorf("%w: got format_version=%d want=%d", ErrUnsupportedFormat, m.FormatVersion, FormatVersion)
	}
	if strings.TrimSpace(m.EngineVersion) == "" || m.EngineVersion != EngineVersion {
		return fmt.Errorf("%w: unsupported engine_version %q", ErrUnsupportedFormat, m.EngineVersion)
	}
	if strings.TrimSpace(m.BackupID) == "" || strings.TrimSpace(m.ClusterID) == "" {
		return fmt.Errorf("%w: backup_id and cluster_id are required", ErrInvalidManifest)
	}
	if m.Status != ManifestCompleted {
		return fmt.Errorf("%w: status=%q", ErrIncompleteBackup, m.Status)
	}
	if m.CreatedAt.IsZero() || m.CompletedAt.IsZero() {
		return fmt.Errorf("%w: timestamps must be populated", ErrInvalidManifest)
	}
	switch m.Type {
	case TypeFull, TypeIncremental, TypeWALArchive, TypeShardedCluster:
	default:
		return fmt.Errorf("%w: unknown backup type %q", ErrInvalidManifest, m.Type)
	}
	if m.Type == TypeIncremental && (strings.TrimSpace(m.BaseBackupID) == "" || strings.TrimSpace(m.ParentBackupID) == "") {
		return fmt.Errorf("%w: incremental backup requires base_backup_id and parent_backup_id", ErrInvalidManifest)
	}
	if m.WALEndIndex > 0 && m.WALStartIndex > 0 && m.WALEndIndex < m.WALStartIndex {
		return fmt.Errorf("%w: wal_end_index (%d) < wal_start_index (%d)", ErrInvalidManifest, m.WALEndIndex, m.WALStartIndex)
	}
	if m.EncryptionAlgo != "AES-256-GCM" || strings.TrimSpace(m.EncryptionKeyID) == "" {
		return fmt.Errorf("%w: AES-256-GCM encryption metadata and encryption_key_id are required", ErrInvalidManifest)
	}
	switch m.CompressionAlgo {
	case CompressionNone, CompressionGzip:
	default:
		return fmt.Errorf("%w: unsupported compression_algo %q", ErrInvalidManifest, m.CompressionAlgo)
	}
	if m.Type == TypeShardedCluster {
		if len(m.ShardManifests) == 0 {
			return fmt.Errorf("%w: sharded_cluster manifest requires at least one shard reference", ErrInvalidManifest)
		}
		for _, sr := range m.ShardManifests {
			if strings.TrimSpace(sr.ShardID) == "" || strings.TrimSpace(sr.BackupID) == "" || strings.TrimSpace(sr.ManifestKey) == "" {
				return fmt.Errorf("%w: incomplete shard reference %+v", ErrInvalidManifest, sr)
			}
			if sr.Required && !sr.Verified {
				return fmt.Errorf("%w: required shard %q is unverified", ErrIncompleteBackup, sr.ShardID)
			}
		}
	} else if len(m.Artifacts) == 0 {
		return fmt.Errorf("%w: at least one artifact is required", ErrInvalidManifest)
	}

	for _, a := range m.Artifacts {
		if strings.TrimSpace(a.Name) == "" || !sha256HexRe.MatchString(a.PlainSHA256) || !sha256HexRe.MatchString(a.CipherSHA256) {
			return fmt.Errorf("%w: invalid artifact metadata or checksum for %q", ErrInvalidManifest, a.Name)
		}
		if err := ValidateObjectKey(a.ObjectKey); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidManifest, err)
		}
	}
	for _, s := range m.WALSegments {
		if s.EndIndex < s.StartIndex || !sha256HexRe.MatchString(s.PlainSHA256) {
			return fmt.Errorf("%w: invalid WAL segment seq=%d", ErrInvalidManifest, s.Seq)
		}
		if err := ValidateObjectKey(s.ObjectKey); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidManifest, err)
		}
	}
	return nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
