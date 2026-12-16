package backup

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

func init() {
	gob.Register(SnapshotBundlePayload{})
	gob.Register(WALSegmentPayload{})
}

// ExportBundle captures a self-consistent node/shard Data Plane state needed to
// produce a full backup without calling back into live storage during encryption.
type ExportBundle struct {
	ClusterID           string             `json:"cluster_id"`
	OrgID               string             `json:"org_id,omitempty"`
	ShardID             string             `json:"shard_id,omitempty"`
	TopologyVersion     uint64             `json:"topology_version,omitempty"`
	RoutingStrategy     string             `json:"routing_strategy,omitempty"`
	KeyRangeStart       string             `json:"key_range_start,omitempty"`
	KeyRangeEnd         string             `json:"key_range_end,omitempty"`
	OwnerEpoch          uint64             `json:"owner_epoch,omitempty"`
	NodeID              uint64             `json:"node_id"`
	Term                uint64             `json:"term"`
	CommitIndex         uint64             `json:"commit_index"`
	LastApplied         uint64             `json:"last_applied"`
	Snapshot            raft.Snapshot      `json:"snapshot"`
	HardState           raft.HardState     `json:"hard_state"`
	Config              raft.Configuration `json:"config"`
	WALEntries          []raft.LogEntry    `json:"wal_entries,omitempty"`
	LastWALIndex        uint64             `json:"last_wal_index"`
	MaxCommittedTs      hlc.Timestamp      `json:"max_committed_ts"`
	ClockNodeID         uint64             `json:"clock_node_id"`
	MaxSkewNs           int64              `json:"max_skew_ns"`
	PendingIntentsCount int                `json:"pending_intents_count"`
	AppliedTxnsCount    int                `json:"applied_txns_count"`
	CoordinatorWAL      []byte             `json:"coordinator_wal,omitempty"`
}

// SnapshotBundlePayload is the gob-encoded primary full-backup artifact.
type SnapshotBundlePayload struct {
	Snapshot        raft.Snapshot
	HardState       raft.HardState
	Config          raft.Configuration
	HLC             HLCState
	TransactionMeta TransactionMetadata
}

// WALSegmentPayload is the gob-encoded archived WAL segment artifact.
type WALSegmentPayload struct {
	Seq        uint64
	StartIndex uint64
	EndIndex   uint64
	MinHLC     hlc.Timestamp
	MaxHLC     hlc.Timestamp
	Entries    []raft.LogEntry
}

// BuildExportBundleFromNode captures a crash-consistent snapshot + trailing WAL
// bundle directly from a local Raft node and storage engine.
func BuildExportBundleFromNode(
	clusterID, orgID, shardID string,
	node *raft.Node,
	eng *storage.Engine,
	coordinatorWAL []byte,
) (ExportBundle, error) {
	if node == nil || eng == nil {
		return ExportBundle{}, errors.New("backup: raft node and storage engine are required")
	}
	bs, err := node.ExportConsistentBackupState()
	if err != nil {
		return ExportBundle{}, err
	}
	pendingIntents, appliedTxns, maxTs := eng.TransactionMetaSummary()
	for _, e := range bs.WALEntries {
		if ts, ok := storage.ExtractEntryCommitTs(e); ok && maxTs.Less(ts) {
			maxTs = ts
		}
	}
	var walCopy []byte
	if len(coordinatorWAL) > 0 {
		walCopy = make([]byte, len(coordinatorWAL))
		copy(walCopy, coordinatorWAL)
	}
	return ExportBundle{
		ClusterID:           clusterID,
		OrgID:               orgID,
		ShardID:             shardID,
		NodeID:              uint64(bs.NodeID),
		Term:                bs.Term,
		CommitIndex:         bs.CommitIndex,
		LastApplied:         bs.LastApplied,
		Snapshot:            bs.Snapshot,
		HardState:           bs.HardState,
		Config:              bs.Config,
		WALEntries:          bs.WALEntries,
		LastWALIndex:        bs.LastWALIndex,
		MaxCommittedTs:      maxTs,
		ClockNodeID:         uint64(bs.NodeID),
		PendingIntentsCount: pendingIntents,
		AppliedTxnsCount:    appliedTxns,
		CoordinatorWAL:      walCopy,
	}, nil
}

// ExportGatewayCoordinatorWAL safely reads the persisted 2PC coordinator WAL file
// from a gateway data directory if present.
func ExportGatewayCoordinatorWAL(gatewayDataDir string) ([]byte, error) {
	if strings.TrimSpace(gatewayDataDir) == "" {
		return nil, nil
	}
	p := filepath.Join(gatewayDataDir, "coordinator.wal")
	data, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	return data, nil
}

// Engine executes encrypted, checksummed full/incremental/WAL/sharded backups
// and end-to-end cryptographic + structural verification against an ObjectStore.
type Engine struct {
	store              ObjectStore
	keys               KeyProvider
	compression        CompressionAlgo
	maxDecompressBytes int64
	metrics            *metrics.Registry
}

// EngineOption configures optional backup Engine parameters.
type EngineOption func(*Engine)

func WithCompression(algo CompressionAlgo) EngineOption {
	return func(e *Engine) {
		if algo == CompressionNone || algo == CompressionGzip {
			e.compression = algo
		}
	}
}

func WithMaxDecompressBytes(limit int64) EngineOption {
	return func(e *Engine) {
		if limit > 0 {
			e.maxDecompressBytes = limit
		}
	}
}

// WithMetrics attaches an optional metrics registry for backup execution observability.
func WithMetrics(reg *metrics.Registry) EngineOption {
	return func(e *Engine) {
		e.metrics = reg
	}
}

// NewEngine constructs a verified backup Engine backed by store and keys.
func NewEngine(store ObjectStore, keys KeyProvider, opts ...EngineOption) (*Engine, error) {
	if store == nil {
		return nil, errors.New("backup: object store is required")
	}
	if keys == nil {
		return nil, ErrMissingKey
	}
	e := &Engine{
		store:              store,
		keys:               keys,
		compression:        CompressionGzip,
		maxDecompressBytes: DefaultMaxDecompressedBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	return e, nil
}

func manifestObjectKey(backupID string) string {
	return fmt.Sprintf("backups/%s/manifest.json", backupID)
}

func artifactObjectKey(backupID, name string) string {
	return fmt.Sprintf("backups/%s/artifacts/%s.enc", backupID, name)
}

func artifactAAD(backupID, name, keyID string) []byte {
	return []byte(backupID + "|" + name + "|" + keyID)
}

func membershipFromConfig(cfg raft.Configuration) MembershipSnapshot {
	ms := MembershipSnapshot{
		Voters: make(map[raft.NodeID]string, len(cfg.Voters)),
		Joint:  cfg.Joint,
	}
	for id, addr := range cfg.Voters {
		ms.Voters[id] = addr
	}
	if len(cfg.OldVoters) > 0 {
		ms.OldVoters = make(map[raft.NodeID]string, len(cfg.OldVoters))
		for id, addr := range cfg.OldVoters {
			ms.OldVoters[id] = addr
		}
	}
	if len(cfg.Learners) > 0 {
		ms.Learners = make(map[raft.NodeID]string, len(cfg.Learners))
		for id, addr := range cfg.Learners {
			ms.Learners[id] = addr
		}
	}
	return ms
}

func encodeGob(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (e *Engine) storeEncryptedArtifact(
	ctx context.Context,
	backupID, name, keyID string,
	key []byte,
	plain []byte,
) (ArtifactMeta, error) {
	objKey := artifactObjectKey(backupID, name)
	if err := ValidateObjectKey(objKey); err != nil {
		return ArtifactMeta{}, err
	}
	plainSHA := sha256Hex(plain)
	compressed, err := CompressPayload(e.compression, plain)
	if err != nil {
		return ArtifactMeta{}, err
	}
	cipherBytes, err := EncryptArtifact(key, artifactAAD(backupID, name, keyID), compressed)
	if err != nil {
		return ArtifactMeta{}, err
	}
	cipherSHA := sha256Hex(cipherBytes)
	meta := map[string]string{
		"backup-id":     backupID,
		"artifact":      name,
		"plain-sha256":  plainSHA,
		"cipher-sha256": cipherSHA,
		"key-id":        keyID,
	}
	if _, err := e.store.Put(ctx, objKey, cipherBytes, meta); err != nil {
		return ArtifactMeta{}, err
	}
	return ArtifactMeta{
		Name:            name,
		ObjectKey:       objKey,
		PlainSize:       int64(len(plain)),
		StoredSize:      int64(len(cipherBytes)),
		PlainSHA256:     plainSHA,
		CipherSHA256:    cipherSHA,
		CompressionAlgo: e.compression,
		Encrypted:       true,
		KeyID:           keyID,
	}, nil
}

func (e *Engine) loadAndDecryptArtifact(ctx context.Context, m Manifest, a ArtifactMeta) ([]byte, error) {
	if err := ValidateObjectKey(a.ObjectKey); err != nil {
		return nil, err
	}
	cipherBytes, _, err := e.store.Get(ctx, a.ObjectKey)
	if err != nil {
		return nil, err
	}
	if int64(len(cipherBytes)) != a.StoredSize {
		return nil, fmt.Errorf("%w: size mismatch for %s (%d != %d)", ErrChecksumMismatch, a.Name, len(cipherBytes), a.StoredSize)
	}
	if gotCipher := sha256Hex(cipherBytes); gotCipher != a.CipherSHA256 {
		return nil, fmt.Errorf("%w: ciphertext digest mismatch for %s", ErrChecksumMismatch, a.Name)
	}
	key, err := e.keys.DecryptKey(a.KeyID)
	if err != nil {
		return nil, err
	}
	compressed, err := DecryptArtifact(key, artifactAAD(m.BackupID, a.Name, a.KeyID), cipherBytes)
	if err != nil {
		return nil, err
	}
	limit := m.MaxDecompressBytes
	if limit <= 0 || limit > e.maxDecompressBytes {
		limit = e.maxDecompressBytes
	}
	plain, err := DecompressPayloadBounded(a.CompressionAlgo, compressed, limit)
	if err != nil {
		return nil, err
	}
	if int64(len(plain)) != a.PlainSize {
		return nil, fmt.Errorf("%w: plaintext size mismatch for %s (%d != %d)", ErrChecksumMismatch, a.Name, len(plain), a.PlainSize)
	}
	if gotPlain := sha256Hex(plain); gotPlain != a.PlainSHA256 {
		return nil, fmt.Errorf("%w: plaintext digest mismatch for %s", ErrChecksumMismatch, a.Name)
	}
	return plain, nil
}

func (e *Engine) saveManifest(ctx context.Context, m Manifest) error {
	key := manifestObjectKey(m.BackupID)
	if err := ValidateObjectKey(key); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	_, err = e.store.Put(ctx, key, raw, map[string]string{
		"backup-id":  m.BackupID,
		"cluster-id": m.ClusterID,
		"type":       string(m.Type),
	})
	if e.metrics != nil {
		if err != nil {
			e.metrics.Counter("backup_failure_total").Inc()
		} else {
			e.metrics.Counter("backup_success_total").Inc()
			durMs := float64(m.CompletedAt.Sub(m.CreatedAt).Milliseconds())
			if durMs < 0 {
				durMs = 0
			}
			e.metrics.Gauge("backup_last_duration_ms").Set(durMs)
			e.metrics.Histogram("backup_duration_ms").Observe(durMs)
			var totalBytes int64
			for _, a := range m.Artifacts {
				totalBytes += a.StoredSize
			}
			e.metrics.Gauge("backup_last_bytes").Set(float64(totalBytes))
			e.metrics.Gauge("backup_last_success_unix").Set(float64(m.CompletedAt.Unix()))
		}
	}
	return err
}

// LoadManifest loads and structurally validates a persisted manifest without
// yet decrypting artifacts.
func (e *Engine) LoadManifest(ctx context.Context, backupID string) (Manifest, error) {
	key := manifestObjectKey(backupID)
	if err := ValidateObjectKey(key); err != nil {
		return Manifest{}, err
	}
	raw, _, err := e.store.Get(ctx, key)
	if err != nil {
		return Manifest{}, err
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return Manifest{}, fmt.Errorf("%w: %v", ErrInvalidManifest, err)
	}
	if err := ValidateManifest(m); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func analyzeWALEntries(entries []raft.LogEntry, expectedStart uint64) (minHLC, maxHLC hlc.Timestamp, startIdx, endIdx uint64, err error) {
	if len(entries) == 0 {
		return hlc.Timestamp{}, hlc.Timestamp{}, 0, 0, nil
	}
	startIdx = entries[0].Index
	if expectedStart > 0 {
		if startIdx > expectedStart {
			return hlc.Timestamp{}, hlc.Timestamp{}, 0, 0, fmt.Errorf("%w: missing WAL indices %d..%d (got start %d)", ErrChainBroken, expectedStart, startIdx-1, startIdx)
		}
		if startIdx < expectedStart {
			return hlc.Timestamp{}, hlc.Timestamp{}, 0, 0, fmt.Errorf("%w: duplicate or overlapping WAL start %d < expected %d", ErrChainBroken, startIdx, expectedStart)
		}
	}
	prev := entries[0].Index - 1
	for _, entry := range entries {
		if entry.Index == 0 {
			return hlc.Timestamp{}, hlc.Timestamp{}, 0, 0, fmt.Errorf("%w: invalid log entry index 0", ErrChainBroken)
		}
		if entry.Index <= prev {
			return hlc.Timestamp{}, hlc.Timestamp{}, 0, 0, fmt.Errorf("%w: duplicate/out-of-order WAL entry index %d after %d", ErrChainBroken, entry.Index, prev)
		}
		if entry.Index != prev+1 {
			return hlc.Timestamp{}, hlc.Timestamp{}, 0, 0, fmt.Errorf("%w: gap in WAL entries between %d and %d", ErrChainBroken, prev, entry.Index)
		}
		prev = entry.Index
		if ts, ok := storage.ExtractEntryCommitTs(entry); ok && !ts.IsZero() {
			if minHLC.IsZero() || ts.Less(minHLC) {
				minHLC = ts
			}
			if maxHLC.IsZero() || maxHLC.Less(ts) {
				maxHLC = ts
			}
		}
	}
	endIdx = entries[len(entries)-1].Index
	return minHLC, maxHLC, startIdx, endIdx, nil
}

// CreateFullBackup persists an encrypted, compressed, checksummed full backup
// and returns the verified Manifest.
func (e *Engine) CreateFullBackup(ctx context.Context, backupID string, bundle ExportBundle) (Manifest, error) {
	if strings.TrimSpace(backupID) == "" || strings.TrimSpace(bundle.ClusterID) == "" {
		return Manifest{}, fmt.Errorf("%w: backup_id and cluster_id are required", ErrInvalidManifest)
	}
	if err := ValidateObjectKey(manifestObjectKey(backupID)); err != nil {
		return Manifest{}, err
	}
	keyID, key, err := e.keys.EncryptKey()
	if err != nil {
		return Manifest{}, err
	}
	started := time.Now().UTC()

	snapIdx := bundle.Snapshot.Meta.LastIncludedIndex
	minHLC, maxEntryHLC, walStart, walEnd, err := analyzeWALEntries(bundle.WALEntries, snapIdx+1)
	if err != nil {
		return Manifest{}, err
	}
	maxHLC := bundle.MaxCommittedTs
	if maxHLC.Less(maxEntryHLC) {
		maxHLC = maxEntryHLC
	}
	txMeta := TransactionMetadata{
		PendingIntentsCount:    bundle.PendingIntentsCount,
		AppliedTxnsCount:       bundle.AppliedTxnsCount,
		CoordinatorLogIncluded: len(bundle.CoordinatorWAL) > 0,
	}
	hlcState := HLCState{
		MaxCommittedTs: maxHLC,
		ClockNodeID:    bundle.ClockNodeID,
		MaxSkewNs:      bundle.MaxSkewNs,
	}

	snapPayloadBytes, err := encodeGob(SnapshotBundlePayload{
		Snapshot:        bundle.Snapshot,
		HardState:       bundle.HardState,
		Config:          bundle.Config,
		HLC:             hlcState,
		TransactionMeta: txMeta,
	})
	if err != nil {
		return Manifest{}, err
	}
	var artifacts []ArtifactMeta
	snapArtifact, err := e.storeEncryptedArtifact(ctx, backupID, "snapshot.gob", keyID, key, snapPayloadBytes)
	if err != nil {
		return Manifest{}, err
	}
	artifacts = append(artifacts, snapArtifact)

	var walSegments []WALSegmentMeta
	if len(bundle.WALEntries) > 0 {
		segName := "wal-000001.gob"
		segBytes, err := encodeGob(WALSegmentPayload{
			Seq:        1,
			StartIndex: walStart,
			EndIndex:   walEnd,
			MinHLC:     minHLC,
			MaxHLC:     maxEntryHLC,
			Entries:    bundle.WALEntries,
		})
		if err != nil {
			return Manifest{}, err
		}
		segArt, err := e.storeEncryptedArtifact(ctx, backupID, segName, keyID, key, segBytes)
		if err != nil {
			return Manifest{}, err
		}
		artifacts = append(artifacts, segArt)
		walSegments = append(walSegments, WALSegmentMeta{
			Seq:         1,
			StartIndex:  walStart,
			EndIndex:    walEnd,
			RecordCount: len(bundle.WALEntries),
			ObjectKey:   segArt.ObjectKey,
			PlainSHA256: segArt.PlainSHA256,
			SizeBytes:   segArt.PlainSize,
			MinHLC:      minHLC,
			MaxHLC:      maxEntryHLC,
		})
	} else {
		walStart = snapIdx
		walEnd = snapIdx
	}

	if len(bundle.CoordinatorWAL) > 0 {
		coordArt, err := e.storeEncryptedArtifact(ctx, backupID, "coordinator-wal.bin", keyID, key, bundle.CoordinatorWAL)
		if err != nil {
			return Manifest{}, err
		}
		artifacts = append(artifacts, coordArt)
	}

	maxRecoverable := snapIdx
	if walEnd > maxRecoverable {
		maxRecoverable = walEnd
	}
	cfgToCapture := bundle.Config
	if len(cfgToCapture.Voters) == 0 && len(bundle.Snapshot.Meta.Configuration.Voters) > 0 {
		cfgToCapture = bundle.Snapshot.Meta.Configuration
	}

	completed := time.Now().UTC()
	m := Manifest{
		BackupID:        backupID,
		Type:            TypeFull,
		ClusterID:       bundle.ClusterID,
		OrgID:           bundle.OrgID,
		ShardID:         bundle.ShardID,
		TopologyVersion: bundle.TopologyVersion,
		RoutingStrategy: bundle.RoutingStrategy,
		KeyRangeStart:   bundle.KeyRangeStart,
		KeyRangeEnd:     bundle.KeyRangeEnd,
		OwnerEpoch:      bundle.OwnerEpoch,
		NodeID:          bundle.NodeID,
		FormatVersion:   FormatVersion,
		EngineVersion:   EngineVersion,
		Sequence:        0,
		SnapshotIndex:   snapIdx,
		SnapshotTerm:    bundle.Snapshot.Meta.LastIncludedTerm,
		WALStartIndex:   walStart,
		WALEndIndex:     walEnd,
		WALSegments:     walSegments,
		Membership:      membershipFromConfig(cfgToCapture),
		HardState:       bundle.HardState,
		HLC:             hlcState,
		TransactionMeta: txMeta,
		PITR: PITRBoundary{
			MinRecoverableIndex:   snapIdx,
			MaxRecoverableIndex:   maxRecoverable,
			MaxCommittedHLC:       maxHLC,
			SupportsIndexPITR:     true,
			SupportsTimestampPITR: !maxHLC.IsZero(),
			PrecisionNote:         "Index PITR is exact at committed Raft log indices >= snapshot_index; HLC PITR recovers committed entries up to the highest committed HLC <= target without fabricating sub-commit precision.",
		},
		Artifacts:          artifacts,
		EncryptionAlgo:     "AES-256-GCM",
		EncryptionKeyID:    keyID,
		CompressionAlgo:    e.compression,
		MaxDecompressBytes: e.maxDecompressBytes,
		ConsistencyModel:   "raft_linearizable_snapshot_plus_wal",
		Status:             ManifestCompleted,
		CreatedAt:          started,
		CompletedAt:        completed,
	}
	if err := e.saveManifest(ctx, m); err != nil {
		return Manifest{}, err
	}
	return e.VerifyBackup(ctx, backupID)
}

// CreateIncrementalBackup creates a chained incremental WAL backup anchored to
// baseBackupID and parentBackupID, verifying exact WAL continuity first.
func (e *Engine) CreateIncrementalBackup(
	ctx context.Context,
	backupID, baseBackupID, parentBackupID string,
	entries []raft.LogEntry,
	txMeta TransactionMetadata,
	maxCommittedTs hlc.Timestamp,
	coordinatorWAL []byte,
) (Manifest, error) {
	if strings.TrimSpace(backupID) == "" || strings.TrimSpace(baseBackupID) == "" || strings.TrimSpace(parentBackupID) == "" {
		return Manifest{}, fmt.Errorf("%w: backup_id, base_backup_id, and parent_backup_id are required", ErrInvalidManifest)
	}
	if len(entries) == 0 {
		return Manifest{}, fmt.Errorf("%w: incremental backup requires at least one committed WAL entry", ErrChainBroken)
	}
	base, err := e.VerifyBackup(ctx, baseBackupID)
	if err != nil {
		return Manifest{}, fmt.Errorf("%w: base backup invalid: %v", ErrChainBroken, err)
	}
	if base.Type != TypeFull {
		return Manifest{}, fmt.Errorf("%w: base backup %q must be type full, got %q", ErrChainBroken, baseBackupID, base.Type)
	}
	parentChain, err := e.VerifyBackupChain(ctx, parentBackupID)
	if err != nil {
		return Manifest{}, err
	}
	parent := parentChain[len(parentChain)-1]
	if parentChain[0].BackupID != baseBackupID {
		return Manifest{}, fmt.Errorf("%w: parent %q belongs to base %q, not %q", ErrChainBroken, parentBackupID, parentChain[0].BackupID, baseBackupID)
	}
	if parent.ClusterID != base.ClusterID || parent.ShardID != base.ShardID {
		return Manifest{}, fmt.Errorf("%w: parent cluster/shard mismatch", ErrChainBroken)
	}

	parentMax := parent.WALEndIndex
	if parent.SnapshotIndex > parentMax {
		parentMax = parent.SnapshotIndex
	}
	expectedStart := parentMax + 1
	minHLC, maxEntryHLC, walStart, walEnd, err := analyzeWALEntries(entries, expectedStart)
	if err != nil {
		return Manifest{}, err
	}
	maxHLC := parent.HLC.MaxCommittedTs
	if maxHLC.Less(maxCommittedTs) {
		maxHLC = maxCommittedTs
	}
	if maxHLC.Less(maxEntryHLC) {
		maxHLC = maxEntryHLC
	}

	keyID, key, err := e.keys.EncryptKey()
	if err != nil {
		return Manifest{}, err
	}
	started := time.Now().UTC()
	seq := parent.Sequence + 1
	segName := fmt.Sprintf("wal-%06d.gob", seq)
	segBytes, err := encodeGob(WALSegmentPayload{
		Seq:        seq,
		StartIndex: walStart,
		EndIndex:   walEnd,
		MinHLC:     minHLC,
		MaxHLC:     maxEntryHLC,
		Entries:    entries,
	})
	if err != nil {
		return Manifest{}, err
	}
	segArt, err := e.storeEncryptedArtifact(ctx, backupID, segName, keyID, key, segBytes)
	if err != nil {
		return Manifest{}, err
	}
	artifacts := []ArtifactMeta{segArt}
	if len(coordinatorWAL) > 0 {
		coordArt, err := e.storeEncryptedArtifact(ctx, backupID, "coordinator-wal.bin", keyID, key, coordinatorWAL)
		if err != nil {
			return Manifest{}, err
		}
		artifacts = append(artifacts, coordArt)
		txMeta.CoordinatorLogIncluded = true
	}

	completed := time.Now().UTC()
	m := Manifest{
		BackupID:       backupID,
		Type:           TypeIncremental,
		ClusterID:      base.ClusterID,
		OrgID:          base.OrgID,
		ShardID:        base.ShardID,
		NodeID:         parent.NodeID,
		FormatVersion:  FormatVersion,
		EngineVersion:  EngineVersion,
		BaseBackupID:   baseBackupID,
		ParentBackupID: parentBackupID,
		Sequence:       seq,
		SnapshotIndex:  base.SnapshotIndex,
		SnapshotTerm:   base.SnapshotTerm,
		WALStartIndex:  walStart,
		WALEndIndex:    walEnd,
		WALSegments: []WALSegmentMeta{{
			Seq:         seq,
			StartIndex:  walStart,
			EndIndex:    walEnd,
			RecordCount: len(entries),
			ObjectKey:   segArt.ObjectKey,
			PlainSHA256: segArt.PlainSHA256,
			SizeBytes:   segArt.PlainSize,
			MinHLC:      minHLC,
			MaxHLC:      maxEntryHLC,
		}},
		Membership:      parent.Membership,
		HardState:       parent.HardState,
		HLC:             HLCState{MaxCommittedTs: maxHLC, ClockNodeID: base.HLC.ClockNodeID, MaxSkewNs: base.HLC.MaxSkewNs},
		TransactionMeta: txMeta,
		PITR: PITRBoundary{
			MinRecoverableIndex:   base.SnapshotIndex,
			MaxRecoverableIndex:   walEnd,
			MaxCommittedHLC:       maxHLC,
			SupportsIndexPITR:     true,
			SupportsTimestampPITR: !maxHLC.IsZero(),
			PrecisionNote:         base.PITR.PrecisionNote,
		},
		Artifacts:          artifacts,
		EncryptionAlgo:     "AES-256-GCM",
		EncryptionKeyID:    keyID,
		CompressionAlgo:    e.compression,
		MaxDecompressBytes: e.maxDecompressBytes,
		ConsistencyModel:   "raft_linearizable_incremental_wal",
		Status:             ManifestCompleted,
		CreatedAt:          started,
		CompletedAt:        completed,
	}
	if err := e.saveManifest(ctx, m); err != nil {
		return Manifest{}, err
	}
	chain, err := e.VerifyBackupChain(ctx, backupID)
	if err != nil {
		return Manifest{}, err
	}
	return chain[len(chain)-1], nil
}

// ArchiveWAL archives a standalone contiguous WAL segment bound to a cluster/base
// backup so retention & PITR replay can track and validate WAL segment sequences.
func (e *Engine) ArchiveWAL(
	ctx context.Context,
	archiveID, clusterID, shardID, baseBackupID, parentBackupID string,
	expectedStart uint64,
	seq uint64,
	entries []raft.LogEntry,
) (Manifest, error) {
	if strings.TrimSpace(archiveID) == "" || strings.TrimSpace(clusterID) == "" {
		return Manifest{}, fmt.Errorf("%w: archive_id and cluster_id are required", ErrInvalidManifest)
	}
	if len(entries) == 0 {
		return Manifest{}, fmt.Errorf("%w: WAL archive requires entries", ErrChainBroken)
	}
	minHLC, maxEntryHLC, walStart, walEnd, err := analyzeWALEntries(entries, expectedStart)
	if err != nil {
		return Manifest{}, err
	}
	keyID, key, err := e.keys.EncryptKey()
	if err != nil {
		return Manifest{}, err
	}
	started := time.Now().UTC()
	segName := fmt.Sprintf("wal-archive-%06d.gob", seq)
	segBytes, err := encodeGob(WALSegmentPayload{
		Seq:        seq,
		StartIndex: walStart,
		EndIndex:   walEnd,
		MinHLC:     minHLC,
		MaxHLC:     maxEntryHLC,
		Entries:    entries,
	})
	if err != nil {
		return Manifest{}, err
	}
	art, err := e.storeEncryptedArtifact(ctx, archiveID, segName, keyID, key, segBytes)
	if err != nil {
		return Manifest{}, err
	}
	m := Manifest{
		BackupID:       archiveID,
		Type:           TypeWALArchive,
		ClusterID:      clusterID,
		ShardID:        shardID,
		FormatVersion:  FormatVersion,
		EngineVersion:  EngineVersion,
		BaseBackupID:   baseBackupID,
		ParentBackupID: parentBackupID,
		Sequence:       seq,
		WALStartIndex:  walStart,
		WALEndIndex:    walEnd,
		WALSegments: []WALSegmentMeta{{
			Seq:         seq,
			StartIndex:  walStart,
			EndIndex:    walEnd,
			RecordCount: len(entries),
			ObjectKey:   art.ObjectKey,
			PlainSHA256: art.PlainSHA256,
			SizeBytes:   art.PlainSize,
			MinHLC:      minHLC,
			MaxHLC:      maxEntryHLC,
		}},
		HLC: HLCState{MaxCommittedTs: maxEntryHLC},
		PITR: PITRBoundary{
			MinRecoverableIndex:   walStart,
			MaxRecoverableIndex:   walEnd,
			MaxCommittedHLC:       maxEntryHLC,
			SupportsIndexPITR:     true,
			SupportsTimestampPITR: !maxEntryHLC.IsZero(),
			PrecisionNote:         "Archived WAL segment bound to committed Raft log indices.",
		},
		Artifacts:          []ArtifactMeta{art},
		EncryptionAlgo:     "AES-256-GCM",
		EncryptionKeyID:    keyID,
		CompressionAlgo:    e.compression,
		MaxDecompressBytes: e.maxDecompressBytes,
		ConsistencyModel:   "wal_segment_archive",
		Status:             ManifestCompleted,
		CreatedAt:          started,
		CompletedAt:        time.Now().UTC(),
	}
	if err := e.saveManifest(ctx, m); err != nil {
		return Manifest{}, err
	}
	return e.VerifyBackup(ctx, archiveID)
}

// CreateShardedClusterBackup creates a verified cluster-wide recovery manifest
// spanning all expected shards and optional 2PC gateway coordinator WAL. Fails if
// any required shard backup is missing or fails cryptographic chain verification.
func (e *Engine) CreateShardedClusterBackup(
	ctx context.Context,
	clusterBackupID, clusterID, orgID string,
	expectedShards []string,
	shardBackupIDs map[string]string,
	coordinatorWAL []byte,
) (Manifest, error) {
	if strings.TrimSpace(clusterBackupID) == "" || strings.TrimSpace(clusterID) == "" {
		return Manifest{}, fmt.Errorf("%w: cluster backup_id and cluster_id are required", ErrInvalidManifest)
	}
	if len(expectedShards) == 0 {
		return Manifest{}, fmt.Errorf("%w: at least one expected shard is required", ErrInvalidManifest)
	}
	sortedShards := append([]string(nil), expectedShards...)
	sort.Strings(sortedShards)

	keyID, key, err := e.keys.EncryptKey()
	if err != nil {
		return Manifest{}, err
	}
	started := time.Now().UTC()

	var refs []ShardRecoveryRef
	var maxHLC hlc.Timestamp
	var totalIntents, totalApplied int
	for _, shardID := range sortedShards {
		sbID, ok := shardBackupIDs[shardID]
		if !ok || strings.TrimSpace(sbID) == "" {
			return Manifest{}, fmt.Errorf("%w: missing required backup for shard %q", ErrIncompleteBackup, shardID)
		}
		chain, err := e.VerifyBackupChain(ctx, sbID)
		if err != nil {
			return Manifest{}, fmt.Errorf("%w: shard %q backup %q verification failed: %v", ErrIncompleteBackup, shardID, sbID, err)
		}
		leaf := chain[len(chain)-1]
		if leaf.HLC.MaxCommittedTs.IsZero() == false && maxHLC.Less(leaf.HLC.MaxCommittedTs) {
			maxHLC = leaf.HLC.MaxCommittedTs
		}
		totalIntents += leaf.TransactionMeta.PendingIntentsCount
		totalApplied += leaf.TransactionMeta.AppliedTxnsCount
		refs = append(refs, ShardRecoveryRef{
			ShardID:       shardID,
			BackupID:      sbID,
			ManifestKey:   manifestObjectKey(sbID),
			SnapshotIndex: leaf.SnapshotIndex,
			SnapshotTerm:  leaf.SnapshotTerm,
			WALStartIndex: leaf.WALStartIndex,
			WALEndIndex:   leaf.WALEndIndex,
			KeyRangeStart: leaf.KeyRangeStart,
			KeyRangeEnd:   leaf.KeyRangeEnd,
			OwnerEpoch:    leaf.OwnerEpoch,
			Required:      true,
			Verified:      true,
		})
	}

	var artifacts []ArtifactMeta
	if len(coordinatorWAL) > 0 {
		coordArt, err := e.storeEncryptedArtifact(ctx, clusterBackupID, "coordinator-wal.bin", keyID, key, coordinatorWAL)
		if err != nil {
			return Manifest{}, err
		}
		artifacts = append(artifacts, coordArt)
	}

	m := Manifest{
		BackupID:      clusterBackupID,
		Type:          TypeShardedCluster,
		ClusterID:     clusterID,
		OrgID:         orgID,
		FormatVersion: FormatVersion,
		EngineVersion: EngineVersion,
		HLC: HLCState{
			MaxCommittedTs: maxHLC,
		},
		TransactionMeta: TransactionMetadata{
			PendingIntentsCount:    totalIntents,
			AppliedTxnsCount:       totalApplied,
			CoordinatorLogIncluded: len(coordinatorWAL) > 0,
		},
		PITR: PITRBoundary{
			MaxCommittedHLC: maxHLC,
			PrecisionNote:   "Sharded cluster backups recover each shard to its verified snapshot+WAL boundary alongside 2PC coordinator WAL decisions; shards remain independently linearizable.",
		},
		Artifacts:          artifacts,
		EncryptionAlgo:     "AES-256-GCM",
		EncryptionKeyID:    keyID,
		CompressionAlgo:    e.compression,
		MaxDecompressBytes: e.maxDecompressBytes,
		ShardManifests:     refs,
		ConsistencyModel:   "per_shard_linearizable_with_2pc_coordinator_wal",
		Status:             ManifestCompleted,
		CreatedAt:          started,
		CompletedAt:        time.Now().UTC(),
	}
	if err := e.saveManifest(ctx, m); err != nil {
		return Manifest{}, err
	}
	return e.VerifyBackup(ctx, clusterBackupID)
}

// VerifyBackup cryptographically and structurally verifies a backup manifest and
// all of its stored artifacts (decryption, bounded decompression, SHA-256, gob decoding).
func (e *Engine) VerifyBackup(ctx context.Context, backupID string) (Manifest, error) {
	m, err := e.LoadManifest(ctx, backupID)
	if err != nil {
		return Manifest{}, err
	}
	if m.Type == TypeShardedCluster {
		for _, sr := range m.ShardManifests {
			if _, err := e.VerifyBackupChain(ctx, sr.BackupID); err != nil {
				return Manifest{}, fmt.Errorf("%w: shard %q failed verification: %v", ErrChainBroken, sr.ShardID, err)
			}
		}
	}
	for _, a := range m.Artifacts {
		plain, err := e.loadAndDecryptArtifact(ctx, m, a)
		if err != nil {
			return Manifest{}, err
		}
		switch {
		case a.Name == "snapshot.gob":
			var sp SnapshotBundlePayload
			if err := gob.NewDecoder(bytes.NewReader(plain)).Decode(&sp); err != nil {
				return Manifest{}, fmt.Errorf("%w: corrupt snapshot payload: %v", ErrInvalidManifest, err)
			}
			if sp.Snapshot.Meta.LastIncludedIndex != m.SnapshotIndex || sp.Snapshot.Meta.LastIncludedTerm != m.SnapshotTerm {
				return Manifest{}, fmt.Errorf("%w: snapshot index/term mismatch with manifest", ErrInvalidManifest)
			}
		case strings.HasPrefix(a.Name, "wal-") && strings.HasSuffix(a.Name, ".gob"):
			var wp WALSegmentPayload
			if err := gob.NewDecoder(bytes.NewReader(plain)).Decode(&wp); err != nil {
				return Manifest{}, fmt.Errorf("%w: corrupt WAL payload %s: %v", ErrInvalidManifest, a.Name, err)
			}
			if _, _, _, _, err := analyzeWALEntries(wp.Entries, wp.StartIndex); err != nil {
				return Manifest{}, err
			}
		}
	}
	return m, nil
}

// VerifyBackupChain validates an entire full -> incremental... chain for structural
// integrity, non-gapped WAL continuity, matching base backup, and cryptographic tags.
func (e *Engine) VerifyBackupChain(ctx context.Context, leafBackupID string) ([]Manifest, error) {
	const maxChainDepth = 1024
	visited := make(map[string]struct{})
	var reversed []Manifest

	curID := leafBackupID
	for depth := 0; curID != ""; depth++ {
		if depth >= maxChainDepth {
			return nil, fmt.Errorf("%w: chain exceeded depth limit", ErrChainBroken)
		}
		if _, seen := visited[curID]; seen {
			return nil, fmt.Errorf("%w: cycle detected at %q", ErrChainBroken, curID)
		}
		visited[curID] = struct{}{}

		m, err := e.VerifyBackup(ctx, curID)
		if err != nil {
			return nil, err
		}
		reversed = append(reversed, m)
		if m.Type == TypeFull {
			break
		}
		if m.ParentBackupID == "" {
			return nil, fmt.Errorf("%w: backup %q has no parent", ErrChainBroken, m.BackupID)
		}
		curID = m.ParentBackupID
	}
	if len(reversed) == 0 {
		return nil, fmt.Errorf("%w: empty chain", ErrChainBroken)
	}
	chain := make([]Manifest, len(reversed))
	for i := range reversed {
		chain[i] = reversed[len(reversed)-1-i]
	}
	root := chain[0]
	if root.Type != TypeFull {
		return nil, fmt.Errorf("%w: chain root %q is type %q, expected full", ErrChainBroken, root.BackupID, root.Type)
	}
	prevMax := root.WALEndIndex
	if root.SnapshotIndex > prevMax {
		prevMax = root.SnapshotIndex
	}
	for i := 1; i < len(chain); i++ {
		inc := chain[i]
		if inc.ClusterID != root.ClusterID || inc.ShardID != root.ShardID {
			return nil, fmt.Errorf("%w: shard/cluster mismatch in %q", ErrChainBroken, inc.BackupID)
		}
		if inc.BaseBackupID != root.BackupID {
			return nil, fmt.Errorf("%w: incremental %q binds to base %q != %q", ErrChainBroken, inc.BackupID, inc.BaseBackupID, root.BackupID)
		}
		if inc.WALStartIndex != prevMax+1 {
			return nil, fmt.Errorf("%w: WAL discontinuity before %q (got %d, want %d)", ErrChainBroken, inc.BackupID, inc.WALStartIndex, prevMax+1)
		}
		prevMax = inc.WALEndIndex
	}
	return chain, nil
}
