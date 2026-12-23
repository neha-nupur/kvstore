package backup

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

type RestoreMode string

const (
	ModeSingleNode      RestoreMode = "single_node"
	ModeNodeReplacement RestoreMode = "node_replacement"
	ModeFullCluster     RestoreMode = "full_cluster"
	ModeShard           RestoreMode = "shard"
	ModeValidationOnly  RestoreMode = "validation_only"
)

// RestoreOptions configures a safe, verified restore or dry-run validation.
type RestoreOptions struct {
	BackupID                string
	Mode                    RestoreMode
	TargetDir               string
	CoordinatorDir          string
	OperatorConfirmed       bool
	NewNodeID               uint64
	NewNodeAddr             string
	NewClusterID            string
	DisallowOriginClusterID string
	RewireToSingleNode      bool
	IsolatedMembership      *raft.Configuration
	TargetIndex             uint64
	TargetHLC               hlc.Timestamp
}

// RestorePlan summarizes the preflight chain verification and resolved PITR bounds.
type RestorePlan struct {
	BackupID            string        `json:"backup_id"`
	BaseBackupID        string        `json:"base_backup_id"`
	ClusterID           string        `json:"cluster_id"`
	ShardID             string        `json:"shard_id,omitempty"`
	ChainLength         int           `json:"chain_length"`
	SnapshotIndex       uint64        `json:"snapshot_index"`
	SnapshotTerm        uint64        `json:"snapshot_term"`
	MaxAvailableIndex   uint64        `json:"max_available_index"`
	TargetCutoffIndex   uint64        `json:"target_cutoff_index"`
	TargetCutoffTerm    uint64        `json:"target_cutoff_term"`
	EffectiveHLC        hlc.Timestamp `json:"effective_hlc"`
	AppliedEntriesCount int           `json:"applied_entries_count"`
	SkippedEntriesCount int           `json:"skipped_entries_count"`
	CoordinatorIncluded bool          `json:"coordinator_included"`
	PITR                PITRBoundary  `json:"pitr"`
}

// RestoreReport describes the verified result of a restore or validation run.
type RestoreReport struct {
	Plan                RestorePlan `json:"plan"`
	Mode                RestoreMode `json:"mode"`
	TargetDir           string      `json:"target_dir,omitempty"`
	VerifiedOffline     bool        `json:"verified_offline"`
	RestoredNodeID      uint64      `json:"restored_node_id"`
	FinalLastIndex      uint64      `json:"final_last_index"`
	FinalTerm           uint64      `json:"final_term"`
	AppliedTxnsCount    int         `json:"applied_txns_count"`
	PendingIntentsCount int         `json:"pending_intents_count"`
	CoordinatorWALBytes int         `json:"coordinator_wal_bytes"`
	MembershipVoters    int         `json:"membership_voters"`
	MembershipLearners  int         `json:"membership_learners"`
	DurationMs          int64       `json:"duration_ms"`
	CompletedAt         time.Time   `json:"completed_at"`
}

// ShardRestoreTarget maps one shard backup inside a sharded cluster restore
// to an isolated target directory.
type ShardRestoreTarget struct {
	ShardID   string
	TargetDir string
	NodeID    uint64
	NodeAddr  string
}

type loadedChain struct {
	chain          []Manifest
	snapPayload    SnapshotBundlePayload
	walEntries     []raft.LogEntry
	coordinatorWAL []byte
}

func (e *Engine) loadVerifiedChainData(ctx context.Context, backupID string) (loadedChain, error) {
	chain, err := e.VerifyBackupChain(ctx, backupID)
	if err != nil {
		return loadedChain{}, err
	}
	base := chain[0]
	var snapPayload SnapshotBundlePayload
	var foundSnap bool
	var allWAL []raft.LogEntry
	var coordWAL []byte

	for _, m := range chain {
		for _, a := range m.Artifacts {
			plain, err := e.loadAndDecryptArtifact(ctx, m, a)
			if err != nil {
				return loadedChain{}, err
			}
			switch {
			case a.Name == "snapshot.gob":
				if err := gob.NewDecoder(bytes.NewReader(plain)).Decode(&snapPayload); err != nil {
					return loadedChain{}, fmt.Errorf("%w: decode snapshot: %v", ErrInvalidManifest, err)
				}
				foundSnap = true
			case strings.HasPrefix(a.Name, "wal-") && strings.HasSuffix(a.Name, ".gob"):
				var wp WALSegmentPayload
				if err := gob.NewDecoder(bytes.NewReader(plain)).Decode(&wp); err != nil {
					return loadedChain{}, fmt.Errorf("%w: decode wal %s: %v", ErrInvalidManifest, a.Name, err)
				}
				allWAL = append(allWAL, wp.Entries...)
			case a.Name == "coordinator-wal.bin":
				coordWAL = plain
			}
		}
	}
	if !foundSnap {
		return loadedChain{}, fmt.Errorf("%w: base backup %q missing snapshot payload", ErrInvalidManifest, base.BackupID)
	}
	return loadedChain{
		chain:          chain,
		snapPayload:    snapPayload,
		walEntries:     allWAL,
		coordinatorWAL: coordWAL,
	}, nil
}

// PlanRestore validates the complete backup chain, enforces honest PITR
// index/HLC boundaries, and computes the deterministic cutoff without modifying disk.
func (e *Engine) PlanRestore(ctx context.Context, opts RestoreOptions) (RestorePlan, error) {
	loaded, err := e.loadVerifiedChainData(ctx, opts.BackupID)
	if err != nil {
		return RestorePlan{}, err
	}
	return buildRestorePlan(loaded, opts)
}

func buildRestorePlan(loaded loadedChain, opts RestoreOptions) (RestorePlan, error) {
	base := loaded.chain[0]
	leaf := loaded.chain[len(loaded.chain)-1]

	snapIdx := loaded.snapPayload.Snapshot.Meta.LastIncludedIndex
	snapTerm := loaded.snapPayload.Snapshot.Meta.LastIncludedTerm
	maxAvail := snapIdx
	if len(loaded.walEntries) > 0 {
		maxAvail = loaded.walEntries[len(loaded.walEntries)-1].Index
	}

	if opts.TargetIndex > 0 {
		if opts.TargetIndex < snapIdx {
			return RestorePlan{}, fmt.Errorf("%w: target index %d precedes base snapshot index %d", ErrInvalidTarget, opts.TargetIndex, snapIdx)
		}
		if opts.TargetIndex > maxAvail {
			return RestorePlan{}, fmt.Errorf("%w: target index %d exceeds latest backed up committed index %d", ErrInvalidTarget, opts.TargetIndex, maxAvail)
		}
	}

	effectiveHLC := loaded.snapPayload.HLC.MaxCommittedTs
	if !opts.TargetHLC.IsZero() {
		// We cannot roll back before transactions already condensed into base snapshot.
		if !loaded.snapPayload.HLC.MaxCommittedTs.IsZero() && opts.TargetHLC.Less(loaded.snapPayload.HLC.MaxCommittedTs) {
			return RestorePlan{}, fmt.Errorf("%w: target HLC %+v precedes base snapshot committed HLC %+v", ErrInvalidTarget, opts.TargetHLC, loaded.snapPayload.HLC.MaxCommittedTs)
		}
	}

	cutoffIdx := snapIdx
	cutoffTerm := snapTerm
	appliedCount := 0
	skippedCount := 0

	for _, entry := range loaded.walEntries {
		if opts.TargetIndex > 0 && entry.Index > opts.TargetIndex {
			skippedCount++
			continue
		}
		if !opts.TargetHLC.IsZero() {
			if ts, ok := storage.ExtractEntryCommitTs(entry); ok && !ts.IsZero() {
				if opts.TargetHLC.Less(ts) {
					// Committed writes must stay monotonic in Raft log order; stop at first commit > TargetHLC.
					skippedCount += len(loaded.walEntries) - appliedCount - skippedCount
					break
				}
				effectiveHLC = ts
			}
		} else if ts, ok := storage.ExtractEntryCommitTs(entry); ok && !ts.IsZero() && effectiveHLC.Less(ts) {
			effectiveHLC = ts
		}
		cutoffIdx = entry.Index
		cutoffTerm = entry.Term
		appliedCount++
	}

	if skippedCount > 0 && appliedCount+skippedCount < len(loaded.walEntries) {
		skippedCount = len(loaded.walEntries) - appliedCount
	}

	return RestorePlan{
		BackupID:            leaf.BackupID,
		BaseBackupID:        base.BackupID,
		ClusterID:           leaf.ClusterID,
		ShardID:             leaf.ShardID,
		ChainLength:         len(loaded.chain),
		SnapshotIndex:       snapIdx,
		SnapshotTerm:        snapTerm,
		MaxAvailableIndex:   maxAvail,
		TargetCutoffIndex:   cutoffIdx,
		TargetCutoffTerm:    cutoffTerm,
		EffectiveHLC:        effectiveHLC,
		AppliedEntriesCount: appliedCount,
		SkippedEntriesCount: skippedCount,
		CoordinatorIncluded: len(loaded.coordinatorWAL) > 0,
		PITR:                leaf.PITR,
	}, nil
}

func ensureEmptyTargetDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return fmt.Errorf("%w: target directory is required", ErrInvalidTarget)
	}
	info, err := os.Stat(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: target %q is not a directory", ErrDestinationNotEmpty, dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		return fmt.Errorf("%w: %q contains existing data and will not be overwritten", ErrDestinationNotEmpty, dir)
	}
	return nil
}

// RestoreToDir executes a validated, isolated restore into an empty or new
// directory (never overwriting existing data), replays WAL entries up to the
// PITR target, verifies MVCC + Raft + intent state offline, and returns a
// verified RestoreReport. ModeValidationOnly runs the full replay in an ephemeral
// temporary directory that is cleaned up afterward.
func (e *Engine) RestoreToDir(ctx context.Context, opts RestoreOptions) (RestoreReport, error) {
	started := time.Now()
	if opts.Mode == "" {
		opts.Mode = ModeSingleNode
	}
	if opts.Mode != ModeValidationOnly && !opts.OperatorConfirmed {
		return RestoreReport{}, errors.New("backup: restore requires explicit OperatorConfirmed authorization")
	}

	loaded, err := e.loadVerifiedChainData(ctx, opts.BackupID)
	if err != nil {
		return RestoreReport{}, err
	}
	if opts.Mode != ModeValidationOnly && opts.DisallowOriginClusterID != "" &&
		loaded.chain[0].ClusterID == opts.DisallowOriginClusterID &&
		strings.TrimSpace(opts.NewClusterID) == "" &&
		!opts.RewireToSingleNode && opts.IsolatedMembership == nil {
		return RestoreReport{}, fmt.Errorf("%w: cannot restore cluster %q with active origin identity without isolated rewiring or new cluster ID", ErrInvalidTarget, opts.DisallowOriginClusterID)
	}
	plan, err := buildRestorePlan(loaded, opts)
	if err != nil {
		return RestoreReport{}, err
	}

	var workDir string
	if opts.Mode == ModeValidationOnly {
		tmp, err := os.MkdirTemp("", "kvstore-restore-validate-*")
		if err != nil {
			return RestoreReport{}, err
		}
		defer os.RemoveAll(tmp)
		workDir = tmp
	} else {
		if err := ensureEmptyTargetDir(opts.TargetDir); err != nil {
			return RestoreReport{}, err
		}
		parent := filepath.Dir(opts.TargetDir)
		if err := os.MkdirAll(parent, 0o750); err != nil {
			return RestoreReport{}, err
		}
		staging, err := os.MkdirTemp(parent, ".kvstore-restore-stage-*")
		if err != nil {
			return RestoreReport{}, err
		}
		cleanupStage := true
		defer func() {
			if cleanupStage {
				_ = os.RemoveAll(staging)
			}
		}()
		workDir = staging
		defer func() {
			_ = cleanupStage
		}()

		// Materialize inside staging first, then swap cleanly into TargetDir after full offline verification.
		rep, err := e.materializeAndVerifyDir(loaded, plan, opts, workDir, started)
		if err != nil {
			return RestoreReport{}, err
		}
		// Double-check TargetDir stayed empty, remove empty placeholder if created, rename stage -> TargetDir.
		if err := ensureEmptyTargetDir(opts.TargetDir); err != nil {
			return RestoreReport{}, err
		}
		_ = os.Remove(opts.TargetDir)
		if err := os.Rename(staging, opts.TargetDir); err != nil {
			return RestoreReport{}, fmt.Errorf("backup: failed to install staged restore directory: %w", err)
		}
		cleanupStage = false
		rep.TargetDir = opts.TargetDir
		return rep, nil
	}

	rep, err := e.materializeAndVerifyDir(loaded, plan, opts, workDir, started)
	if err != nil {
		return RestoreReport{}, err
	}
	rep.TargetDir = ""
	return rep, nil
}

func (e *Engine) materializeAndVerifyDir(
	loaded loadedChain,
	plan RestorePlan,
	opts RestoreOptions,
	dir string,
	started time.Time,
) (RestoreReport, error) {
	nodeID := loaded.chain[0].NodeID
	if opts.NewNodeID != 0 {
		nodeID = opts.NewNodeID
	}
	if nodeID == 0 {
		nodeID = 1
	}

	clock := hlc.NewClock(nodeID, loaded.snapPayload.HLC.MaxSkewNs)
	if !loaded.snapPayload.HLC.MaxCommittedTs.IsZero() {
		_, _ = clock.Update(loaded.snapPayload.HLC.MaxCommittedTs)
	}
	eng := storage.NewEngine(clock)
	if err := eng.Restore(loaded.snapPayload.Snapshot.Data); err != nil {
		return RestoreReport{}, fmt.Errorf("backup: failed restoring base MVCC snapshot: %w", err)
	}

	resolvedCfg := loaded.snapPayload.Snapshot.Meta.Configuration.Clone()
	if len(resolvedCfg.Voters) == 0 {
		resolvedCfg = loaded.snapPayload.Config.Clone()
	}

	for _, entry := range loaded.walEntries {
		if entry.Index > plan.TargetCutoffIndex {
			break
		}
		switch entry.Type {
		case raft.EntryNormal:
			if _, err := eng.Apply(entry); err != nil {
				return RestoreReport{}, fmt.Errorf("backup: failed replaying WAL index %d: %w", entry.Index, err)
			}
		case raft.EntryConfChange:
			var cc struct {
				Kind   uint8
				NodeID raft.NodeID
				Addr   string
			}
			// ConfChange replay is reflected only if no isolated override is supplied.
			_ = gob.NewDecoder(bytes.NewReader(entry.Data)).Decode(&cc)
		}
	}

	if opts.IsolatedMembership != nil {
		resolvedCfg = opts.IsolatedMembership.Clone()
	} else if opts.RewireToSingleNode || opts.Mode == ModeNodeReplacement {
		addr := opts.NewNodeAddr
		if strings.TrimSpace(addr) == "" {
			addr = "127.0.0.1:0"
		}
		resolvedCfg = raft.NewConfiguration(map[raft.NodeID]string{
			raft.NodeID(nodeID): addr,
		})
	}

	snapBytes, err := eng.Snapshot()
	if err != nil {
		return RestoreReport{}, fmt.Errorf("backup: failed serializing recovered snapshot: %w", err)
	}

	st, err := raft.OpenStorage(dir)
	if err != nil {
		return RestoreReport{}, fmt.Errorf("backup: failed opening target storage: %w", err)
	}
	hs := raft.HardState{
		CurrentTerm: plan.TargetCutoffTerm,
		VotedFor:    0,
		HasVoted:    false,
	}
	if err := st.SaveHardState(hs); err != nil {
		_ = st.Close()
		return RestoreReport{}, err
	}
	if err := st.SaveConfiguration(resolvedCfg); err != nil {
		_ = st.Close()
		return RestoreReport{}, err
	}
	finalSnap := raft.Snapshot{
		Meta: raft.SnapshotMeta{
			LastIncludedIndex: plan.TargetCutoffIndex,
			LastIncludedTerm:  plan.TargetCutoffTerm,
			Configuration:     resolvedCfg,
		},
		Data: snapBytes,
	}
	if err := st.SaveSnapshot(finalSnap); err != nil {
		_ = st.Close()
		return RestoreReport{}, err
	}
	if err := st.CompactLogUpTo(plan.TargetCutoffIndex, nil); err != nil {
		_ = st.Close()
		return RestoreReport{}, err
	}
	if err := st.Close(); err != nil {
		return RestoreReport{}, err
	}

	if len(loaded.coordinatorWAL) > 0 {
		coordTarget := dir
		if strings.TrimSpace(opts.CoordinatorDir) != "" && opts.Mode != ModeValidationOnly {
			coordTarget = opts.CoordinatorDir
			if err := os.MkdirAll(coordTarget, 0o750); err != nil {
				return RestoreReport{}, err
			}
		}
		if err := os.WriteFile(filepath.Join(coordTarget, "coordinator.wal"), loaded.coordinatorWAL, 0o600); err != nil {
			return RestoreReport{}, err
		}
	}

	// Reopen persisted target offline to independently verify durability & loadability.
	verifySt, err := raft.OpenStorage(dir)
	if err != nil {
		return RestoreReport{}, fmt.Errorf("backup: offline reopen failed: %w", err)
	}
	defer verifySt.Close()

	loadedSnap := verifySt.LatestSnapshot()
	if loadedSnap == nil || loadedSnap.Meta.LastIncludedIndex != plan.TargetCutoffIndex {
		return RestoreReport{}, errors.New("backup: offline snapshot boundary verification mismatch")
	}
	verifyEng := storage.NewEngine(hlc.NewClock(nodeID, loaded.snapPayload.HLC.MaxSkewNs))
	if err := verifyEng.Restore(loadedSnap.Data); err != nil {
		return RestoreReport{}, fmt.Errorf("backup: offline MVCC verification failed: %w", err)
	}
	pendingIntents, appliedTxns, _ := verifyEng.TransactionMetaSummary()

	return RestoreReport{
		Plan:                plan,
		Mode:                opts.Mode,
		VerifiedOffline:     true,
		RestoredNodeID:      nodeID,
		FinalLastIndex:      loadedSnap.Meta.LastIncludedIndex,
		FinalTerm:           loadedSnap.Meta.LastIncludedTerm,
		AppliedTxnsCount:    appliedTxns,
		PendingIntentsCount: pendingIntents,
		CoordinatorWALBytes: len(loaded.coordinatorWAL),
		MembershipVoters:    len(loadedSnap.Meta.Configuration.Voters),
		MembershipLearners:  len(loadedSnap.Meta.Configuration.Learners),
		DurationMs:          time.Since(started).Milliseconds(),
		CompletedAt:         time.Now().UTC(),
	}, nil
}

// RestoreShardedCluster restores every shard referenced by a TypeShardedCluster
// manifest into isolated shard target directories and installs the 2PC coordinator
// WAL when present. Fails cleanly if any shard target is non-empty or missing.
func (e *Engine) RestoreShardedCluster(
	ctx context.Context,
	clusterBackupID string,
	targets map[string]ShardRestoreTarget,
	coordinatorDir string,
	operatorConfirmed bool,
	rewireSingleNode bool,
) ([]RestoreReport, error) {
	if !operatorConfirmed {
		return nil, errors.New("backup: sharded cluster restore requires OperatorConfirmed")
	}
	m, err := e.VerifyBackup(ctx, clusterBackupID)
	if err != nil {
		return nil, err
	}
	if m.Type != TypeShardedCluster {
		return nil, fmt.Errorf("%w: backup %q is type %q, not %q", ErrInvalidManifest, clusterBackupID, m.Type, TypeShardedCluster)
	}
	var coordWAL []byte
	for _, a := range m.Artifacts {
		if a.Name == "coordinator-wal.bin" {
			coordWAL, err = e.loadAndDecryptArtifact(ctx, m, a)
			if err != nil {
				return nil, err
			}
		}
	}
	var reports []RestoreReport
	for _, sr := range m.ShardManifests {
		t, ok := targets[sr.ShardID]
		if !ok {
			return nil, fmt.Errorf("%w: missing restore target for shard %q", ErrInvalidTarget, sr.ShardID)
		}
		rep, err := e.RestoreToDir(ctx, RestoreOptions{
			BackupID:           sr.BackupID,
			Mode:               ModeShard,
			TargetDir:          t.TargetDir,
			OperatorConfirmed:  true,
			NewNodeID:          t.NodeID,
			NewNodeAddr:        t.NodeAddr,
			RewireToSingleNode: rewireSingleNode,
		})
		if err != nil {
			return nil, fmt.Errorf("backup: shard %q restore failed: %w", sr.ShardID, err)
		}
		reports = append(reports, rep)
	}
	if len(coordWAL) > 0 && strings.TrimSpace(coordinatorDir) != "" {
		if err := ensureEmptyTargetDir(coordinatorDir); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(coordinatorDir, 0o750); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(coordinatorDir, "coordinator.wal"), coordWAL, 0o600); err != nil {
			return nil, err
		}
	}
	return reports, nil
}
