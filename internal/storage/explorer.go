package storage

import (
	"context"
	"fmt"

	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
)

// ExploreInspectKey reads exact key metadata, value, and optional MVCC history
// using the requested consistency mode ("linearizable", "snapshot", or "local").
func (e *Engine) ExploreInspectKey(ctx context.Context, consistency explorer.ConsistencyMode, asOf hlc.Timestamp, opts mvcc.InspectKeyOptions) (explorer.KeyInspection, error) {
	switch consistency {
	case "", explorer.ConsistencyLinearizable:
		if e.node == nil {
			return explorer.KeyInspection{}, fmt.Errorf("storage: engine not attached to a raft node")
		}
		readIdx, err := e.node.LinearizableReadIndex(ctx)
		if err != nil {
			return explorer.KeyInspection{}, err
		}
		if err := e.node.WaitApplied(ctx, readIdx); err != nil {
			return explorer.KeyInspection{}, err
		}
		nowTs := e.clock.Now()
		st := e.node.StatusSnapshot()
		opts.Consistency = explorer.ConsistencyLinearizable
		opts.AsOf = nowTs
		opts.NowNs = nowTs.Physical
		opts.ReadIndex = readIdx
		opts.AppliedIndex = st.LastApplied
		opts.Term = st.Term
		insp := e.store.InspectKey(opts)
		insp.Note = joinNotes(insp.Note, "Verified linearizable leader read via Raft ReadIndex and WaitApplied.")
		return insp, nil

	case explorer.ConsistencySnapshot:
		nowTs := e.clock.Now()
		if asOf.IsZero() {
			asOf = nowTs
		}
		opts.Consistency = explorer.ConsistencySnapshot
		opts.AsOf = asOf
		if opts.NowNs == 0 {
			opts.NowNs = nowTs.Physical
		}
		if e.node != nil {
			st := e.node.StatusSnapshot()
			opts.AppliedIndex = st.LastApplied
			opts.Term = st.Term
		}
		insp := e.store.InspectKey(opts)
		insp.Note = joinNotes(insp.Note, "Snapshot MVCC read on local replica state without a leader ReadIndex barrier.")
		return insp, nil

	case explorer.ConsistencyLocal:
		nowTs := e.clock.Now()
		opts.Consistency = explorer.ConsistencyLocal
		opts.AsOf = hlc.Zero
		opts.NowNs = nowTs.Physical
		if e.node != nil {
			st := e.node.StatusSnapshot()
			opts.AppliedIndex = st.LastApplied
			opts.Term = st.Term
		}
		insp := e.store.InspectKey(opts)
		insp.Note = joinNotes(insp.Note, "Local node read; reflects this replica's applied state without cluster-wide linearizability.")
		return insp, nil

	default:
		return explorer.KeyInspection{}, fmt.Errorf("storage: unsupported explorer consistency mode %q", consistency)
	}
}

// ExploreQueryKeys executes a bounded prefix/range scan under linearizable,
// snapshot, or local consistency without loading unbounded payloads in memory.
func (e *Engine) ExploreQueryKeys(ctx context.Context, consistency explorer.ConsistencyMode, asOf hlc.Timestamp, opts mvcc.KeyQueryOptions) (explorer.KeyListResult, error) {
	nowTs := e.clock.Now()
	switch consistency {
	case "", explorer.ConsistencyLinearizable:
		if e.node == nil {
			return explorer.KeyListResult{}, fmt.Errorf("storage: engine not attached to a raft node")
		}
		readIdx, err := e.node.LinearizableReadIndex(ctx)
		if err != nil {
			return explorer.KeyListResult{}, err
		}
		if err := e.node.WaitApplied(ctx, readIdx); err != nil {
			return explorer.KeyListResult{}, err
		}
		nowTs = e.clock.Now()
		opts.Consistency = explorer.ConsistencyLinearizable
		opts.AsOf = nowTs
		opts.NowNs = nowTs.Physical
		return e.store.QueryKeys(opts), nil

	case explorer.ConsistencySnapshot:
		if asOf.IsZero() {
			asOf = nowTs
		}
		opts.Consistency = explorer.ConsistencySnapshot
		opts.AsOf = asOf
		opts.NowNs = nowTs.Physical
		return e.store.QueryKeys(opts), nil

	case explorer.ConsistencyLocal:
		opts.Consistency = explorer.ConsistencyLocal
		opts.AsOf = hlc.Zero
		opts.NowNs = nowTs.Physical
		return e.store.QueryKeys(opts), nil

	default:
		return explorer.KeyListResult{}, fmt.Errorf("storage: unsupported explorer consistency mode %q", consistency)
	}
}

// ExploreKeyVersion reads one historical committed MVCC version read-only.
func (e *Engine) ExploreKeyVersion(ctx context.Context, linearizable bool, key string, versionTs hlc.Timestamp, maxPreview int, includeFull bool) (explorer.VersionSummary, bool, error) {
	if linearizable && e.node != nil {
		readIdx, err := e.node.LinearizableReadIndex(ctx)
		if err != nil {
			return explorer.VersionSummary{}, false, err
		}
		if err := e.node.WaitApplied(ctx, readIdx); err != nil {
			return explorer.VersionSummary{}, false, err
		}
	}
	v, ok := e.store.InspectKeyVersion(key, versionTs, maxPreview, includeFull, e.clock.Now().Physical)
	return v, ok, nil
}

// ExploreCompareVersions compares two historical committed versions read-only.
func (e *Engine) ExploreCompareVersions(ctx context.Context, key string, leftTs, rightTs hlc.Timestamp, maxPreview int) (explorer.VersionComparison, error) {
	if e.node != nil && e.node.IsLeader() {
		if readIdx, err := e.node.LinearizableReadIndex(ctx); err == nil {
			_ = e.node.WaitApplied(ctx, readIdx)
		}
	}
	return e.store.CompareKeyVersions(key, leftTs, rightTs, maxPreview, e.clock.Now().Physical)
}

// ExploreShardStats summarizes local Raft/storage/MVCC statistics read-only.
func (e *Engine) ExploreShardStats(shardID string) explorer.ShardStatistics {
	stats := e.store.ShardStatistics(e.clock.Now().Physical)
	stats.ShardID = shardID
	if e.node != nil {
		st := e.node.StatusSnapshot()
		stats.NodeID = uint64(st.ID)
		stats.Role = st.Role.String()
		stats.Term = st.Term
		stats.CommitIndex = st.CommitIndex
		stats.LastApplied = st.LastApplied
	}
	return stats
}

// ExploreParticipantTxns lists sanitized shard-local pending 2PC participant intents.
func (e *Engine) ExploreParticipantTxns() []explorer.TransactionInspection {
	return e.store.ParticipantPendingTxns()
}

func joinNotes(a, b string) string {
	if a == "" {
		return b
	}
	if b == "" {
		return a
	}
	return a + " " + b
}
