package raft

// TakeSnapshot captures the FSM at lastApplied, installs it as the node's
// new snapshot point, and compacts the durable WAL up to it.
//
// Locking: the snapshot-save and log-compaction calls run while n.mu is
// HELD. This is required for two reasons, both previously violated:
//
//  1. (data race) The WAL rewrite reads the remaining-entries slice, which
//     shares backing memory with n.entries after the truncate; a concurrent
//     HandleAppendEntries appending under n.mu wrote into that same array
//     while compaction was reading it. (Found by the race detector under
//     the election-storm fault test.)
//  2. (durability) Compaction running unlocked could interleave with
//     storage.AppendEntries: entries durably appended between the snapshot
//     and the compaction were silently destroyed when compaction deleted
//     and rewrote the WAL from its stale remaining-slice. A crash in that
//     window lost committed entries. Holding n.mu makes save+compact atomic
//     with respect to every append (all of which also hold n.mu), matching
//     the discipline HandleInstallSnapshot already uses.
//
// Only the (potentially large) fsm.Snapshot() serialization is done without
// n.mu; everything that mutates or reads shared log state is under it.
func (n *Node) TakeSnapshot() error {
	n.mu.Lock()
	if n.lastApplied <= n.snapshotIdx {
		n.mu.Unlock()
		return nil
	}
	applyIndex := n.lastApplied
	term, ok := n.termAtLocked(applyIndex)
	if !ok {
		n.mu.Unlock()
		return nil
	}
	config := n.configAtLocked(applyIndex)
	n.mu.Unlock()

	data, err := n.fsm.Snapshot()
	if err != nil {
		return err
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Another snapshot may have completed while the FSM was being
	// serialized (or this call may be a stale repeat) — re-check before
	// touching any shared state.
	if applyIndex <= n.snapshotIdx {
		return nil
	}
	remaining := n.sliceFromLocked(applyIndex + 1)
	remCopy := make([]LogEntry, len(remaining))
	copy(remCopy, remaining)

	snap := Snapshot{
		Meta: SnapshotMeta{LastIncludedIndex: applyIndex, LastIncludedTerm: term, Configuration: config},
		Data: data,
	}
	n.entries = remCopy
	n.snapshotIdx = applyIndex
	n.snapshotTerm = term
	n.baseConfig = n.configAtFromBaseLocked(applyIndex, n.baseConfig)
	// Note: config captured at applyIndex before Unlock is what SnapshotMeta stores.

	if err := n.storage.SaveSnapshot(snap); err != nil {
		return err
	}
	return n.storage.CompactLogUpTo(applyIndex, remCopy)
}

type Status struct {
	ID          NodeID
	Role        Role
	Term        uint64
	Leader      NodeID
	HasLeader   bool
	CommitIndex uint64
	LastApplied uint64
	LastLogIdx  uint64
	SnapshotIdx uint64
	Config      Configuration

	// WALFailures counts durable-append/hard-state write failures since
	// process start. Zero in a healthy node. Nonzero means entries are
	// replicating and committing from this node's in-memory log without
	// a durable local WAL record — durability for THIS node is
	// compromised and the operator must act (see wal_failure_test.go).
	WALFailures uint64
}

func (n *Node) StatusSnapshot() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:          n.id,
		Role:        n.role,
		Term:        n.currentTerm,
		Leader:      n.leaderID,
		HasLeader:   n.hasLeader,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		LastLogIdx:  n.lastIndexLocked(),
		SnapshotIdx: n.snapshotIdx,
		Config:      n.config.Clone(),
		WALFailures: n.walFailures,
	}
}
