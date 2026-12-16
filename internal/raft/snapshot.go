package raft

import "time"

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
	n.applyMu.Lock()
	defer n.applyMu.Unlock()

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
	startedSnap := time.Now()
	n.entries = remCopy
	n.snapshotIdx = applyIndex
	n.snapshotTerm = term
	n.baseConfig = n.configAtFromBaseLocked(applyIndex, n.baseConfig)

	if err := n.storage.SaveSnapshot(snap); err != nil {
		return err
	}
	err = n.storage.CompactLogUpTo(applyIndex, remCopy)
	if err == nil {
		n.snapshotsTaken.Add(1)
		n.lastSnapshotBytes.Store(uint64(len(data)))
		n.lastSnapshotMs.Store(uint64(time.Since(startedSnap).Milliseconds()))
	}
	return err
}

// BackupState represents an atomic, consistent point-in-time capture of a Raft
// node's snapshot, configuration, hard state, and post-snapshot committed WAL.
type BackupState struct {
	NodeID       NodeID
	Role         Role
	Term         uint64
	CommitIndex  uint64
	LastApplied  uint64
	Snapshot     Snapshot
	HardState    HardState
	Config       Configuration
	WALEntries   []LogEntry // all entries strictly after Snapshot.Meta.LastIncludedIndex up to CommitIndex
	LastWALIndex uint64
}

// ExportConsistentBackupState atomically captures a consistent snapshot boundary
// (SnapshotMeta + FSM bytes + HardState + post-snapshot WAL entries up to CommitIndex)
// under applyMu so FSM data, Raft indices, and membership configuration never skew.
func (n *Node) ExportConsistentBackupState() (BackupState, error) {
	n.applyMu.Lock()
	defer n.applyMu.Unlock()

	n.mu.Lock()
	applyIndex := n.lastApplied
	var snapTerm uint64
	var snapConfig Configuration
	if applyIndex > 0 {
		if t, ok := n.termAtLocked(applyIndex); ok {
			snapTerm = t
		}
		snapConfig = n.configAtLocked(applyIndex)
	} else {
		snapConfig = n.config.Clone()
	}
	commitIdx := n.commitIndex
	curTerm := n.currentTerm
	role := n.role
	curConfig := n.config.Clone()
	hs := n.storage.HardState()

	// Collect committed entries after applyIndex cleanly under lock.
	var postEntries []LogEntry
	for _, e := range n.entries {
		if e.Index > applyIndex && e.Index <= commitIdx {
			postEntries = append(postEntries, e)
		}
	}
	n.mu.Unlock()

	data, err := n.fsm.Snapshot()
	if err != nil {
		return BackupState{}, err
	}
	lastWALIdx := applyIndex
	if len(postEntries) > 0 {
		lastWALIdx = postEntries[len(postEntries)-1].Index
	}

	return BackupState{
		NodeID:      n.id,
		Role:        role,
		Term:        curTerm,
		CommitIndex: commitIdx,
		LastApplied: applyIndex,
		Snapshot: Snapshot{
			Meta: SnapshotMeta{
				LastIncludedIndex: applyIndex,
				LastIncludedTerm:  snapTerm,
				Configuration:     snapConfig,
			},
			Data: data,
		},
		HardState:    hs,
		Config:       curConfig,
		WALEntries:   postEntries,
		LastWALIndex: lastWALIdx,
	}, nil
}

// CommittedEntriesAfter returns committed Raft log entries strictly after
// afterIndex up to the node's current CommitIndex (for incremental WAL backups).
func (n *Node) CommittedEntriesAfter(afterIndex uint64) (entries []LogEntry, snapshotIdx uint64, commitIdx uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	snapshotIdx = n.snapshotIdx
	commitIdx = n.commitIndex
	for _, e := range n.entries {
		if e.Index > afterIndex && e.Index <= commitIdx {
			entries = append(entries, e)
		}
	}
	return entries, snapshotIdx, commitIdx
}

// SnapshotCatalog returns the node's durable verified snapshot history.
func (n *Node) SnapshotCatalog() []SnapshotCatalogEntry {
	if n.storage == nil {
		return nil
	}
	return n.storage.SnapshotCatalog()
}

// PeerProgress captures leader-side replication tracking for one cluster member.
type PeerProgress struct {
	MatchIndex uint64
	NextIndex  uint64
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

	// ReplicationProgress maps each cluster member (voters and learners) to its
	// leader-tracked MatchIndex and NextIndex. It is populated only while this
	// node is the active Raft leader and is nil on followers/candidates/learners.
	ReplicationProgress map[NodeID]PeerProgress

	// WALFailures counts durable-append/hard-state write failures since
	// process start. Zero in a healthy node. Nonzero means entries are
	// replicating and committing from this node's in-memory log without
	// a durable local WAL record — durability for THIS node is
	// compromised and the operator must act (see wal_failure_test.go).
	WALFailures uint64

	// Additive telemetry metrics captured lock-free / from storage stats.
	ElectionCount          uint64
	LeaderChangeCount      uint64
	SnapshotCount          uint64
	WALCompactionCount     uint64
	WALBytes               uint64
	LastSnapshotBytes      uint64
	LastSnapshotDurationMS uint64
}

func (n *Node) StatusSnapshot() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	lastIdx := n.lastIndexLocked()
	var progress map[NodeID]PeerProgress
	if n.role == Leader {
		members := n.config.AllMembers()
		if len(members) > 0 {
			progress = make(map[NodeID]PeerProgress, len(members))
			for id := range members {
				if id == n.id {
					progress[id] = PeerProgress{
						MatchIndex: lastIdx,
						NextIndex:  lastIdx + 1,
					}
					continue
				}
				progress[id] = PeerProgress{
					MatchIndex: n.matchIndex[id],
					NextIndex:  n.nextIndex[id],
				}
			}
		}
	}
	var walBytes, walCompactions uint64
	if n.storage != nil {
		walBytes, walCompactions = n.storage.TelemetryStats()
	}
	return Status{
		ID:                     n.id,
		Role:                   n.role,
		Term:                   n.currentTerm,
		Leader:                 n.leaderID,
		HasLeader:              n.hasLeader,
		CommitIndex:            n.commitIndex,
		LastApplied:            n.lastApplied,
		LastLogIdx:             lastIdx,
		SnapshotIdx:            n.snapshotIdx,
		Config:                 n.config.Clone(),
		ReplicationProgress:    progress,
		WALFailures:            n.walFailures,
		ElectionCount:          n.electionsStarted.Load(),
		LeaderChangeCount:      n.leaderChanges.Load(),
		SnapshotCount:          n.snapshotsTaken.Load(),
		WALCompactionCount:     walCompactions,
		WALBytes:               walBytes,
		LastSnapshotBytes:      n.lastSnapshotBytes.Load(),
		LastSnapshotDurationMS: n.lastSnapshotMs.Load(),
	}
}
