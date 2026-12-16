package raft

import "kvstore/internal/hlc"

func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	self := n.id
	members := n.config.AllMembers()
	snapIdx := n.snapshotIdx
	snapTerm := n.snapshotTerm
	leaderCommit := n.commitIndex
	n.mu.Unlock()

	for peerID, addr := range members {
		if peerID == self {
			continue
		}
		// Backpressure: at most ONE replication RPC in flight per peer. A
		// heartbeat from a node whose follower is slow used to spawn an
		// unbounded stream of replicateToPeer goroutines (one per broadcast,
		// i.e. up to ~50/s), each holding an entries copy — unbounded memory
		// growth against a hung follower. The skip is safe: the next
		// successful heartbeat piggybacks everything committed so far, and
		// pending proposals on THIS node are committed by a quorum of OTHER
		// followers' replies, not by the skipped one.
		n.mu.Lock()
		busy := n.replicating[peerID]
		if !busy {
			n.replicating[peerID] = true
		}
		n.mu.Unlock()
		if busy {
			continue
		}
		go n.replicateToPeer(peerID, addr, term, self, snapIdx, snapTerm, leaderCommit)
	}
}

func (n *Node) replicateToPeer(peerID NodeID, addr string, term uint64, self NodeID, snapIdx, snapTerm, leaderCommit uint64) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != term {
		n.mu.Unlock()
		n.clearReplicating(peerID)
		return
	}
	next := n.nextIndex[peerID]
	if next == 0 {
		next = 1
	}

	if next <= n.snapshotIdx {
		snap := n.storage.LatestSnapshot()
		n.mu.Unlock()
		if snap == nil {
			n.clearReplicating(peerID)
			return
		}
		n.sendSnapshot(peerID, addr, term, self, snap)
		n.clearReplicating(peerID)
		return
	}

	prevIndex := next - 1
	prevTerm, ok := n.termAtLocked(prevIndex)
	if !ok {
		n.mu.Unlock()
		n.clearReplicating(peerID)
		return
	}

	entries := n.sliceFromLocked(next)
	if len(entries) > n.opts.MaxEntriesPerAppend {
		entries = entries[:n.opts.MaxEntriesPerAppend]
	}
	entriesCopy := make([]LogEntry, len(entries))
	copy(entriesCopy, entries)
	var hlcTS hlc.Timestamp
	if n.clock != nil {
		hlcTS = n.clock.Now()
	}
	n.mu.Unlock()

	ctx, cancel := n.withContext()
	defer cancel()
	reply, err := n.transport.AppendEntries(ctx, peerID, addr, &AppendEntriesArgs{
		Term:         term,
		LeaderID:     self,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      entriesCopy,
		LeaderCommit: leaderCommit,
		HLC:          hlcTS,
	})
	if err != nil || reply == nil {
		// Timeout / transport error: the slot MUST be released or the peer
		// would be latched out of replication forever after one transient
		// network failure. The next heartbeat retries.
		n.clearReplicating(peerID)
		return
	}

	n.mu.Lock()
	// LIFO: clearReplicating is registered before Unlock, so it runs AFTER
	// the unlock — releasing the slot only once state updates are done.
	// This covers every reply path below (step-down, stale term, success,
	// conflict backtrack) with a single, unskippable release.
	defer n.clearReplicating(peerID)
	defer n.mu.Unlock()
	if n.clock != nil && !reply.HLC.IsZero() {
		// Validate and fold follower HLC; reject malformed/excessive future skew without
		// poisoning the leader clock or stalling quorum replication.
		_, _ = n.clock.ObserveRemote(reply.HLC)
	}
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		return
	}
	if n.role != Leader || n.currentTerm != term {
		return
	}

	if reply.Success {
		matched := prevIndex + uint64(len(entriesCopy))
		if matched > n.matchIndex[peerID] {
			n.matchIndex[peerID] = matched
		}
		n.nextIndex[peerID] = matched + 1
		n.advanceCommitIndexLocked()
		return
	}

	if reply.ConflictTerm != 0 {
		idx := n.lastIndexOfTermLocked(reply.ConflictTerm)
		if idx > 0 {
			n.nextIndex[peerID] = idx + 1
		} else {
			n.nextIndex[peerID] = reply.ConflictIndex
		}
	} else if reply.ConflictIndex > 0 {
		n.nextIndex[peerID] = reply.ConflictIndex
	} else if n.nextIndex[peerID] > 1 {
		n.nextIndex[peerID]--
	}
}

// clearReplicating releases the per-peer in-flight slot. It is safe to call
// multiple times (an idempotent unlock) because replicateToPeer has several
// exit paths and some run after the RPC already returned.
func (n *Node) clearReplicating(peerID NodeID) {
	n.mu.Lock()
	delete(n.replicating, peerID)
	n.mu.Unlock()
}

func (n *Node) lastIndexOfTermLocked(term uint64) uint64 {
	for i := len(n.entries) - 1; i >= 0; i-- {
		if n.entries[i].Term == term {
			return n.entries[i].Index
		}
		if n.entries[i].Term < term {
			break
		}
	}
	return 0
}

func (n *Node) advanceCommitIndexLocked() {
	last := n.lastIndexLocked()
	n.matchIndex[n.id] = last
	for idx := last; idx > n.commitIndex; idx-- {
		term, ok := n.termAtLocked(idx)
		if !ok || term != n.currentTerm {
			continue
		}
		if matchIndexQuorum(n.config, n.matchIndex, idx) {
			n.commitIndex = idx
			n.signalApply()
			break
		}
	}
}

func (n *Node) sendSnapshot(peerID NodeID, addr string, term uint64, self NodeID, snap *Snapshot) {
	ctx, cancel := n.withContext()
	defer cancel()
	reply, err := n.transport.InstallSnapshot(ctx, peerID, addr, &InstallSnapshotArgs{
		Term:              term,
		LeaderID:          self,
		LastIncludedIndex: snap.Meta.LastIncludedIndex,
		LastIncludedTerm:  snap.Meta.LastIncludedTerm,
		Configuration:     snap.Meta.Configuration,
		Data:              snap.Data,
	})
	if err != nil || reply == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		return
	}
	if n.role != Leader || n.currentTerm != term {
		return
	}
	if reply.Success {
		n.matchIndex[peerID] = snap.Meta.LastIncludedIndex
		n.nextIndex[peerID] = snap.Meta.LastIncludedIndex + 1
	}
}

func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return &AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	if n.clock != nil && !args.HLC.IsZero() {
		if _, err := n.clock.ObserveRemote(args.HLC); err != nil {
			// Reject malformed or unsafe future-skewed timestamps without mutating state.
			return &AppendEntriesReply{Term: n.currentTerm, Success: false}
		}
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	n.role = Follower
	n.leaderID = args.LeaderID
	n.hasLeader = true
	n.resetElectionDeadlineLocked()

	if args.PrevLogIndex > 0 {
		term, ok := n.termAtLocked(args.PrevLogIndex)
		if !ok {
			return &AppendEntriesReply{
				Term:          n.currentTerm,
				Success:       false,
				ConflictIndex: n.lastIndexLocked() + 1,
			}
		}
		if term != args.PrevLogTerm {
			conflictIdx := args.PrevLogIndex
			for conflictIdx > n.snapshotIdx+1 {
				t, _ := n.termAtLocked(conflictIdx - 1)
				if t != term {
					break
				}
				conflictIdx--
			}
			return &AppendEntriesReply{
				Term:          n.currentTerm,
				Success:       false,
				ConflictTerm:  term,
				ConflictIndex: conflictIdx,
			}
		}
	}

	newEntries := args.Entries
	truncatedConf := false
	for i, e := range newEntries {
		existingTerm, ok := n.termAtLocked(e.Index)
		if ok && existingTerm == e.Term {
			continue
		}
		if ok {
			for _, te := range n.sliceFromLocked(e.Index) {
				if te.Type == EntryConfChange {
					truncatedConf = true
					break
				}
			}
			n.truncateFromLocked(e.Index)
		}
		toAppend := newEntries[i:]
		n.entries = append(n.entries, toAppend...)
		if ok {
			// Rewrite the WAL so truncated conflicting entries are removed
			// from disk as well as memory.
			if err := n.storage.CompactLogUpTo(n.snapshotIdx, n.entries); err != nil {
				n.recordWALFailureLocked("CompactLogUpTo(conflict)", err)
			}
		} else {
			if err := n.storage.AppendEntries(toAppend); err != nil {
				n.recordWALFailureLocked("AppendEntries(follower)", err)
			}
		}
		if truncatedConf {
			n.rebuildConfigFromLogLocked()
		}
		for _, ce := range toAppend {
			if ce.Type == EntryConfChange {
				n.applyConfChangeLocked(ce)
			}
		}
		break
	}

	if args.LeaderCommit > n.commitIndex {
		last := n.lastIndexLocked()
		if args.LeaderCommit < last {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = last
		}
		n.signalApply()
	}

	var replyHLC hlc.Timestamp
	if n.clock != nil {
		replyHLC = n.clock.Now()
	}
	return &AppendEntriesReply{Term: n.currentTerm, Success: true, MatchIndex: n.lastIndexLocked(), HLC: replyHLC}
}

func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	n.mu.Lock()

	if args.Term < n.currentTerm {
		defer n.mu.Unlock()
		return &InstallSnapshotReply{Term: n.currentTerm, Success: false}
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	n.role = Follower
	n.leaderID = args.LeaderID
	n.hasLeader = true
	n.resetElectionDeadlineLocked()

	if args.LastIncludedIndex <= n.snapshotIdx {
		// Read the term before dropping the lock: the reply is built from
		// node state, and currentTerm can be mutated concurrently (e.g. by
		// a concurrent startElection) the instant the lock is released.
		term := n.currentTerm
		n.mu.Unlock()
		return &InstallSnapshotReply{Term: term, Success: true}
	}

	if err := n.fsm.Restore(args.Data); err != nil {
		n.mu.Unlock()
		return &InstallSnapshotReply{Term: n.currentTerm, Success: false}
	}

	tail := n.sliceFromLocked(args.LastIncludedIndex + 1)
	tailCopy := make([]LogEntry, len(tail))
	copy(tailCopy, tail)

	n.entries = tailCopy
	n.snapshotIdx = args.LastIncludedIndex
	n.snapshotTerm = args.LastIncludedTerm
	n.commitIndex = args.LastIncludedIndex
	n.lastApplied = args.LastIncludedIndex
	n.baseConfig = args.Configuration.Clone()
	n.config = n.baseConfig.Clone()

	snap := Snapshot{
		Meta: SnapshotMeta{
			LastIncludedIndex: args.LastIncludedIndex,
			LastIncludedTerm:  args.LastIncludedTerm,
			Configuration:     args.Configuration,
		},
		Data: args.Data,
	}
	if err := n.storage.SaveSnapshot(snap); err != nil {
		n.recordWALFailureLocked("SaveSnapshot(install)", err)
	}
	if err := n.storage.CompactLogUpTo(args.LastIncludedIndex, tailCopy); err != nil {
		n.recordWALFailureLocked("CompactLogUpTo(install)", err)
	}
	term := n.currentTerm
	n.mu.Unlock()
	return &InstallSnapshotReply{Term: term, Success: true}
}
