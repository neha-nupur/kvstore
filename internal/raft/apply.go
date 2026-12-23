package raft

import "time"

func (n *Node) applyLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.applyNotify:
			n.applyCommitted()
		case <-ticker.C:
			n.applyCommitted()
		}
	}
}

func (n *Node) applyCommitted() {
	for {
		n.applyMu.Lock()
		n.mu.Lock()
		if n.lastApplied >= n.commitIndex {
			n.mu.Unlock()
			n.applyMu.Unlock()
			return
		}
		idx := n.lastApplied + 1
		entry, ok := n.entryAtLocked(idx)
		if !ok {
			n.mu.Unlock()
			n.applyMu.Unlock()
			return
		}
		n.mu.Unlock()

		var data []byte
		var applyErr error
		var confPayload *ConfChangePayload
		switch entry.Type {
		case EntryNormal:
			data, applyErr = n.fsm.Apply(entry)
		case EntryNoOp:
		case EntryConfChange:
			var p ConfChangePayload
			if err := gobDecode(entry.Data, &p); err == nil {
				confPayload = &p
			}
			n.maybeProposeFinalize(entry)
		}

		n.mu.Lock()
		n.lastApplied = idx
		if entry.Type == EntryNoOp && n.role == Leader && n.config.Joint {
			n.maybeProposeFinalizeLocked()
		}
		if confPayload != nil && confPayload.Finalize && !confPayload.LearnerOnly {
			if n.role == Leader && !n.config.IsVoter(n.id) {
				n.becomeFollowerLocked(n.currentTerm)
			}
		}
		p, hasPending := n.pending[idx]
		if hasPending {
			delete(n.pending, idx)
		}
		shouldSnapshot := n.opts.SnapshotThreshold > 0 &&
			(n.lastApplied-n.snapshotIdx) >= n.opts.SnapshotThreshold
		n.mu.Unlock()
		n.applyMu.Unlock()

		if hasPending {
			if p.term == entry.Term {
				p.result <- proposalResult{data: data, err: applyErr}
			} else {
				p.result <- proposalResult{err: ErrProposalDropped}
			}
			close(p.result)
		}

		if shouldSnapshot {
			go n.TakeSnapshot()
		}
	}
}
