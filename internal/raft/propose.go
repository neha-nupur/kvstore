package raft

import (
	"context"
	"time"
)

func (n *Node) Propose(ctx context.Context, data []byte) ([]byte, error) {
	return n.proposeEntry(ctx, EntryNormal, data)
}

func (n *Node) proposeEntry(ctx context.Context, typ EntryType, data []byte) ([]byte, error) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return nil, ErrNotLeader
	}
	index := n.lastIndexLocked() + 1
	term := n.currentTerm
	entry := LogEntry{Term: term, Index: index, Type: typ, Data: data}
	n.entries = append(n.entries, entry)
	if err := n.storage.AppendEntries([]LogEntry{entry}); err != nil {
		n.recordWALFailureLocked("AppendEntries(propose)", err)
	}

	if typ == EntryConfChange {
		n.applyConfChangeLocked(entry)
	}

	n.advanceCommitIndexLocked()

	resultCh := make(chan proposalResult, 1)
	n.pending[index] = &pendingProposal{index: index, term: term, result: resultCh}
	n.mu.Unlock()

	go n.broadcastAppendEntries()

	timeout := n.opts.ProposalTimeout
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-resultCh:
		return res.data, res.err
	case <-timer.C:
		n.mu.Lock()
		delete(n.pending, index)
		n.mu.Unlock()
		return nil, ErrProposalTimeout
	case <-ctx.Done():
		n.mu.Lock()
		delete(n.pending, index)
		n.mu.Unlock()
		return nil, ctx.Err()
	case <-n.stopCh:
		return nil, ErrStopped
	}
}

func (n *Node) LinearizableReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}

	// A freshly elected leader inherits whatever commitIndex it had as a
	// follower, which can lag behind what was actually already committed
	// by the previous leader (followers only learn of a higher commit
	// index via the next AppendEntries' LeaderCommit field). Per Raft's
	// new-leader read-safety rule, this leader's commitIndex can't be
	// trusted for a linearizable read until it has committed at least one
	// entry — the no-op appended in tryBecomeLeader — in its own current
	// term via majority quorum. Without this wait, a client could read a
	// stale snapshot missing writes it was already told succeeded (this
	// is exactly what happened right after a leadership transfer: the
	// target's log had the entries via replication, but its own
	// commitIndex hadn't caught up yet when it started serving reads).
	term := n.currentTerm
	firstIdx := n.firstIndexOfTerm
	n.mu.Unlock()

	for {
		n.mu.Lock()
		if n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return 0, ErrNotLeader
		}
		if n.commitIndex >= firstIdx {
			n.mu.Unlock()
			break
		}
		n.mu.Unlock()
		select {
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-n.stopCh:
			return 0, ErrStopped
		}
	}

	n.mu.Lock()
	readIndex := n.commitIndex
	members := n.config.AllMembers()
	self := n.id
	n.mu.Unlock()

	if len(members) <= 1 {
		return readIndex, nil
	}

	type voteResult struct {
		ok bool
	}
	ch := make(chan voteResult, len(members))
	votes := 1
	need := len(members)/2 + 1

	for peerID, addr := range members {
		if peerID == self {
			continue
		}
		go func(peerID NodeID, addr string) {
			cctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			reply, err := n.transport.AppendEntries(cctx, peerID, addr, &AppendEntriesArgs{
				Term:     term,
				LeaderID: self,
			})
			ch <- voteResult{ok: err == nil && reply != nil && reply.Term <= term}
		}(peerID, addr)
	}

	deadline := time.After(2 * time.Second)
	for votes < need {
		select {
		case r := <-ch:
			if r.ok {
				votes++
			}
		case <-deadline:
			return 0, ErrProposalTimeout
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}

	n.mu.Lock()
	stillLeader := n.role == Leader && n.currentTerm == term
	n.mu.Unlock()
	if !stillLeader {
		return 0, ErrNotLeader
	}
	return readIndex, nil
}

func (n *Node) WaitApplied(ctx context.Context, index uint64) error {
	for {
		n.mu.Lock()
		applied := n.lastApplied
		n.mu.Unlock()
		if applied >= index {
			return nil
		}
		select {
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stopCh:
			return ErrStopped
		}
	}
}
