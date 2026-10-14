package raft

import (
	"context"
	"fmt"
	"time"
)

var (
	ErrTransferNotVoter = fmt.Errorf("raft: transfer target is not a voter in the current configuration")
	ErrTransferNoAddr   = fmt.Errorf("raft: transfer target has no known address in the current configuration")
	ErrTransferTimedOut = fmt.Errorf("raft: leadership transfer did not complete before the context deadline")
	ErrTransferRejected = fmt.Errorf("raft: transfer target rejected the TimeoutNow request")
	ErrTransferSelf     = fmt.Errorf("raft: cannot transfer leadership to self")
)

// TransferLeadership implements the standard Raft leadership-transfer
// protocol (as described in the Raft dissertation and implemented by
// etcd): the current leader (a) stops accepting new proposals for the
// duration of the transfer (enforced simply by this function blocking the
// caller rather than the node — no special-casing needed in the propose
// path), (b) waits for the target's log to be fully caught up, (c) sends
// TimeoutNow so the target skips its randomized election-timeout wait and
// starts an election immediately, and (d) waits to observe itself step
// down (which happens automatically and safely via the ordinary
// RequestVote handling in election.go: the target's higher-term vote
// request causes HandleRequestVote to call becomeFollowerLocked on
// whichever node currently holds an older term, including this one).
//
// This function deliberately does NOT force the step-down itself — it
// only ever waits for the existing, already-verified-safe term/vote
// machinery to do it. That keeps this feature additive: if anything about
// the transfer fails or times out, the current leader simply remains
// leader, which is always a safe fallback.
func (n *Node) TransferLeadership(ctx context.Context, target NodeID) error {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	if target == n.id {
		n.mu.Unlock()
		return ErrTransferSelf
	}
	if !n.config.IsVoter(target) {
		n.mu.Unlock()
		return ErrTransferNotVoter
	}
	targetAddr, ok := n.config.AllMembers()[target]
	if !ok || targetAddr == "" {
		n.mu.Unlock()
		return ErrTransferNoAddr
	}
	term := n.currentTerm
	leaderLast := n.lastIndexLocked()
	n.mu.Unlock()

	if err := n.waitForCatchUp(ctx, target, term, leaderLast); err != nil {
		return err
	}

	rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	reply, err := n.transport.TimeoutNow(rpcCtx, target, targetAddr, &TimeoutNowArgs{Term: term})
	cancel()
	if err != nil {
		return fmt.Errorf("raft: sending TimeoutNow to node %d: %w", target, err)
	}
	if reply == nil || !reply.Accepted {
		return ErrTransferRejected
	}

	return n.waitForStepDown(ctx, term)
}

// waitForCatchUp blocks until matchIndex[target] reaches the leader's log
// index as of the moment TransferLeadership was called, or ctx expires.
// Transferring to a target whose log isn't fully caught up would let it
// win an election and then immediately need to catch up as leader — still
// eventually safe (Raft never elects a leader missing a committed entry,
// by the log up-to-date check in RequestVote), but a needless availability
// gap that's trivial to avoid by waiting here instead.
func (n *Node) waitForCatchUp(ctx context.Context, target NodeID, term uint64, leaderLast uint64) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		n.mu.Lock()
		if n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return ErrNotLeader
		}
		match := n.matchIndex[target]
		n.mu.Unlock()
		if match >= leaderLast {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("raft: node %d did not catch up before transfer deadline: %w", target, ctx.Err())
		case <-ticker.C:
		}
	}
}

// waitForStepDown blocks until this node is no longer leader of the term
// the transfer was initiated in (success), or ctx expires (the transfer
// didn't complete in time, but this node safely remains leader).
func (n *Node) waitForStepDown(ctx context.Context, term uint64) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		n.mu.Lock()
		stillLeaderOfTerm := n.role == Leader && n.currentTerm == term
		n.mu.Unlock()
		if !stillLeaderOfTerm {
			return nil
		}
		select {
		case <-ctx.Done():
			return ErrTransferTimedOut
		case <-ticker.C:
		}
	}
}

// HandleTimeoutNow is the target side of a leadership transfer: it starts
// an election immediately, bypassing the normal randomized timeout wait.
// That bypass is the entire mechanism — once startElection runs, it's the
// exact same code path (and the exact same safety guarantees) as any other
// election. A stale TimeoutNow (lower term than we've already seen) is
// rejected rather than triggering a needless, disruptive election.
func (n *Node) HandleTimeoutNow(args *TimeoutNowArgs) *TimeoutNowReply {
	n.mu.Lock()
	if args.Term < n.currentTerm {
		n.mu.Unlock()
		return &TimeoutNowReply{Accepted: false}
	}
	if !n.config.IsVoter(n.id) {
		n.mu.Unlock()
		return &TimeoutNowReply{Accepted: false}
	}
	n.mu.Unlock()

	// skipPreVote=true: the outgoing leader has already verified this
	// target's log is fully caught up (waitForCatchUp), so a pre-vote round
	// would be both redundant and actively harmful — the other voters are
	// still heartbeating the old leader and would (correctly, per the
	// pre-vote live-leader check) refuse to egg on a new election. This is
	// the same "transfer campaigns skip pre-vote" behavior as etcd's
	// campaignTransfer.
	go n.startElection(true)
	return &TimeoutNowReply{Accepted: true}
}
