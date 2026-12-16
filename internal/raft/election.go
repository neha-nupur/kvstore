package raft

import (
	"sync"
	"time"
)

// startElection runs a full pre-vote + real-election sequence (the
// "preventing disruptive server reintegration" scheme from Raft
// dissertation §9.6):
//
//  1. PRE-VOTE: a probe round with a fictitious term (currentTerm+1 sent
//     in args.PreVote=true messages, which recipients evaluate but never
//     record). The candidate's own term/vote are NOT advanced.
//  2. Only if a majority of the PRE-VOTE replies say "your log is
//     up-to-date AND we have no live leader we'd rather keep" does the node
//     run the REAL election: term++ (persisted), self-vote (persisted),
//     vote RPCs.
//
// The point: a partitioned or lagging node that cannot win burns election
// timeouts WITHOUT inflating its persistent term, so rejoining it never
// triggers a needless re-election of a healthy majority. skipPreVote=true
// bypasses phase 1 and is used ONLY by the leadership-transfer path
// (HandleTimeoutNow): there the outgoing leader has already verified the
// target's log is fully caught up, so requiring the target to poll voters
// who are still heartbeating the old leader would deadlock the transfer.
func (n *Node) startElection(skipPreVote bool) {
	// ---- Phase 0: common eligibility checks (shared by both phases) ----
	n.mu.Lock()
	if n.role == Leader {
		n.mu.Unlock()
		return
	}
	if !n.config.IsVoter(n.id) {
		n.resetElectionDeadlineLocked()
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	lastIndex := n.lastIndexLocked()
	lastTerm := n.lastTermLocked()
	members := n.config.AllMembers()
	cfg := n.config
	self := n.id
	n.mu.Unlock()

	// ---- Phase 1: pre-vote (disruptive-server protection) ----
	prevoteOK := skipPreVote
	n.electionsStarted.Add(1)
	if !prevoteOK {
		prevoteOK = n.runPreVote(cfg, members, self, term, lastIndex, lastTerm)
		if !prevoteOK {
			// A failed probe round must back off so the tick loop doesn't
			// re-probe on every 10ms tick — but the backoff MUST NOT reset
			// electionDeadline. Peers read deadline freshness as "we have a
			// live leader"; a node that just failed a pre-vote is by definition
			// leaderless, and faking liveness here can livelock a partitioned
			// majority whose timeout expiries are staggered (each member resets
			// its deadline, then rejects every probe as "the leader is alive").
			// The separate preVoteBackoffUntil gate spaces out retries without
			// poisoning the liveness signal.
			n.mu.Lock()
			n.preVoteBackoffUntil = time.Now().Add(n.randomElectionTimeout())
			n.mu.Unlock()
			return
		}
	}

	// ---- Phase 2: the real election ----
	n.runRealElection(cfg, members, self, term, lastIndex, lastTerm)
}

// preVoteProbe is one pre-vote reply.
type preVoteProbe struct {
	peerID    NodeID
	granted   bool   // would the peer grant a real vote to this candidate?
	replyTerm uint64 // peer's real current term (for staleness adoption)
}

// runPreVote probes the cluster with hypothetical-term RequestVote
// messages and reports whether a real election is worth running. It
// returns true when a majority (joint-config aware) of voters say they
// would vote for this candidate. Single-node configurations skip straight
// to true. A probe reply revealing a higher real term makes this node step
// down immediately (it is behind), which is exactly how a long-isolated
// node converges on rejoin without ever bumping the cluster's term.
func (n *Node) runPreVote(cfg Configuration, members map[NodeID]string, self NodeID, term, lastIndex, lastTerm uint64) bool {
	grants := make(map[NodeID]bool)
	grants[self] = true
	if cfg.HasQuorum(grants) {
		return true
	}

	results := make(chan preVoteProbe, len(members))
	sent := 0
	for peerID, addr := range members {
		if peerID == self {
			continue
		}
		sent++
		go func(peerID NodeID, addr string) {
			ctx, cancel := n.withContext()
			defer cancel()
			reply, err := n.transport.RequestVote(ctx, peerID, addr, &RequestVoteArgs{
				Term:         term + 1, // hypothetical term — see HandleRequestVote's PreVote branch
				CandidateID:  self,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
				PreVote:      true,
			})
			if err != nil || reply == nil {
				results <- preVoteProbe{peerID: peerID, granted: false}
				return
			}
			results <- preVoteProbe{peerID: peerID, granted: reply.VoteGranted, replyTerm: reply.Term}
		}(peerID, addr)
	}
	if sent == 0 {
		return false
	}

	for i := 0; i < sent; i++ {
		var r preVoteProbe
		select {
		case r = <-results:
		case <-time.After(2 * time.Second):
			return false // probes are best-effort; a silent cluster means no election
		}
		if r.replyTerm > 0 {
			n.mu.Lock()
			behind := r.replyTerm > n.currentTerm
			if behind {
				n.becomeFollowerLocked(r.replyTerm)
			}
			n.mu.Unlock()
			if behind {
				return false // we just learned of a newer leader-ish term; stand down
			}
		}
		if r.granted {
			grants[r.peerID] = true
			if cfg.HasQuorum(grants) {
				return true
			}
		}
	}
	return false
}

// runRealElection is the classic Raft election: bump+persist term,
// self-vote+persist, solicit and tally real votes under a mutex-protected
// tally shared by the per-peer RPC goroutines. cfg is the configuration
// snapshot the campaign was started under — quorum is evaluated against
// THAT configuration even if the live one changes mid-election.
func (n *Node) runRealElection(cfg Configuration, members map[NodeID]string, self NodeID, term, lastIndex, lastTerm uint64) {
	n.mu.Lock()
	if n.role == Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}
	n.role = Candidate
	n.currentTerm = term + 1
	n.votedFor = n.id
	n.hasVoted = true
	n.hasLeader = false
	n.persistHardStateLocked()
	n.resetElectionDeadlineLocked()
	term = n.currentTerm
	n.mu.Unlock()

	votes := make(map[NodeID]bool)
	votes[self] = true
	if cfg.HasQuorum(votes) {
		n.tryBecomeLeader(term)
		return
	}

	// votesMu guards the shared vote tally against the per-peer RPC
	// goroutines below. Every successful RequestVote lands on this map from
	// a different goroutine, and overlapping election rounds are possible
	// (a restarted election while the previous round's RPCs are still in
	// flight), so the tally MUST NOT be touched without it. The election's
	// own config snapshot (cfg) is deliberately captured above and used
	// here too: HasQuorum must be evaluated against the configuration the
	// candidate won votes under, not whatever configuration happens to be
	// current when the last vote arrives.
	var votesMu sync.Mutex

	for peerID, addr := range members {
		if peerID == self {
			continue
		}
		go func(peerID NodeID, addr string) {
			ctx, cancel := n.withContext()
			defer cancel()
			reply, err := n.transport.RequestVote(ctx, peerID, addr, &RequestVoteArgs{
				Term:         term,
				CandidateID:  self,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			})
			if err != nil || reply == nil {
				return
			}
			n.mu.Lock()
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term)
				n.mu.Unlock()
				return
			}
			if n.role != Candidate || n.currentTerm != term {
				n.mu.Unlock()
				return
			}
			if !reply.VoteGranted {
				n.mu.Unlock()
				return
			}
			n.mu.Unlock()

			votesMu.Lock()
			votes[peerID] = true
			becameLeader := cfg.HasQuorum(votes)
			votesMu.Unlock()
			if becameLeader {
				n.tryBecomeLeader(term)
			}
		}(peerID, addr)
	}
}

func (n *Node) tryBecomeLeader(term uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Candidate || n.currentTerm != term {
		return
	}
	n.role = Leader
	n.leaderID = n.id
	n.hasLeader = true
	n.leaderChanges.Add(1)

	last := n.lastIndexLocked()
	n.nextIndex = make(map[NodeID]uint64)
	n.matchIndex = make(map[NodeID]uint64)
	for peerID := range n.config.AllMembers() {
		n.nextIndex[peerID] = last + 1
		n.matchIndex[peerID] = 0
	}
	n.matchIndex[n.id] = last

	noop := LogEntry{Term: n.currentTerm, Index: last + 1, Type: EntryNoOp}
	n.entries = append(n.entries, noop)
	if err := n.storage.AppendEntries([]LogEntry{noop}); err != nil {
		n.recordWALFailureLocked("AppendEntries(noop)", err)
	}
	n.firstIndexOfTerm = noop.Index
	n.advanceCommitIndexLocked()

	n.nextHeartbeat = time.Now()
	n.logger.Printf("node %d became leader for term %d", n.id, n.currentTerm)
	go n.notifyLeaderChange(true)

	go n.broadcastAppendEntries()
}

func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	lastIndex := n.lastIndexLocked()
	lastTerm := n.lastTermLocked()
	logIsUpToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)

	if args.PreVote {
		// ---- Pre-vote probe (dissertation §9.6) ----
		// A pre-vote request is an anonymous opinion poll: it carries the
		// candidate's HYPOTHETICAL next term and must have absolutely no
		// observable effect on our state — no term adoption, no persisted
		// vote, no election-timer reset. We grant only when BOTH hold:
		//
		//  1. The candidate's log is at least as up-to-date as ours (the
		//     same check a real vote would apply). This neutralizes the
		//     disruptive-server scenario where a long-isolated node rejoins
		//     with a fictional high term: it loses every pre-vote on log
		//     up-to-dateness, never advances its real term, and the healthy
		//     majority never hears a term bump it would have to obey.
		//  2. We are NOT currently hearing from a live leader. electionDeadline
		//     is reset by every AppendEntries/InstallSnapshot we accept, so
		//     "now < electionDeadline" means our leader's heartbeats are
		//     arriving within the election-timeout window. A node with an
		//     up-to-date log but no mandate (e.g. a rejoined partitioned
		//     minority member) must still NOT depose a working leader — an
		//     up-to-date log alone is not a reason to re-elect.
		//
		// Because granting is non-binding, the one-vote-per-term restriction
		// does not apply here; a pre-vote grants nothing durable, so it
		// cannot violate Election Safety.
		// A LEADER is definitionally live (its role is the evidence); it
		// never receives AppendEntries itself, so its electionDeadline would
		// be stale and the deadline check alone would let it vote against
		// its own leadership. Followers use deadline freshness instead.
		hasLiveLeader := n.hasLeader && (n.role == Leader || time.Now().Before(n.electionDeadline))
		if n.config.IsVoter(n.id) && n.config.IsVoter(args.CandidateID) && logIsUpToDate && !hasLiveLeader {
			return &RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
		}
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}

	if !n.config.IsVoter(n.id) || !n.config.IsVoter(args.CandidateID) {
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	canVote := !n.hasVoted || n.votedFor == args.CandidateID
	if canVote && logIsUpToDate {
		n.votedFor = args.CandidateID
		n.hasVoted = true
		n.persistHardStateLocked()
		n.resetElectionDeadlineLocked()
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}
	return &RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}
