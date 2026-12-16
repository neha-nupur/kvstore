package raft

import (
	"context"
	"errors"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"kvstore/internal/hlc"
)

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

var (
	ErrNotLeader          = errors.New("raft: not leader")
	ErrStopped            = errors.New("raft: node stopped")
	ErrProposalTimeout    = errors.New("raft: proposal timed out")
	ErrProposalDropped    = errors.New("raft: proposal dropped due to leadership change")
	ErrJointInProgress    = errors.New("raft: a joint consensus change is already in progress")
	ErrNotVoter           = errors.New("raft: node is not part of the current configuration")
	ErrNotLearner         = errors.New("raft: node is not a learner in the current configuration")
	ErrAlreadyMember      = errors.New("raft: node is already a member of the current configuration")
	ErrLearnerNotCaughtUp = errors.New("raft: learner has not caught up to leader commit index")
	ErrInvalidConfig      = errors.New("raft: invalid cluster configuration")
	ErrSnapshotTooLarge   = errors.New("raft: snapshot exceeds configured maximum size")
)

type Options struct {
	ID                  NodeID
	Addr                string
	ElectionTimeoutMin  time.Duration
	ElectionTimeoutMax  time.Duration
	HeartbeatInterval   time.Duration
	SnapshotThreshold   uint64
	MaxEntriesPerAppend int
	ProposalTimeout     time.Duration
	Logger              *log.Logger
	Clock               *hlc.Clock
}

func (o *Options) setDefaults() {
	if o.ElectionTimeoutMin == 0 {
		o.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if o.ElectionTimeoutMax == 0 {
		o.ElectionTimeoutMax = 300 * time.Millisecond
	}
	if o.HeartbeatInterval == 0 {
		o.HeartbeatInterval = 50 * time.Millisecond
	}
	if o.SnapshotThreshold == 0 {
		o.SnapshotThreshold = 1000
	}
	if o.MaxEntriesPerAppend == 0 {
		o.MaxEntriesPerAppend = 256
	}
	if o.ProposalTimeout == 0 {
		o.ProposalTimeout = 5 * time.Second
	}
}

type pendingProposal struct {
	index  uint64
	term   uint64
	result chan proposalResult
}

type proposalResult struct {
	data []byte
	err  error
}

type Node struct {
	opts Options
	id   NodeID

	mu          sync.Mutex
	role        Role
	currentTerm uint64
	votedFor    NodeID
	hasVoted    bool
	leaderID    NodeID
	hasLeader   bool

	entries      []LogEntry
	snapshotIdx  uint64
	snapshotTerm uint64
	commitIndex  uint64
	lastApplied  uint64

	// firstIndexOfTerm is the index of the no-op entry this node appended
	// when it became leader of currentTerm. A freshly elected leader's
	// inherited commitIndex cannot be trusted for linearizable reads until
	// commitIndex reaches at least this index — i.e. until this leader has
	// committed something in its own term via majority quorum, per the
	// standard Raft new-leader read-safety rule. Zero means "not yet a
	// leader in this term" / not meaningful.
	firstIndexOfTerm uint64
	finalizeTerm     uint64

	baseConfig Configuration
	config     Configuration

	nextIndex  map[NodeID]uint64
	matchIndex map[NodeID]uint64

	electionDeadline time.Time

	// replicating marks a peer with a replication RPC currently in flight
	// (guarded by mu). It is the backpressure mechanism for slow followers:
	// without it, every heartbeat spawned an unbounded new replicateToPeer
	// goroutine, so a hung or slow follower accumulated RPCs (entry copies
	// and goroutine stacks) at the full heartbeat rate.
	replicating map[NodeID]bool

	// preVoteBackoffUntil gates ONLY the tick loop's next pre-vote probe
	// round after a failed one. It deliberately does NOT touch
	// electionDeadline: that timer must keep meaning exactly "when we last
	// heard from a leader", because peers read its freshness as the
	// hasLiveLeader signal when deciding whether to grant pre-votes. Resetting
	// it on a failed probe made a leaderless node look leadered, and three
	// staggered failures could livelock a partitioned majority forever.
	preVoteBackoffUntil time.Time
	nextHeartbeat       time.Time

	// walFailures counts failed durable writes (WAL appends, hard-state
	// saves, snapshot saves) since process start; surfaced via Status.
	walFailures uint64

	// Lock-free operational counters exposed via StatusSnapshot for telemetry.
	electionsStarted  atomic.Uint64
	leaderChanges     atomic.Uint64
	snapshotsTaken    atomic.Uint64
	lastSnapshotMs    atomic.Uint64
	lastSnapshotBytes atomic.Uint64

	pending map[uint64]*pendingProposal

	storage   *Storage
	fsm       StateMachine
	transport Transport
	clock     *hlc.Clock
	applyMu   sync.Mutex // serialized around FSM apply+lastApplied & consistent snapshot capture; acquire before mu

	applyNotify chan struct{}
	stopCh      chan struct{}
	stopped     bool
	wg          sync.WaitGroup

	logger *log.Logger

	leaderChangeHooks []func(isLeader bool)
}

// SetClock attaches an optional Hybrid Logical Clock used for propagating
// causal timestamps across AppendEntries RPCs.
func (n *Node) SetClock(clk *hlc.Clock) {
	n.mu.Lock()
	n.clock = clk
	n.mu.Unlock()
}

func NewNode(opts Options, storage *Storage, fsm StateMachine, transport Transport, initialConfig Configuration) (*Node, error) {
	opts.setDefaults()
	if opts.Logger == nil {
		opts.Logger = log.Default()
	}

	n := &Node{
		opts:        opts,
		id:          opts.ID,
		storage:     storage,
		fsm:         fsm,
		transport:   transport,
		clock:       opts.Clock,
		nextIndex:   make(map[NodeID]uint64),
		matchIndex:  make(map[NodeID]uint64),
		replicating: make(map[NodeID]bool),
		pending:     make(map[uint64]*pendingProposal),
		applyNotify: make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		logger:      opts.Logger,
	}

	hs := storage.HardState()
	n.currentTerm = hs.CurrentTerm
	n.votedFor = hs.VotedFor
	n.hasVoted = hs.HasVoted

	if snap := storage.LatestSnapshot(); snap != nil {
		n.snapshotIdx = snap.Meta.LastIncludedIndex
		n.snapshotTerm = snap.Meta.LastIncludedTerm
		n.commitIndex = snap.Meta.LastIncludedIndex
		n.lastApplied = snap.Meta.LastIncludedIndex
		if err := fsm.Restore(snap.Data); err != nil {
			return nil, err
		}
		n.baseConfig = snap.Meta.Configuration.Clone()
		n.config = n.baseConfig.Clone()
	} else {
		n.baseConfig = initialConfig.Clone()
		if c, ok := storage.LoadConfiguration(); ok {
			n.config = c.Clone()
		} else {
			n.config = initialConfig.Clone()
		}
	}

	loaded, err := storage.LoadAllEntries()
	if err != nil {
		return nil, err
	}
	hasConfChanges := false
	for _, e := range loaded {
		if e.Index <= n.snapshotIdx {
			continue
		}
		// If a follower truncated conflicting uncommitted entries in memory and
		// appended replacements to the WAL without rewriting prior records,
		// replay sees an earlier index again. Truncate the stale tail so the
		// in-memory log maintains contiguous index == snapshotIdx + 1 + pos.
		if e.Index <= n.lastIndexLocked() {
			n.truncateFromLocked(e.Index)
		}
		if e.Type == EntryConfChange {
			hasConfChanges = true
		}
		n.entries = append(n.entries, e)
	}
	if hasConfChanges {
		n.rebuildConfigFromLogLocked()
	}

	n.resetElectionDeadlineLocked()
	return n, nil
}

func (n *Node) Start() {
	n.wg.Add(2)
	go n.tickLoop()
	go n.applyLoop()
}

func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	n.mu.Unlock()
	close(n.stopCh)
	n.wg.Wait()
}

func (n *Node) OnLeaderChange(fn func(isLeader bool)) {
	n.mu.Lock()
	n.leaderChangeHooks = append(n.leaderChangeHooks, fn)
	n.mu.Unlock()
}

func (n *Node) ID() NodeID { return n.id }

func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == Leader
}

func (n *Node) Leader() (NodeID, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID, n.hasLeader
}

func (n *Node) Term() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

func (n *Node) CommitIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

func (n *Node) randomElectionTimeout() time.Duration {
	span := n.opts.ElectionTimeoutMax - n.opts.ElectionTimeoutMin
	if span <= 0 {
		return n.opts.ElectionTimeoutMin
	}
	return n.opts.ElectionTimeoutMin + time.Duration(rand.Int63n(int64(span)))
}

func (n *Node) resetElectionDeadlineLocked() {
	n.electionDeadline = time.Now().Add(n.randomElectionTimeout())
}

func (n *Node) lastIndexLocked() uint64 {
	if len(n.entries) == 0 {
		return n.snapshotIdx
	}
	return n.entries[len(n.entries)-1].Index
}

func (n *Node) lastTermLocked() uint64 {
	if len(n.entries) == 0 {
		return n.snapshotTerm
	}
	return n.entries[len(n.entries)-1].Term
}

func (n *Node) termAtLocked(index uint64) (uint64, bool) {
	if index == n.snapshotIdx {
		return n.snapshotTerm, true
	}
	if index < n.snapshotIdx {
		return 0, false
	}
	pos := index - n.snapshotIdx - 1
	if pos >= uint64(len(n.entries)) {
		return 0, false
	}
	return n.entries[pos].Term, true
}

func (n *Node) entryAtLocked(index uint64) (LogEntry, bool) {
	if index <= n.snapshotIdx {
		return LogEntry{}, false
	}
	pos := index - n.snapshotIdx - 1
	if pos >= uint64(len(n.entries)) {
		return LogEntry{}, false
	}
	return n.entries[pos], true
}

func (n *Node) sliceFromLocked(index uint64) []LogEntry {
	if index <= n.snapshotIdx {
		return n.entries
	}
	pos := index - n.snapshotIdx - 1
	if pos >= uint64(len(n.entries)) {
		return nil
	}
	return n.entries[pos:]
}

func (n *Node) truncateFromLocked(index uint64) {
	if index <= n.snapshotIdx {
		n.entries = nil
		return
	}
	pos := index - n.snapshotIdx - 1
	if pos >= uint64(len(n.entries)) {
		return
	}
	n.entries = n.entries[:pos]
}

func (n *Node) becomeFollowerLocked(term uint64) {
	wasLeader := n.role == Leader
	n.role = Follower
	n.currentTerm = term
	n.hasVoted = false
	n.votedFor = 0
	n.hasLeader = false
	n.firstIndexOfTerm = 0
	n.persistHardStateLocked()
	if wasLeader {
		n.leaderChanges.Add(1)
		n.notifyLeaderChange(false)
	}
}

func (n *Node) persistHardStateLocked() {
	hs := HardState{CurrentTerm: n.currentTerm, VotedFor: n.votedFor, HasVoted: n.hasVoted}
	if err := n.storage.SaveHardState(hs); err != nil {
		n.recordWALFailureLocked("SaveHardState", err)
	}
}

// recordWALFailureLocked logs and counts a durable-write failure. It must
// be called with n.mu held by the caller whose operation failed. The node
// keeps serving — Raft's in-memory log remains the protocol source of
// truth, and peers may still commit the entry — but the failure is
// observable in Status.WALFailures so an operator can replace the disk /
// restart the node before a crash loses data.
func (n *Node) recordWALFailureLocked(op string, err error) {
	n.walFailures++
	n.logger.Printf("WAL FAILURE: node %d %s failed: %v (total failures: %d) — entries may lack durable local WAL records", n.id, op, err, n.walFailures)
}

func (n *Node) notifyLeaderChange(isLeader bool) {
	hooks := append([]func(bool){}, n.leaderChangeHooks...)
	go func() {
		for _, h := range hooks {
			h(isLeader)
		}
	}()
}

func (n *Node) signalApply() {
	select {
	case n.applyNotify <- struct{}{}:
	default:
	}
}

func (n *Node) tickLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.tick()
		}
	}
}

func (n *Node) tick() {
	n.mu.Lock()
	now := time.Now()
	if n.role == Leader {
		if !now.Before(n.nextHeartbeat) {
			n.nextHeartbeat = now.Add(n.opts.HeartbeatInterval)
			n.mu.Unlock()
			n.broadcastAppendEntries()
			return
		}
		n.mu.Unlock()
		return
	}
	if !now.Before(n.electionDeadline) && !now.Before(n.preVoteBackoffUntil) {
		n.mu.Unlock()
		n.startElection(false)
		return
	}
	n.mu.Unlock()
}

func (n *Node) withContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 2*time.Second)
}

// ForceElection asks the node to start an election immediately, bypassing
// its randomized election-timeout wait. It is the same code path a TimeoutNow
// message takes (see transfer.go's HandleTimeoutNow) and exists so tests and
// operator tooling can trigger elections deterministically. It is a no-op on
// a stopped node and never blocks.
func (n *Node) ForceElection() {
	n.mu.Lock()
	stopped := n.stopped
	n.mu.Unlock()
	if stopped {
		return
	}
	go n.startElection(false)
}
