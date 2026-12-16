package raft

import (
	"context"
	"encoding/gob"
	"errors"
	"os"
	"testing"
	"time"
)

type dummyTransport struct{}

func (dummyTransport) RequestVote(context.Context, NodeID, string, *RequestVoteArgs) (*RequestVoteReply, error) {
	return &RequestVoteReply{}, nil
}
func (dummyTransport) AppendEntries(context.Context, NodeID, string, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return &AppendEntriesReply{}, nil
}
func (dummyTransport) InstallSnapshot(context.Context, NodeID, string, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return &InstallSnapshotReply{}, nil
}
func (dummyTransport) TimeoutNow(context.Context, NodeID, string, *TimeoutNowArgs) (*TimeoutNowReply, error) {
	return &TimeoutNowReply{}, nil
}

func newUnitNode(t *testing.T, id NodeID, dir string, cfg Configuration) (*Node, *Storage) {
	t.Helper()
	st, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	n, err := NewNode(Options{ID: id}, st, noopFSM{}, dummyTransport{}, cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	return n, st
}

func encodeConfEntry(t *testing.T, p ConfChangePayload) []byte {
	t.Helper()
	b, err := gobEncode(p)
	if err != nil {
		t.Fatalf("gobEncode: %v", err)
	}
	return b
}

func TestConfigRollbackOnTruncationAndRestart(t *testing.T) {
	dir := t.TempDir()
	baseVoters := map[NodeID]string{1: "a:1", 2: "a:2", 3: "a:3"}
	n, _ := newUnitNode(t, 2, dir, NewConfiguration(baseVoters))

	// Append committed normal entry at idx=1, term=1.
	n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []LogEntry{{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("ok")}},
		LeaderCommit: 1,
	})

	// Append two uncommitted EntryConfChange entries (joint + finalize adding node 4) at term 1.
	newVoters := map[NodeID]string{1: "a:1", 2: "a:2", 3: "a:3", 4: "a:4"}
	n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []LogEntry{
			{Term: 1, Index: 2, Type: EntryConfChange, Data: encodeConfEntry(t, ConfChangePayload{NewVoters: newVoters, OldVoters: baseVoters, Finalize: false})},
			{Term: 1, Index: 3, Type: EntryConfChange, Data: encodeConfEntry(t, ConfChangePayload{NewVoters: newVoters, Finalize: true})},
		},
		LeaderCommit: 1,
	})
	if !n.StatusSnapshot().Config.IsVoter(4) {
		t.Fatal("expected node 4 to be present before truncation")
	}

	// New leader in term 2 overwrites index 2..3 with a normal entry -> must roll back node 4!
	reply := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         2,
		LeaderID:     3,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      []LogEntry{{Term: 2, Index: 2, Type: EntryNormal, Data: []byte("winner")}},
		LeaderCommit: 2,
	})
	if !reply.Success {
		t.Fatalf("expected overwrite AppendEntries to succeed")
	}
	if n.StatusSnapshot().Config.IsVoter(4) || len(n.StatusSnapshot().Config.Voters) != 3 {
		t.Fatalf("expected rollback to 3-voter config, got %v", n.StatusSnapshot().Config)
	}

	// Truncation that removes no EntryConfChange preserves committed config.
	// First commit a learner addition at idx 3, term 2, then overwrite uncommitted idx 4.
	n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         2,
		LeaderID:     3,
		PrevLogIndex: 2,
		PrevLogTerm:  2,
		Entries: []LogEntry{
			{Term: 2, Index: 3, Type: EntryConfChange, Data: encodeConfEntry(t, ConfChangePayload{NewVoters: baseVoters, NewLearners: map[NodeID]string{5: "a:5"}, LearnerOnly: true})},
			{Term: 2, Index: 4, Type: EntryNormal, Data: []byte("stale")},
		},
		LeaderCommit: 3,
	})
	n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         3,
		LeaderID:     3,
		PrevLogIndex: 3,
		PrevLogTerm:  2,
		Entries:      []LogEntry{{Term: 3, Index: 4, Type: EntryNormal, Data: []byte("new")}},
		LeaderCommit: 4,
	})
	if !n.StatusSnapshot().Config.IsLearner(5) {
		t.Fatalf("committed learner 5 must be preserved after truncating normal entry, got %v", n.StatusSnapshot().Config)
	}

	// Restart from disk: truncated uncommitted node 4 must never resurrect, and learner 5 must survive.
	st2, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("reopen Storage: %v", err)
	}
	t.Cleanup(func() { _ = st2.Close() })
	n2, err := NewNode(Options{ID: 2}, st2, noopFSM{}, dummyTransport{}, NewConfiguration(baseVoters))
	if err != nil {
		t.Fatalf("reopen NewNode: %v", err)
	}
	cfg2 := n2.StatusSnapshot().Config
	if cfg2.IsVoter(4) || !cfg2.IsLearner(5) || len(cfg2.Voters) != 3 {
		t.Fatalf("unexpected config after restart: %v", cfg2)
	}
}

func TestSnapshotPlusSurvivingConfChangeReplay(t *testing.T) {
	dir := t.TempDir()
	baseVoters := map[NodeID]string{1: "a:1", 2: "a:2", 3: "a:3"}
	n, st := newUnitNode(t, 1, dir, NewConfiguration(baseVoters))

	// Snapshot at index 1 with baseVoters, plus surviving learner confchange at index 2.
	snap := Snapshot{
		Meta: SnapshotMeta{LastIncludedIndex: 1, LastIncludedTerm: 1, Configuration: NewConfiguration(baseVoters)},
		Data: []byte("snap"),
	}
	if err := st.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := st.AppendEntries([]LogEntry{
		{Term: 1, Index: 2, Type: EntryConfChange, Data: encodeConfEntry(t, ConfChangePayload{NewVoters: baseVoters, NewLearners: map[NodeID]string{6: "a:6"}, LearnerOnly: true})},
	}); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	_ = n

	st2, _ := OpenStorage(dir)
	t.Cleanup(func() { _ = st2.Close() })
	n2, err := NewNode(Options{ID: 1}, st2, noopFSM{}, dummyTransport{}, NewConfiguration(baseVoters))
	if err != nil {
		t.Fatalf("NewNode from snap+wal: %v", err)
	}
	if !n2.StatusSnapshot().Config.IsLearner(6) {
		t.Fatalf("expected learner 6 replayed after snapshot, got %v", n2.StatusSnapshot().Config)
	}
}

func TestLegacyConfigGobWithoutLearnersLoadsCleanly(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}

	// Simulate an old config.gob written before Learners field existed (Learners == nil).
	type legacyConfig struct {
		Voters    map[NodeID]string
		OldVoters map[NodeID]string
		Joint     bool
	}
	f, err := os.Create(st.confPath())
	if err != nil {
		t.Fatalf("create legacy config.gob: %v", err)
	}
	if err := gob.NewEncoder(f).Encode(legacyConfig{Voters: map[NodeID]string{1: "a:1", 2: "a:2", 3: "a:3"}}); err != nil {
		_ = f.Close()
		t.Fatalf("encode legacy config: %v", err)
	}
	_ = f.Close()
	_ = st.Close()

	st2, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("reopen Storage: %v", err)
	}
	t.Cleanup(func() { _ = st2.Close() })
	cfg, ok := st2.LoadConfiguration()
	if !ok || len(cfg.Voters) != 3 || cfg.Learners != nil {
		t.Fatalf("unexpected legacy config load: ok=%v cfg=%+v", ok, cfg)
	}
	if cfg.IsLearner(1) || !cfg.IsVoter(1) || len(cfg.AllMembers()) != 3 {
		t.Fatalf("nil Learners map caused invalid membership check: %+v", cfg)
	}
}

func TestJointQuorumIgnoresLearnersAndPromotionRequiresCatchUp(t *testing.T) {
	cfg := Configuration{
		Joint:     true,
		OldVoters: map[NodeID]string{1: "a:1", 2: "a:2", 3: "a:3"},
		Voters:    map[NodeID]string{1: "a:1", 2: "a:2", 3: "a:3", 4: "a:4"},
		Learners:  map[NodeID]string{5: "a:5", 6: "a:6"},
	}
	// Votes from 1, 2, and learners 5, 6:
	// OldVoters=2/3 (quorum), Voters=2/4 (NOT majority of 4 — requires 3!). Learners must NOT count!
	if cfg.HasQuorum(map[NodeID]bool{1: true, 2: true, 5: true, 6: true}) {
		t.Fatal("learners must not contribute to joint quorum")
	}
	if !cfg.HasQuorum(map[NodeID]bool{1: true, 2: true, 4: true}) {
		t.Fatal("expected 3/4 new voters and 2/3 old voters to satisfy joint quorum")
	}

	// Single-node leader checks AddLearner / PromoteLearner catch-up requirement.
	dir := t.TempDir()
	n, _ := newUnitNode(t, 1, dir, NewConfiguration(map[NodeID]string{1: "a:1"}))
	n.mu.Lock()
	n.role = Leader
	n.currentTerm = 1
	n.firstIndexOfTerm = 1
	n.entries = []LogEntry{{Term: 1, Index: 1, Type: EntryNoOp}}
	n.commitIndex = 1
	n.lastApplied = 1
	n.config.Learners[2] = "a:2"
	n.matchIndex[2] = 0 // lagging behind commitIndex=1
	n.mu.Unlock()

	if err := n.PromoteLearner(context.Background(), 2); !errors.Is(err, ErrLearnerNotCaughtUp) {
		t.Fatalf("expected ErrLearnerNotCaughtUp, got %v", err)
	}
	if err := n.AddLearner(context.Background(), 1, "a:1"); !errors.Is(err, ErrAlreadyMember) {
		t.Fatalf("adding existing voter as learner expected ErrAlreadyMember, got %v", err)
	}

	// Test duplicate finalization guard.
	n.mu.Lock()
	n.config.Joint = true
	n.config.OldVoters = map[NodeID]string{1: "a:1"}
	n.finalizeTerm = 1
	if !n.hasPendingFinalizeLocked() {
		// finalizeTerm == currentTerm still prevents duplicate proposal even before append.
		n.maybeProposeFinalizeLocked()
	}
	if n.finalizeTerm != 1 {
		t.Fatalf("expected finalizeTerm to remain 1")
	}
	_ = time.Millisecond
	n.mu.Unlock()
}

func TestStatusSnapshotReplicationProgressRoleGating(t *testing.T) {
	// Empty-membership (join-mode) node never reports leader replication progress.
	emptyNode, _ := newUnitNode(t, 9, t.TempDir(), NewConfiguration(map[NodeID]string{}))
	if got := emptyNode.StatusSnapshot().ReplicationProgress; got != nil {
		t.Fatalf("expected nil ReplicationProgress on empty config, got %+v", got)
	}

	// Learner node never reports leader replication progress.
	learnerCfg := Configuration{
		Voters:   map[NodeID]string{1: "a:1"},
		Learners: map[NodeID]string{2: "a:2"},
	}
	learnerNode, _ := newUnitNode(t, 2, t.TempDir(), learnerCfg)
	if got := learnerNode.StatusSnapshot().ReplicationProgress; got != nil {
		t.Fatalf("expected nil ReplicationProgress on learner node, got %+v", got)
	}

	// Leader reports ReplicationProgress for voters and learners, and clears on step-down.
	n, _ := newUnitNode(t, 1, t.TempDir(), Configuration{
		Voters:   map[NodeID]string{1: "a:1", 2: "a:2"},
		Learners: map[NodeID]string{3: "a:3"},
	})
	n.mu.Lock()
	n.role = Leader
	n.currentTerm = 2
	n.entries = []LogEntry{
		{Term: 2, Index: 1, Type: EntryNoOp},
		{Term: 2, Index: 2, Type: EntryNormal, Data: []byte("k")},
	}
	n.matchIndex[2] = 1
	n.nextIndex[2] = 2
	n.matchIndex[3] = 0
	n.nextIndex[3] = 1
	n.mu.Unlock()

	st := n.StatusSnapshot()
	if len(st.ReplicationProgress) != 3 {
		t.Fatalf("expected 3 progress entries on leader, got %+v", st.ReplicationProgress)
	}
	if st.ReplicationProgress[1].MatchIndex != 2 || st.ReplicationProgress[1].NextIndex != 3 {
		t.Fatalf("unexpected self progress on leader: %+v", st.ReplicationProgress[1])
	}
	if st.ReplicationProgress[2].MatchIndex != 1 || st.ReplicationProgress[2].NextIndex != 2 {
		t.Fatalf("unexpected voter 2 progress on leader: %+v", st.ReplicationProgress[2])
	}
	if st.ReplicationProgress[3].MatchIndex != 0 || st.ReplicationProgress[3].NextIndex != 1 {
		t.Fatalf("unexpected learner 3 progress on leader: %+v", st.ReplicationProgress[3])
	}

	// Leadership transition to follower must not expose stale leader progress.
	n.mu.Lock()
	n.becomeFollowerLocked(3)
	n.mu.Unlock()
	if got := n.StatusSnapshot().ReplicationProgress; got != nil {
		t.Fatalf("expected nil ReplicationProgress after stepping down to follower, got %+v", got)
	}
}
