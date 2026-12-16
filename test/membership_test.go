package test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kvstore/internal/fault"
	"kvstore/internal/hlc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

type extraNode struct {
	ID     raft.NodeID
	Node   *raft.Node
	Engine *storage.Engine
	Clock  *hlc.Clock
}

func newSingleExtraNode(t *testing.T, baseDir string, id raft.NodeID, c *fault.Cluster) (*extraNode, error) {
	t.Helper()
	dir := filepath.Join(baseDir, fmt.Sprintf("node-%d", id))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	st, err := raft.OpenStorage(dir)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = st.Close() })
	clock := hlc.NewClock(uint64(id), int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)
	transport := fault.NewSimTransport(id, c.Network())

	opts := fastOpts(id)
	emptyConfig := raft.Configuration{Voters: map[raft.NodeID]string{}}
	node, err := raft.NewNode(opts, st, engine, transport, emptyConfig)
	if err != nil {
		return nil, err
	}
	engine.SetNode(node)
	t.Cleanup(func() { node.Stop() })

	return &extraNode{ID: id, Node: node, Engine: engine, Clock: clock}, nil
}

func TestAddVoterViaJointConsensus(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}

	newID := raft.NodeID(4)
	dir := t.TempDir()
	newCluster, err := newSingleExtraNode(t, dir, newID, c)
	if err != nil {
		t.Fatalf("create extra node: %v", err)
	}
	newCluster.Node.Start()
	c.Network().Register(newID, newCluster.Node)
	t.Cleanup(func() { newCluster.Node.Stop() })

	newVoters := map[raft.NodeID]string{}
	for id, addr := range leader.Node.StatusSnapshot().Config.Voters {
		newVoters[id] = addr
	}
	newVoters[newID] = fmt.Sprintf("sim://%d", newID)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := leader.Node.ProposeConfChange(ctx, newVoters); err != nil {
		t.Fatalf("propose conf change: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		st := leader.Node.StatusSnapshot()
		if !st.Config.Joint && len(st.Config.Voters) == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("config change never finalized, status=%v", st)
		}
		time.Sleep(20 * time.Millisecond)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	txn, err := leader.Engine.Begin(ctx2)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	txn.Put("member-test", []byte("ok"))
	if _, err := txn.Commit(ctx2); err != nil {
		t.Fatalf("commit after membership change: %v", err)
	}

	deadline = time.Now().Add(2 * time.Second)
	for {
		val, found := newCluster.Engine.Store().Get("member-test", newCluster.Clock.Now())
		if found && string(val) == "ok" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("new voter never received replicated write")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestJointConsensusRecoveryAfterLeaderCrash(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no initial leader")
	}

	// Partition leader away from followers immediately after proposing joint change
	// or add a 4th node, propose ConfChange, and stop the old leader if still joint;
	// verify remaining voters elect a new leader and finalize C_new automatically.
	newID := raft.NodeID(4)
	extra, err := newSingleExtraNode(t, t.TempDir(), newID, c)
	if err != nil {
		t.Fatalf("create extra node: %v", err)
	}
	extra.Node.Start()
	c.Network().Register(newID, extra.Node)

	newVoters := map[raft.NodeID]string{}
	for id, addr := range leader.Node.StatusSnapshot().Config.Voters {
		newVoters[id] = addr
	}
	newVoters[newID] = fmt.Sprintf("sim://%d", newID)

	prevTerm := leader.Node.Term()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := leader.Node.ProposeConfChange(ctx, newVoters); err != nil {
		t.Fatalf("ProposeConfChange: %v", err)
	}
	// Ensure node 4 has received the joint entry before simulating leader crash,
	// otherwise killing a voter leaves only {2,3} configured (2/4 < C_new majority).
	joinWait := time.Now().Add(2 * time.Second)
	for time.Now().Before(joinWait) {
		if extra.Node.StatusSnapshot().Config.IsVoter(newID) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !extra.Node.StatusSnapshot().Config.IsVoter(newID) {
		t.Fatal("extra node did not receive C_{old,new} before leader crash")
	}
	// Stop old leader immediately; if it hadn't finalized yet, the new leader must recover & finalize.
	_ = c.StopNode(leader.ID)

	deadline := time.Now().Add(5 * time.Second)
	for {
		var candidateStatuses []raft.Status
		if nl, hasLeader := c.Leader(); hasLeader {
			candidateStatuses = append(candidateStatuses, nl.Node.StatusSnapshot())
		}
		if est := extra.Node.StatusSnapshot(); est.Role == raft.Leader {
			candidateStatuses = append(candidateStatuses, est)
		}
		for _, st := range candidateStatuses {
			if st.Role == raft.Leader &&
				st.Term > prevTerm &&
				st.Config.IsVoter(st.ID) &&
				!st.Config.Joint &&
				len(st.Config.Voters) == 4 &&
				st.Config.IsVoter(newID) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("cluster did not finalize joint configuration after leader crash")
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func TestEvictedLeaderStepsDown(t *testing.T) {
	c := newTestCluster(t, 4)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no initial leader")
	}
	evictedID := leader.ID

	// Remove the current leader from Voters via ProposeConfChange.
	newVoters := map[raft.NodeID]string{}
	for id, addr := range leader.Node.StatusSnapshot().Config.Voters {
		if id != evictedID {
			newVoters[id] = addr
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := leader.Node.ProposeConfChange(ctx, newVoters); err != nil {
		t.Fatalf("ProposeConfChange(remove leader): %v", err)
	}

	deadline := time.Now().Add(4 * time.Second)
	for {
		if !leader.Node.IsLeader() && !leader.Node.StatusSnapshot().Config.IsVoter(evictedID) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("evicted leader %d did not step down (isLeader=%v cfg=%v)",
				evictedID, leader.Node.IsLeader(), leader.Node.StatusSnapshot().Config)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Evicted node must reject new proposals.
	if _, err := leader.Node.Propose(context.Background(), []byte("stale")); err == nil {
		t.Fatal("expected evicted leader to reject proposal")
	}

	// Remaining 3 voters must elect/retain a valid leader other than evictedID.
	nl, hasLeader := c.WaitForLeader(3 * time.Second)
	if !hasLeader || nl.ID == evictedID {
		t.Fatalf("expected remaining voters to hold valid leader != %d, got %v (has=%v)", evictedID, nl, hasLeader)
	}
}

func TestLearnerReplicationAndPromotionWorkflow(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no initial leader")
	}

	// Write an initial key before adding learner 4.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	txn, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	txn.Put("pre-learner", []byte("yes"))
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	learnerID := raft.NodeID(4)
	learner, err := newSingleExtraNode(t, t.TempDir(), learnerID, c)
	if err != nil {
		t.Fatalf("create learner node: %v", err)
	}
	learner.Node.Start()
	c.Network().Register(learnerID, learner.Node)

	if err := leader.Node.AddLearner(ctx, learnerID, fmt.Sprintf("sim://%d", learnerID)); err != nil {
		t.Fatalf("AddLearner: %v", err)
	}

	// Wait for learner 4 to catch up and replicate "pre-learner".
	deadline := time.Now().Add(3 * time.Second)
	for {
		val, found := learner.Engine.Store().Get("pre-learner", learner.Clock.Now())
		if found && string(val) == "yes" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("learner never replicated pre-learner key")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Learner must not be a voter yet, and must not become leader.
	if st := leader.Node.StatusSnapshot(); !st.Config.IsLearner(learnerID) || st.Config.IsVoter(learnerID) || learner.Node.IsLeader() {
		t.Fatalf("unexpected learner status before promotion: %+v", st.Config)
	}

	// Promote learner -> voter via joint consensus.
	if err := leader.Node.PromoteLearner(ctx, learnerID); err != nil {
		t.Fatalf("PromoteLearner: %v", err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for {
		st := leader.Node.StatusSnapshot()
		if !st.Config.Joint && st.Config.IsVoter(learnerID) && !st.Config.IsLearner(learnerID) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("learner promotion never finalized: %+v", st.Config)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Add and remove a 5th learner without altering voter quorum.
	if err := leader.Node.AddLearner(ctx, 5, "sim://5"); err != nil {
		t.Fatalf("AddLearner 5: %v", err)
	}
	if err := leader.Node.RemoveLearner(ctx, 5); err != nil {
		t.Fatalf("RemoveLearner 5: %v", err)
	}
	if st := leader.Node.StatusSnapshot(); st.Config.IsMember(5) || len(st.Config.Voters) != 4 {
		t.Fatalf("unexpected config after RemoveLearner 5: %+v", st.Config)
	}
}
