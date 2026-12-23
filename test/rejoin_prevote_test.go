package test

import (
	"context"
	"testing"
	"time"

	"kvstore/internal/fault"
	"kvstore/internal/raft"
)

// TestStaleRejoiningNodeDoesNotDisruptCluster verifies pre-vote protection:
// a follower partitioned away from the cluster (and therefore missing
// commits) must NOT be able to disrupt the healthy majority when it
// rejoins, no matter how long it was isolated or how many election
// timeouts it burned while alone.
//
// Without pre-vote, the isolated node increments its real term on every
// failed election attempt. On rejoin its higher-term RequestVote messages
// force every healthy node to step down and trigger a full, needless
// re-election (the "disruptive server" problem, Raft dissertation §9.6).
// With pre-vote, the isolated node's term never advances while it cannot
// win, and the incumbent leader survives the rejoin untouched.
func TestStaleRejoiningNodeDoesNotDisruptCluster(t *testing.T) {
	// Use wider heartbeat/election margins (30ms / 200-350ms) than fastOpts
	// so parallel CI CPU scheduling jitter cannot trigger a spurious healthy-
	// cluster election during the multi-second observation windows, while 1.8s
	// of isolation still spans ~5-9 failed pre-vote timeouts on the partitioned node.
	prevoteOpts := func(id raft.NodeID) raft.Options {
		return raft.Options{
			ID:                 id,
			ElectionTimeoutMin: 200 * time.Millisecond,
			ElectionTimeoutMax: 350 * time.Millisecond,
			HeartbeatInterval:  30 * time.Millisecond,
			SnapshotThreshold:  50,
			ProposalTimeout:    2 * time.Second,
		}
	}
	c, err := fault.NewCluster(t.TempDir(), []raft.NodeID{1, 2, 3}, prevoteOpts)
	if err != nil {
		t.Fatalf("failed to create cluster: %v", err)
	}
	c.StartAll()
	t.Cleanup(c.Shutdown)

	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}
	originalLeaderID := leader.ID
	originalTerm := leader.Node.StatusSnapshot().Term

	ctx := context.Background()
	// Commit a write the isolated node will miss, so its log is verifiably
	// behind when it rejoins.
	txn, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	txn.Put("during-isolation", []byte("written"))
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Isolate node 1 (a follower) from everyone, both directions.
	var isolated raft.NodeID
	for _, id := range c.AllIDs() {
		if id != leader.ID {
			isolated = id
			break
		}
	}
	net := c.Network()
	for _, id := range c.AllIDs() {
		if id != isolated {
			net.PartitionAsymmetric(isolated, id)
			net.PartitionAsymmetric(id, isolated)
		}
	}
	t.Cleanup(net.HealAll)

	// Hold the partition long enough that, without pre-vote, the isolated
	// node would burn ~5-9 election timeouts and inflate its term.
	isolatedNode := c.Node(isolated)
	termWhileIsolated := isolatedNode.Node.StatusSnapshot().Term
	time.Sleep(1800 * time.Millisecond)

	// INVARIANT 1: the isolated node's real term must not have advanced
	// (pre-vote campaigns carry a hypothetical term and never persist
	// anything). Allow a tiny bump in case the partition boundaries raced
	// an in-flight message at partition time.
	isoTerm := isolatedNode.Node.StatusSnapshot().Term
	if isoTerm > termWhileIsolated+2 {
		t.Fatalf("isolated node's term advanced from %d to %d while partitioned: pre-vote protection is not suppressing failed campaigns",
			termWhileIsolated, isoTerm)
	}

	// INVARIANT 2: the healthy majority must have been completely
	// undisturbed: same leader, same term, still committing.
	nowLeader, ok := c.WaitForLeader(2 * time.Second)
	if !ok {
		t.Fatal("majority lost its leader during the isolation (before any rejoin)")
	}
	if nowLeader.ID != originalLeaderID {
		t.Fatalf("majority re-elected during isolation: leader moved %d -> %d without any rejoin",
			originalLeaderID, nowLeader.ID)
	}
	curTerm := nowLeader.Node.StatusSnapshot().Term
	if curTerm != originalTerm {
		t.Fatalf("cluster term advanced from %d to %d while only an isolated follower was away",
			originalTerm, curTerm)
	}

	// Heal the partition: the stale node rejoins.
	net.HealAll()

	// INVARIANT 3: the rejoin must not disrupt the incumbent leader. Poll
	// continuously for a window; a disruptive rejoin shows up within
	// milliseconds as a step-down + re-election.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := nowLeader.Node.StatusSnapshot()
		if st.Role == raft.Leader && st.Term == originalTerm {
			// still fine; keep watching
		} else if st.Role != raft.Leader {
			t.Fatalf("incumbent leader %d stepped down after the stale node rejoined (role now %s, term %d): disruptive rejoin not prevented",
				originalLeaderID, st.Role, st.Term)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// INVARIANT 4: the rejoined node must converge (receive the missed
	// write) and the cluster must keep committing through the SAME leader.
	convergeDeadline := time.Now().Add(5 * time.Second)
	for {
		val, found := isolatedNode.Engine.Store().Get("during-isolation", isolatedNode.Clock.Now())
		if found && string(val) == "written" {
			break
		}
		if time.Now().After(convergeDeadline) {
			t.Fatalf("rejoined node never converged: found=%v val=%q", found, string(val))
		}
		time.Sleep(20 * time.Millisecond)
	}

	finalLeader, ok := c.WaitForLeader(2 * time.Second)
	if !ok {
		t.Fatal("no leader after heal")
	}
	if finalLeader.ID != originalLeaderID {
		t.Fatalf("leader changed across the rejoin: %d -> %d (a needless re-election happened)",
			originalLeaderID, finalLeader.ID)
	}

	txn2, err := finalLeader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin post-heal: %v", err)
	}
	txn2.Put("post-heal", []byte("ok"))
	if _, err := txn2.Commit(ctx); err != nil {
		t.Fatalf("commit post-heal: %v", err)
	}
}
