package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"kvstore/internal/fault"
	"kvstore/internal/raft"
)

func fastOpts(id raft.NodeID) raft.Options {
	return raft.Options{
		ID:                 id,
		ElectionTimeoutMin: 60 * time.Millisecond,
		ElectionTimeoutMax: 120 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
		SnapshotThreshold:  50,
		ProposalTimeout:    2 * time.Second,
	}
}

func newTestCluster(t *testing.T, n int) *fault.Cluster {
	return newTestClusterWithOptions(t, n, fastOpts)
}

func newTestClusterWithOptions(t *testing.T, n int, optsFn func(raft.NodeID) raft.Options) *fault.Cluster {
	t.Helper()
	dir := t.TempDir()
	ids := make([]raft.NodeID, n)
	for i := 0; i < n; i++ {
		ids[i] = raft.NodeID(i + 1)
	}
	c, err := fault.NewCluster(dir, ids, optsFn)
	if err != nil {
		t.Fatalf("failed to create cluster: %v", err)
	}
	c.StartAll()
	t.Cleanup(c.Shutdown)
	return c
}

func TestLeaderElection(t *testing.T) {
	c := newTestCluster(t, 3)
	if _, ok := c.WaitForLeader(3 * time.Second); !ok {
		t.Fatal("no leader elected within timeout")
	}
}

func TestLogReplicationAndRead(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	txn, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	txn.Put("foo", []byte("bar"))
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for _, id := range c.AllIDs() {
		n := c.Node(id)
		for {
			if n.Node.CommitIndex() >= leader.Node.CommitIndex() {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d never caught up", id)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// The leader's own store must be consistent IMMEDIATELY: applyCommitted
	// sets lastApplied before delivering the proposal result, so Commit()
	// having returned proves the value is applied and visible here. Any miss
	// on the leader is a real correctness bug, not a timing artifact.
	leaderNow := leader.Node.StatusSnapshot()
	if leaderNow.Role == raft.Leader {
		val, found := leader.Engine.Store().Get("foo", leader.Clock.Now())
		if !found || string(val) != "bar" {
			t.Fatalf("LEADER %d: committed value not visible after Commit returned (found=%v val=%q) — real bug", leader.ID, found, val)
		}
	}

	// Followers apply asynchronously (applyLoop: signal + 20ms ticker), so a
	// follower whose commitIndex equals the leader's may lag lastApplied by
	// up to one tick. Poll the APPLIED state machine with a bounded deadline:
	// a follower that never converges still fails this test loudly, but the
	// read no longer races the commit→apply window (which produced ~8% false
	// failures at count=50).
	applyDeadline := time.Now().Add(2 * time.Second)
	for _, id := range c.AllIDs() {
		n := c.Node(id)
		for {
			val, found := n.Engine.Store().Get("foo", n.Clock.Now())
			if found && string(val) == "bar" {
				break
			}
			if time.Now().After(applyDeadline) {
				t.Fatalf("node %d: expected foo=bar applied within deadline, got found=%v val=%q (commitIndex=%d, lastApplied=%d)",
					id, found, val, n.Node.CommitIndex(), n.Node.StatusSnapshot().LastApplied)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func TestLogCompactionAndSnapshotTransfer(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}

	var laggingID raft.NodeID
	for _, id := range c.AllIDs() {
		if id != leader.ID {
			laggingID = id
			break
		}
	}
	if err := c.StopNode(laggingID); err != nil {
		t.Fatalf("stop node: %v", err)
	}

	ctx := context.Background()
	for i := 0; i < 200; i++ {
		txn, err := leader.Engine.Begin(ctx)
		if err != nil {
			t.Fatalf("begin %d: %v", i, err)
		}
		txn.Put(fmt.Sprintf("k%d", i), []byte(fmt.Sprintf("v%d", i)))
		if _, err := txn.Commit(ctx); err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
	}

	if err := leader.Node.TakeSnapshot(); err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	if err := c.RestartNode(laggingID); err != nil {
		t.Fatalf("restart node: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		n := c.Node(laggingID)
		val, found := n.Engine.Store().Get("k199", n.Clock.Now())
		if found && string(val) == "v199" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lagging node never received snapshot; found=%v val=%q", found, val)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
