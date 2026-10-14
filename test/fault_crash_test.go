package test

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestCrashAndRestartPreservesCommittedWrites(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}

	ctx := context.Background()
	for i := 0; i < 30; i++ {
		l, ok := c.WaitForLeader(2 * time.Second)
		if !ok {
			t.Fatalf("lost leader at iteration %d", i)
		}
		leader = l
		txn, err := leader.Engine.Begin(ctx)
		if err != nil {
			t.Fatalf("begin %d: %v", i, err)
		}
		txn.Put(fmt.Sprintf("crash-k%d", i), []byte(fmt.Sprintf("crash-v%d", i)))
		if _, err := txn.Commit(ctx); err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
	}

	preCrashCommit := leader.Node.CommitIndex()

	for _, id := range c.AllIDs() {
		if err := c.StopNode(id); err != nil {
			t.Fatalf("stop node %d: %v", id, err)
		}
	}
	for _, id := range c.AllIDs() {
		if err := c.RestartNode(id); err != nil {
			t.Fatalf("restart node %d: %v", id, err)
		}
	}

	if _, ok := c.WaitForLeader(5 * time.Second); !ok {
		t.Fatal("cluster failed to re-elect a leader after full restart")
	}

	deadline := time.Now().Add(5 * time.Second)
	for _, id := range c.AllIDs() {
		n := c.Node(id)
		for {
			st := n.Node.StatusSnapshot()
			if st.LastApplied >= preCrashCommit {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d never caught up post-restart (lastApplied=%d want>=%d)", id, st.LastApplied, preCrashCommit)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	for _, id := range c.AllIDs() {
		n := c.Node(id)
		for i := 0; i < 30; i++ {
			key := fmt.Sprintf("crash-k%d", i)
			want := fmt.Sprintf("crash-v%d", i)
			got, found := n.Engine.Store().Get(key, n.Clock.Now())
			if !found || string(got) != want {
				t.Fatalf("DATA LOSS after crash+restart: node %d key %s expected %q got found=%v val=%q", id, key, want, found, got)
			}
		}
	}
}

func TestRollingSingleNodeCrashesUnderLoad(t *testing.T) {
	c := newTestCluster(t, 5)
	ctx := context.Background()
	written := map[string]string{}

	for round := 0; round < 4; round++ {
		leader, ok := c.WaitForLeader(3 * time.Second)
		if !ok {
			t.Fatalf("round %d: no leader", round)
		}
		for i := 0; i < 10; i++ {
			key := fmt.Sprintf("r%d-k%d", round, i)
			val := fmt.Sprintf("r%d-v%d", round, i)
			txn, err := leader.Engine.Begin(ctx)
			if err != nil {
				continue
			}
			txn.Put(key, []byte(val))
			if _, err := txn.Commit(ctx); err != nil {
				continue
			}
			written[key] = val
		}

		victim := leader.ID
		if err := c.StopNode(victim); err != nil {
			t.Fatalf("round %d: stop %d: %v", round, victim, err)
		}
		time.Sleep(300 * time.Millisecond)
		if err := c.RestartNode(victim); err != nil {
			t.Fatalf("round %d: restart %d: %v", round, victim, err)
		}
	}

	finalLeader, ok := c.WaitForLeader(5 * time.Second)
	if !ok {
		t.Fatal("no final leader after rolling crashes")
	}

	deadline := time.Now().Add(5 * time.Second)
	for _, id := range c.AllIDs() {
		n := c.Node(id)
		for {
			target := finalLeader.Node.StatusSnapshot().CommitIndex
			applied := n.Node.StatusSnapshot().LastApplied
			if applied >= target && target > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d never caught up (applied=%d target=%d)", id, applied, target)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	for _, id := range c.AllIDs() {
		n := c.Node(id)
		for key, want := range written {
			got, found := n.Engine.Store().Get(key, n.Clock.Now())
			if !found || string(got) != want {
				t.Fatalf("DATA LOSS: node %d key %s expected %q got found=%v val=%q", id, key, want, found, got)
			}
		}
	}
}

func TestHLCPreservesCausalOrderUnderClockSkew(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}

	var followerID = leader.ID
	for _, id := range c.AllIDs() {
		if id != leader.ID {
			followerID = id
			break
		}
	}
	followerNode := c.Node(followerID)

	followerNode.Clock.InjectSkew(int64(10 * time.Second))

	ctx := context.Background()
	txn1, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin1: %v", err)
	}
	txn1.Put("causal", []byte("first"))
	ts1, err := txn1.Commit(ctx)
	if err != nil {
		t.Fatalf("commit1: %v", err)
	}

	remote := followerNode.Clock.Now()
	updated, err := leader.Clock.Update(remote)
	if err != nil {
		t.Fatalf("hlc update: %v", err)
	}
	if !ts1.Less(updated) {
		t.Fatalf("HLC causality violated: commit ts %v should be less than post-update ts %v", ts1, updated)
	}

	txn2, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin2: %v", err)
	}
	txn2.Put("causal", []byte("second"))
	ts2, err := txn2.Commit(ctx)
	if err != nil {
		t.Fatalf("commit2: %v", err)
	}

	if !ts1.Less(ts2) {
		t.Fatalf("causal order violated: ts1=%v should precede ts2=%v", ts1, ts2)
	}
}
