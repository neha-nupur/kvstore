package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"kvstore/internal/raft"
)

func TestFullNetworkPartitionNoSplitBrain(t *testing.T) {
	c := newTestCluster(t, 5)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no initial leader")
	}

	ids := c.AllIDs()
	minority := []raft.NodeID{leader.ID}
	var majority []raft.NodeID
	for _, id := range ids {
		if id != leader.ID {
			if len(minority) < 2 {
				minority = append(minority, id)
			} else {
				majority = append(majority, id)
			}
		}
	}

	c.Network().PartitionGroups(minority, majority)

	time.Sleep(1500 * time.Millisecond)

	oldLeaderStatus := leader.Node.StatusSnapshot()
	if oldLeaderStatus.Role == raft.Leader {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		txn, err := leader.Engine.Begin(ctx)
		if err == nil {
			txn.Put("x", []byte("y"))
			if _, err := txn.Commit(ctx); err == nil {
				t.Fatal("minority-side leader must not be able to commit writes")
			}
		}
	}

	var newLeaders []raft.NodeID
	for _, id := range majority {
		n := c.Node(id)
		if n.Node.IsLeader() {
			newLeaders = append(newLeaders, id)
		}
	}
	if len(newLeaders) != 1 {
		t.Fatalf("expected exactly one leader in majority partition, got %v", newLeaders)
	}

	c.Network().HealAll()

	if _, ok := c.WaitForLeader(3 * time.Second); !ok {
		t.Fatal("cluster did not re-converge after healing")
	}

	time.Sleep(500 * time.Millisecond)
	terms := map[uint64]int{}
	for _, id := range ids {
		st := c.Node(id).Node.StatusSnapshot()
		if st.Role == raft.Leader {
			terms[st.Term]++
		}
	}
	for term, count := range terms {
		if count > 1 {
			t.Fatalf("SAFETY VIOLATION: term %d has %d leaders after heal", term, count)
		}
	}
}

func TestAsymmetricPartition(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}

	var other raft.NodeID
	for _, id := range c.AllIDs() {
		if id != leader.ID {
			other = id
			break
		}
	}

	c.Network().PartitionAsymmetric(other, leader.ID)

	time.Sleep(1500 * time.Millisecond)

	if _, ok := c.WaitForLeader(2 * time.Second); !ok {
		t.Fatal("cluster lost leadership entirely under asymmetric partition")
	}

	c.Network().HealAll()
	time.Sleep(500 * time.Millisecond)
}

func TestMessageDelayAndDropDoesNotCorruptLog(t *testing.T) {
	c := newTestCluster(t, 5)
	c.Network().SetDelay(5*time.Millisecond, 40*time.Millisecond)
	c.Network().SetDropRate(0.15)

	if _, ok := c.WaitForLeader(5 * time.Second); !ok {
		t.Fatal("no leader under lossy network")
	}

	ctx := context.Background()
	written := map[string]string{}
	for i := 0; i < 60; i++ {
		leader, ok := c.WaitForLeader(3 * time.Second)
		if !ok {
			t.Fatalf("lost leader mid-run at iteration %d", i)
		}
		key := fmt.Sprintf("dk%d", i)
		val := fmt.Sprintf("dv%d", i)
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

	c.Network().SetDropRate(0)
	c.Network().SetDelay(0, 0)

	deadline := time.Now().Add(5 * time.Second)
	for {
		allCaughtUp := true
		l, _ := c.WaitForLeader(2 * time.Second)
		if l == nil {
			allCaughtUp = false
		} else {
			for _, id := range c.AllIDs() {
				n := c.Node(id)
				if n.Node.CommitIndex() < l.Node.CommitIndex() {
					allCaughtUp = false
				}
			}
		}
		if allCaughtUp {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cluster never converged after healing lossy network")
		}
		time.Sleep(50 * time.Millisecond)
	}

	for _, id := range c.AllIDs() {
		n := c.Node(id)
		for key, want := range written {
			got, found := n.Engine.Store().Get(key, n.Clock.Now())
			if !found || string(got) != want {
				t.Fatalf("node %d: key %s expected %q, got found=%v val=%q", id, key, want, found, got)
			}
		}
	}
}
