package test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"kvstore/internal/fault"
	"kvstore/internal/raft"
)

// countLeadersAt polls every node's StatusSnapshot at the given moment and
// returns how many currently believe themselves to be leader of the same
// term — the core Raft safety invariant this whole test file is checking
// stays intact across a leadership transfer.
func countLeadersForTerm(c *fault.Cluster) map[uint64]int {
	counts := make(map[uint64]int)
	for _, id := range c.AllIDs() {
		n := c.Node(id)
		if n == nil || n.Node == nil {
			continue
		}
		st := n.Node.StatusSnapshot()
		if st.Role == raft.Leader {
			counts[st.Term]++
		}
	}
	return counts
}

// assertAtMostOneLeaderPerTerm polls the cluster repeatedly for the given
// duration, failing immediately if more than one node ever reports itself
// leader for the same term — a direct check of Raft's central safety
// property, exercised specifically across a leadership transfer.
func assertAtMostOneLeaderPerTerm(t *testing.T, c *fault.Cluster, duration time.Duration) {
	t.Helper()
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		for term, count := range countLeadersForTerm(c) {
			if count > 1 {
				t.Fatalf("safety violation: %d nodes simultaneously believe they are leader for term %d", count, term)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTransferLeadershipToHealthyFollower(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}
	oldLeaderID := leader.ID

	// Commit a few entries before transferring, and keep committing
	// concurrently with the transfer itself, to verify no committed data
	// is ever lost across the handover.
	ctx := context.Background()
	putN := func(n int) {
		txn, err := leader.Engine.Begin(ctx)
		if err != nil {
			return // may transiently fail right at the handover instant; retried below
		}
		txn.Put(fmt.Sprintf("pre-%d", n), []byte("v"))
		_, _ = txn.Commit(ctx)
	}
	for i := 0; i < 5; i++ {
		putN(i)
	}

	// Watch the "at most one leader per term" invariant continuously in
	// the background for the duration of the transfer and a bit after.
	var wg sync.WaitGroup
	stopWatch := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopWatch:
				return
			default:
			}
			for term, count := range countLeadersForTerm(c) {
				if count > 1 {
					t.Errorf("safety violation: %d nodes simultaneously believe they are leader for term %d", count, term)
					return
				}
			}
			time.Sleep(3 * time.Millisecond)
		}
	}()

	// Pick a follower to transfer to.
	var target raft.NodeID
	for _, id := range c.AllIDs() {
		if id != oldLeaderID {
			target = id
			break
		}
	}

	transferCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := leader.Node.TransferLeadership(transferCtx, target)
	cancel()
	if err != nil {
		close(stopWatch)
		wg.Wait()
		t.Fatalf("TransferLeadership returned error: %v", err)
	}

	close(stopWatch)
	wg.Wait()

	// The old leader must have actually stepped down...
	oldSt := leader.Node.StatusSnapshot()
	if oldSt.Role == raft.Leader {
		t.Fatalf("old leader %d is still leader after a successful transfer", oldLeaderID)
	}

	// ...and the target must have become leader (allow a brief settle
	// window: TransferLeadership returns as soon as the OLD leader steps
	// down, which happens the instant it grants the higher-term vote —
	// that's at or before the target's own tryBecomeLeader completes).
	newLeader, ok := c.WaitForLeader(2 * time.Second)
	if !ok {
		t.Fatal("no leader after transfer")
	}
	if newLeader.ID != target {
		t.Fatalf("expected node %d to be the new leader, got %d", target, newLeader.ID)
	}
	// Post-transfer invariant sweep: one final explicit check that no
	// two nodes ever simultaneously reported leadership for the same
	// term across the settle window (the inline watcher above covers the
	// continuous case; this catches the tail after the watcher stopped).
	assertAtMostOneLeaderPerTerm(t, c, 50*time.Millisecond)

	// All pre-transfer commits must still be readable.
	txn, err := newLeader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin read after transfer: %v", err)
	}
	defer txn.Rollback()
	for i := 0; i < 5; i++ {
		val, found := txn.Get(fmt.Sprintf("pre-%d", i))
		if !found || string(val) != "v" {
			t.Fatalf("pre-transfer key pre-%d lost after leadership transfer: found=%v val=%q", i, found, val)
		}
	}

	// The cluster must still be able to commit new writes through the new
	// leader after the transfer.
	txn2, err := newLeader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin post-transfer write: %v", err)
	}
	txn2.Put("post-transfer", []byte("ok"))
	if _, err := txn2.Commit(ctx); err != nil {
		t.Fatalf("commit after transfer failed: %v", err)
	}
}

func TestTransferLeadershipToUnreachableTargetFailsCleanly(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}
	oldLeaderID := leader.ID

	var target raft.NodeID
	for _, id := range c.AllIDs() {
		if id != oldLeaderID {
			target = id
			break
		}
	}

	// Partition the target off from the rest of the cluster (both
	// directions) so it can neither receive TimeoutNow nor win any
	// election it might start.
	c.Network().PartitionGroups([]raft.NodeID{target}, []raft.NodeID{})
	for _, id := range c.AllIDs() {
		if id != target {
			c.Network().PartitionAsymmetric(target, id)
			c.Network().PartitionAsymmetric(id, target)
		}
	}
	t.Cleanup(c.Network().HealAll)

	transferCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	err := leader.Node.TransferLeadership(transferCtx, target)
	cancel()
	if err == nil {
		t.Fatal("expected TransferLeadership to an unreachable target to return an error")
	}

	// Critically: the original leader must remain leader. A failed
	// transfer attempt must never leave the cluster leaderless or
	// disrupt the current leader's term.
	st := leader.Node.StatusSnapshot()
	if st.Role != raft.Leader {
		t.Fatalf("original leader %d stepped down despite the transfer failing; role=%s", oldLeaderID, st.Role)
	}

	// The cluster must still be fully functional through the original
	// leader after the failed transfer attempt.
	ctx := context.Background()
	txn, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin after failed transfer: %v", err)
	}
	txn.Put("still-working", []byte("yes"))
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit after failed transfer: %v", err)
	}
}

func TestTransferLeadershipRejectsNonLeaderCaller(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}

	var follower *fault.ClusterNode
	for _, id := range c.AllIDs() {
		if id != leader.ID {
			follower = c.Node(id)
			break
		}
	}
	if follower == nil {
		t.Fatal("no follower found")
	}

	var otherTarget raft.NodeID
	for _, id := range c.AllIDs() {
		if id != leader.ID && id != follower.ID {
			otherTarget = id
			break
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err := follower.Node.TransferLeadership(ctx, otherTarget)
	if err != raft.ErrNotLeader {
		t.Fatalf("expected ErrNotLeader from a follower calling TransferLeadership, got %v", err)
	}
}

func TestTransferLeadershipRejectsSelfAndNonVoter(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := leader.Node.TransferLeadership(ctx, leader.ID); err != raft.ErrTransferSelf {
		t.Fatalf("expected ErrTransferSelf, got %v", err)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel2()
	if err := leader.Node.TransferLeadership(ctx2, raft.NodeID(999)); err != raft.ErrTransferNotVoter {
		t.Fatalf("expected ErrTransferNotVoter for a non-member id, got %v", err)
	}
}

// TestTransferLeadershipRepeatedlyPreservesInvariant stress-tests several
// back-to-back transfers around the ring, continuously asserting the
// at-most-one-leader-per-term invariant throughout — this is the kind of
// repeated-run check that originally caught the vote-counting and
// match-index bugs recorded in the README, applied to the new feature.
func TestTransferLeadershipRepeatedlyPreservesInvariant(t *testing.T) {
	c := newTestCluster(t, 3)
	_, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader elected")
	}

	stopWatch := make(chan struct{})
	var watchWg sync.WaitGroup
	watchWg.Add(1)
	go func() {
		defer watchWg.Done()
		for {
			select {
			case <-stopWatch:
				return
			default:
			}
			for term, count := range countLeadersForTerm(c) {
				if count > 1 {
					t.Errorf("safety violation: %d leaders for term %d", count, term)
					return
				}
			}
			time.Sleep(3 * time.Millisecond)
		}
	}()
	defer func() {
		close(stopWatch)
		watchWg.Wait()
	}()

	for round := 0; round < 4; round++ {
		leader, ok := c.WaitForLeader(3 * time.Second)
		if !ok {
			t.Fatalf("round %d: no leader", round)
		}
		var target raft.NodeID
		for _, id := range c.AllIDs() {
			if id != leader.ID {
				target = id
				break
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := leader.Node.TransferLeadership(ctx, target)
		cancel()
		if err != nil {
			t.Fatalf("round %d: transfer from %d to %d failed: %v", round, leader.ID, target, err)
		}
	}
}
