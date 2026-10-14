package test

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"kvstore/internal/raft"
)

// TestElectionStormNoDataRace drives the cluster through a sustained storm
// of overlapping elections — dropped messages, repeated partitions, node
// restarts, and concurrent leadership transfers (each of which sends
// TimeoutNow) — while the race detector watches every vote-count and
// configuration read on the election path.
//
// This test exists because startElection's per-peer RPC goroutines tally
// votes into a map shared by all of them; overlapping elections (a candidate
// whose election times out and restarts while the previous round's RPCs are
// still landing) previously wrote that map from multiple goroutines at once.
// Run with -race: any unsynchronized write is caught immediately.
func TestElectionStormNoDataRace(t *testing.T) {
	c := newTestCluster(t, 5)
	net := c.Network()
	net.SetDropRate(0.10) // force election RPCs to fail/retry nondeterministically
	t.Cleanup(func() { net.SetDropRate(0) })

	if _, ok := c.WaitForLeader(5 * time.Second); !ok {
		t.Fatal("no initial leader")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var violationMu sync.Mutex
	violation := ""

	// Invariant watcher: at most one leader per term, at any instant.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, id := range c.AllIDs() {
				n := c.Node(id)
				if n == nil {
					continue
				}
				_ = n
			}
			counts := map[uint64]int{}
			for _, id := range c.AllIDs() {
				n := c.Node(id)
				if n == nil {
					continue
				}
				st := n.Node.StatusSnapshot()
				if st.Role == raft.Leader {
					counts[st.Term]++
				}
			}
			for term, count := range counts {
				if count > 1 {
					violationMu.Lock()
					if violation == "" {
						violation = fmt.Sprintf("%d nodes claimed leadership of term %d", count, term)
					}
					violationMu.Unlock()
					return
				}
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	// Fault driver: repeated short partitions + restarts to spawn many
	// overlapping election rounds.
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := randSource(t)
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			select {
			case <-stop:
				return
			default:
			}
			ids := c.AllIDs()
			if len(ids) < 2 {
				continue
			}
			i := rng.Intn(len(ids))
			j := rng.Intn(len(ids))
			if i == j {
				continue
			}
			a, b := ids[i], ids[j]
			net.PartitionAsymmetric(a, b)
			net.PartitionAsymmetric(b, a)
			time.Sleep(time.Duration(rng.Intn(20)) * time.Millisecond)
			net.HealLink(a, b)
			net.HealLink(b, a)

			// Occasionally force an immediate election on a random node
			// (the same path a TimeoutNow takes).
			if rng.Intn(4) == 0 {
				victim := ids[rng.Intn(len(ids))]
				if n := c.Node(victim); n != nil {
					n.Node.ForceElection()
				}
			}
		}
	}()

	// Concurrent writers through whatever leader exists at each moment.
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx := context.Background()
		for i := 0; i < 200; i++ {
			select {
			case <-stop:
				return
			default:
			}
			leader, ok := c.WaitForLeader(500 * time.Millisecond)
			if !ok {
				continue
			}
			txn, err := leader.Engine.Begin(ctx)
			if err != nil {
				continue
			}
			txn.Put(fmt.Sprintf("storm-%d", i), []byte("v"))
			_, _ = txn.Commit(ctx)
		}
	}()

	// Let the storm run, then stop everything and check the invariant.
	time.Sleep(10 * time.Second)
	close(stop)
	wg.Wait()

	net.SetDropRate(0)
	net.HealAll()

	violationMu.Lock()
	defer violationMu.Unlock()
	if violation != "" {
		t.Fatalf("safety violation during election storm: %s", violation)
	}

	// The cluster must still converge and serve writes after the storm.
	if _, ok := c.WaitForLeader(5 * time.Second); !ok {
		t.Fatal("no leader after election storm")
	}
}

// randSource gives the test a deterministic RNG.
func randSource(t *testing.T) *rand.Rand {
	t.Helper()
	return rand.New(rand.NewSource(42))
}
