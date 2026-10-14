package test

// Soak/load test: sustained concurrent traffic, leadership transfers,
// crash/restarts, and partition churn for a sustained period with the race
// detector enabled. Run in CI nightly with a high -timeout:
//
//	go test ./test/ -run TestSoak -race -timeout 300s
//
// The default duration is 60s; SOAK_SECS=180 go test ... extends it.

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"kvstore/internal/raft"
)

func TestSoakConcurrentEverything(t *testing.T) {
	dur := 60 * time.Second
	if testing.Short() {
		dur = 10 * time.Second // -short keeps a smoke version for dev loops
	}
	if v := os.Getenv("SOAK_SECS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			dur = time.Duration(n) * time.Second
		}
	}
	t.Logf("soak duration: %s", dur)

	c := newTestCluster(t, 5)
	if _, ok := c.WaitForLeader(3 * time.Second); !ok {
		t.Fatal("no leader elected")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	errs := 0
	writes := 0
	seqWrites := 0

	fail := func(format string, args ...any) {
		mu.Lock()
		errs++
		mu.Unlock()
		t.Logf("worker error: "+format, args...)
	}

	allIDs := c.AllIDs()

	// Three sustained concurrent writers with retry-on-churn.
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				leader, ok := c.WaitForLeader(2 * time.Second)
				if !ok {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				key := fmt.Sprintf("soak-w%d-%d", w, rng.Intn(50))
				txn, err := leader.Engine.Begin(ctx)
				if err != nil {
					cancel()
					continue
				}
				txn.Put(key, []byte(fmt.Sprintf("v-%d", time.Now().UnixNano())))
				if _, err := txn.Commit(ctx); err == nil {
					mu.Lock()
					writes++
					mu.Unlock()
				}
				cancel()
			}
		}(w)
	}

	// Sequential writer: every successful write must remain readable —
	// the lost-write check. Verification runs before the worker exits.
	wg.Add(1)
	go func() {
		defer wg.Done()
		seq := 0
		for {
			select {
			case <-stop:
				goto verify
			default:
			}
			leader, ok := c.WaitForLeader(2 * time.Second)
			if !ok {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			txn, err := leader.Engine.Begin(ctx)
			if err == nil {
				txn.Put(fmt.Sprintf("soak-seq-%d", seq), []byte(fmt.Sprintf("%d", seq)))
				if _, err := txn.Commit(ctx); err == nil {
					mu.Lock()
					seq++
					writes++
					seqWrites = seq
					mu.Unlock()
				}
			}
			cancel()
		}
	verify:
		mu.Lock()
		finalSeq := seqWrites
		mu.Unlock()
		lost := 0
		for i := 0; i < finalSeq; i++ {
			leader, ok := c.WaitForLeader(2 * time.Second)
			if !ok {
				lost++
				continue
			}
			_, found := leader.Engine.Store().Get(fmt.Sprintf("soak-seq-%d", i), leader.Clock.Now())
			if !found {
				lost++
			}
		}
		mu.Lock()
		t.Logf("sequential writer: %d writes, %d lost", finalSeq, lost)
		if lost > 0 {
			errs++
		}
		mu.Unlock()
	}()

	// Reader: local snapshot reads, must never error.
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewSource(99))
		for {
			select {
			case <-stop:
				return
			default:
			}
			node := c.Node(allIDs[rng.Intn(len(allIDs))])
			if node == nil {
				continue
			}
			_, _ = node.Engine.Store().Get(fmt.Sprintf("soak-w%d", rng.Intn(3)), node.Clock.Now())
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// Leadership transfers every ~2s.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			leader, ok := c.WaitForLeader(2 * time.Second)
			if !ok {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			var target raft.NodeID
			for _, id := range allIDs {
				if id != leader.ID {
					target = id
					break
				}
			}
			tctx, tcancel := context.WithTimeout(context.Background(), 3*time.Second)
			err := leader.Node.TransferLeadership(tctx, target)
			tcancel()
			if err != nil {
				t.Logf("transfer to %d failed (acceptable during churn): %v", target, err)
			}
			time.Sleep(2 * time.Second)
		}
	}()

	// Crash/restart a minority node every ~6s.
	wg.Add(1)
	go func() {
		defer wg.Done()
		victim := allIDs[len(allIDs)-1] // node 5 of 5: quorum is 3, safe to kill
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := c.StopNode(victim); err != nil {
				fail("stop node %d: %v", victim, err)
			}
			time.Sleep(3 * time.Second)
			if err := c.RestartNode(victim); err != nil {
				fail("restart node %d: %v", victim, err)
			}
			time.Sleep(3 * time.Second)
		}
	}()

	// Partition churn: isolate one node, heal it.
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewSource(7))
		for {
			select {
			case <-stop:
				return
			default:
			}
			victim := allIDs[rng.Intn(len(allIDs))]
			// Isolate the victim from the rest (asymmetric cuts both ways via
			// PartitionGroups' two-sided partition) and heal after a pause.
			rest := make([]raft.NodeID, 0, len(allIDs)-1)
			for _, id := range allIDs {
				if id != victim {
					rest = append(rest, id)
				}
			}
			c.Network().PartitionGroups([]raft.NodeID{victim}, rest)
			time.Sleep(1500 * time.Millisecond)
			c.Network().HealAll()
			time.Sleep(1500 * time.Millisecond)
		}
	}()

	// Wait out the soak, then stop the workers and check invariants.
	time.Sleep(dur)
	close(stop)
	wg.Wait()

	if _, ok := c.WaitForLeader(3 * time.Second); !ok {
		t.Fatal("no leader after soak")
	}
	mu.Lock()
	totalWrites, totalErrs := writes, errs
	mu.Unlock()
	t.Logf("soak complete: writes=%d worker_errors=%d", totalWrites, totalErrs)
	if totalErrs > 0 {
		t.Fatalf("%d worker errors / lost writes during soak", totalErrs)
	}
	if totalWrites < 10 {
		t.Fatalf("suspiciously few writes (%d) — load generation broken", totalWrites)
	}
}
