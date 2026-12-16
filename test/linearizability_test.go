package test

// Linearizability testing (Part 2): a Porcupine-style checker over real
// multi-node cluster traffic. Clients issue concurrent single-key
// GET/PUT/DELETE operations through the fault harness while partitions
// churn; the recorded history is verified against a sequential register
// model. The single-key op surface is the right thing to check here: every
// server-side GET is a linearizable read-index read (Begin →
// LinearizableReadIndex → WaitApplied, see internal/storage/engine.go) and
// every PUT/DELETE goes through the raft log, so a violation would be a
// real protocol bug.
//
// The model deliberately treats values as an atomic register per key:
// PUT(k,v) writes, GET(k) returns the latest write or nil, DELETE(k)
// writes nil. Concurrent operations may linearize in any order — the
// checker's job is to prove SOME sequential order consistent with
// real-time ordering exists.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

// kvEvent is the model-level view of one operation: what a client asked
// and what the cluster answered.
type kvEvent struct {
	Op    string // "get" | "put" | "delete"
	Key   string
	Value string // for put; for get this is the returned value
	Found bool   // for get
}

// registerModel is porcupine.Model for a map of atomic registers. State is
// a copied map (Porcupine requires functional steps — no mutation).
type registerState struct {
	data map[string]string
}

// neverFoundKeys are keys the workers may read before any write; the
// initial model state has no entries, so a found=false is legal there.
func registerModel() porcupine.Model {
	initState := func() interface{} { return registerState{data: map[string]string{}} }

	step := func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
		in := input.(kvEvent)
		out := output.(kvEvent)
		cur := state.(registerState)
		switch in.Op {
		case "put":
			// A put is legal with any answer, but must install the value
			// (a retry/abort would surface as a client error, never here).
			next := map[string]string{}
			for k, v := range cur.data {
				next[k] = v
			}
			next[in.Key] = in.Value
			return true, registerState{data: next}
		case "delete":
			next := map[string]string{}
			for k, v := range cur.data {
				next[k] = v
			}
			delete(next, in.Key)
			return true, registerState{data: next}
		case "get":
			// Legal iff the reply matches the register content: found with
			// exactly the current value, or not found when absent.
			v, ok := cur.data[in.Key]
			if out.Found != ok || (ok && v != out.Value) {
				return false, cur
			}
			return true, cur
		default:
			return false, cur
		}
	}

	return porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			buckets := make(map[string][]porcupine.Operation)
			order := make([]string, 0)
			for _, op := range history {
				ev := op.Input.(kvEvent)
				if _, seen := buckets[ev.Key]; !seen {
					order = append(order, ev.Key)
				}
				buckets[ev.Key] = append(buckets[ev.Key], op)
			}
			out := make([][]porcupine.Operation, 0, len(order))
			for _, k := range order {
				out = append(out, buckets[k])
			}
			return out
		},
		PartitionEvent: porcupine.NoPartitionEvent,
		Init:           initState,
		Step:           step,
		Equal: func(a, b interface{}) bool {
			ma, mb := a.(registerState), b.(registerState)
			if len(ma.data) != len(mb.data) {
				return false
			}
			for k, v := range ma.data {
				if mb.data[k] != v {
					return false
				}
			}
			return true
		},
		DescribeOperation: func(input, output interface{}) string {
			in, out := input.(kvEvent), output.(kvEvent)
			switch in.Op {
			case "put":
				return fmt.Sprintf("put(%q, %q)", in.Key, in.Value)
			case "delete":
				return fmt.Sprintf("delete(%q)", in.Key)
			default:
				return fmt.Sprintf("get(%q) -> %q", in.Key, out.Value)
			}
		},
	}
}

func TestLinearizableKVOpsUnderPartitionChurn(t *testing.T) {
	c := newTestCluster(t, 5)
	if _, ok := c.WaitForLeader(3 * time.Second); !ok {
		t.Fatal("no leader elected")
	}

	const (
		clients  = 6
		opsPer   = 60
		keySpace = 12
	)
	stop := make(chan struct{})
	history := make([]porcupine.Operation, 0, clients*opsPer)
	var mu sync.Mutex
	var wg sync.WaitGroup
	totalOK := 0
	totalRetries := 0
	ambiguousPuts := 0
	skippedGets := 0

	for cid := 0; cid < clients; cid++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < opsPer; i++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("lin-%d", (cid+i)%keySpace)
				var in, out kvEvent
				start := time.Now()

				switch i % 3 {
				case 0, 1: // 2/3 puts
					// Retry only when the failed attempt is guaranteed NOT to
					// have committed (Begin failure, ErrNotLeader before append,
					// ErrProposalDropped overwritten before commit, ErrConflict,
					// or ErrFenced). Ambiguous commit errors such as
					// ErrProposalTimeout may have already replicated and
					// committed on a quorum before the caller timed out;
					// starting a second transaction with a new TxnID after an
					// intervening write would execute the write twice and
					// create a non-linearizable ABA history. Record ambiguous
					// puts as open/indeterminate operations (Return=MaxInt64)
					// instead of re-issuing them.
					val := fmt.Sprintf("c%d-%d", cid, i)
					committed := false
					ambiguous := false
					for !committed && !ambiguous {
						select {
						case <-stop:
							return
						default:
						}
						leader, ok := c.WaitForLeader(2 * time.Second)
						if !ok {
							continue
						}
						txn, err := leader.Engine.Begin(ctx)
						if err != nil {
							mu.Lock()
							totalRetries++
							mu.Unlock()
							continue
						}
						txn.Put(key, []byte(val))
						if _, err := txn.Commit(ctx); err != nil {
							txn.Rollback()
							if isDefinitelyUncommittedPutErr(err) {
								mu.Lock()
								totalRetries++
								mu.Unlock()
								continue
							}
							mu.Lock()
							ambiguousPuts++
							mu.Unlock()
							ambiguous = true
							break
						}
						committed = true
					}
					in, out = kvEvent{Op: "put", Key: key, Value: val}, kvEvent{Op: "put", Key: key}
					if ambiguous {
						call := start.UnixNano()
						mu.Lock()
						history = append(history, porcupine.Operation{
							ClientId: cid,
							Input:    in,
							Call:     call,
							Output:   out,
							Return:   math.MaxInt64,
						})
						mu.Unlock()
						continue
					}
				default: // 1/3 gets
					// GETs are read-only: an errored one had no effect and
					// may be omitted from the history safely.
					leader, ok := c.WaitForLeader(2 * time.Second)
					if !ok {
						continue
					}
					txn, err := leader.Engine.Begin(ctx)
					if err != nil {
						mu.Lock()
						skippedGets++
						mu.Unlock()
						continue
					}
					val, found := txn.Get(key)
					txn.Rollback()
					in = kvEvent{Op: "get", Key: key}
					out = kvEvent{Op: "get", Key: key, Value: string(val), Found: found}
				}

				call := start.UnixNano()
				ret := time.Now().UnixNano()
				// Porcupine v0.1.0 sorts call/return entries with unstable sort.Sort
				// on time only; on Windows, coarse wall-clock ticks can yield Call == Return
				// for fast reads, allowing returnEntry to sort before callEntry.
				if ret <= call {
					ret = call + 1
				}

				mu.Lock()
				history = append(history, porcupine.Operation{
					ClientId: cid,
					Input:    in,
					Call:     call,
					Output:   out,
					Return:   ret,
				})
				totalOK++
				mu.Unlock()
			}
		}(cid)
	}

	// Partition churn in the background: isolate one node at a time.
	wg.Add(1)
	go func() {
		defer wg.Done()
		ids := c.AllIDs()
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			victim := ids[i%len(ids)]
			rest := make([]raft.NodeID, 0, len(ids)-1)
			for _, id := range ids {
				if id != victim {
					rest = append(rest, id)
				}
			}
			c.Network().PartitionGroups([]raft.NodeID{victim}, rest)
			time.Sleep(500 * time.Millisecond)
			c.Network().HealAll()
			time.Sleep(700 * time.Millisecond)
			i++
		}
	}()

	// Give workers a bounded runtime, then stop the churn and workers.
	go func() {
		time.Sleep(10 * time.Second)
		close(stop)
	}()
	wg.Wait()

	mu.Lock()
	n := len(history)
	completed := totalOK
	retries, ambiguous, skipped := totalRetries, ambiguousPuts, skippedGets
	mu.Unlock()
	t.Logf("history: %d ops (%d completed, %d put retries, %d ambiguous puts, %d gets skipped)", n, completed, retries, ambiguous, skipped)

	if completed < 50 {
		t.Fatalf("too few completed ops (%d) to be meaningful", completed)
	}

	res := porcupine.CheckOperationsTimeout(registerModel(), history, 60*time.Second)
	if res != porcupine.Ok {
		t.Fatal("linearizability violation: history is NOT linearizable")
	}
}

// TestLinearizabilityCheckerDetectsStaleReads proves the checker has
// teeth: a history with a deliberately stale read (a GET returning a value
// a LATER-STARTING put has already overwritten, i.e. a real-time violation)
// must be rejected. Without this test, a broken model or checker that
// trivially accepts everything would pass the test above forever.
func TestLinearizabilityCheckerDetectsStaleReads(t *testing.T) {
	// t=1: put(k,v1) returns. t=2..3: get(k) starts at 4 — strictly after
	// the put's real-time interval — but returns v0 (stale). This is a
	// textbook linearizability violation and MUST fail the check.
	history := []porcupine.Operation{
		{
			ClientId: 0,
			Input:    kvEvent{Op: "put", Key: "k", Value: "v1"},
			Call:     10, Return: 20,
			Output: kvEvent{Op: "put", Key: "k"},
		},
		{
			ClientId: 1,
			Input:    kvEvent{Op: "get", Key: "k"},
			Call:     40, Return: 50,
			Output: kvEvent{Op: "get", Key: "k", Value: "v0", Found: false},
		},
	}
	if res := porcupine.CheckOperationsTimeout(registerModel(), history, 10*time.Second); res == porcupine.Ok {
		t.Fatal("checker accepted a stale read after a completed put — the model has no teeth")
	}

	// Sanity: the same history with the CORRECT read result must pass —
	// proving the rejection above comes from the model, not from some
	// structural quirk of the history encoding.
	history[1].Output = kvEvent{Op: "get", Key: "k", Value: "v1", Found: true}
	if res := porcupine.CheckOperationsTimeout(registerModel(), history, 10*time.Second); res != porcupine.Ok {
		t.Fatal("checker rejected a correct history — model is too strict")
	}
}

func isDefinitelyUncommittedPutErr(err error) bool {
	if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrProposalDropped) {
		return true
	}
	var conflict *storage.ErrConflict
	var fenced *storage.ErrFenced
	return errors.As(err, &conflict) || errors.As(err, &fenced)
}
