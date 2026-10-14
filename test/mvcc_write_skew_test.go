package test

import (
	"context"
	"testing"
	"time"

	"kvstore/internal/storage"
)

// TestWriteSkewRejectedByReadSetValidation proves the engine prevents
// write skew: two concurrent transactions each read BOTH balance keys and
// each writes ONE of them, preserving "x >= 0 && y >= 0" individually while
// breaking the invariant "x + y >= 0". Under plain snapshot isolation
// (write-write conflict checking only) BOTH txns commit and the invariant
// is violated. With read-set validation at commit time (first-committer-
// wins on reads), the second committer must be aborted because a key it
// read (x, resp. y) has a newer committed version than its beginTs.
//
// Scenario (classic doctors-on-call):
//
//	seed: x=10, y=10  (invariant: x+y >= 0 holds)
//	txnA: read x=10, read y=10 -> write x = 10-20 = -10
//	txnB: read x=10, read y=10 -> write y = 10-20 = -10
//	SI only:    both commit -> x+y = -20 (INVARIANT VIOLATED = write skew)
//	read-set:   exactly one commits; the other aborts with ErrConflict.
func TestWriteSkewRejectedByReadSetValidation(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}
	ctx := context.Background()

	seed, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	seed.Put("x", []byte("10"))
	seed.Put("y", []byte("10"))
	if _, err := seed.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}

	// Both transactions BEGIN before either COMMITS (this ordering is what
	// makes it a skew anomaly rather than a plain write-write conflict).
	txnA, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin A: %v", err)
	}
	txnB, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin B: %v", err)
	}

	ax, _ := txnA.Get("x")
	ay, _ := txnA.Get("y")
	bx, _ := txnB.Get("x")
	by, _ := txnB.Get("y")
	if string(ax) != "10" || string(ay) != "10" || string(bx) != "10" || string(by) != "10" {
		t.Fatalf("expected both txns to read x=y=10, got A(x=%q,y=%q) B(x=%q,y=%q)", ax, ay, bx, by)
	}

	txnA.Put("x", []byte("-10")) // reads y, writes x
	txnB.Put("y", []byte("-10")) // reads x, writes y

	_, errA := txnA.Commit(ctx)
	if errA != nil {
		t.Fatalf("txnA commit should succeed (no concurrent writer on x): %v", errA)
	}
	_, errB := txnB.Commit(ctx)

	// THE ASSERTION: txnB read "x", and x changed after txnB began (txnA's
	// commit). Without read-set validation this commit succeeds and the
	// store ends at x=-10, y=-10 — the write-skew anomaly.
	if errB == nil {
		vx, _ := leader.Engine.Store().Get("x", leader.Clock.Now())
		vy, _ := leader.Engine.Store().Get("y", leader.Clock.Now())
		t.Fatalf("write skew committed: x=%q y=%q (sum invariant x+y>=0 violated; second txn must abort because its read of x is stale)", vx, vy)
	}
	var conflict *storage.ErrConflict
	if !isConflictErr(errB, &conflict) {
		t.Fatalf("expected ErrConflict for stale read, got %v", errB)
	}

	// The invariant holds on the committed state.
	vx, _ := leader.Engine.Store().Get("x", leader.Clock.Now())
	vy, _ := leader.Engine.Store().Get("y", leader.Clock.Now())
	if string(vx) != "-10" || string(vy) != "10" {
		t.Fatalf("expected committed state x=-10 y=10 (A committed, B aborted), got x=%q y=%q", vx, vy)
	}
}

func isConflictErr(err error, target **storage.ErrConflict) bool {
	if err == nil {
		return false
	}
	for e := err; e != nil; {
		if c, ok := e.(*storage.ErrConflict); ok {
			*target = c
			return true
		}
		u, ok := e.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		e = u.Unwrap()
	}
	return false
}
