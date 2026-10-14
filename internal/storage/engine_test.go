package storage

import (
	"testing"
	"time"

	"kvstore/internal/hlc"
)

// TestAbandonedTxnDoesNotPinGCHorizonForever proves that a transaction
// whose Commit/Rollback is never called (client crash, dropped connection)
// cannot pin the GC horizon — and therefore MVCC version growth — forever.
// Before eviction existed, gcHorizon() returned the abandoned txn's beginTs
// indefinitely, so GC collected nothing on any key, ever.
func TestAbandonedTxnDoesNotPinGCHorizonForever(t *testing.T) {
	e := NewEngine(hlc.NewClock(1, 0))

	old := hlc.Timestamp{Physical: time.Now().Add(-2 * time.Hour).UnixNano(), NodeID: 1}
	e.mu.Lock()
	e.activeTxns[42] = old // simulate an abandoned transaction
	e.mu.Unlock()

	// Anything older than MaxTxnAge must be evicted; the fresh txn stays.
	if n := e.EvictAbandonedTxns(5 * time.Minute); n != 1 {
		t.Fatalf("evicted %d abandoned txns, want 1", n)
	}
	e.mu.Lock()
	_, stillTracked := e.activeTxns[42]
	e.mu.Unlock()
	if stillTracked {
		t.Fatal("abandoned txn still pins activeTxns after eviction")
	}

	// With the abandoned txn gone, the horizon advances to the clock's
	// current reading instead of being stuck two hours in the past.
	horizon := e.gcHorizon()
	if horizon.Compare(old) < 0 {
		t.Fatalf("GC horizon %v still pinned by the evicted txn", horizon)
	}
}

// TestFreshTxnSurvivesEviction proves the eviction window is age-based,
// not indiscriminate: a transaction younger than MaxTxnAge must remain
// registered so the GC horizon keeps protecting its snapshot.
func TestFreshTxnSurvivesEviction(t *testing.T) {
	e := NewEngine(hlc.NewClock(1, 0))

	fresh := e.clock.Now()
	e.mu.Lock()
	e.activeTxns[7] = fresh
	e.mu.Unlock()

	if n := e.EvictAbandonedTxns(5 * time.Minute); n != 0 {
		t.Fatalf("evicted %d live txns, want 0", n)
	}
	e.mu.Lock()
	_, tracked := e.activeTxns[7]
	e.mu.Unlock()
	if !tracked {
		t.Fatal("live txn was evicted; its snapshot is no longer GC-protected")
	}
	// Horizon is pinned AT the live txn's beginTs (not the clock now).
	if h := e.gcHorizon(); h.Compare(fresh) > 0 {
		t.Fatalf("horizon %v not pinned at live txn beginTs %v", h, fresh)
	}
}

// TestZeroMaxTxnAgeDisablesEviction documents the escape hatch: MaxTxnAge
// of 0 must evict nothing (used by tests and by operators who want the
// old never-evict behavior).
func TestZeroMaxTxnAgeDisablesEviction(t *testing.T) {
	e := NewEngine(hlc.NewClock(1, 0))
	old := hlc.Timestamp{Physical: time.Now().Add(-24 * time.Hour).UnixNano(), NodeID: 1}
	e.mu.Lock()
	e.activeTxns[9] = old
	e.mu.Unlock()
	if n := e.EvictAbandonedTxns(0); n != 0 {
		t.Fatalf("MaxTxnAge=0 evicted %d txns, want 0 (feature disabled)", n)
	}
}
