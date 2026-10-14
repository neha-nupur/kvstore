package mvcc

import (
	"testing"

	"kvstore/internal/hlc"
)

// TestAppliedTxnsPrunedWhenHorizonAdvances proves the appliedTxns map does
// not grow without bound: entries older than the GC horizon must be pruned
// (every transaction that began after horizon cannot conflict with any
// state at-or-before horizon, so its record is dead weight).
func TestAppliedTxnsPrunedWhenHorizonAdvances(t *testing.T) {
	s := NewStore()
	// Commit five transactions; each BEGINS after the previous one commits
	// (begin 1000i+1, commit 1000i+2) so no first-committer-wins conflict fires.
	for i := 0; i < 5; i++ {
		out := s.ApplyCommit(CommitRequest{
			TxnID:    uint64(1000 + i),
			BeginTs:  hlc.Timestamp{Physical: int64(1000*i + 1), Logical: 0, NodeID: 1},
			CommitTs: hlc.Timestamp{Physical: int64(1000*i + 2), Logical: 0, NodeID: 1},
			Writes:   []WriteOp{{Key: "k", Value: []byte("v")}},
		})
		if !out.Committed {
			t.Fatalf("commit %d failed: %+v", i, out)
		}
	}
	if got := len(s.appliedTxns); got != 5 {
		t.Fatalf("appliedTxns size = %d, want 5", got)
	}

	// Advance the horizon past every commit: everything is prunable.
	collected := s.GC(hlc.Timestamp{Physical: 10_000, NodeID: 1})
	_ = collected
	if got := len(s.appliedTxns); got != 0 {
		t.Fatalf("appliedTxns size after GC past all commits = %d, want 0 (unbounded growth)", got)
	}
	// The value itself must survive GC (single version = live state).
	v, ok := s.Get("k", hlc.Timestamp{Physical: 20_000, NodeID: 1})
	if !ok || string(v) != "v" {
		t.Fatalf("live value lost by GC: %q %v", v, ok)
	}
}

// TestGCHorizonRoundingNeverDestroysOlderVersion is a fuzz-ish sweep over
// horizon values around the boundary: for every horizon tested, reading at
// the horizon must return exactly the version that was visible at horizon
// time before GC ran.
func TestGCHorizonRoundingNeverDestroysOlderVersion(t *testing.T) {
	s := NewStore()
	versions := []int64{100, 200, 300, 400, 500}
	for i, ts := range versions {
		out := s.ApplyCommit(CommitRequest{
			TxnID:    uint64(10 + i),
			BeginTs:  hlc.Timestamp{Physical: ts - 10, NodeID: 1},
			CommitTs: hlc.Timestamp{Physical: ts, NodeID: 1},
			Writes:   []WriteOp{{Key: "k", Value: []byte{byte('0' + i)}}},
		})
		if !out.Committed {
			t.Fatalf("seed commit at %d failed", ts)
		}
	}
	for _, horizon := range []int64{99, 100, 150, 200, 250, 300, 350, 400, 450, 500, 501} {
		// Pre-GC visible version at this horizon (Get >= horizon sees the
		// newest version at-or-before horizon).
		want, wantOK := visibleAt(s, "k", horizon)
		s.GC(hlc.Timestamp{Physical: horizon, NodeID: 1})
		got, gotOK := visibleAt(s, "k", horizon)
		if wantOK != gotOK || string(want) != string(got) {
			t.Fatalf("horizon %d: GC changed the snapshot (before %q/%v, after %q/%v)", horizon, want, wantOK, got, gotOK)
		}
	}
}

func visibleAt(s *Store, key string, physical int64) ([]byte, bool) {
	return s.Get(key, hlc.Timestamp{Physical: physical, NodeID: 1})
}
