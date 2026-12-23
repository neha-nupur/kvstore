package mvcc

import (
	"errors"
	"testing"
	"time"

	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
)

func TestStoreExplorerHistoryTTLAndVisibility(t *testing.T) {
	s := NewStore()
	t1 := hlc.Timestamp{Physical: 1_000_000_000, Logical: 0, NodeID: 1}
	t2 := hlc.Timestamp{Physical: 2_000_000_000, Logical: 0, NodeID: 1}
	t3 := hlc.Timestamp{Physical: 3_000_000_000, Logical: 0, NodeID: 1}
	t4 := hlc.Timestamp{Physical: 4_000_000_000, Logical: 0, NodeID: 1}

	s.ApplyCommit(CommitRequest{
		TxnID: 1, BeginTs: t1, CommitTs: t1,
		Writes: []WriteOp{{Key: "alpha", Value: []byte("v1")}},
	})
	s.ApplyCommit(CommitRequest{
		TxnID: 2, BeginTs: t2, CommitTs: t2,
		Writes: []WriteOp{{Key: "alpha", Value: []byte(`{"n":2}`), ExpiresAtNs: t3.Physical + 500_000_000}},
	})
	// Prepared-but-undecided 2PC intent must NEVER appear as visible value or version.
	if ok, _ := s.PrepareTxn(99, t4, []WriteOp{{Key: "alpha", Value: []byte("UNCOMMITTED")}}); !ok {
		t.Fatalf("PrepareTxn failed unexpectedly")
	}

	// Active TTL check
	insp := s.InspectKey(InspectKeyOptions{
		Key:            "alpha",
		NowNs:          t3.Physical,
		IncludeHistory: true,
		IncludeValue:   true,
		IncludeFull:    true,
	})
	if !insp.Exists || insp.Status != explorer.StatusPresent || insp.TTL.State != explorer.TTLActive {
		t.Fatalf("unexpected active key inspection: %+v", insp)
	}
	if !insp.HasPendingIntent || len(insp.Versions) != 2 {
		t.Fatalf("expected pending intent flag + 2 committed versions (never uncommitted), got %+v", insp)
	}
	if insp.Value.Encoding != explorer.EncodingJSON || insp.Value.Text != `{"n":2}` {
		t.Fatalf("unexpected value rendering: %+v", insp.Value)
	}

	// Boundary expired check (invisible to Get, visible as expired_pending_cleanup in Explorer)
	expNs := t3.Physical + 500_000_000
	if _, found := s.Get("alpha", hlc.Timestamp{Physical: expNs, NodeID: 1}); found {
		t.Fatalf("expected expired key to be invisible to Get")
	}
	expInsp := s.InspectKey(InspectKeyOptions{
		Key:          "alpha",
		NowNs:        expNs,
		IncludeValue: true,
	})
	if expInsp.Exists || expInsp.Status != explorer.StatusExpired || !expInsp.TTL.ExpiredPendingCleanup {
		t.Fatalf("expected expired pending cleanup state, got %+v", expInsp)
	}

	// Historical compare between t1 and t2
	cmp, err := s.CompareKeyVersions("alpha", t1, t2, 1024, t3.Physical)
	if err != nil {
		t.Fatalf("CompareKeyVersions failed: %v", err)
	}
	if cmp.IdenticalBytes || cmp.SameTTL {
		t.Fatalf("expected differing bytes and TTL between v1 and v2: %+v", cmp)
	}

	// GC collects shadowed t1 and marks historyMayBeCompacted=true
	if collected := s.GC(t2); collected != 1 {
		t.Fatalf("expected 1 collected version, got %d", collected)
	}
	afterGC := s.InspectKey(InspectKeyOptions{Key: "alpha", NowNs: t2.Physical, IncludeHistory: true})
	if !afterGC.HistoryMayBeCompacted || afterGC.GCCollectedTotal != 1 || len(afterGC.Versions) != 1 {
		t.Fatalf("expected compacted history warning after GC, got %+v", afterGC)
	}

	// Tombstone vs missing distinction
	s.AbortPrepared(99)
	s.ApplyCommit(CommitRequest{
		TxnID: 3, BeginTs: t4, CommitTs: t4,
		Writes: []WriteOp{{Key: "alpha", Delete: true}},
	})
	tomb := s.InspectKey(InspectKeyOptions{Key: "alpha", NowNs: t4.Physical})
	if tomb.Exists || tomb.Status != explorer.StatusTombstone || tomb.TTL.State != explorer.TTLTombstone {
		t.Fatalf("expected tombstone state, got %+v", tomb)
	}
	miss := s.InspectKey(InspectKeyOptions{Key: "does-not-exist", NowNs: t4.Physical})
	if miss.Exists || miss.Status != explorer.StatusMissing {
		t.Fatalf("expected missing state, got %+v", miss)
	}

	if _, err := s.CompareKeyVersions("alpha", t1, t4, 1024, t4.Physical); !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("expected ErrVersionNotFound for GC'd version compare, got %v", err)
	}
}

func TestStoreQueryKeysPaginationAndBounds(t *testing.T) {
	s := NewStore()
	base := time.Now().UnixNano()
	for i := 0; i < 6; i++ {
		key := []string{"k/01", "k/02", "k/03", "k/04", "k/05", "z/01"}[i]
		ts := hlc.Timestamp{Physical: base + int64(i)*1000, NodeID: 1}
		s.ApplyCommit(CommitRequest{
			TxnID: uint64(i + 1), BeginTs: ts, CommitTs: ts,
			Writes: []WriteOp{{Key: key, Value: []byte("val-" + key)}},
		})
	}
	// Inclusive start, exclusive end [k/02, k/05)
	page1 := s.QueryKeys(KeyQueryOptions{
		Prefix:       "k/",
		StartKey:     "k/02",
		EndKey:       "k/05",
		IncludeStart: true,
		IncludeEnd:   false,
		Limit:        2,
		NowNs:        base + 10_000_000,
	})
	if page1.Returned != 2 || !page1.HasMore || page1.Items[0].Key != "k/02" || page1.Items[1].Key != "k/03" {
		t.Fatalf("unexpected page1: %+v", page1)
	}
	page2 := s.QueryKeys(KeyQueryOptions{
		Prefix:       "k/",
		StartKey:     "k/02",
		EndKey:       "k/05",
		IncludeStart: true,
		IncludeEnd:   false,
		AfterKey:     page1.Items[len(page1.Items)-1].Key,
		Limit:        2,
		NowNs:        base + 10_000_000,
	})
	if page2.Returned != 1 || page2.HasMore || page2.Items[0].Key != "k/04" {
		t.Fatalf("unexpected page2: %+v", page2)
	}
}
