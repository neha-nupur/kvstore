package test

import (
	"context"
	"errors"
	"testing"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/storage"
)

func TestSnapshotIsolationWriteConflictFirstCommitterWins(t *testing.T) {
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
	seed.Put("balance", []byte("100"))
	if _, err := seed.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}

	txnA, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin A: %v", err)
	}
	txnB, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin B: %v", err)
	}

	valA, _ := txnA.Get("balance")
	valB, _ := txnB.Get("balance")
	if string(valA) != "100" || string(valB) != "100" {
		t.Fatalf("expected both txns to see balance=100, got A=%q B=%q", valA, valB)
	}

	txnA.Put("balance", []byte("200"))
	if _, err := txnA.Commit(ctx); err != nil {
		t.Fatalf("txn A should commit successfully: %v", err)
	}

	txnB.Put("balance", []byte("300"))
	_, err = txnB.Commit(ctx)
	if err == nil {
		t.Fatal("txn B should have been rejected due to write-write conflict")
	}
	var conflict *storage.ErrConflict
	if !errors.As(err, &conflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}

	final, found := leader.Engine.Store().Get("balance", leader.Clock.Now())
	if !found || string(final) != "200" {
		t.Fatalf("expected final balance=200 (first committer wins), got found=%v val=%q", found, final)
	}
}

func TestNonOverlappingWritesNeverConflict(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}
	ctx := context.Background()

	txnA, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin A: %v", err)
	}
	txnB, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin B: %v", err)
	}

	txnA.Put("keyA", []byte("valA"))
	txnB.Put("keyB", []byte("valB"))

	if _, err := txnA.Commit(ctx); err != nil {
		t.Fatalf("txn A commit: %v", err)
	}
	if _, err := txnB.Commit(ctx); err != nil {
		t.Fatalf("txn B commit should succeed (disjoint keys): %v", err)
	}

	valA, found := leader.Engine.Store().Get("keyA", leader.Clock.Now())
	if !found || string(valA) != "valA" {
		t.Fatalf("keyA missing or wrong: found=%v val=%q", found, valA)
	}
	valB, found := leader.Engine.Store().Get("keyB", leader.Clock.Now())
	if !found || string(valB) != "valB" {
		t.Fatalf("keyB missing or wrong: found=%v val=%q", found, valB)
	}
}

func TestGCPreservesVisibleVersionsForActiveReaders(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}
	ctx := context.Background()

	txn0, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	txn0.Put("gc-key", []byte("v0"))
	if _, err := txn0.Commit(ctx); err != nil {
		t.Fatalf("commit v0: %v", err)
	}

	reader, err := leader.Engine.Begin(ctx)
	if err != nil {
		t.Fatalf("begin reader: %v", err)
	}
	readerSnapshotVal, found := reader.Get("gc-key")
	if !found || string(readerSnapshotVal) != "v0" {
		t.Fatalf("reader snapshot should see v0, got found=%v val=%q", found, readerSnapshotVal)
	}

	for i := 1; i <= 5; i++ {
		txn, err := leader.Engine.Begin(ctx)
		if err != nil {
			t.Fatalf("begin update %d: %v", i, err)
		}
		txn.Put("gc-key", []byte{'v', byte('0' + i)})
		if _, err := txn.Commit(ctx); err != nil {
			t.Fatalf("commit update %d: %v", i, err)
		}
	}

	leader.Engine.StartBackgroundGC(20 * time.Millisecond)
	t.Cleanup(leader.Engine.StopBackgroundGC)
	time.Sleep(150 * time.Millisecond)

	readerSnapshotVal2, found := reader.Get("gc-key")
	if !found || string(readerSnapshotVal2) != "v0" {
		t.Fatalf("active reader snapshot should still see v0 after GC (protected by active txn horizon), got found=%v val=%q", found, readerSnapshotVal2)
	}
	reader.Rollback()
	leader.Engine.StopBackgroundGC()

	time.Sleep(150 * time.Millisecond)
	leader.Engine.Store().GC(leader.Clock.Now())

	latest, found := leader.Engine.Store().Get("gc-key", leader.Clock.Now())
	if !found || string(latest) != "v5" {
		t.Fatalf("expected latest value v5, got found=%v val=%q", found, latest)
	}
}

func TestMVCCScanLatestPrefixAndDeletion(t *testing.T) {
	s := mvcc.NewStore()
	ts := func(p int64) hlc.Timestamp { return hlc.Timestamp{Physical: p, Logical: 0, NodeID: 1} }

	s.ApplyCommit(mvcc.CommitRequest{
		TxnID: 1, BeginTs: ts(0), CommitTs: ts(1),
		Writes: []mvcc.WriteOp{{Key: "user:1", Value: []byte("alice")}, {Key: "user:2", Value: []byte("bob")}, {Key: "order:1", Value: []byte("x")}},
	})
	s.ApplyCommit(mvcc.CommitRequest{
		TxnID: 2, BeginTs: ts(1), CommitTs: ts(2),
		Writes: []mvcc.WriteOp{{Key: "user:2", Delete: true}},
	})

	got := s.ScanLatest("user:", 10)
	if len(got) != 1 || got[0].Key != "user:1" || string(got[0].Value) != "alice" {
		t.Fatalf("unexpected scan result: %+v", got)
	}

	all := s.ScanLatest("", 10)
	if len(all) != 2 {
		t.Fatalf("expected 2 live keys total, got %d: %+v", len(all), all)
	}

	limited := s.ScanLatest("", 1)
	if len(limited) != 1 {
		t.Fatalf("expected limit to be respected, got %d", len(limited))
	}
}
