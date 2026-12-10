package storage

import (
	"fmt"
	"sync"
	"testing"

	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
)

func newFrozenEngine(nodeID uint64, fixedPhysical int64) (*Engine, *hlc.Clock) {
	clk := hlc.NewClock(nodeID, 0)
	clk.SetPhysicalClock(func() int64 { return fixedPhysical })
	return NewEngine(clk), clk
}

func TestApplyCommittedTimestampAdvancesHLC(t *testing.T) {
	// Local node has ID=1 and frozen physical clock at 1000.
	// Remote leader (ID=5) committed at physical=1000, logical=3, node=5 (or even physical=2000).
	eng, clk := newFrozenEngine(1, 1000)

	remoteTs := hlc.Timestamp{Physical: 1000, Logical: 3, NodeID: 5}
	data, err := gobEncode(raftEntry{
		Kind: opCommit,
		Commit: mvcc.CommitRequest{
			TxnID:    101,
			BeginTs:  hlc.Timestamp{Physical: 900, Logical: 0, NodeID: 5},
			CommitTs: remoteTs,
			Writes:   []mvcc.WriteOp{{Key: "k1", Value: []byte("v1")}},
		},
	})
	if err != nil {
		t.Fatalf("gobEncode: %v", err)
	}
	if _, err := eng.Apply(raft.LogEntry{Index: 1, Term: 1, Data: data}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	next := clk.Now()
	if !remoteTs.Less(next) {
		t.Fatalf("expected HLC.Now() (%s) > committed T (%s)", next, remoteTs)
	}

	// Also test physical time strictly ahead of local physical clock.
	futureTs := hlc.Timestamp{Physical: 5000, Logical: 2, NodeID: 5}
	data2, _ := gobEncode(raftEntry{
		Kind: opCommit,
		Commit: mvcc.CommitRequest{
			TxnID:    102,
			BeginTs:  hlc.Timestamp{Physical: 4000, Logical: 0, NodeID: 5},
			CommitTs: futureTs,
			Writes:   []mvcc.WriteOp{{Key: "k2", Value: []byte("v2")}},
		},
	})
	if _, err := eng.Apply(raft.LogEntry{Index: 2, Term: 1, Data: data2}); err != nil {
		t.Fatalf("Apply future: %v", err)
	}
	next2 := clk.Now()
	if !futureTs.Less(next2) {
		t.Fatalf("expected HLC.Now() (%s) > future T (%s)", next2, futureTs)
	}
}

func TestPreparedCommitAdvancesHLCAndAbortDoesNot(t *testing.T) {
	eng, clk := newFrozenEngine(1, 1000)

	// Prepare txn 201
	prepData, _ := gobEncode(raftEntry{
		Kind:           opPrepare,
		PrepareTxnID:   201,
		PrepareBeginTs: hlc.Timestamp{Physical: 900, Logical: 0, NodeID: 1},
		PrepareWrites:  []mvcc.WriteOp{{Key: "pk", Value: []byte("pv")}},
	})
	if _, err := eng.Apply(raft.LogEntry{Index: 1, Term: 1, Data: prepData}); err != nil {
		t.Fatalf("Apply prepare 201: %v", err)
	}

	// Commit prepared txn 201 at remote T > local physical clock
	prepCommitTs := hlc.Timestamp{Physical: 3000, Logical: 4, NodeID: 4}
	commitPrepData, _ := gobEncode(raftEntry{
		Kind:            opCommitPrepared,
		ResolveTxnID:    201,
		ResolveCommitTs: prepCommitTs,
	})
	if _, err := eng.Apply(raft.LogEntry{Index: 2, Term: 1, Data: commitPrepData}); err != nil {
		t.Fatalf("Apply commitPrepared 201: %v", err)
	}
	next := clk.Now()
	if !prepCommitTs.Less(next) {
		t.Fatalf("expected HLC.Now() (%s) > prepared commitTs (%s)", next, prepCommitTs)
	}

	// Now test that an aborted/conflicted opCommit does NOT advance the clock to an uncommitted timestamp.
	uncommittedTs := hlc.Timestamp{Physical: 999999, Logical: 9, NodeID: 9}
	conflictData, _ := gobEncode(raftEntry{
		Kind: opCommit,
		Commit: mvcc.CommitRequest{
			TxnID:    202,
			BeginTs:  hlc.Timestamp{Physical: 500, Logical: 0, NodeID: 2}, // older than prepCommitTs on "pk" -> conflict!
			CommitTs: uncommittedTs,
			Writes:   []mvcc.WriteOp{{Key: "pk", Value: []byte("aborted")}},
		},
	})
	resBytes, err := eng.Apply(raft.LogEntry{Index: 3, Term: 1, Data: conflictData})
	if err != nil {
		t.Fatalf("Apply conflicted commit: %v", err)
	}
	var out mvcc.CommitOutcome
	if err := gobDecode(resBytes, &out); err != nil {
		t.Fatalf("gobDecode: %v", err)
	}
	if out.Committed {
		t.Fatalf("expected conflicted commit to abort")
	}
	afterAbort := clk.Now()
	if !afterAbort.Less(uncommittedTs) {
		t.Fatalf("aborted transaction advanced clock to %s >= uncommitted %s", afterAbort, uncommittedTs)
	}

	// Aborted prepared txn (opAbortPrepared) also must not advance clock.
	beforeAbortPrep := clk.Now()
	abortPrepData, _ := gobEncode(raftEntry{
		Kind:            opAbortPrepared,
		ResolveTxnID:    999,
		ResolveCommitTs: uncommittedTs,
	})
	if _, err := eng.Apply(raft.LogEntry{Index: 4, Term: 1, Data: abortPrepData}); err != nil {
		t.Fatalf("Apply abortPrepared: %v", err)
	}
	afterAbortPrep := clk.Now()
	if afterAbortPrep.Physical != beforeAbortPrep.Physical {
		t.Fatalf("abortPrepared unexpectedly changed physical clock: %s -> %s", beforeAbortPrep, afterAbortPrep)
	}
}

func TestNewLeaderReadsCommittedValueAfterApplyWithFrozenPhysicalClock(t *testing.T) {
	// Simulates the exact Windows coarse-clock tick scenario:
	// Node 5 commits at physical=1000, logical=0, nodeID=5.
	// Node 1 has physical=1000, logical=0, nodeID=1 (which sorts BEFORE node 5!).
	// Before the fix, Node 1's Begin() would sample (1000,0,1) < (1000,0,5) and miss the write.
	eng1, clk1 := newFrozenEngine(1, 1000)

	commitByNode5 := hlc.Timestamp{Physical: 1000, Logical: 0, NodeID: 5}
	data, _ := gobEncode(raftEntry{
		Kind: opCommit,
		Commit: mvcc.CommitRequest{
			TxnID:    301,
			BeginTs:  hlc.Timestamp{Physical: 999, Logical: 0, NodeID: 5},
			CommitTs: commitByNode5,
			Writes:   []mvcc.WriteOp{{Key: "lin-key", Value: []byte("committed-by-5")}},
		},
	})
	if _, err := eng1.Apply(raft.LogEntry{Index: 1, Term: 1, Data: data}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	readTs := clk1.Now()
	val, found := eng1.Store().Get("lin-key", readTs)
	if !found || string(val) != "committed-by-5" {
		t.Fatalf("stale read on new leader: readTs=%s commitTs=%s found=%v val=%q", readTs, commitByNode5, found, string(val))
	}
}

func TestRecoveryAndSnapshotRestorePreserveHLCInvariant(t *testing.T) {
	engSrc, _ := newFrozenEngine(5, 1000)
	ts := hlc.Timestamp{Physical: 8000, Logical: 7, NodeID: 5}
	data, _ := gobEncode(raftEntry{
		Kind: opCommit,
		Commit: mvcc.CommitRequest{
			TxnID:    401,
			BeginTs:  hlc.Timestamp{Physical: 7000, Logical: 0, NodeID: 5},
			CommitTs: ts,
			Writes:   []mvcc.WriteOp{{Key: "snap-k", Value: []byte("snap-v")}},
		},
	})
	if _, err := engSrc.Apply(raft.LogEntry{Index: 1, Term: 1, Data: data}); err != nil {
		t.Fatalf("Apply src: %v", err)
	}

	// 1. Snapshot restore on a fresh node with lagging physical clock.
	snap, err := engSrc.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	engDst, clkDst := newFrozenEngine(1, 1000)
	if err := engDst.Restore(snap); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	afterRestore := clkDst.Now()
	if !ts.Less(afterRestore) {
		t.Fatalf("after Snapshot Restore, HLC.Now() (%s) <= restored commitTs (%s)", afterRestore, ts)
	}

	// 2. WAL replay (AlreadyApplied) on restart with lagging physical clock.
	engReplay, clkReplay := newFrozenEngine(1, 1000)
	if err := engReplay.Restore(snap); err != nil {
		t.Fatalf("Restore for replay: %v", err)
	}
	// Reset clock behind ts and replay the already-applied entry.
	clkReplay = hlc.NewClock(1, 0)
	clkReplay.SetPhysicalClock(func() int64 { return 1000 })
	engReplay.clock = clkReplay
	if _, err := engReplay.Apply(raft.LogEntry{Index: 1, Term: 1, Data: data}); err != nil {
		t.Fatalf("Apply replay: %v", err)
	}
	afterReplay := clkReplay.Now()
	if !ts.Less(afterReplay) {
		t.Fatalf("after AlreadyApplied replay, HLC.Now() (%s) <= replayed commitTs (%s)", afterReplay, ts)
	}
}

func TestConcurrentApplyAndClockNowSafe(t *testing.T) {
	eng, clk := newFrozenEngine(1, 1000)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				ts := hlc.Timestamp{Physical: int64(2000 + i), Logical: uint32(id), NodeID: 5}
				data, _ := gobEncode(raftEntry{
					Kind: opCommit,
					Commit: mvcc.CommitRequest{
						TxnID:    uint64(id*1000 + i + 1),
						BeginTs:  hlc.Timestamp{Physical: 100, Logical: 0, NodeID: 5},
						CommitTs: ts,
						Writes:   []mvcc.WriteOp{{Key: fmt.Sprintf("ck-%d-%d", id, i), Value: []byte("v")}},
					},
				})
				_, _ = eng.Apply(raft.LogEntry{Index: uint64(id*50 + i + 1), Term: 1, Data: data})
				_ = clk.Now()
			}
		}(g)
	}
	wg.Wait()

	finalExpected := hlc.Timestamp{Physical: 2049, Logical: 7, NodeID: 5}
	got := clk.Now()
	if !finalExpected.Less(got) {
		t.Fatalf("expected final HLC.Now() (%s) > max applied (%s)", got, finalExpected)
	}
}
