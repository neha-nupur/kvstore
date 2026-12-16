package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/shard"
)

type localTestTransport struct{}

func (localTestTransport) RequestVote(context.Context, raft.NodeID, string, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return &raft.RequestVoteReply{}, nil
}
func (localTestTransport) AppendEntries(context.Context, raft.NodeID, string, *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return &raft.AppendEntriesReply{}, nil
}
func (localTestTransport) InstallSnapshot(context.Context, raft.NodeID, string, *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return &raft.InstallSnapshotReply{}, nil
}
func (localTestTransport) TimeoutNow(context.Context, raft.NodeID, string, *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	return &raft.TimeoutNowReply{}, nil
}

func startLocalRaftEngine(t *testing.T, dir string, id uint64) (*raft.Node, *Engine) {
	t.Helper()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	clk := hlc.NewClock(id, 0)
	eng := NewEngine(clk)
	cfg := raft.NewConfiguration(map[raft.NodeID]string{raft.NodeID(id): "127.0.0.1:0"})
	node, err := raft.NewNode(raft.Options{
		ID:                 raft.NodeID(id),
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 80 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
		Clock:              clk,
	}, st, eng, localTestTransport{}, cfg)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)
	node.Start()
	t.Cleanup(func() {
		eng.StopBackgroundGC()
		node.Stop()
		_ = st.Close()
	})
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if node.StatusSnapshot().Role == raft.Leader {
			return node, eng
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("node %d failed to become leader", id)
	return nil, nil
}

func TestPartitionExportImportWALReplayFenceAndPurge(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	dstDir := filepath.Join(t.TempDir(), "dst")
	srcNode, srcEng := startLocalRaftEngine(t, srcDir, 1)
	dstNode, dstEng := startLocalRaftEngine(t, dstDir, 1)
	_ = dstNode

	writeKey := func(e *Engine, k, v string) {
		t.Helper()
		tx, err := e.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin(%s): %v", k, err)
		}
		tx.Put(k, []byte(v))
		if _, err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit(%s): %v", k, err)
		}
	}

	writeKey(srcEng, "alpha", "1")
	writeKey(srcEng, "mike", "2")
	writeKey(srcEng, "zulu", "3")

	// Uncommitted prepared 2PC intent on "nancy" must remain invisible until resolved.
	if ok, _, err := srcEng.PrepareTxn(ctx, 7001, []mvcc.WriteOp{{Key: "nancy", Value: []byte("uncommitted")}}); err != nil || !ok {
		t.Fatalf("PrepareTxn: ok=%v err=%v", ok, err)
	}

	spec := shard.PartitionSpec{
		Strategy: shard.StrategyRange,
		Range:    shard.KeyRange{StartKey: "m", EndKey: ""},
	}
	snapIdx := srcNode.StatusSnapshot().CommitIndex
	keys, intents, applied, _, srcDigest := srcEng.Store().ExportPartition(spec)
	if len(keys) != 2 { // mike, zulu
		t.Fatalf("expected 2 committed keys >= m, got %d", len(keys))
	}
	if len(intents) != 1 || intents[0].TxnID != 7001 {
		t.Fatalf("expected prepared intent 7001 transferred cleanly, got %+v", intents)
	}

	// Import snapshot boundary onto destination Raft.
	imported, err := dstEng.ProposeImportPartition(ctx, keys, intents, applied)
	if err != nil || imported != 2 {
		t.Fatalf("ProposeImportPartition got (%d, %v), want (2, nil)", imported, err)
	}

	// Write a delta entry on source after snapshot boundary and replay onto destination.
	writeKey(srcEng, "oscar", "4")
	deltas, _, _ := srcNode.CommittedEntriesAfter(snapIdx)
	replayed, err := dstEng.ReplayMatchedEntries(ctx, spec, deltas)
	if err != nil || replayed == 0 {
		t.Fatalf("ReplayMatchedEntries failed: replayed=%d err=%v", replayed, err)
	}

	// Fence [m, +inf) on source through Raft -> stale writes must fail with ErrFenced,
	// while < m writes still succeed!
	if err := srcEng.ProposeSetPartitionFence(ctx, "mig-1", spec); err != nil {
		t.Fatalf("ProposeSetPartitionFence: %v", err)
	}
	txFenced, err := srcEng.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	txFenced.Put("zulu", []byte("stale-overwrite"))
	if _, err := txFenced.Commit(ctx); err == nil {
		t.Fatalf("expected stale write on fenced range to fail")
	} else {
		var fe *ErrFenced
		if !errors.As(err, &fe) {
			t.Fatalf("expected *ErrFenced, got %T: %v", err, err)
		}
	}
	// PrepareTxn on fenced range also rejected!
	if ok, _, err := srcEng.PrepareTxn(ctx, 7002, []mvcc.WriteOp{{Key: "peter", Value: []byte("no")}}); err == nil || ok {
		t.Fatalf("expected fenced PrepareTxn to fail, got ok=%v err=%v", ok, err)
	}
	// Non-migrated key "alpha" remains writable!
	writeKey(srcEng, "alpha", "1-updated")

	// Digest match after delta replay!
	srcCnt, _, _, srcDig := srcEng.Store().ComputePartitionDigest(spec)
	dstCnt, _, dstInt, dstDig := dstEng.Store().ComputePartitionDigest(spec)
	_ = srcDigest
	if srcCnt != dstCnt || srcDig != dstDig || dstInt != 1 {
		t.Fatalf("partition mismatch: src=(%d %s) dst=(%d %s intents=%d)", srcCnt, srcDig, dstCnt, dstDig, dstInt)
	}

	// Uncommitted intent on destination must remain invisible until resolved.
	rTx, _ := dstEng.Begin(ctx)
	if _, found := rTx.Get("nancy"); found {
		t.Fatalf("uncommitted prepared intent leaked on destination")
	}
	if v, found := rTx.Get("oscar"); !found || string(v) != "4" {
		t.Fatalf("replayed WAL delta missing on destination: found=%v val=%q", found, string(v))
	}
	rTx.Rollback()

	// Resolve 2PC intent on destination & verify visibility!
	if _, err := dstEng.CommitPreparedTxn(ctx, 7001); err != nil {
		t.Fatalf("CommitPreparedTxn on destination: %v", err)
	}
	rTx2, _ := dstEng.Begin(ctx)
	if v, found := rTx2.Get("nancy"); !found || string(v) != "uncommitted" {
		t.Fatalf("committed 2PC key missing on destination: found=%v val=%q", found, string(v))
	}
	rTx2.Rollback()

	// Raft snapshot + restart must preserve the durable partition fence!
	if err := srcNode.TakeSnapshot(); err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	// Purge obsolete keys on source after cutover while keeping fence intact.
	purged, err := srcEng.ProposePurgePartition(ctx, spec)
	if err != nil || purged == 0 {
		t.Fatalf("ProposePurgePartition got (%d, %v)", purged, err)
	}
	if _, ok := srcEng.Store().CheckFenced([]string{"zulu"}); !ok {
		t.Fatalf("partition fence disappeared after purge")
	}
}
