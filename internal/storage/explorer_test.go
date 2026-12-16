package storage

import (
	"context"
	"testing"
	"time"

	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
)

func TestEngineExploreLinearizableAndTTL(t *testing.T) {
	dir := t.TempDir()
	st, err := raft.OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	defer st.Close()

	clk := hlc.NewClock(1, int64(500*time.Millisecond))
	eng := NewEngine(clk)
	node, err := raft.NewNode(raft.Options{
		ID:                 1,
		Addr:               "127.0.0.1:0",
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 80 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
		Clock:              clk,
	}, st, eng, localTestTransport{}, raft.Configuration{
		Voters: map[raft.NodeID]string{1: "127.0.0.1:0"},
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	eng.SetNode(node)
	node.Start()
	defer node.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for !node.IsLeader() {
		select {
		case <-ctx.Done():
			t.Fatalf("single-node cluster did not elect leader in time")
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}

	txn, err := eng.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	txn.PutWithTTL("cfg/ttl", []byte(`{"k":1}`), 80*time.Millisecond)
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	insp, err := eng.ExploreInspectKey(ctx, explorer.ConsistencyLinearizable, hlc.Zero, mvcc.InspectKeyOptions{
		Key:            "cfg/ttl",
		IncludeHistory: true,
		IncludeValue:   true,
	})
	if err != nil {
		t.Fatalf("ExploreInspectKey: %v", err)
	}
	if insp.Consistency != explorer.ConsistencyLinearizable || !insp.Exists || insp.TTL.State != explorer.TTLActive {
		t.Fatalf("unexpected active linearizable inspection: %+v", insp)
	}

	time.Sleep(110 * time.Millisecond)
	expired, err := eng.ExploreInspectKey(ctx, explorer.ConsistencyLinearizable, hlc.Zero, mvcc.InspectKeyOptions{
		Key:          "cfg/ttl",
		IncludeValue: true,
	})
	if err != nil {
		t.Fatalf("ExploreInspectKey after expiry: %v", err)
	}
	if expired.Exists || expired.Status != explorer.StatusExpired || !expired.TTL.ExpiredPendingCleanup {
		t.Fatalf("expected expired pending cleanup after TTL elapsed, got %+v", expired)
	}

	stats := eng.ExploreShardStats("shard-a")
	if stats.ShardID != "shard-a" || stats.ExpiredPendingCount != 1 {
		t.Fatalf("unexpected shard stats: %+v", stats)
	}
}
