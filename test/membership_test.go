package test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kvstore/internal/fault"
	"kvstore/internal/hlc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

type extraNode struct {
	ID     raft.NodeID
	Node   *raft.Node
	Engine *storage.Engine
	Clock  *hlc.Clock
}

func newSingleExtraNode(t *testing.T, baseDir string, id raft.NodeID, c *fault.Cluster) (*extraNode, error) {
	t.Helper()
	dir := filepath.Join(baseDir, fmt.Sprintf("node-%d", id))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	st, err := raft.OpenStorage(dir)
	if err != nil {
		return nil, err
	}
	clock := hlc.NewClock(uint64(id), int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)
	transport := fault.NewSimTransport(id, c.Network())

	opts := fastOpts(id)
	emptyConfig := raft.Configuration{Voters: map[raft.NodeID]string{}}
	node, err := raft.NewNode(opts, st, engine, transport, emptyConfig)
	if err != nil {
		return nil, err
	}
	engine.SetNode(node)

	return &extraNode{ID: id, Node: node, Engine: engine, Clock: clock}, nil
}

func TestAddVoterViaJointConsensus(t *testing.T) {
	c := newTestCluster(t, 3)
	leader, ok := c.WaitForLeader(3 * time.Second)
	if !ok {
		t.Fatal("no leader")
	}

	newID := raft.NodeID(4)
	dir := t.TempDir()
	newCluster, err := newSingleExtraNode(t, dir, newID, c)
	if err != nil {
		t.Fatalf("create extra node: %v", err)
	}
	newCluster.Node.Start()
	c.Network().Register(newID, newCluster.Node)
	t.Cleanup(func() { newCluster.Node.Stop() })

	newVoters := map[raft.NodeID]string{}
	for id, addr := range leader.Node.StatusSnapshot().Config.Voters {
		newVoters[id] = addr
	}
	newVoters[newID] = fmt.Sprintf("sim://%d", newID)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := leader.Node.ProposeConfChange(ctx, newVoters); err != nil {
		t.Fatalf("propose conf change: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		st := leader.Node.StatusSnapshot()
		if !st.Config.Joint && len(st.Config.Voters) == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("config change never finalized, status=%v", st)
		}
		time.Sleep(20 * time.Millisecond)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	txn, err := leader.Engine.Begin(ctx2)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	txn.Put("member-test", []byte("ok"))
	if _, err := txn.Commit(ctx2); err != nil {
		t.Fatalf("commit after membership change: %v", err)
	}

	deadline = time.Now().Add(2 * time.Second)
	for {
		val, found := newCluster.Engine.Store().Get("member-test", newCluster.Clock.Now())
		if found && string(val) == "ok" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("new voter never received replicated write")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
