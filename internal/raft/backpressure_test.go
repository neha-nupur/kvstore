package raft

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// blockingTransport simulates a 2-node cluster where the peer (blockPeer)
// accepts RequestVote (so the candidate can win election) but HANGS on
// AppendEntries — a follower that has stopped reading from its socket.
// In-flight concurrency of the hung AppendEntries is tracked atomically so
// the test can observe the peak number of concurrent replication RPCs.
type blockingTransport struct {
	inFlight atomic.Int32
	peak     atomic.Int32
	total    atomic.Int32  // every AppendEntries call, blocked or not
	release  chan struct{} // closed to unblock the hung peer
}

func (t *blockingTransport) RequestVote(_ context.Context, _ NodeID, _ string, _ *RequestVoteArgs) (*RequestVoteReply, error) {
	// Peer 2 always grants (both pre-vote probes and real votes) so node 1
	// can win the election and start heartbeating.
	return &RequestVoteReply{Term: 1, VoteGranted: true}, nil
}

func (t *blockingTransport) AppendEntries(_ context.Context, target NodeID, _ string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	t.total.Add(1)
	if target == 2 {
		cur := t.inFlight.Add(1)
		for {
			peak := t.peak.Load()
			if cur <= peak || t.peak.CompareAndSwap(peak, cur) {
				break
			}
		}
		defer t.inFlight.Add(-1)
		<-t.release // hung follower: never returns until the test says so
	}
	return &AppendEntriesReply{Term: args.Term, Success: true, MatchIndex: args.PrevLogIndex + uint64(len(args.Entries))}, nil
}

func (t *blockingTransport) InstallSnapshot(_ context.Context, _ NodeID, _ string, _ *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return &InstallSnapshotReply{Term: 1, Success: true}, nil
}

func (t *blockingTransport) TimeoutNow(_ context.Context, _ NodeID, _ string, _ *TimeoutNowArgs) (*TimeoutNowReply, error) {
	return &TimeoutNowReply{Accepted: false}, nil
}

type nopFSM struct{}

func (nopFSM) Apply(_ LogEntry) ([]byte, error) { return nil, nil }
func (nopFSM) Snapshot() ([]byte, error)        { return []byte("snap"), nil }
func (nopFSM) Restore(_ []byte) error           { return nil }

// twoNodeLeader wires one real Node (real Storage, real tick/apply loops)
// in a 2-voter configuration against the blocking transport, and waits
// until it has won election.
func twoNodeLeader(t *testing.T, tr *blockingTransport) *Node {
	t.Helper()
	dir := t.TempDir()
	st, err := OpenStorage(filepath.Join(dir, "wal"))
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	t.Cleanup(func() { st.Close() })

	cfg := NewConfiguration(map[NodeID]string{1: "sim://1", 2: "sim://2"})
	n, err := NewNode(Options{
		ID:                 1,
		Addr:               "sim://1",
		ElectionTimeoutMin: 50 * time.Millisecond,
		ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval:  10 * time.Millisecond,
		ProposalTimeout:    2 * time.Second,
	}, st, nopFSM{}, tr, cfg)
	if err != nil {
		t.Fatalf("new node: %v", err)
	}
	t.Cleanup(n.Stop)
	n.Start()
	deadline := time.Now().Add(2 * time.Second)
	for !n.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatalf("node did not become leader within 2s (role=%v term=%d)", n.StatusSnapshot().Role, n.StatusSnapshot().Term)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return n
}

// TestSlowFollowerBackpressureCapsInFlightAppends proves that a leader never
// piles up unbounded concurrent AppendEntries RPCs against a hung follower.
// Before the per-peer in-flight guard existed, every 10ms heartbeat spawned
// a fresh replicateToPeer goroutine that blocked forever on the hung peer:
// peak in-flight concurrency grew linearly with time (~50/s). With the
// guard it is capped at exactly 1, and the slot is released once the RPC
// returns so heartbeats keep flowing afterwards.
func TestSlowFollowerBackpressureCapsInFlightAppends(t *testing.T) {
	tr := &blockingTransport{release: make(chan struct{})}
	n := twoNodeLeader(t, tr)

	// Heartbeat for 300ms against the permanently hung peer. The old code
	// would reach an in-flight peak of ~30 here and keep climbing.
	time.Sleep(300 * time.Millisecond)

	if peak := tr.peak.Load(); peak != 1 {
		t.Fatalf("peak concurrent AppendEntries to hung follower = %d, want 1 (unbounded replication backpressure)", peak)
	}

	// While the peer is hung, a 2-voter quorum is impossible: the no-op
	// must NOT be committed (checks the guard doesn't fake progress).
	if ci := n.CommitIndex(); ci != 0 {
		t.Fatalf("commitIndex=%d while the only follower is hung; expected 0 (no fake progress)", ci)
	}

	// The slot must free up after unblocking: the guard is per-RPC, not
	// permanently latched, so heartbeats keep flowing AND the leader can
	// finally commit its no-op once the follower's reply lands.
	totalBefore := tr.total.Load()
	close(tr.release)
	commitDeadline := time.Now().Add(2 * time.Second)
	for {
		if n.CommitIndex() >= 1 {
			break
		}
		if time.Now().After(commitDeadline) {
			t.Fatalf("no AppendEntries dispatched / no commit after unblocking the follower (append total before=%d after=%d, commitIndex=%d)",
				totalBefore, tr.total.Load(), n.CommitIndex())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
