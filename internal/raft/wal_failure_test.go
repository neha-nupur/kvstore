package raft

import (
	"context"
	"testing"
	"time"
)

// A failed durable append must never be silent: the node keeps serving
// (Raft's protocol state advances; peers can still commit the entry) but
// the WAL failure must be counted in Status and logged, so operators can
// see that local durability is compromised.
func TestWALAppendFailureIsCountedAndLogged(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	engine := newRecordingFSM()
	tp := newStubTransport()

	node, err := NewNode(Options{ID: 1, Addr: "sim://1"}, st, engine, tp, NewConfiguration(map[NodeID]string{1: "sim://1"}))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	node.Start()
	defer node.Stop()

	waitLeaderLocal(t, node)

	if got := node.StatusSnapshot().WALFailures; got != 0 {
		t.Fatalf("WALFailures = %d before any failure, want 0", got)
	}

	// Close the storage behind the node's back to simulate disk failure /
	// operator error. All subsequent durable appends must fail.
	if err := st.Close(); err != nil {
		t.Fatalf("storage close: %v", err)
	}

	// A new proposal must still complete at the protocol layer (leader
	// commits via self-quorum), but the failed durable append must show
	// up in the node's status.
	if _, err := node.Propose(context.Background(), []byte("doomed")); err != nil {
		t.Fatalf("propose after WAL failure: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if node.StatusSnapshot().WALFailures >= 1 {
			return // counted — fix works
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("WAL append failure was not counted in node status")
}

func waitLeaderLocal(t *testing.T, n *Node) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if n.StatusSnapshot().Role == Leader {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("node never became leader")
}

// --- minimal test doubles (the raft package has no other unit tests) ---

// recordingFSM is a StateMachine that discards everything.
type recordingFSM struct{}

func newRecordingFSM() *recordingFSM { return &recordingFSM{} }

func (f *recordingFSM) Apply(entry LogEntry) ([]byte, error) { return nil, nil }
func (f *recordingFSM) Snapshot() ([]byte, error)            { return nil, nil }
func (f *recordingFSM) Restore(data []byte) error            { return nil }

// stubTransport is a Transport whose RPCs fail instantly — fine here: the
// single-node leader commits via self-quorum without any RPC round trip.
type stubTransport struct{}

func newStubTransport() *stubTransport { return &stubTransport{} }

func (tp *stubTransport) RequestVote(context.Context, NodeID, string, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, context.DeadlineExceeded
}
func (tp *stubTransport) AppendEntries(context.Context, NodeID, string, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, context.DeadlineExceeded
}
func (tp *stubTransport) InstallSnapshot(context.Context, NodeID, string, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return nil, context.DeadlineExceeded
}
func (tp *stubTransport) TimeoutNow(context.Context, NodeID, string, *TimeoutNowArgs) (*TimeoutNowReply, error) {
	return nil, context.DeadlineExceeded
}
