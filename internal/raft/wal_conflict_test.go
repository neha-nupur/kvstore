package raft

import (
	"context"
	"testing"
)

type noopFSM struct{}

func (noopFSM) Apply(LogEntry) ([]byte, error) { return nil, nil }
func (noopFSM) Snapshot() ([]byte, error)      { return []byte("snap"), nil }
func (noopFSM) Restore([]byte) error           { return nil }

type noopTransport struct{}

func (noopTransport) RequestVote(context.Context, NodeID, string, *RequestVoteArgs) (*RequestVoteReply, error) {
	return &RequestVoteReply{}, nil
}
func (noopTransport) AppendEntries(context.Context, NodeID, string, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return &AppendEntriesReply{}, nil
}
func (noopTransport) InstallSnapshot(context.Context, NodeID, string, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return &InstallSnapshotReply{}, nil
}
func (noopTransport) TimeoutNow(context.Context, NodeID, string, *TimeoutNowArgs) (*TimeoutNowReply, error) {
	return &TimeoutNowReply{}, nil
}

// TestFollowerWALConflictReplayConsistency verifies that when a follower
// truncates conflicting uncommitted entries and receives replacements,
// restarting from disk preserves contiguous log indices and the winning terms.
func TestFollowerWALConflictReplayConsistency(t *testing.T) {
	dir := t.TempDir()
	cfg := NewConfiguration(map[NodeID]string{1: "127.0.0.1:1", 2: "127.0.0.1:2"})

	st, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	n, err := NewNode(Options{ID: 2, Addr: "127.0.0.1:2"}, st, noopFSM{}, noopTransport{}, cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}

	// Leader 1 in term 1 appends entries 1, 2, 3 (uncommitted).
	reply := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:     1,
		LeaderID: 1,
		Entries: []LogEntry{
			{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("a")},
			{Term: 1, Index: 2, Type: EntryNormal, Data: []byte("stale-2")},
			{Term: 1, Index: 3, Type: EntryNormal, Data: []byte("stale-3")},
		},
	})
	if !reply.Success || reply.MatchIndex != 3 {
		t.Fatalf("initial append failed: %+v", reply)
	}

	// New leader in term 2 overwrites index 2 and 3.
	reply2 := n.HandleAppendEntries(&AppendEntriesArgs{
		Term:         2,
		LeaderID:     1,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []LogEntry{
			{Term: 2, Index: 2, Type: EntryNormal, Data: []byte("win-2")},
			{Term: 2, Index: 3, Type: EntryNormal, Data: []byte("win-3")},
		},
		LeaderCommit: 3,
	})
	if !reply2.Success || reply2.MatchIndex != 3 {
		t.Fatalf("conflict replacement failed: %+v", reply2)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}

	// Restart from disk.
	st2, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("reopen OpenStorage: %v", err)
	}
	defer st2.Close()
	n2, err := NewNode(Options{ID: 2, Addr: "127.0.0.1:2"}, st2, noopFSM{}, noopTransport{}, cfg)
	if err != nil {
		t.Fatalf("reopen NewNode: %v", err)
	}

	if got := len(n2.entries); got != 3 {
		t.Fatalf("replayed entry count = %d, want 3 (entries=%+v)", got, n2.entries)
	}
	for i, wantTerm := range []uint64{1, 2, 2} {
		idx := uint64(i + 1)
		if n2.entries[i].Index != idx || n2.entries[i].Term != wantTerm {
			t.Fatalf("entry[%d] = {Index:%d Term:%d}, want {Index:%d Term:%d}",
				i, n2.entries[i].Index, n2.entries[i].Term, idx, wantTerm)
		}
	}
}

// TestNewNodeDeduplicatesLegacyDuplicateWAL verifies that even if a WAL
// already contains overwritten records at the same index, NewNode truncates
// the stale tail on replay.
func TestNewNodeDeduplicatesLegacyDuplicateWAL(t *testing.T) {
	dir := t.TempDir()
	cfg := NewConfiguration(map[NodeID]string{1: "127.0.0.1:1"})

	st, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage: %v", err)
	}
	if err := st.AppendEntries([]LogEntry{
		{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("a")},
		{Term: 1, Index: 2, Type: EntryNormal, Data: []byte("old-2")},
		{Term: 2, Index: 2, Type: EntryNormal, Data: []byte("new-2")},
		{Term: 2, Index: 3, Type: EntryNormal, Data: []byte("new-3")},
	}); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	_ = st.Close()

	st2, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("reopen OpenStorage: %v", err)
	}
	defer st2.Close()
	n, err := NewNode(Options{ID: 1, Addr: "127.0.0.1:1"}, st2, noopFSM{}, noopTransport{}, cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	if got := len(n.entries); got != 3 {
		t.Fatalf("len(entries) = %d, want 3", got)
	}
	if n.entries[1].Term != 2 || string(n.entries[1].Data) != "new-2" {
		t.Fatalf("entry[1] = %+v, want term 2 new-2", n.entries[1])
	}
}
