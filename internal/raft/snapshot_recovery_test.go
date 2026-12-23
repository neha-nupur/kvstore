package raft

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type crashAbortErr struct{}

func TestSnapshotCrashRecoveryPoints(t *testing.T) {
	cfg := NewConfiguration(map[NodeID]string{1: "127.0.0.1:9001"})
	snap1 := Snapshot{
		Meta: SnapshotMeta{LastIncludedIndex: 5, LastIncludedTerm: 1, Configuration: cfg},
		Data: []byte("baseline-v1"),
	}
	snap2 := Snapshot{
		Meta: SnapshotMeta{LastIncludedIndex: 12, LastIncludedTerm: 2, Configuration: cfg},
		Data: []byte("updated-v2"),
	}

	stages := []struct {
		stage       string
		wantIndex   uint64
		wantPayload string
	}{
		{stage: "before_swap", wantIndex: 5, wantPayload: "baseline-v1"},
		{stage: "after_backup", wantIndex: 12, wantPayload: "updated-v2"},
		{stage: "after_install", wantIndex: 12, wantPayload: "updated-v2"},
	}

	for _, tc := range stages {
		t.Run(tc.stage, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), tc.stage)
			st, err := OpenStorage(dir)
			if err != nil {
				t.Fatalf("OpenStorage init: %v", err)
			}
			if err := st.SaveSnapshot(snap1); err != nil {
				_ = st.Close()
				t.Fatalf("SaveSnapshot baseline: %v", err)
			}
			st.SetSnapshotHook(func(stage string) {
				if stage == tc.stage {
					panic(crashAbortErr{})
				}
			})

			func() {
				defer func() {
					if r := recover(); r != nil {
						if _, ok := r.(crashAbortErr); !ok {
							panic(r)
						}
					}
				}()
				_ = st.SaveSnapshot(snap2)
			}()
			_ = st.Close()

			// Reopen must deterministically recover either baseline (if interrupted pre-swap)
			// or installed v2 (if interrupted post-install), never corrupting or losing snapshots.
			reopened, err := OpenStorage(dir)
			if err != nil {
				t.Fatalf("OpenStorage recovery failed at stage %s: %v", tc.stage, err)
			}
			t.Cleanup(func() { _ = reopened.Close() })

			got := reopened.LatestSnapshot()
			if got == nil {
				t.Fatalf("stage %s lost snapshot entirely", tc.stage)
			}
			if got.Meta.LastIncludedIndex != tc.wantIndex || string(got.Data) != tc.wantPayload {
				t.Fatalf("stage %s recovered idx=%d data=%q, want idx=%d data=%q",
					tc.stage, got.Meta.LastIncludedIndex, string(got.Data), tc.wantIndex, tc.wantPayload)
			}
			if tc.stage == "before_swap" {
				if cat := reopened.SnapshotCatalog(); len(cat) != 1 || cat[0].Index != 5 {
					t.Fatalf("stage %s polluted snapshot catalog: %+v", tc.stage, cat)
				}
			}
		})
	}

	// Corrupt .tmp candidate must never override valid snapshot.gob during recovery.
	dir := filepath.Join(t.TempDir(), "corrupt-tmp")
	st, err := OpenStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveSnapshot(snap1); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	if err := os.WriteFile(filepath.Join(dir, "snapshot.gob.tmp"), []byte("corrupt-junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	st2, err := OpenStorage(dir)
	if err != nil {
		t.Fatalf("OpenStorage with corrupt .tmp failed: %v", err)
	}
	defer st2.Close()
	if got := st2.LatestSnapshot(); got == nil || got.Meta.LastIncludedIndex != 5 {
		t.Fatalf("unexpected snapshot after corrupt .tmp cleanup: %+v", got)
	}

	// Corrupt .tmp with main removed (interrupted post-backup with incomplete .tmp) must roll back to .bak!
	rollbackDir := filepath.Join(t.TempDir(), "corrupt-tmp-rollback")
	stRB, err := OpenStorage(rollbackDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := stRB.SaveSnapshot(snap1); err != nil {
		t.Fatal(err)
	}
	_ = stRB.Close()
	if err := os.Rename(filepath.Join(rollbackDir, "snapshot.gob"), filepath.Join(rollbackDir, "snapshot.gob.bak")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rollbackDir, "snapshot.gob.tmp"), []byte("partial-tmp"), 0o600); err != nil {
		t.Fatal(err)
	}
	stRB2, err := OpenStorage(rollbackDir)
	if err != nil {
		t.Fatalf("OpenStorage rollback failed: %v", err)
	}
	defer stRB2.Close()
	if got := stRB2.LatestSnapshot(); got == nil || got.Meta.LastIncludedIndex != 5 || string(got.Data) != "baseline-v1" {
		t.Fatalf("expected rollback to baseline-v1 from .bak, got %+v", got)
	}
}

type countingFSM struct {
	mu    sync.Mutex
	count int
}

func (f *countingFSM) Apply(e LogEntry) ([]byte, error) {
	if e.Type == EntryNormal {
		f.mu.Lock()
		f.count++
		f.mu.Unlock()
	}
	return []byte("ok"), nil
}

func (f *countingFSM) Snapshot() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return []byte(fmt.Sprintf("%d", f.count)), nil
}

func (f *countingFSM) Restore(data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var v int
	_, err := fmt.Sscanf(string(data), "%d", &v)
	if err == nil {
		f.count = v
	}
	return nil
}

func TestExportConsistentBackupState_SyncWithApply(t *testing.T) {
	st, err := OpenStorage(filepath.Join(t.TempDir(), "sync"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := NewConfiguration(map[NodeID]string{1: "127.0.0.1:0"})
	fsm := &countingFSM{}
	node, err := NewNode(Options{
		ID:                 1,
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 80 * time.Millisecond,
		HeartbeatInterval:  15 * time.Millisecond,
	}, st, fsm, dummyTransport{}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	node.Start()
	defer node.Stop()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && node.StatusSnapshot().Role != Leader {
		time.Sleep(15 * time.Millisecond)
	}
	if node.StatusSnapshot().Role != Leader {
		t.Fatal("node did not elect itself leader")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Issue concurrent proposals while taking multiple ExportConsistentBackupState captures.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 15; i++ {
			_, _ = node.Propose(ctx, []byte(fmt.Sprintf("item-%d", i)))
		}
	}()

	for i := 0; i < 5; i++ {
		bs, err := node.ExportConsistentBackupState()
		if err != nil {
			t.Fatalf("ExportConsistentBackupState: %v", err)
		}
		for _, e := range bs.WALEntries {
			if e.Index <= bs.Snapshot.Meta.LastIncludedIndex {
				t.Fatalf("trailing WAL entry %d overlaps snapshot index %d", e.Index, bs.Snapshot.Meta.LastIncludedIndex)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	wg.Wait()
}
