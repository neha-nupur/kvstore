package raft

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

var errSimulatedCrash = errors.New("simulated compaction crash")

func makeTestEntries(start, end uint64) []LogEntry {
	out := make([]LogEntry, 0, int(end-start+1))
	for i := start; i <= end; i++ {
		out = append(out, LogEntry{
			Term:  1,
			Index: i,
			Type:  EntryNormal,
			Data:  []byte{byte(i), byte(i + 1)},
		})
	}
	return out
}

func runWithCrash(st *Storage, stage string, lastIncluded uint64, remaining []LogEntry) (panicked bool) {
	st.compactionHook = func(s string) {
		if s == stage {
			panic(errSimulatedCrash)
		}
	}
	defer func() {
		st.compactionHook = nil
		if r := recover(); r != nil {
			if err, ok := r.(error); ok && errors.Is(err, errSimulatedCrash) {
				panicked = true
				return
			}
			panic(r)
		}
	}()
	_ = st.CompactLogUpTo(lastIncluded, remaining)
	return false
}

func TestCompactLogCrashPointsAndDeterministicRecovery(t *testing.T) {
	stages := []string{
		"before_swap",
		"after_backup",
		"after_install",
		"after_validate",
		"after_bak_cleanup",
	}

	for _, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			st, err := OpenStorage(dir)
			if err != nil {
				t.Fatalf("OpenStorage init: %v", err)
			}
			initial := makeTestEntries(1, 5)
			if err := st.AppendEntries(initial); err != nil {
				t.Fatalf("AppendEntries: %v", err)
			}
			snap := Snapshot{
				Meta: SnapshotMeta{
					LastIncludedIndex: 3,
					LastIncludedTerm:  1,
					Configuration:     NewConfiguration(map[NodeID]string{1: "127.0.0.1:9001"}),
				},
				Data: []byte("snap-3"),
			}
			if err := st.SaveSnapshot(snap); err != nil {
				t.Fatalf("SaveSnapshot: %v", err)
			}

			remaining := makeTestEntries(4, 5)
			if !runWithCrash(st, stage, 3, remaining) {
				t.Fatalf("expected simulated crash at stage %s", stage)
			}
			if st.log != nil {
				_ = st.log.Close()
			}

			// Reopen storage and verify deterministic recovery.
			rec1, err := OpenStorage(dir)
			if err != nil {
				t.Fatalf("OpenStorage recover 1: %v", err)
			}
			entries1, err := rec1.LoadAllEntries()
			if err != nil {
				t.Fatalf("LoadAllEntries recover 1: %v", err)
			}
			_ = rec1.Close()

			// Reopen a second time to verify repeated recovery is deterministic and clean.
			rec2, err := OpenStorage(dir)
			if err != nil {
				t.Fatalf("OpenStorage recover 2: %v", err)
			}
			entries2, err := rec2.LoadAllEntries()
			if err != nil {
				t.Fatalf("LoadAllEntries recover 2: %v", err)
			}
			_ = rec2.Close()

			if dirExists(filepath.Join(dir, "raftlog.tmp")) || dirExists(filepath.Join(dir, "raftlog.bak")) {
				t.Fatalf("expected tmp and bak directories cleaned after recovery")
			}

			// Verify all committed post-snapshot entries (4, 5) remain preserved regardless of crash stage.
			for _, entries := range [][]LogEntry{entries1, entries2} {
				if stage == "before_swap" {
					if len(entries) != 5 {
						t.Fatalf("before_swap expected original 5 entries preserved, got %d", len(entries))
					}
				} else {
					if len(entries) != 2 || entries[0].Index != 4 || entries[1].Index != 5 {
						t.Fatalf("stage %s expected compacted entries [4,5], got %+v", stage, entries)
					}
				}
			}
		})
	}
}

func TestCompactLogRecoveryRejectsIncompleteOrCorruptCandidates(t *testing.T) {
	t.Run("incomplete_tmp_rolls_back_to_bak", func(t *testing.T) {
		dir := t.TempDir()
		st, err := OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage: %v", err)
		}
		if err := st.AppendEntries(makeTestEntries(1, 4)); err != nil {
			t.Fatalf("AppendEntries: %v", err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Move valid raftlog -> raftlog.bak, and leave a truncated raftlog.tmp without valid marker.
		if err := os.Rename(filepath.Join(dir, "raftlog"), filepath.Join(dir, "raftlog.bak")); err != nil {
			t.Fatalf("rename bak: %v", err)
		}
		tmpDir := filepath.Join(dir, "raftlog.tmp")
		if err := os.MkdirAll(tmpDir, 0o755); err != nil {
			t.Fatalf("mkdir tmp: %v", err)
		}
		if err := os.WriteFile(filepath.Join(tmpDir, "wal.log"), []byte{1, 2, 3}, 0o644); err != nil {
			t.Fatalf("write corrupt tmp: %v", err)
		}

		rec, err := OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage rollback: %v", err)
		}
		defer rec.Close()
		entries, err := rec.LoadAllEntries()
		if err != nil || len(entries) != 4 {
			t.Fatalf("expected rollback to preserve all 4 entries from bak, got %+v err=%v", entries, err)
		}
	})

	t.Run("corrupt_installed_main_rolls_back_to_valid_bak", func(t *testing.T) {
		dir := t.TempDir()
		st, err := OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage: %v", err)
		}
		if err := st.AppendEntries(makeTestEntries(1, 4)); err != nil {
			t.Fatalf("AppendEntries: %v", err)
		}
		_ = st.SaveSnapshot(Snapshot{Meta: SnapshotMeta{LastIncludedIndex: 2, LastIncludedTerm: 1}, Data: []byte("s")})
		if !runWithCrash(st, "after_install", 2, makeTestEntries(3, 4)) {
			t.Fatal("expected crash at after_install")
		}
		if st.log != nil {
			_ = st.log.Close()
		}

		// Corrupt the newly installed raftlog/wal.log before recovery runs.
		if err := os.WriteFile(filepath.Join(dir, "raftlog", "wal.log"), []byte("corrupted"), 0o644); err != nil {
			t.Fatalf("corrupt wal.log: %v", err)
		}

		rec, err := OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage rollback from corrupt installed wal: %v", err)
		}
		defer rec.Close()
		entries, err := rec.LoadAllEntries()
		if err != nil || len(entries) != 4 {
			t.Fatalf("expected fallback to valid backup with 4 entries, got %+v err=%v", entries, err)
		}
	})

	t.Run("orphaned_incomplete_tmp_alone_never_selected", func(t *testing.T) {
		dir := t.TempDir()
		tmpDir := filepath.Join(dir, "raftlog.tmp")
		if err := os.MkdirAll(tmpDir, 0o755); err != nil {
			t.Fatalf("mkdir tmp: %v", err)
		}
		if err := os.WriteFile(filepath.Join(tmpDir, "wal.log"), []byte("incomplete"), 0o644); err != nil {
			t.Fatalf("write tmp: %v", err)
		}
		rec, err := OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage: %v", err)
		}
		defer rec.Close()
		entries, err := rec.LoadAllEntries()
		if err != nil || len(entries) != 0 {
			t.Fatalf("incomplete tmp must never be selected; got %+v err=%v", entries, err)
		}
		if dirExists(tmpDir) {
			t.Fatal("expected invalid raftlog.tmp to be deleted")
		}
	})

	t.Run("partial_bak_cleanup_after_valid_compaction", func(t *testing.T) {
		dir := t.TempDir()
		st, err := OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage: %v", err)
		}
		if err := st.AppendEntries(makeTestEntries(1, 5)); err != nil {
			t.Fatalf("AppendEntries: %v", err)
		}
		_ = st.SaveSnapshot(Snapshot{Meta: SnapshotMeta{LastIncludedIndex: 3, LastIncludedTerm: 1}, Data: []byte("s")})
		if !runWithCrash(st, "after_validate", 3, makeTestEntries(4, 5)) {
			t.Fatal("expected crash at after_validate")
		}
		if st.log != nil {
			_ = st.log.Close()
		}
		// Simulate partial deletion during cleanup by removing wal.log inside raftlog.bak.
		_ = os.Remove(filepath.Join(dir, "raftlog.bak", "wal.log"))

		rec, err := OpenStorage(dir)
		if err != nil {
			t.Fatalf("OpenStorage after partial bak cleanup: %v", err)
		}
		defer rec.Close()
		entries, err := rec.LoadAllEntries()
		if err != nil || len(entries) != 2 || entries[0].Index != 4 || entries[1].Index != 5 {
			t.Fatalf("expected committed compacted entries [4,5], got %+v err=%v", entries, err)
		}
	})
}
