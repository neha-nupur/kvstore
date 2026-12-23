package raft

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"kvstore/internal/storagecrypto"
	"kvstore/internal/wal"
)

type HardState struct {
	CurrentTerm uint64
	VotedFor    NodeID
	HasVoted    bool
}

type SnapshotMeta struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Configuration     Configuration
}

type Snapshot struct {
	Meta SnapshotMeta
	Data []byte
}

// SnapshotCatalogEntry tracks a verified durable snapshot in storage metadata.
type SnapshotCatalogEntry struct {
	Index        uint64    `json:"index"`
	Term         uint64    `json:"term"`
	VoterCount   int       `json:"voter_count"`
	LearnerCount int       `json:"learner_count"`
	Joint        bool      `json:"joint"`
	DataBytes    int       `json:"data_bytes"`
	SHA256       string    `json:"sha256"`
	Verified     bool      `json:"verified"`
	CreatedAt    time.Time `json:"created_at"`
}

type snapshotEnvelope struct {
	Version   int
	SnapBytes []byte
	SHA256    string
}

type Storage struct {
	mu             sync.Mutex
	dir            string
	log            *wal.WAL
	keyring        *storagecrypto.Keyring
	hs             HardState
	snap           *Snapshot
	conf           Configuration
	catalog        []SnapshotCatalogEntry
	compactionCnt  atomic.Uint64
	compactionHook func(stage string) // test-only deterministic crash simulation hook
	snapshotHook   func(stage string) // test-only deterministic snapshot crash hook
}

func OpenStorage(dir string) (*Storage, error) {
	return OpenStorageWithKeyring(dir, nil)
}

// OpenStorageWithKeyring opens Raft storage with optional authenticated AES-256-GCM
// envelope encryption for WAL segments and snapshots while keeping legacy unencrypted
// WAL/snapshot files readable across upgrades.
func OpenStorageWithKeyring(dir string, kr *storagecrypto.Keyring) (*Storage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Storage{dir: dir, keyring: kr}
	if err := s.loadHardState(); err != nil {
		return nil, err
	}
	if err := recoverSnapshotFilesWithKeyring(dir, kr); err != nil {
		return nil, err
	}
	if err := s.loadSnapshot(); err != nil {
		return nil, err
	}
	if s.snap != nil {
		s.conf = s.snap.Meta.Configuration
	}
	if err := s.loadSnapshotCatalog(); err != nil {
		return nil, err
	}
	if err := recoverWALDirsWithKeyring(dir, s.snap, kr); err != nil {
		return nil, err
	}
	w, err := wal.OpenWithKeyring(filepath.Join(dir, "raftlog"), kr)
	if err != nil {
		return nil, err
	}
	s.log = w
	return s, nil
}

func (s *Storage) hsPath() string          { return filepath.Join(s.dir, "hardstate.gob") }
func (s *Storage) snapPath() string        { return filepath.Join(s.dir, "snapshot.gob") }
func (s *Storage) snapCatalogPath() string { return filepath.Join(s.dir, "snapshot_catalog.json") }
func (s *Storage) confPath() string        { return filepath.Join(s.dir, "config.gob") }

func atomicWriteFile(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (s *Storage) loadHardState() error {
	data, err := os.ReadFile(s.hsPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	dec := gob.NewDecoder(bytes.NewReader(data))
	return dec.Decode(&s.hs)
}

func (s *Storage) SaveHardState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(hs); err != nil {
		return err
	}
	if err := atomicWriteFile(s.hsPath(), buf.Bytes()); err != nil {
		return err
	}
	s.hs = hs
	return nil
}

func (s *Storage) HardState() HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs
}

func decodeAndVerifySnapshotBytes(data []byte) (Snapshot, string, error) {
	return decodeAndVerifySnapshotBytesWithKeyring(data, nil)
}

func decodeAndVerifySnapshotBytesWithKeyring(data []byte, kr *storagecrypto.Keyring) (Snapshot, string, error) {
	if len(data) == 0 {
		return Snapshot{}, "", fmt.Errorf("raft storage: empty snapshot file")
	}
	if storagecrypto.IsEncrypted(data) {
		plain, _, _, err := kr.Decrypt(data, []byte("snapshot"))
		if err != nil {
			return Snapshot{}, "", fmt.Errorf("raft storage: decrypt snapshot: %w", err)
		}
		data = plain
	}
	var env snapshotEnvelope
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&env); err == nil && env.Version == 1 && env.SHA256 != "" && len(env.SnapBytes) > 0 {
		want := sha256HexBytes(env.SnapBytes)
		if env.SHA256 != want {
			return Snapshot{}, "", fmt.Errorf("raft storage: snapshot checksum mismatch (got %s want %s)", env.SHA256, want)
		}
		var snap Snapshot
		if err := gob.NewDecoder(bytes.NewReader(env.SnapBytes)).Decode(&snap); err != nil {
			return Snapshot{}, "", fmt.Errorf("raft storage: corrupt snapshot payload: %w", err)
		}
		return snap, env.SHA256, nil
	}
	// Legacy un-enveloped Snapshot format backward compatibility.
	var snap Snapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&snap); err != nil {
		return Snapshot{}, "", fmt.Errorf("raft storage: corrupt snapshot file: %w", err)
	}
	if snap.Meta.LastIncludedIndex == 0 && len(snap.Data) == 0 {
		return Snapshot{}, "", fmt.Errorf("raft storage: invalid empty legacy snapshot")
	}
	return snap, sha256HexBytes(data), nil
}

func sha256HexBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validateSnapshotFile(path string) (Snapshot, string, error) {
	return validateSnapshotFileWithKeyring(path, nil)
}

func validateSnapshotFileWithKeyring(path string, kr *storagecrypto.Keyring) (Snapshot, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Snapshot{}, "", err
	}
	return decodeAndVerifySnapshotBytesWithKeyring(data, kr)
}

func recoverSnapshotFiles(baseDir string) error {
	return recoverSnapshotFilesWithKeyring(baseDir, nil)
}

func recoverSnapshotFilesWithKeyring(baseDir string, kr *storagecrypto.Keyring) error {
	mainPath := filepath.Join(baseDir, "snapshot.gob")
	tmpPath := filepath.Join(baseDir, "snapshot.gob.tmp")
	bakPath := filepath.Join(baseDir, "snapshot.gob.bak")

	_, mainErr := os.Stat(mainPath)
	_, tmpErr := os.Stat(tmpPath)
	_, bakErr := os.Stat(bakPath)
	hasMain := mainErr == nil
	hasTmp := tmpErr == nil
	hasBak := bakErr == nil

	switch {
	case hasMain && !hasTmp && !hasBak:
		return nil
	case hasMain && hasTmp && !hasBak:
		if err := os.Remove(tmpPath); err != nil && !os.IsNotExist(err) {
			return err
		}
		return syncDirBestEffort(baseDir)
	case !hasMain && hasBak:
		if hasTmp {
			if _, _, err := validateSnapshotFileWithKeyring(tmpPath, kr); err == nil {
				if err := os.Rename(tmpPath, mainPath); err != nil {
					return err
				}
				_ = os.Remove(bakPath)
				return syncDirBestEffort(baseDir)
			}
			_ = os.Remove(tmpPath)
		}
		if _, _, err := validateSnapshotFileWithKeyring(bakPath, kr); err != nil {
			return fmt.Errorf("raft storage: backup snapshot invalid during rollback: %w", err)
		}
		if err := os.Rename(bakPath, mainPath); err != nil {
			return err
		}
		return syncDirBestEffort(baseDir)
	case hasMain && hasBak:
		if hasTmp {
			_ = os.Remove(tmpPath)
		}
		if _, _, err := validateSnapshotFileWithKeyring(mainPath, kr); err == nil {
			_ = os.Remove(bakPath)
			return syncDirBestEffort(baseDir)
		}
		if _, _, err := validateSnapshotFileWithKeyring(bakPath, kr); err != nil {
			return fmt.Errorf("raft storage: both main and backup snapshots corrupt: %w", err)
		}
		_ = os.Remove(mainPath)
		if err := os.Rename(bakPath, mainPath); err != nil {
			return err
		}
		return syncDirBestEffort(baseDir)
	case !hasMain && hasTmp && !hasBak:
		if _, _, err := validateSnapshotFileWithKeyring(tmpPath, kr); err == nil {
			if err := os.Rename(tmpPath, mainPath); err != nil {
				return err
			}
			return syncDirBestEffort(baseDir)
		}
		_ = os.Remove(tmpPath)
		return syncDirBestEffort(baseDir)
	}
	return nil
}

func (s *Storage) invokeSnapshotHook(stage string) {
	if s.snapshotHook != nil {
		s.snapshotHook(stage)
	}
}

// SetSnapshotHook installs an internal stage hook for deterministic snapshot crash tests.
func (s *Storage) SetSnapshotHook(fn func(stage string)) {
	s.snapshotHook = fn
}

func (s *Storage) loadSnapshot() error {
	data, err := os.ReadFile(s.snapPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	snap, _, err := decodeAndVerifySnapshotBytesWithKeyring(data, s.keyring)
	if err != nil {
		return err
	}
	s.snap = &snap
	return nil
}

func (s *Storage) loadSnapshotCatalog() error {
	data, err := os.ReadFile(s.snapCatalogPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var entries []SnapshotCatalogEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return fmt.Errorf("raft storage: invalid snapshot catalog: %w", err)
	}
	s.catalog = entries
	return nil
}

func (s *Storage) saveSnapshotCatalogLocked() error {
	data, err := json.MarshalIndent(s.catalog, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(s.snapCatalogPath(), data)
}

// SnapshotCatalog returns verified snapshot metadata entries recorded by this node.
func (s *Storage) SnapshotCatalog() []SnapshotCatalogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SnapshotCatalogEntry, len(s.catalog))
	copy(out, s.catalog)
	return out
}

func (s *Storage) SaveSnapshot(snap Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var snapBuf bytes.Buffer
	if err := gob.NewEncoder(&snapBuf).Encode(snap); err != nil {
		return err
	}
	snapBytes := snapBuf.Bytes()
	digest := sha256HexBytes(snapBytes)
	env := snapshotEnvelope{Version: 1, SnapBytes: snapBytes, SHA256: digest}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(env); err != nil {
		return err
	}
	writeBytes := buf.Bytes()
	if s.keyring != nil {
		encBytes, err := s.keyring.Encrypt(writeBytes, []byte("snapshot"))
		if err != nil {
			return err
		}
		writeBytes = encBytes
	}

	mainPath := s.snapPath()
	tmpPath := mainPath + ".tmp"
	bakPath := mainPath + ".bak"
	_ = os.Remove(tmpPath)
	if _, err := os.Stat(bakPath); err == nil {
		if err := recoverSnapshotFilesWithKeyring(s.dir, s.keyring); err != nil {
			return err
		}
	}

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(writeBytes); err != nil {
		f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if _, _, err := validateSnapshotFileWithKeyring(tmpPath, s.keyring); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	s.invokeSnapshotHook("before_swap")

	hasExisting := false
	if _, err := os.Stat(mainPath); err == nil {
		hasExisting = true
		if err := os.Rename(mainPath, bakPath); err != nil {
			_ = os.Remove(tmpPath)
			return err
		}
		_ = syncDirBestEffort(s.dir)
		s.invokeSnapshotHook("after_backup")
	}

	if err := os.Rename(tmpPath, mainPath); err != nil {
		if hasExisting {
			_ = os.Rename(bakPath, mainPath)
			_ = syncDirBestEffort(s.dir)
		}
		return err
	}
	_ = syncDirBestEffort(s.dir)
	s.invokeSnapshotHook("after_install")

	if _, _, err := validateSnapshotFile(mainPath); err != nil {
		_ = os.Remove(mainPath)
		if hasExisting {
			_ = os.Rename(bakPath, mainPath)
			_ = syncDirBestEffort(s.dir)
		}
		return err
	}
	s.invokeSnapshotHook("after_validate")

	if hasExisting {
		if err := os.Remove(bakPath); err != nil && !os.IsNotExist(err) {
			return err
		}
		s.invokeSnapshotHook("after_bak_cleanup")
	}
	_ = syncDirBestEffort(s.dir)

	s.snap = &snap
	s.conf = snap.Meta.Configuration

	entry := SnapshotCatalogEntry{
		Index:        snap.Meta.LastIncludedIndex,
		Term:         snap.Meta.LastIncludedTerm,
		VoterCount:   len(snap.Meta.Configuration.Voters),
		LearnerCount: len(snap.Meta.Configuration.Learners),
		Joint:        snap.Meta.Configuration.Joint,
		DataBytes:    len(snap.Data),
		SHA256:       digest,
		Verified:     true,
		CreatedAt:    time.Now().UTC(),
	}
	s.catalog = append(s.catalog, entry)
	if len(s.catalog) > 64 {
		s.catalog = s.catalog[len(s.catalog)-64:]
	}
	return s.saveSnapshotCatalogLocked()
}

func (s *Storage) LatestSnapshot() *Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snap
}

func (s *Storage) SaveConfiguration(c Configuration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(c); err != nil {
		return err
	}
	if err := atomicWriteFile(s.confPath(), buf.Bytes()); err != nil {
		return err
	}
	s.conf = c
	return nil
}

func (s *Storage) LoadConfiguration() (Configuration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(s.confPath())
	if err != nil {
		return Configuration{}, false
	}
	var c Configuration
	dec := gob.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&c); err != nil {
		return Configuration{}, false
	}
	return c, true
}

func (s *Storage) AppendEntries(entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(e); err != nil {
			return err
		}
		if _, err := s.log.Append(buf.Bytes()); err != nil {
			return err
		}
	}
	return s.log.Flush()
}

func (s *Storage) LoadAllEntries() ([]LogEntry, error) {
	var entries []LogEntry
	_, err := wal.ReplayWithKeyring(filepath.Join(s.dir, "raftlog"), s.keyring, func(rec wal.Record) error {
		var e LogEntry
		dec := gob.NewDecoder(bytes.NewReader(rec.Data))
		if err := dec.Decode(&e); err != nil {
			return err
		}
		entries = append(entries, e)
		return nil
	})
	return entries, err
}

const compactionMarkerFile = ".compaction_complete"

type walCompactionManifest struct {
	LastIncludedIndex uint64
	EntryCount        int
	WALSize           int64
	WALCRC32          uint32
	ManifestCRC       uint32
}

func computeManifestCRC(m walCompactionManifest) uint32 {
	h := crc32.NewIEEE()
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(struct {
		LastIncludedIndex uint64
		EntryCount        int
		WALSize           int64
		WALCRC32          uint32
	}{m.LastIncludedIndex, m.EntryCount, m.WALSize, m.WALCRC32})
	_, _ = h.Write(buf.Bytes())
	return h.Sum32()
}

func syncDirBestEffort(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return err
	}
	return nil
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func writeCompactionManifest(walDir string, lastIncludedIdx uint64, entryCount int) error {
	walPath := filepath.Join(walDir, "wal.log")
	raw, err := os.ReadFile(walPath)
	if err != nil {
		return err
	}
	m := walCompactionManifest{
		LastIncludedIndex: lastIncludedIdx,
		EntryCount:        entryCount,
		WALSize:           int64(len(raw)),
		WALCRC32:          crc32.ChecksumIEEE(raw),
	}
	m.ManifestCRC = computeManifestCRC(m)
	data, err := gobEncode(m)
	if err != nil {
		return err
	}
	if err := atomicWriteFile(filepath.Join(walDir, compactionMarkerFile), data); err != nil {
		return err
	}
	return syncDirBestEffort(walDir)
}

func validateCompactedWALDir(walDir string, snap *Snapshot) error {
	return validateCompactedWALDirWithKeyring(walDir, snap, nil)
}

func validateCompactedWALDirWithKeyring(walDir string, snap *Snapshot, kr *storagecrypto.Keyring) error {
	markerPath := filepath.Join(walDir, compactionMarkerFile)
	markerBytes, err := os.ReadFile(markerPath)
	if err != nil {
		return fmt.Errorf("raft storage: missing compaction marker in %s: %w", walDir, err)
	}
	var m walCompactionManifest
	if err := gobDecode(markerBytes, &m); err != nil {
		return fmt.Errorf("raft storage: corrupt compaction marker in %s: %w", walDir, err)
	}
	if m.ManifestCRC != computeManifestCRC(m) {
		return fmt.Errorf("raft storage: compaction marker checksum mismatch in %s", walDir)
	}
	if snap != nil && m.LastIncludedIndex > snap.Meta.LastIncludedIndex {
		return fmt.Errorf("raft storage: compacted WAL index %d ahead of snapshot %d", m.LastIncludedIndex, snap.Meta.LastIncludedIndex)
	}

	walPath := filepath.Join(walDir, "wal.log")
	raw, err := os.ReadFile(walPath)
	if err != nil {
		return fmt.Errorf("raft storage: missing wal.log in %s: %w", walDir, err)
	}
	if int64(len(raw)) != m.WALSize {
		return fmt.Errorf("raft storage: wal.log size mismatch in %s (%d vs %d)", walDir, len(raw), m.WALSize)
	}
	if crc32.ChecksumIEEE(raw) != m.WALCRC32 {
		return fmt.Errorf("raft storage: wal.log checksum mismatch in %s", walDir)
	}

	var count int
	var prevIdx uint64
	consumed, err := wal.ReplayWithKeyring(walDir, kr, func(rec wal.Record) error {
		var e LogEntry
		if err := gobDecode(rec.Data, &e); err != nil {
			return err
		}
		if e.Index <= m.LastIncludedIndex {
			return fmt.Errorf("entry index %d <= compacted index %d", e.Index, m.LastIncludedIndex)
		}
		if e.Index <= prevIdx {
			return fmt.Errorf("non-monotonic entry index %d <= %d", e.Index, prevIdx)
		}
		prevIdx = e.Index
		count++
		return nil
	})
	if err != nil {
		return fmt.Errorf("raft storage: replay verification failed in %s: %w", walDir, err)
	}
	if consumed != m.WALSize || count != m.EntryCount {
		return fmt.Errorf("raft storage: truncated/incomplete WAL in %s (consumed=%d/%d entries=%d/%d)", walDir, consumed, m.WALSize, count, m.EntryCount)
	}
	return nil
}

func validateActiveWALDir(walDir string, snap *Snapshot) error {
	return validateActiveWALDirWithKeyring(walDir, snap, nil)
}

func validateActiveWALDirWithKeyring(walDir string, snap *Snapshot, kr *storagecrypto.Keyring) error {
	if !dirExists(walDir) {
		return fmt.Errorf("raft storage: WAL directory missing: %s", walDir)
	}
	markerPath := filepath.Join(walDir, compactionMarkerFile)
	if _, err := os.Stat(markerPath); err == nil {
		return validateCompactedWALDirWithKeyring(walDir, snap, kr)
	}
	walPath := filepath.Join(walDir, "wal.log")
	fi, err := os.Stat(walPath)
	if err != nil {
		return fmt.Errorf("raft storage: active WAL missing wal.log in %s: %w", walDir, err)
	}
	_, err = wal.ReplayWithKeyring(walDir, kr, func(rec wal.Record) error {
		var e LogEntry
		return gobDecode(rec.Data, &e)
	})
	if err != nil {
		return fmt.Errorf("raft storage: active WAL replay failed in %s: %w", walDir, err)
	}
	_ = fi
	return nil
}

func removeCompactionMarker(walDir string) {
	_ = os.Remove(filepath.Join(walDir, compactionMarkerFile))
}

func recoverWALDirs(baseDir string, snap *Snapshot) error {
	return recoverWALDirsWithKeyring(baseDir, snap, nil)
}

func recoverWALDirsWithKeyring(baseDir string, snap *Snapshot, kr *storagecrypto.Keyring) error {
	logDir := filepath.Join(baseDir, "raftlog")
	tmpDir := filepath.Join(baseDir, "raftlog.tmp")
	bakDir := filepath.Join(baseDir, "raftlog.bak")

	hasMain := dirExists(logDir)
	hasTmp := dirExists(tmpDir)
	hasBak := dirExists(bakDir)

	switch {
	case hasMain && !hasTmp && !hasBak:
		// Steady state or crash right after removing bakDir before marker cleanup.
		removeCompactionMarker(logDir)
		return nil

	case hasMain && hasTmp && !hasBak:
		// Crash during staging before swap: active raftlog is untouched; discard incomplete tmp.
		if err := os.RemoveAll(tmpDir); err != nil {
			return err
		}
		removeCompactionMarker(logDir)
		return syncDirBestEffort(baseDir)

	case !hasMain && hasBak:
		// Crash after moving raftlog -> raftlog.bak, before raftlog.tmp -> raftlog completed.
		if hasTmp && validateCompactedWALDirWithKeyring(tmpDir, snap, kr) == nil {
			if err := os.Rename(tmpDir, logDir); err != nil {
				return err
			}
			_ = syncDirBestEffort(baseDir)
			if err := validateCompactedWALDirWithKeyring(logDir, snap, kr); err != nil {
				_ = os.RemoveAll(logDir)
				if rErr := os.Rename(bakDir, logDir); rErr != nil {
					return rErr
				}
				return err
			}
			if err := os.RemoveAll(bakDir); err != nil {
				return err
			}
			removeCompactionMarker(logDir)
			return syncDirBestEffort(baseDir)
		}
		// Candidate tmp is missing or invalid/incomplete -> roll back to bakDir.
		if hasTmp {
			_ = os.RemoveAll(tmpDir)
		}
		if err := validateActiveWALDirWithKeyring(bakDir, snap, kr); err != nil {
			return fmt.Errorf("raft storage: backup WAL invalid during rollback: %w", err)
		}
		if err := os.Rename(bakDir, logDir); err != nil {
			return err
		}
		removeCompactionMarker(logDir)
		return syncDirBestEffort(baseDir)

	case hasMain && hasBak:
		// Crash after installing replacement raftlog (or during cleanup of raftlog.bak).
		if hasTmp {
			_ = os.RemoveAll(tmpDir)
		}
		if validateActiveWALDirWithKeyring(logDir, snap, kr) == nil {
			if err := os.RemoveAll(bakDir); err != nil {
				return err
			}
			removeCompactionMarker(logDir)
			return syncDirBestEffort(baseDir)
		}
		// Installed raftlog failed validation while backup exists -> restore backup.
		if err := validateActiveWALDirWithKeyring(bakDir, snap, kr); err != nil {
			return fmt.Errorf("raft storage: both main and backup WAL failed validation: %w", err)
		}
		if err := os.RemoveAll(logDir); err != nil {
			return err
		}
		if err := os.Rename(bakDir, logDir); err != nil {
			return err
		}
		removeCompactionMarker(logDir)
		return syncDirBestEffort(baseDir)

	case !hasMain && hasTmp && !hasBak:
		// No active or backup WAL; accept tmpDir ONLY if it is a completely valid compacted WAL.
		if validateCompactedWALDirWithKeyring(tmpDir, snap, kr) == nil {
			if err := os.Rename(tmpDir, logDir); err != nil {
				return err
			}
			removeCompactionMarker(logDir)
			return syncDirBestEffort(baseDir)
		}
		return os.RemoveAll(tmpDir)
	}
	return nil
}

func (s *Storage) invokeCompactionHook(stage string) {
	if s.compactionHook != nil {
		s.compactionHook(stage)
	}
}

func (s *Storage) CompactLogUpTo(lastIncludedIndex uint64, remaining []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	logDir := filepath.Join(s.dir, "raftlog")
	tmpDir := filepath.Join(s.dir, "raftlog.tmp")
	bakDir := filepath.Join(s.dir, "raftlog.bak")

	// Clear any orphaned staging directories from an earlier aborted run.
	if dirExists(tmpDir) {
		if err := os.RemoveAll(tmpDir); err != nil {
			return err
		}
	}
	if dirExists(bakDir) {
		if err := recoverWALDirsWithKeyring(s.dir, s.snap, s.keyring); err != nil {
			return err
		}
	}

	tmpWAL, err := wal.OpenWithKeyring(tmpDir, s.keyring)
	if err != nil {
		return err
	}
	for _, e := range remaining {
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(e); err != nil {
			_ = tmpWAL.Close()
			_ = os.RemoveAll(tmpDir)
			return err
		}
		if _, err := tmpWAL.Append(buf.Bytes()); err != nil {
			_ = tmpWAL.Close()
			_ = os.RemoveAll(tmpDir)
			return err
		}
	}
	if err := tmpWAL.Flush(); err != nil {
		_ = tmpWAL.Close()
		_ = os.RemoveAll(tmpDir)
		return err
	}
	if err := tmpWAL.Close(); err != nil {
		_ = os.RemoveAll(tmpDir)
		return err
	}
	if err := writeCompactionManifest(tmpDir, lastIncludedIndex, len(remaining)); err != nil {
		_ = os.RemoveAll(tmpDir)
		return err
	}
	if err := validateCompactedWALDirWithKeyring(tmpDir, s.snap, s.keyring); err != nil {
		_ = os.RemoveAll(tmpDir)
		return err
	}
	s.invokeCompactionHook("before_swap")

	if err := s.log.Close(); err != nil {
		return err
	}

	// Preserve current valid WAL in raftlog.bak before installing raftlog.tmp.
	if err := os.Rename(logDir, bakDir); err != nil {
		w, openErr := wal.OpenWithKeyring(logDir, s.keyring)
		if openErr == nil {
			s.log = w
		}
		return err
	}
	_ = syncDirBestEffort(s.dir)
	s.invokeCompactionHook("after_backup")

	if err := os.Rename(tmpDir, logDir); err != nil {
		// Roll back backup -> active raftlog immediately on rename failure.
		_ = os.Rename(bakDir, logDir)
		_ = syncDirBestEffort(s.dir)
		w, openErr := wal.OpenWithKeyring(logDir, s.keyring)
		if openErr == nil {
			s.log = w
		}
		return err
	}
	_ = syncDirBestEffort(s.dir)
	s.invokeCompactionHook("after_install")

	if err := validateCompactedWALDirWithKeyring(logDir, s.snap, s.keyring); err != nil {
		_ = os.RemoveAll(logDir)
		_ = os.Rename(bakDir, logDir)
		_ = syncDirBestEffort(s.dir)
		w, openErr := wal.OpenWithKeyring(logDir, s.keyring)
		if openErr == nil {
			s.log = w
		}
		return err
	}
	s.invokeCompactionHook("after_validate")

	if err := os.RemoveAll(bakDir); err != nil {
		w, openErr := wal.OpenWithKeyring(logDir, s.keyring)
		if openErr == nil {
			s.log = w
		}
		return err
	}
	s.invokeCompactionHook("after_bak_cleanup")
	removeCompactionMarker(logDir)
	_ = syncDirBestEffort(s.dir)

	w, err := wal.OpenWithKeyring(logDir, s.keyring)
	if err != nil {
		return err
	}
	s.log = w
	s.compactionCnt.Add(1)
	return nil
}

// TelemetryStats returns cumulative compaction count and current raftlog directory size in bytes.
func (s *Storage) TelemetryStats() (walBytes uint64, compactionCount uint64) {
	if s == nil {
		return 0, 0
	}
	compactionCount = s.compactionCnt.Load()
	entries, err := os.ReadDir(filepath.Join(s.dir, "raftlog"))
	if err != nil {
		return 0, compactionCount
	}
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		if fi, err := de.Info(); err == nil && fi.Size() > 0 {
			walBytes += uint64(fi.Size())
		}
	}
	return walBytes, compactionCount
}

func (s *Storage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.log.Close()
}

func gobEncode(v interface{}) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func gobDecode(data []byte, v interface{}) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(v)
}
