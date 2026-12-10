package raft

import (
	"bytes"
	"encoding/gob"
	"os"
	"path/filepath"
	"sync"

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

type Storage struct {
	mu   sync.Mutex
	dir  string
	log  *wal.WAL
	hs   HardState
	snap *Snapshot
	conf Configuration
}

func OpenStorage(dir string) (*Storage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w, err := wal.Open(filepath.Join(dir, "raftlog"))
	if err != nil {
		return nil, err
	}
	s := &Storage{dir: dir, log: w}
	if err := s.loadHardState(); err != nil {
		return nil, err
	}
	if err := s.loadSnapshot(); err != nil {
		return nil, err
	}
	if s.snap != nil {
		s.conf = s.snap.Meta.Configuration
	}
	return s, nil
}

func (s *Storage) hsPath() string   { return filepath.Join(s.dir, "hardstate.gob") }
func (s *Storage) snapPath() string { return filepath.Join(s.dir, "snapshot.gob") }
func (s *Storage) confPath() string { return filepath.Join(s.dir, "config.gob") }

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

func (s *Storage) loadSnapshot() error {
	data, err := os.ReadFile(s.snapPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var snap Snapshot
	dec := gob.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&snap); err != nil {
		return err
	}
	s.snap = &snap
	return nil
}

func (s *Storage) SaveSnapshot(snap Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snap); err != nil {
		return err
	}
	if err := atomicWriteFile(s.snapPath(), buf.Bytes()); err != nil {
		return err
	}
	s.snap = &snap
	s.conf = snap.Meta.Configuration
	return nil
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
	_, err := wal.Replay(filepath.Join(s.dir, "raftlog"), func(rec wal.Record) error {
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

func (s *Storage) CompactLogUpTo(lastIncludedIndex uint64, remaining []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	logDir := filepath.Join(s.dir, "raftlog")
	tmpDir := filepath.Join(s.dir, "raftlog.tmp")
	_ = os.RemoveAll(tmpDir)
	tmpWAL, err := wal.Open(tmpDir)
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
	if err := tmpWAL.Close(); err != nil {
		_ = os.RemoveAll(tmpDir)
		return err
	}

	if err := s.log.Close(); err != nil {
		_ = os.RemoveAll(tmpDir)
		return err
	}
	if err := os.RemoveAll(logDir); err != nil {
		return err
	}
	if err := os.Rename(tmpDir, logDir); err != nil {
		return err
	}
	w, err := wal.Open(logDir)
	if err != nil {
		return err
	}
	s.log = w
	return nil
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
