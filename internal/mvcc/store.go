package mvcc

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/shard"
)

var (
	ErrWriteConflict = errors.New("mvcc: write-write conflict under snapshot isolation")
	ErrRangeFenced   = errors.New("mvcc: partition range fenced after shard migration cutover")
)

type Version struct {
	Value       []byte
	Ts          hlc.Timestamp
	TxnID       uint64
	Deleted     bool
	ExpiresAtNs int64
}

// Intent is an uncommitted write set held on behalf of a prepared but not
// yet resolved distributed transaction (see PrepareTxn). It is the
// analogue of a Percolator/2PC "lock": while an intent holds a key, no
// other transaction (local or distributed) may write that key until the
// intent is resolved via CommitPrepared or AbortPrepared. Intents are
// never visible to readers — Get only ever returns committed versions —
// so a prepared-but-undecided cross-shard write cannot be observed
// half-applied.
type Intent struct {
	TxnID   uint64
	BeginTs hlc.Timestamp
	Writes  []WriteOp
}

type WriteOp struct {
	Key         string
	Value       []byte
	Delete      bool
	ExpiresAtNs int64
}

type CommitRequest struct {
	TxnID    uint64
	BeginTs  hlc.Timestamp
	CommitTs hlc.Timestamp
	ReadSet  []string
	Writes   []WriteOp
}

type CommitOutcome struct {
	Committed         bool
	ConflictKeys      []string
	FencedByMigration string
	AppliedCommit     hlc.Timestamp
}

// PartitionKeyData holds the sorted version history for a single key transferred
// during shard rebalancing.
type PartitionKeyData struct {
	Key      string
	Versions []Version
}

type Store struct {
	mu          sync.RWMutex
	data        map[string][]Version
	appliedTxns map[uint64]hlc.Timestamp
	gcCollected uint64

	// intents and keyLocks implement the "prepare" (lock) phase of
	// cross-shard two-phase commit — see PrepareTxn/CommitPrepared/
	// AbortPrepared below and PLAN.md's "Cross-shard transactions"
	// section for the full protocol this participates in.
	intents  map[uint64]Intent
	keyLocks map[string]uint64 // key -> txnID currently holding an intent lock on it

	// fenced tracks partitions (migrationID -> PartitionSpec) whose authoritative
	// ownership has cut over to another shard and must reject stale writes.
	fenced map[string]shard.PartitionSpec
}

func NewStore() *Store {
	return &Store{
		data:        make(map[string][]Version),
		appliedTxns: make(map[uint64]hlc.Timestamp),
		intents:     make(map[uint64]Intent),
		keyLocks:    make(map[string]uint64),
		fenced:      make(map[string]shard.PartitionSpec),
	}
}

func (s *Store) Get(key string, asOf hlc.Timestamp) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	versions := s.data[key]
	for i := len(versions) - 1; i >= 0; i-- {
		if versions[i].Ts.LessEq(asOf) {
			if versions[i].Deleted {
				return nil, false
			}
			if versions[i].ExpiresAtNs > 0 && asOf.Physical >= versions[i].ExpiresAtNs {
				return nil, false
			}
			return versions[i].Value, true
		}
	}
	return nil, false
}

func (s *Store) latestVersionTsLocked(key string) (hlc.Timestamp, bool) {
	versions := s.data[key]
	if len(versions) == 0 {
		return hlc.Zero, false
	}
	return versions[len(versions)-1].Ts, true
}

// CheckConflicts is an optimistic, non-authoritative pre-check run by a
// client-facing Txn before it even proposes through raft (see
// storage.Txn.Commit): it lets an obviously-doomed commit fail fast
// without paying for a round trip through consensus. The *authoritative*
// check — the one that actually determines correctness — is the identical
// logic re-run deterministically inside ApplyCommit at raft-apply time on
// every replica, since that's the only point all replicas are guaranteed
// to agree on the current state.
func (s *Store) CheckConflicts(writeSet []string, beginTs hlc.Timestamp) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var conflicts []string
	for _, key := range writeSet {
		if ts, ok := s.latestVersionTsLocked(key); ok && beginTs.Less(ts) {
			conflicts = append(conflicts, key)
		}
		if _, locked := s.keyLocks[key]; locked {
			conflicts = append(conflicts, key)
		}
	}
	return conflicts
}

func (s *Store) isKeyFencedLocked(key string) (string, bool) {
	for migID, spec := range s.fenced {
		if spec.MatchesKey(key) {
			return migID, true
		}
	}
	return "", false
}

// CheckFenced reports whether any key in keys belongs to an actively fenced partition.
func (s *Store) CheckFenced(keys []string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, k := range keys {
		if migID, ok := s.isKeyFencedLocked(k); ok {
			return migID, true
		}
	}
	return "", false
}

func (s *Store) ApplyCommit(req CommitRequest) CommitOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()

	if ts, done := s.appliedTxns[req.TxnID]; done {
		return CommitOutcome{Committed: true, AppliedCommit: ts}
	}

	writeKeys := make([]string, len(req.Writes))
	for i, w := range req.Writes {
		writeKeys[i] = w.Key
		if migID, fenced := s.isKeyFencedLocked(w.Key); fenced {
			return CommitOutcome{Committed: false, FencedByMigration: migID, ConflictKeys: []string{w.Key}}
		}
	}
	var conflicts []string
	for _, key := range writeKeys {
		if ts, ok := s.latestVersionTsLocked(key); ok && req.BeginTs.Less(ts) {
			conflicts = append(conflicts, key)
		}
		// A key held by an in-flight cross-shard intent is off-limits to
		// ordinary local commits until that intent resolves — otherwise a
		// local write could land "underneath" a prepared distributed
		// transaction and then be silently clobbered (or silently survive
		// unexpectedly) once that transaction commits or aborts.
		if lockedBy, locked := s.keyLocks[key]; locked && lockedBy != req.TxnID {
			conflicts = append(conflicts, key)
		}
	}
	if len(conflicts) > 0 {
		return CommitOutcome{Committed: false, ConflictKeys: conflicts}
	}

	// Read-set validation (first-committer-wins on reads). This is what
	// upgrades the engine from snapshot isolation to serializability: a
	// transaction that READ a key must abort if any committed version of
	// that key has a timestamp newer than the transaction's beginTs,
	// because that read is no longer part of a serial order with the
	// intervening writer. Without this check, two transactions that read
	// each other's keys and write disjoint keys can BOTH commit and
	// violate an invariant neither would have broken alone — the write-
	// skew anomaly (see test/mvcc_write_skew_test.go for the classic
	// doctors-on-call reproduction). Keys the transaction wrote itself
	// are excluded: a re-read of its own write is checked by the write-set
	// scan above, not here.
	writeSet := make(map[string]struct{}, len(writeKeys))
	for _, k := range writeKeys {
		writeSet[k] = struct{}{}
	}
	for _, key := range req.ReadSet {
		if _, self := writeSet[key]; self {
			continue
		}
		if ts, ok := s.latestVersionTsLocked(key); ok && req.BeginTs.Less(ts) {
			conflicts = append(conflicts, key)
		}
	}
	if len(conflicts) > 0 {
		return CommitOutcome{Committed: false, ConflictKeys: conflicts}
	}

	for _, w := range req.Writes {
		versions := s.data[w.Key]
		pos := sort.Search(len(versions), func(i int) bool {
			return req.CommitTs.LessEq(versions[i].Ts)
		})
		// Idempotency under log replay: if this exact write (same txn, same
		// commit timestamp) is already present — possible when the
		// appliedTxns dedup record was GC-pruned and the raft entry is
		// replayed after a restart or snapshot restore — inserting would
		// create a duplicate version. Re-applying must be a no-op.
		if pos < len(versions) && versions[pos].Ts.Equal(req.CommitTs) && versions[pos].TxnID == req.TxnID {
			continue
		}
		v := Version{Value: w.Value, Ts: req.CommitTs, TxnID: req.TxnID, Deleted: w.Delete, ExpiresAtNs: w.ExpiresAtNs}
		versions = append(versions, Version{})
		copy(versions[pos+1:], versions[pos:])
		versions[pos] = v
		s.data[w.Key] = versions
	}
	s.appliedTxns[req.TxnID] = req.CommitTs
	return CommitOutcome{Committed: true, AppliedCommit: req.CommitTs}
}

// PrepareTxn is phase one of cross-shard two-phase commit. It attempts to
// atomically acquire an intent lock on every key in writes; it succeeds
// (and durably records the intent) only if none of those keys have a
// committed version after beginTs and none are already locked by a
// different in-flight intent. On success the keys are locked — invisible
// to readers, but blocking every other writer — until CommitPrepared or
// AbortPrepared resolves txnID. Like ApplyCommit, this must be called
// identically on every replica via the raft log so all replicas reach the
// same yes/no vote; it is not meaningful to call directly off the apply
// path.
func (s *Store) PrepareTxn(txnID uint64, beginTs hlc.Timestamp, writes []WriteOp) (ok bool, conflicts []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Idempotent under raft-entry replay (e.g. a leader re-proposing after
	// a failed round trip): if we already hold this exact intent, or
	// already resolved it to committed, just confirm success again.
	if _, exists := s.intents[txnID]; exists {
		return true, nil
	}
	if _, done := s.appliedTxns[txnID]; done {
		return true, nil
	}

	for _, w := range writes {
		if _, fenced := s.isKeyFencedLocked(w.Key); fenced {
			return false, []string{w.Key}
		}
		if ts, has := s.latestVersionTsLocked(w.Key); has && beginTs.Less(ts) {
			conflicts = append(conflicts, w.Key)
			continue
		}
		if lockedBy, locked := s.keyLocks[w.Key]; locked && lockedBy != txnID {
			conflicts = append(conflicts, w.Key)
		}
	}
	if len(conflicts) > 0 {
		return false, conflicts
	}

	s.intents[txnID] = Intent{TxnID: txnID, BeginTs: beginTs, Writes: append([]WriteOp{}, writes...)}
	for _, w := range writes {
		s.keyLocks[w.Key] = txnID
	}
	return true, nil
}

// CommitPrepared is phase two (the "yes" outcome): it makes a previously
// prepared intent's writes durably visible at commitTs and releases its
// locks, atomically (under the store's single mutex) with respect to any
// concurrent reader or writer. found is false if txnID has no known
// intent and was never applied — the caller (the coordinator, via
// storage.Engine) should treat that as "nothing to commit," which can
// legitimately happen if a coordinator crashes and retries a decision
// against a shard it never successfully prepared.
func (s *Store) CommitPrepared(txnID uint64, commitTs hlc.Timestamp) (outcome CommitOutcome, found bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if ts, done := s.appliedTxns[txnID]; done {
		return CommitOutcome{Committed: true, AppliedCommit: ts}, true
	}
	intent, ok := s.intents[txnID]
	if !ok {
		return CommitOutcome{}, false
	}

	for _, w := range intent.Writes {
		v := Version{Value: w.Value, Ts: commitTs, TxnID: txnID, Deleted: w.Delete, ExpiresAtNs: w.ExpiresAtNs}
		versions := s.data[w.Key]
		pos := sort.Search(len(versions), func(i int) bool {
			return commitTs.LessEq(versions[i].Ts)
		})
		versions = append(versions, Version{})
		copy(versions[pos+1:], versions[pos:])
		versions[pos] = v
		s.data[w.Key] = versions
		delete(s.keyLocks, w.Key)
	}
	delete(s.intents, txnID)
	s.appliedTxns[txnID] = commitTs
	return CommitOutcome{Committed: true, AppliedCommit: commitTs}, true
}

// AbortPrepared is phase two's "no" outcome: it discards a previously
// prepared intent and releases its locks without ever making the writes
// visible. It is always safe to call and always idempotent — aborting an
// unknown or already-resolved txnID is a no-op, which is exactly the
// behavior coordinator crash-recovery relies on (see cmd/kvgateway's
// coordinator: "when in doubt, abort" is only safe because abort can never
// fail loudly against a shard that already resolved the transaction).
func (s *Store) AbortPrepared(txnID uint64) (found bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	intent, ok := s.intents[txnID]
	if !ok {
		return false
	}
	for _, w := range intent.Writes {
		if s.keyLocks[w.Key] == txnID {
			delete(s.keyLocks, w.Key)
		}
	}
	delete(s.intents, txnID)
	return true
}

func (s *Store) GC(horizon hlc.Timestamp) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var collected uint64
	for key, versions := range s.data {
		if len(versions) <= 1 {
			continue
		}
		// keepFrom = index of the newest version at-or-before the horizon:
		// a reader at ts >= horizon can only ever observe versions at or
		// before... no — a reader at ts >> horizon observes the LATEST
		// version, so nothing past the horizon may ever be dropped, and
		// when NO version is at-or-before the horizon (clock skew between
		// the GC'ing node and the committing node, or a horizon pinned by
		// an old open transaction) the only safe action is to keep ALL
		// versions. GC may only collect versions that are strictly
		// shadowed by a newer-or-equal version still at-or-before the
		// horizon.
		keepFrom := 0
		for i := len(versions) - 1; i >= 0; i-- {
			if versions[i].Ts.LessEq(horizon) {
				keepFrom = i
				break
			}
		}
		if keepFrom > 0 {
			collected += uint64(keepFrom)
			s.data[key] = append([]Version{}, versions[keepFrom:]...)
		}
	}
	// Prune the appliedTxns dedup map down to records that can still
	// matter for conflict detection: a transaction only conflicts with
	// versions newer than its beginTs, so a record whose commitTs is at or
	// before the horizon can never conflict with any future transaction
	// (every future transaction begins after the horizon). Without this
	// pruning the map grows without bound on a long-lived store — one
	// entry per committed transaction, forever.
	for txnID, ts := range s.appliedTxns {
		if ts.LessEq(horizon) {
			delete(s.appliedTxns, txnID)
		}
	}
	s.gcCollected += collected
	return collected
}

func (s *Store) DebugVersions(key string) []Version {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Version, len(s.data[key]))
	copy(out, s.data[key])
	return out
}

func (s *Store) KeyCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// KV is a single live key/value pair, as returned by ScanLatest.
type KV struct {
	Key   string
	Value []byte
}

// ScanLatest returns up to limit live (non-deleted) keys whose key starts
// with prefix, at their most recently committed value, in sorted key order.
// It exists for read-only browsing (the HTTP dashboard's key explorer and
// the NL query engine's future "list keys" intent) rather than transactional
// reads, so it intentionally does not take an MVCC snapshot timestamp: it
// always reflects the latest committed state at the instant it runs.
func (s *Store) ScanLatest(prefix string, limit int) []KV {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	cap := len(keys)
	if limit > 0 && limit < cap {
		cap = limit
	}
	nowNs := time.Now().UnixNano()
	out := make([]KV, 0, cap)
	for _, k := range keys {
		if limit > 0 && len(out) >= limit {
			break
		}
		versions := s.data[k]
		if len(versions) == 0 {
			continue
		}
		latest := versions[len(versions)-1]
		if latest.Deleted || (latest.ExpiresAtNs > 0 && nowNs >= latest.ExpiresAtNs) {
			continue
		}
		out = append(out, KV{Key: k, Value: latest.Value})
	}
	return out
}

func (s *Store) VersionCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	total := 0
	for _, v := range s.data {
		total += len(v)
	}
	return total
}

type persistedState struct {
	Data        map[string][]Version
	AppliedTxns map[uint64]hlc.Timestamp
	// Intents and KeyLocks are included so that a follower installed from
	// a snapshot (rather than replaying the raft log entry by entry) does
	// not silently drop in-flight cross-shard locks: without this, a
	// snapshot taken between PrepareTxn and its resolution would let the
	// receiving replica "forget" the lock, and if it later became leader
	// it could accept a conflicting write the original leader would have
	// rejected.
	Intents  map[uint64]Intent
	KeyLocks map[string]uint64
	Fenced   map[string]shard.PartitionSpec
}

func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ps := persistedState{
		Data:        s.data,
		AppliedTxns: s.appliedTxns,
		Intents:     s.intents,
		KeyLocks:    s.keyLocks,
		Fenced:      s.fenced,
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(ps); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *Store) Restore(data []byte) error {
	var ps persistedState
	if len(data) > 0 {
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ps.Data == nil {
		ps.Data = make(map[string][]Version)
	}
	if ps.AppliedTxns == nil {
		ps.AppliedTxns = make(map[uint64]hlc.Timestamp)
	}
	if ps.Intents == nil {
		ps.Intents = make(map[uint64]Intent)
	}
	if ps.KeyLocks == nil {
		ps.KeyLocks = make(map[string]uint64)
	}
	if ps.Fenced == nil {
		ps.Fenced = make(map[string]shard.PartitionSpec)
	}
	s.data = ps.Data
	s.appliedTxns = ps.AppliedTxns
	s.intents = ps.Intents
	s.keyLocks = ps.KeyLocks
	s.fenced = ps.Fenced
	return nil
}

func hashLatestLivePairs(pairs []KV) string {
	h := sha256.New()
	var lenBuf [8]byte
	for _, p := range pairs {
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(p.Key)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(p.Key))
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(p.Value)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(p.Value)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ExportPartition extracts committed key versions, matching 2PC intents, applied
// dedup entries, max committed HLC, and a deterministic live-KV digest for spec.
func (s *Store) ExportPartition(spec shard.PartitionSpec) (
	keys []PartitionKeyData,
	intents []Intent,
	applied map[uint64]hlc.Timestamp,
	maxTs hlc.Timestamp,
	digest string,
) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var matchedKeys []string
	for k := range s.data {
		if spec.MatchesKey(k) {
			matchedKeys = append(matchedKeys, k)
		}
	}
	sort.Strings(matchedKeys)

	var livePairs []KV
	for _, k := range matchedKeys {
		vers := s.data[k]
		if len(vers) == 0 {
			continue
		}
		vc := make([]Version, len(vers))
		for i, v := range vers {
			var vb []byte
			if len(v.Value) > 0 {
				vb = append([]byte(nil), v.Value...)
			}
			vc[i] = Version{Value: vb, Ts: v.Ts, TxnID: v.TxnID, Deleted: v.Deleted, ExpiresAtNs: v.ExpiresAtNs}
			if maxTs.Less(v.Ts) {
				maxTs = v.Ts
			}
		}
		keys = append(keys, PartitionKeyData{Key: k, Versions: vc})
		latest := vc[len(vc)-1]
		if !latest.Deleted {
			livePairs = append(livePairs, KV{Key: k, Value: latest.Value})
		}
	}

	for _, intent := range s.intents {
		var matched []WriteOp
		for _, w := range intent.Writes {
			if spec.MatchesKey(w.Key) {
				var vb []byte
				if len(w.Value) > 0 {
					vb = append([]byte(nil), w.Value...)
				}
				matched = append(matched, WriteOp{Key: w.Key, Value: vb, Delete: w.Delete})
			}
		}
		if len(matched) > 0 {
			intents = append(intents, Intent{TxnID: intent.TxnID, BeginTs: intent.BeginTs, Writes: matched})
		}
	}
	sort.Slice(intents, func(i, j int) bool { return intents[i].TxnID < intents[j].TxnID })

	applied = make(map[uint64]hlc.Timestamp, len(s.appliedTxns))
	for txnID, ts := range s.appliedTxns {
		applied[txnID] = ts
	}
	return keys, intents, applied, maxTs, hashLatestLivePairs(livePairs)
}

// ComputePartitionDigest deterministically summarizes the live committed state and
// unresolved intents covering spec.
func (s *Store) ComputePartitionDigest(spec shard.PartitionSpec) (liveKeys int, totalVersions int, pendingIntents int, digest string) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var matched []string
	for k := range s.data {
		if spec.MatchesKey(k) {
			matched = append(matched, k)
		}
	}
	sort.Strings(matched)

	var livePairs []KV
	for _, k := range matched {
		vers := s.data[k]
		totalVersions += len(vers)
		if len(vers) > 0 && !vers[len(vers)-1].Deleted {
			liveKeys++
			livePairs = append(livePairs, KV{Key: k, Value: vers[len(vers)-1].Value})
		}
	}
	for _, in := range s.intents {
		for _, w := range in.Writes {
			if spec.MatchesKey(w.Key) {
				pendingIntents++
				break
			}
		}
	}
	return liveKeys, totalVersions, pendingIntents, hashLatestLivePairs(livePairs)
}

// ImportPartition atomically merges transferred MVCC versions, intents, and appliedTxns
// in sorted timestamp order without duplicating existing versions.
func (s *Store) ImportPartition(keys []PartitionKeyData, intents []Intent, applied map[uint64]hlc.Timestamp) (importedKeys int, importedIntents int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, pk := range keys {
		existing := s.data[pk.Key]
		changed := false
		for _, v := range pk.Versions {
			pos := sort.Search(len(existing), func(i int) bool {
				return v.Ts.LessEq(existing[i].Ts)
			})
			if pos < len(existing) && existing[pos].Ts.Equal(v.Ts) && existing[pos].TxnID == v.TxnID {
				continue
			}
			var vb []byte
			if len(v.Value) > 0 {
				vb = append([]byte(nil), v.Value...)
			}
			existing = append(existing, Version{})
			copy(existing[pos+1:], existing[pos:])
			existing[pos] = Version{Value: vb, Ts: v.Ts, TxnID: v.TxnID, Deleted: v.Deleted, ExpiresAtNs: v.ExpiresAtNs}
			changed = true
		}
		if changed {
			s.data[pk.Key] = existing
			importedKeys++
		}
	}
	for txnID, ts := range applied {
		if _, exists := s.appliedTxns[txnID]; !exists {
			s.appliedTxns[txnID] = ts
		}
	}
	for _, in := range intents {
		if _, exists := s.intents[in.TxnID]; exists {
			continue
		}
		if _, done := s.appliedTxns[in.TxnID]; done {
			continue
		}
		conflict := false
		for _, w := range in.Writes {
			if lockedBy, locked := s.keyLocks[w.Key]; locked && lockedBy != in.TxnID {
				conflict = true
				break
			}
		}
		if conflict {
			continue
		}
		cpWrites := append([]WriteOp(nil), in.Writes...)
		s.intents[in.TxnID] = Intent{TxnID: in.TxnID, BeginTs: in.BeginTs, Writes: cpWrites}
		for _, w := range cpWrites {
			s.keyLocks[w.Key] = in.TxnID
		}
		importedIntents++
	}
	return importedKeys, importedIntents
}

// SetPartitionFence records a Raft-replicated fence blocking future writes to spec.
func (s *Store) SetPartitionFence(migrationID string, spec shard.PartitionSpec) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fenced == nil {
		s.fenced = make(map[string]shard.PartitionSpec)
	}
	s.fenced[migrationID] = spec
}

// PurgePartition deletes obsolete key data covered by spec without removing active
// partition fences. Keys currently held by an unresolved 2PC intent lock are skipped.
func (s *Store) PurgePartition(spec shard.PartitionSpec) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for k := range s.data {
		if !spec.MatchesKey(k) {
			continue
		}
		if _, locked := s.keyLocks[k]; locked {
			continue
		}
		delete(s.data, k)
		removed++
	}
	return removed
}

// PendingIntents reports how many cross-shard transactions currently hold
// an unresolved intent lock on this shard — surfaced by the status/AI
// layer as a signal of coordinator trouble (a healthy cluster resolves
// intents within milliseconds; a growing count means a coordinator is
// stuck, slow, or partitioned away from this shard).
func (s *Store) PendingIntents() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.intents)
}

func (s *Store) AppliedTxnsCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.appliedTxns)
}

func (s *Store) AlreadyApplied(txnID uint64) (hlc.Timestamp, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ts, ok := s.appliedTxns[txnID]
	return ts, ok
}

// MaxCommittedTs returns the highest committed timestamp present in the store
// (across all key versions and appliedTxns), or hlc.Zero if none exist.
func (s *Store) MaxCommittedTs() hlc.Timestamp {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var maxTs hlc.Timestamp
	for _, versions := range s.data {
		if len(versions) > 0 {
			ts := versions[len(versions)-1].Ts
			if maxTs.Less(ts) {
				maxTs = ts
			}
		}
	}
	for _, ts := range s.appliedTxns {
		if maxTs.Less(ts) {
			maxTs = ts
		}
	}
	return maxTs
}
