package storage

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"sync"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/shard"
)

type Engine struct {
	store *mvcc.Store
	clock *hlc.Clock
	node  *raft.Node

	mu         sync.Mutex
	activeTxns map[uint64]hlc.Timestamp

	stopGC chan struct{}
	gcOnce sync.Once
}

func NewEngine(clock *hlc.Clock) *Engine {
	return &Engine{
		store:      mvcc.NewStore(),
		clock:      clock,
		activeTxns: make(map[uint64]hlc.Timestamp),
		stopGC:     make(chan struct{}),
	}
}

func (e *Engine) SetNode(n *raft.Node) {
	e.node = n
	if n != nil && e.clock != nil {
		n.SetClock(e.clock)
	}
}

// Clock returns the storage engine's Hybrid Logical Clock.
func (e *Engine) Clock() *hlc.Clock {
	return e.clock
}

// ObserveRemoteHLC validates a remote HLC timestamp and advances the local
// engine clock without altering committed MVCC state.
func (e *Engine) ObserveRemoteHLC(remote hlc.Timestamp) (hlc.Timestamp, error) {
	if e.clock == nil || remote.IsZero() {
		return hlc.Zero, nil
	}
	return e.clock.ObserveRemote(remote)
}

// opKind discriminates the raft log entries this state machine applies.
// opCommit is the original single-shard transaction path (unchanged wire
// shape, wrapped in raftEntry for uniformity); opPrepare/opCommitPrepared/
// opAbortPrepared implement the participant side of cross-shard two-phase
// commit driven by cmd/kvgateway's coordinator — see internal/mvcc's
// PrepareTxn/CommitPrepared/AbortPrepared doc comments for the protocol
// itself. Every kind is applied deterministically from data already in the
// raft log, so every replica (leader included) reaches the same state.
type opKind byte

const (
	opCommit opKind = iota
	opPrepare
	opCommitPrepared
	opAbortPrepared
	opImportPartition
	opSetFence
	opPurgePartition
)

// raftEntry is the single envelope type gob-encoded into every raft log
// entry's Data field. Only the fields relevant to Kind are populated.
type raftEntry struct {
	Kind opKind

	// opCommit
	Commit mvcc.CommitRequest

	// opPrepare
	PrepareTxnID   uint64
	PrepareBeginTs hlc.Timestamp
	PrepareWrites  []mvcc.WriteOp

	// opCommitPrepared / opAbortPrepared
	ResolveTxnID    uint64
	ResolveCommitTs hlc.Timestamp

	// opImportPartition
	ImportKeys    []mvcc.PartitionKeyData
	ImportIntents []mvcc.Intent
	ImportApplied map[uint64]hlc.Timestamp

	// opSetFence
	FenceMigrationID string
	FenceSpec        shard.PartitionSpec

	// opPurgePartition
	PurgeSpec shard.PartitionSpec
}

// PrepareOutcome is opPrepare's apply result.
type PrepareOutcome struct {
	Prepared          bool
	ConflictKeys      []string
	FencedByMigration string
}

// ackOutcome is opAbortPrepared's apply result — there's nothing to report
// beyond "handled," but a typed reply keeps the gob envelope consistent
// with every other op instead of returning a bare empty byte slice.
type ackOutcome struct{ OK bool }

func (e *Engine) Apply(entry raft.LogEntry) ([]byte, error) {
	var re raftEntry
	if err := gobDecode(entry.Data, &re); err != nil {
		return nil, err
	}
	switch re.Kind {
	case opCommit:
		req := re.Commit
		if ts, ok := e.store.AlreadyApplied(req.TxnID); ok {
			e.advanceClock(ts)
			return gobEncode(mvcc.CommitOutcome{Committed: true, AppliedCommit: ts})
		}
		outcome := e.store.ApplyCommit(req)
		if outcome.Committed {
			e.advanceClock(outcome.AppliedCommit)
		}
		return gobEncode(outcome)

	case opPrepare:
		keys := make([]string, len(re.PrepareWrites))
		for i, w := range re.PrepareWrites {
			keys[i] = w.Key
		}
		if migID, fenced := e.store.CheckFenced(keys); fenced {
			return gobEncode(PrepareOutcome{Prepared: false, ConflictKeys: keys, FencedByMigration: migID})
		}
		ok, conflicts := e.store.PrepareTxn(re.PrepareTxnID, re.PrepareBeginTs, re.PrepareWrites)
		return gobEncode(PrepareOutcome{Prepared: ok, ConflictKeys: conflicts})

	case opCommitPrepared:
		outcome, found := e.store.CommitPrepared(re.ResolveTxnID, re.ResolveCommitTs)
		if !found {
			return gobEncode(mvcc.CommitOutcome{Committed: false})
		}
		if outcome.Committed {
			e.advanceClock(outcome.AppliedCommit)
		}
		return gobEncode(outcome)

	case opAbortPrepared:
		e.store.AbortPrepared(re.ResolveTxnID)
		return gobEncode(ackOutcome{OK: true})

	case opImportPartition:
		impKeys, _ := e.store.ImportPartition(re.ImportKeys, re.ImportIntents, re.ImportApplied)
		for _, pk := range re.ImportKeys {
			if len(pk.Versions) > 0 {
				e.advanceClock(pk.Versions[len(pk.Versions)-1].Ts)
			}
		}
		return gobEncode(importOutcome{ImportedKeys: impKeys})

	case opSetFence:
		e.store.SetPartitionFence(re.FenceMigrationID, re.FenceSpec)
		return gobEncode(ackOutcome{OK: true})

	case opPurgePartition:
		removed := e.store.PurgePartition(re.PurgeSpec)
		return gobEncode(importOutcome{ImportedKeys: removed})

	default:
		return nil, fmt.Errorf("storage: unknown raft entry kind %d", re.Kind)
	}
}

type importOutcome struct{ ImportedKeys int }

func (e *Engine) advanceClock(ts hlc.Timestamp) {
	if e.clock != nil && !ts.Equal(hlc.Zero) {
		_, _ = e.clock.Update(ts)
	}
}

func (e *Engine) Snapshot() ([]byte, error) {
	return e.store.Snapshot()
}

// Restore restores the MVCC snapshot and advances HLC to preserve causal ordering.
func (e *Engine) Restore(data []byte) error {
	if err := e.store.Restore(data); err != nil {
		return err
	}
	e.advanceClock(e.store.MaxCommittedTs())
	return nil
}

// TransactionMetaSummary returns committed and prepared-intent counts for backup metadata.
func (e *Engine) TransactionMetaSummary() (pendingIntents int, appliedTxns int, maxCommittedTs hlc.Timestamp) {
	return e.store.PendingIntents(), e.store.AppliedTxnsCount(), e.store.MaxCommittedTs()
}

// ExtractEntryCommitTs inspects a Normal Raft log entry to extract its committed
// HLC timestamp (for opCommit and opCommitPrepared) for WAL archival & PITR bounds.
func ExtractEntryCommitTs(entry raft.LogEntry) (hlc.Timestamp, bool) {
	if entry.Type != raft.EntryNormal || len(entry.Data) == 0 {
		return hlc.Zero, false
	}
	var re raftEntry
	if err := gobDecode(entry.Data, &re); err != nil {
		return hlc.Zero, false
	}
	switch re.Kind {
	case opCommit:
		return re.Commit.CommitTs, !re.Commit.CommitTs.IsZero()
	case opCommitPrepared:
		return re.ResolveCommitTs, !re.ResolveCommitTs.IsZero()
	default:
		return hlc.Zero, false
	}
}

func (e *Engine) StartBackgroundGC(interval time.Duration) {
	e.gcOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-e.stopGC:
					return
				case <-ticker.C:
					// Reclaim abandoned transactions (client crashed /
					// connection dropped without Commit or Rollback)
					// BEFORE computing the horizon, or one leaked txn
					// pins the horizon — and with it every old MVCC
					// version — forever.
					e.EvictAbandonedTxns(maxTxnAge)
					horizon := e.gcHorizon()
					e.store.GC(horizon)
				}
			}
		}()
	})
}

func (e *Engine) StopBackgroundGC() {
	select {
	case <-e.stopGC:
	default:
		close(e.stopGC)
	}
}

func (e *Engine) gcHorizon() hlc.Timestamp {
	e.mu.Lock()
	defer e.mu.Unlock()
	horizon := e.clock.Now()
	for _, ts := range e.activeTxns {
		if ts.Less(horizon) {
			horizon = ts
		}
	}
	return horizon
}

// maxTxnAge bounds how long an un-closed transaction may pin the GC
// horizon. It must comfortably exceed the longest legitimate read
// transaction; a transaction older than this is presumed abandoned (client
// crashed or walked away without Commit/Rollback) and stops protecting old
// versions. Tradeoff: a read transaction genuinely held open longer than
// maxTxnAge can observe a GC'd-away older version (Get then behaves as if
// the key did not exist at its beginTs snapshot) — bounded staleness in
// exchange for bounded version growth.
const maxTxnAge = 10 * time.Minute

// EvictAbandonedTxns drops transactions older than maxAge from the active
// registry, returning how many were evicted. It runs on the background GC
// ticker and is exported for tests and operator tooling. Callers should
// pass maxTxnAge; a maxAge of 0 disables eviction entirely (no-op).
func (e *Engine) EvictAbandonedTxns(maxAge time.Duration) int {
	if maxAge <= 0 {
		return 0
	}
	cutoff := hlc.Timestamp{Physical: e.clock.Now().Physical - int64(maxAge), NodeID: 0}
	e.mu.Lock()
	defer e.mu.Unlock()
	var evicted int
	for id, ts := range e.activeTxns {
		if ts.Less(cutoff) {
			delete(e.activeTxns, id)
			evicted++
		}
	}
	return evicted
}

func txnIDFromTimestamp(ts hlc.Timestamp) uint64 {
	h := uint64(ts.Physical)
	h = h*1000003 ^ uint64(ts.Logical)
	h = h*1000003 ^ ts.NodeID
	if h == 0 {
		h = 1
	}
	return h
}

func (e *Engine) Store() *mvcc.Store { return e.store }

type ErrConflict struct {
	Keys []string
}

func (e *ErrConflict) Error() string {
	return fmt.Sprintf("mvcc: write-write conflict on keys %v", e.Keys)
}

// ErrFenced is returned when a write targets a key range that has been durably
// fenced in Raft after migration cutover.
type ErrFenced struct {
	MigrationID string
	Keys        []string
}

func (e *ErrFenced) Error() string {
	return fmt.Sprintf("storage: range fenced after migration %s cutover (keys %v)", e.MigrationID, e.Keys)
}

type Txn struct {
	engine  *Engine
	id      uint64
	beginTs hlc.Timestamp
	reads   map[string]struct{}
	writes  map[string]mvcc.WriteOp
	closed  bool
}

func (e *Engine) Begin(ctx context.Context) (*Txn, error) {
	if e.node == nil {
		return nil, fmt.Errorf("storage: engine not attached to a raft node")
	}
	readIndex, err := e.node.LinearizableReadIndex(ctx)
	if err != nil {
		return nil, err
	}
	// Confirming leadership only proves this node's log is caught up
	// through readIndex — apply happens asynchronously on a separate
	// goroutine, so without this wait a snapshot could start in the
	// narrow window between a write's commit and its local apply,
	// missing a write the client already observed as committed.
	if err := e.node.WaitApplied(ctx, readIndex); err != nil {
		return nil, err
	}
	beginTs := e.clock.Now()
	id := txnIDFromTimestamp(beginTs)

	e.mu.Lock()
	e.activeTxns[id] = beginTs
	e.mu.Unlock()

	return &Txn{
		engine:  e,
		id:      id,
		beginTs: beginTs,
		reads:   make(map[string]struct{}),
		writes:  make(map[string]mvcc.WriteOp),
	}, nil
}

func (t *Txn) Get(key string) ([]byte, bool) {
	t.reads[key] = struct{}{}
	if w, ok := t.writes[key]; ok {
		if w.Delete {
			return nil, false
		}
		return w.Value, true
	}
	return t.engine.store.Get(key, t.beginTs)
}

func (t *Txn) Put(key string, value []byte) {
	t.reads[key] = struct{}{}
	t.writes[key] = mvcc.WriteOp{Key: key, Value: value}
}

// PutWithExpiresAt stages a write with a deterministic Unix-nanosecond expiration timestamp.
func (t *Txn) PutWithExpiresAt(key string, value []byte, expiresAtNs int64) {
	t.reads[key] = struct{}{}
	t.writes[key] = mvcc.WriteOp{Key: key, Value: value, ExpiresAtNs: expiresAtNs}
}

// PutWithTTL stages a write that expires after ttl relative to the transaction start clock.
func (t *Txn) PutWithTTL(key string, value []byte, ttl time.Duration) {
	var expNs int64
	if ttl > 0 {
		expNs = t.beginTs.Physical + int64(ttl)
	}
	t.PutWithExpiresAt(key, value, expNs)
}

func (t *Txn) Delete(key string) {
	t.reads[key] = struct{}{}
	t.writes[key] = mvcc.WriteOp{Key: key, Delete: true}
}

func (t *Txn) BeginTs() hlc.Timestamp { return t.beginTs }

func (t *Txn) Rollback() {
	t.finish()
}

func (t *Txn) finish() {
	if t.closed {
		return
	}
	t.closed = true
	t.engine.mu.Lock()
	delete(t.engine.activeTxns, t.id)
	t.engine.mu.Unlock()
}

func (t *Txn) Commit(ctx context.Context) (hlc.Timestamp, error) {
	defer t.finish()

	if len(t.writes) == 0 {
		return t.beginTs, nil
	}

	writeKeys := make([]string, 0, len(t.writes))
	writes := make([]mvcc.WriteOp, 0, len(t.writes))
	for k, w := range t.writes {
		writeKeys = append(writeKeys, k)
		writes = append(writes, w)
	}

	if migID, fenced := t.engine.store.CheckFenced(writeKeys); fenced {
		return hlc.Zero, &ErrFenced{MigrationID: migID, Keys: writeKeys}
	}
	if conflicts := t.engine.store.CheckConflicts(writeKeys, t.beginTs); len(conflicts) > 0 {
		return hlc.Zero, &ErrConflict{Keys: conflicts}
	}

	commitTs := t.engine.clock.Now()
	readSet := make([]string, 0, len(t.reads))
	for k := range t.reads {
		readSet = append(readSet, k)
	}

	req := mvcc.CommitRequest{
		TxnID:    t.id,
		BeginTs:  t.beginTs,
		CommitTs: commitTs,
		ReadSet:  readSet,
		Writes:   writes,
	}
	data, err := gobEncode(raftEntry{Kind: opCommit, Commit: req})
	if err != nil {
		return hlc.Zero, err
	}

	result, err := t.engine.node.Propose(ctx, data)
	if err != nil {
		return hlc.Zero, err
	}
	var outcome mvcc.CommitOutcome
	if err := gobDecode(result, &outcome); err != nil {
		return hlc.Zero, err
	}
	if !outcome.Committed {
		if outcome.FencedByMigration != "" {
			return hlc.Zero, &ErrFenced{MigrationID: outcome.FencedByMigration, Keys: outcome.ConflictKeys}
		}
		return hlc.Zero, &ErrConflict{Keys: outcome.ConflictKeys}
	}
	return outcome.AppliedCommit, nil
}

// --- Cross-shard two-phase commit (participant side) ---
//
// These three methods are the shard-local half of the protocol driven by
// cmd/kvgateway's coordinator: PrepareTxn is phase one (a vote plus a
// lock), CommitPreparedTxn/AbortPreparedTxn is phase two (the resolution).
// Each is a single raft proposal, so — exactly like the single-shard Txn
// path above — every replica applies the identical, deterministic outcome.
// A cross-shard transaction never partially appears on a shard: writes
// are invisible until CommitPreparedTxn's entry commits, at which point
// they become visible atomically under the store's single mutex.

// PrepareTxn attempts to lock writes under txnID on this shard. It first
// confirms (via LinearizableReadIndex, exactly as Begin does) that this
// node is still an up-to-date leader before trusting its clock, then
// proposes the prepare as a raft entry so the vote is deterministic across
// the cluster. ok=false means the coordinator must abort the whole
// transaction — some other committed write or in-flight intent already
// touched one of these keys.
func (e *Engine) PrepareTxn(ctx context.Context, txnID uint64, writes []mvcc.WriteOp) (ok bool, conflictKeys []string, err error) {
	if e.node == nil {
		return false, nil, fmt.Errorf("storage: engine not attached to a raft node")
	}
	readIndex, err := e.node.LinearizableReadIndex(ctx)
	if err != nil {
		return false, nil, err
	}
	// See Begin's comment: wait for local apply to catch up to the
	// confirmed read index before trusting this node's conflict view.
	if err := e.node.WaitApplied(ctx, readIndex); err != nil {
		return false, nil, err
	}
	beginTs := e.clock.Now()

	data, err := gobEncode(raftEntry{Kind: opPrepare, PrepareTxnID: txnID, PrepareBeginTs: beginTs, PrepareWrites: writes})
	if err != nil {
		return false, nil, err
	}
	result, err := e.node.Propose(ctx, data)
	if err != nil {
		return false, nil, err
	}
	var out PrepareOutcome
	if err := gobDecode(result, &out); err != nil {
		return false, nil, err
	}
	if out.FencedByMigration != "" {
		return false, out.ConflictKeys, &ErrFenced{MigrationID: out.FencedByMigration, Keys: out.ConflictKeys}
	}
	return out.Prepared, out.ConflictKeys, nil
}

// ProposeImportPartition durably replicates and applies migrated MVCC key versions,
// pending intents, and applied-txn dedup records through Raft consensus.
func (e *Engine) ProposeImportPartition(ctx context.Context, keys []mvcc.PartitionKeyData, intents []mvcc.Intent, applied map[uint64]hlc.Timestamp) (int, error) {
	if e.node == nil {
		return 0, fmt.Errorf("storage: engine not attached to a raft node")
	}
	data, err := gobEncode(raftEntry{
		Kind:          opImportPartition,
		ImportKeys:    keys,
		ImportIntents: intents,
		ImportApplied: applied,
	})
	if err != nil {
		return 0, err
	}
	result, err := e.node.Propose(ctx, data)
	if err != nil {
		return 0, err
	}
	var out importOutcome
	if err := gobDecode(result, &out); err != nil {
		return 0, err
	}
	return out.ImportedKeys, nil
}

// ProposeSetPartitionFence commits a durable partition fence through Raft so
// all replicas reject stale writes targeting spec after cutover.
func (e *Engine) ProposeSetPartitionFence(ctx context.Context, migrationID string, spec shard.PartitionSpec) error {
	if e.node == nil {
		return fmt.Errorf("storage: engine not attached to a raft node")
	}
	data, err := gobEncode(raftEntry{
		Kind:             opSetFence,
		FenceMigrationID: migrationID,
		FenceSpec:        spec,
	})
	if err != nil {
		return err
	}
	_, err = e.node.Propose(ctx, data)
	return err
}

// ProposePurgePartition removes obsolete migrated keys through Raft consensus
// after cutover and verification complete. Active partition fences are preserved.
func (e *Engine) ProposePurgePartition(ctx context.Context, spec shard.PartitionSpec) (int, error) {
	if e.node == nil {
		return 0, fmt.Errorf("storage: engine not attached to a raft node")
	}
	data, err := gobEncode(raftEntry{
		Kind:      opPurgePartition,
		PurgeSpec: spec,
	})
	if err != nil {
		return 0, err
	}
	result, err := e.node.Propose(ctx, data)
	if err != nil {
		return 0, err
	}
	var out importOutcome
	if err := gobDecode(result, &out); err != nil {
		return 0, err
	}
	return out.ImportedKeys, nil
}

// ReplayMatchedEntries filters committed source WAL entries for keys belonging to
// spec and proposes them onto this destination shard's Raft log idempotently.
func (e *Engine) ReplayMatchedEntries(ctx context.Context, spec shard.PartitionSpec, entries []raft.LogEntry) (int, error) {
	if e.node == nil {
		return 0, fmt.Errorf("storage: engine not attached to a raft node")
	}
	replayed := 0
	for _, entry := range entries {
		if entry.Type != raft.EntryNormal || len(entry.Data) == 0 {
			continue
		}
		var re raftEntry
		if err := gobDecode(entry.Data, &re); err != nil {
			continue
		}
		switch re.Kind {
		case opCommit:
			var matched []mvcc.WriteOp
			for _, w := range re.Commit.Writes {
				if spec.MatchesKey(w.Key) {
					matched = append(matched, w)
				}
			}
			if len(matched) == 0 {
				continue
			}
			// Replicate filtered committed versions as an idempotent import so BeginTs/ReadSet
			// from another shard's pre-cutover state cannot spuriously conflict during catch-up.
			pks := make([]mvcc.PartitionKeyData, 0, len(matched))
			for _, w := range matched {
				pks = append(pks, mvcc.PartitionKeyData{
					Key: w.Key,
					Versions: []mvcc.Version{{
						Value:   w.Value,
						Ts:      re.Commit.CommitTs,
						TxnID:   re.Commit.TxnID,
						Deleted: w.Delete,
					}},
				})
			}
			if _, err := e.ProposeImportPartition(ctx, pks, nil, map[uint64]hlc.Timestamp{re.Commit.TxnID: re.Commit.CommitTs}); err != nil {
				return replayed, err
			}
			replayed++

		case opPrepare, opCommitPrepared, opAbortPrepared:
			data, err := gobEncode(re)
			if err != nil {
				return replayed, err
			}
			if re.Kind == opPrepare {
				var matched []mvcc.WriteOp
				for _, w := range re.PrepareWrites {
					if spec.MatchesKey(w.Key) {
						matched = append(matched, w)
					}
				}
				if len(matched) == 0 {
					continue
				}
				re.PrepareWrites = matched
				data, err = gobEncode(re)
				if err != nil {
					return replayed, err
				}
			}
			if _, err := e.node.Propose(ctx, data); err != nil {
				return replayed, err
			}
			replayed++
		}
	}
	return replayed, nil
}

// CommitPreparedTxn resolves a previously prepared intent to "committed,"
// choosing this shard's own commit timestamp (there is deliberately no
// single global commit timestamp across shards in this design — atomicity
// of visibility is what two-phase commit guarantees, not a shared clock
// reading; see PLAN.md). Safe to retry: a second call after a successful
// first one returns the same timestamp via the idempotency check in
// mvcc.Store.CommitPrepared.
func (e *Engine) CommitPreparedTxn(ctx context.Context, txnID uint64) (hlc.Timestamp, error) {
	if e.node == nil {
		return hlc.Zero, fmt.Errorf("storage: engine not attached to a raft node")
	}
	commitTs := e.clock.Now()
	data, err := gobEncode(raftEntry{Kind: opCommitPrepared, ResolveTxnID: txnID, ResolveCommitTs: commitTs})
	if err != nil {
		return hlc.Zero, err
	}
	result, err := e.node.Propose(ctx, data)
	if err != nil {
		return hlc.Zero, err
	}
	var outcome mvcc.CommitOutcome
	if err := gobDecode(result, &outcome); err != nil {
		return hlc.Zero, err
	}
	if !outcome.Committed {
		return hlc.Zero, fmt.Errorf("storage: no prepared transaction %d on this shard to commit", txnID)
	}
	return outcome.AppliedCommit, nil
}

// AbortPreparedTxn resolves a previously prepared intent to "aborted,"
// releasing its locks without making its writes visible. Always safe and
// idempotent to call, including against a txnID this shard never prepared
// (e.g. because the coordinator crashed before reaching this shard) — see
// mvcc.Store.AbortPrepared.
func (e *Engine) AbortPreparedTxn(ctx context.Context, txnID uint64) error {
	if e.node == nil {
		return fmt.Errorf("storage: engine not attached to a raft node")
	}
	data, err := gobEncode(raftEntry{Kind: opAbortPrepared, ResolveTxnID: txnID})
	if err != nil {
		return err
	}
	_, err = e.node.Propose(ctx, data)
	return err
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
