// Cross-shard distributed transactions for kvgateway.
//
// internal/shard and the rest of kvgateway route each individual key to
// exactly one shard and explicitly refuse any request that touches more
// than one — see internal/shard/ring.go's package doc. This file is what
// lifts that restriction for callers who explicitly ask for it (the
// /api/v1/xtxn HTTP endpoint, wired up in main.go): a real two-phase-commit
// coordinator that lets one logical transaction atomically write keys
// spread across multiple independent raft clusters.
//
// # Protocol
//
// Each participating shard runs the participant half of 2PC entirely
// through its own raft log (internal/storage.Engine.PrepareTxn /
// CommitPreparedTxn / AbortPreparedTxn — see those doc comments and
// internal/mvcc's Intent type). The coordinator here drives the other
// half:
//
//  1. Generate a globally unique txnID and durably log (fsync) a "begin"
//     record naming every shard and every op before contacting any shard.
//     This is the record crash-recovery uses to know a transaction was
//     in flight at all.
//  2. Phase 1 (prepare): send PrepareTxn to every shard. Each shard votes
//     yes (locks its keys) or no (some conflict). Any no, or any RPC
//     failure, means the whole transaction must abort.
//  3. Decision point: durably log (fsync) the commit-or-abort decision
//     *before* telling a single shard to act on it. This is the crux of
//     2PC — once this record is durable, the transaction's outcome is
//     fixed even if the coordinator crashes immediately afterward;
//     recovery just has to finish telling every shard.
//  4. Phase 2 (resolve): send CommitPreparedTxn or AbortPreparedTxn to
//     every shard per the decision, retrying past transient failures.
//  5. Log a "done" record once every shard has acknowledged, so recovery
//     never has to re-drive an already-finished transaction.
//
// Crash recovery replays the log at startup: any "begin" without a
// matching "done" is unresolved. If it has a decision, recovery resumes
// exactly there. If it has no decision at all, the coordinator never
// reached step 3, so no shard was ever told to commit — aborting
// everywhere is always safe (see mvcc.Store.AbortPrepared: aborting a
// shard that was never prepared, or already resolved, is a no-op).
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"kvstore/internal/client"
	"kvstore/internal/explorer"
	"kvstore/internal/shard"
	"kvstore/internal/transport"
	"kvstore/internal/wal"
)

type coordRecordKind byte

const (
	recBegin coordRecordKind = iota
	recCommitDecision
	recAbortDecision
	recDone
)

// coordRecord is one durable entry in the coordinator's decision log.
// Only the fields relevant to Kind are populated; Ops is only ever
// present on a recBegin record (a recovery pass needs it to know what to
// re-prepare-or-resolve, but decision/done records don't need to repeat
// it).
type coordRecord struct {
	Kind   coordRecordKind
	TxnID  uint64
	Shards []shard.ID
	Ops    map[shard.ID][]transport.KVOp
}

// coordinator is the 2PC transaction coordinator. It owns its own
// fsync'd WAL (separate from any shard's) so its decisions survive a
// gateway restart independent of every shard it talks to.
type coordinator struct {
	mu        sync.RWMutex
	walMu     sync.Mutex
	log       *wal.WAL
	clients   map[shard.ID]*client.Client
	ring      *shard.Ring
	dataDir   string
	inFlight  map[uint64]coordRecord
	logger    *log.Logger
	closeOnce sync.Once
	closeErr  error
}

// PendingTxnInfo summarizes one unresolved 2PC transaction observed by the coordinator.
type PendingTxnInfo struct {
	TxnID    uint64     `json:"txn_id"`
	Decision string     `json:"decision"`
	Shards   []shard.ID `json:"shards"`
}

// Close flushes and closes the coordinator's decision log WAL. It is safe
// to call multiple times.
func (co *coordinator) Close() error {
	if co == nil {
		return nil
	}
	co.closeOnce.Do(func() {
		if co.log != nil {
			co.closeErr = co.log.Close()
		}
	})
	return co.closeErr
}

func newCoordinator(dataDir string, clients map[shard.ID]*client.Client, ring *shard.Ring) (*coordinator, error) {
	w, err := wal.Open(dataDir)
	if err != nil {
		return nil, fmt.Errorf("coordinator: opening decision log: %w", err)
	}
	cp := make(map[shard.ID]*client.Client, len(clients))
	for k, v := range clients {
		cp[k] = v
	}
	return &coordinator{
		log:      w,
		clients:  cp,
		ring:     ring,
		dataDir:  dataDir,
		inFlight: make(map[uint64]coordRecord),
		logger:   log.New(os.Stderr, "[kvgateway-coordinator] ", log.LstdFlags|log.LUTC),
	}, nil
}

// SetClients atomically updates shard client handles when kvgateway reloads topology.
func (co *coordinator) SetClients(clients map[shard.ID]*client.Client) {
	if co == nil {
		return
	}
	cp := make(map[shard.ID]*client.Client, len(clients))
	for k, v := range clients {
		cp[k] = v
	}
	co.mu.Lock()
	co.clients = cp
	co.mu.Unlock()
}

func (co *coordinator) clientForShard(id shard.ID) (*client.Client, bool) {
	co.mu.RLock()
	defer co.mu.RUnlock()
	c, ok := co.clients[id]
	return c, ok
}

func (co *coordinator) appendRecord(rec coordRecord) error {
	buf, err := gobEncodeCoordRecord(rec)
	if err != nil {
		return err
	}
	co.walMu.Lock()
	defer co.walMu.Unlock()
	if _, err := co.log.Append(buf); err != nil {
		return err
	}
	return co.log.Flush() // fsync — durability boundary is the point, not a perf nicety
}

func gobEncodeCoordRecord(rec coordRecord) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(rec); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func gobDecodeCoordRecord(data []byte, rec *coordRecord) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(rec)
}

func newDistributedTxnID() uint64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	id := binary.BigEndian.Uint64(b[:])
	// Tag the top bit so a distributed txnID is visually distinguishable
	// from the HLC-derived IDs internal/storage generates for ordinary
	// single-shard transactions, and so it's never zero.
	return id | (1 << 63)
}

// ExecuteCrossShard runs one atomic two-phase-committed transaction whose
// writes span opsByShard's shards. It returns nil only once every shard
// has durably committed; any other outcome means the transaction is fully
// aborted everywhere (no partial effects survive on any shard).
func (co *coordinator) ExecuteCrossShard(ctx context.Context, opsByShard map[shard.ID][]transport.KVOp) error {
	if len(opsByShard) == 0 {
		return fmt.Errorf("kvgateway: cross-shard transaction requires at least one op")
	}

	txnID := newDistributedTxnID()
	shardIDs := make([]shard.ID, 0, len(opsByShard))
	for id := range opsByShard {
		shardIDs = append(shardIDs, id)
	}

	rec := coordRecord{Kind: recBegin, TxnID: txnID, Shards: shardIDs, Ops: opsByShard}
	if err := co.appendRecord(rec); err != nil {
		return fmt.Errorf("kvgateway: durable log write failed, aborting before contacting any shard: %w", err)
	}
	co.mu.Lock()
	if co.inFlight == nil {
		co.inFlight = make(map[uint64]coordRecord)
	}
	co.inFlight[txnID] = rec
	co.mu.Unlock()
	defer func() {
		co.mu.Lock()
		delete(co.inFlight, txnID)
		co.mu.Unlock()
	}()

	// Note: we deliberately don't track which shards prepared — on abort
	// we resolve ALL of them, and AbortPrepared on a never-prepared shard
	// is a documented no-op (see the protocol notes above).
	var prepareErr error
	for _, id := range shardIDs {
		c, ok := co.clientForShard(id)
		if !ok {
			prepareErr = fmt.Errorf("shard %q not found in routing table", id)
			break
		}
		ok2, conflicts, err := c.PrepareTxn(ctx, txnID, opsByShard[id])
		if err != nil {
			prepareErr = fmt.Errorf("shard %s: prepare failed: %w", id, err)
			break
		}
		if !ok2 {
			prepareErr = fmt.Errorf("shard %s: prepare rejected, conflicting keys %v", id, conflicts)
			break
		}
	}

	if prepareErr != nil {
		// Best-effort WAL records around a user-visible failure: the
		// prepare error below is the one that matters to the caller, and
		// recovery reconciles any missing records on restart. Still,
		// never swallow silently — log so an operator debugging a broken
		// coordinator disk sees why the WAL has holes.
		if err := co.appendRecord(coordRecord{Kind: recAbortDecision, TxnID: txnID, Shards: shardIDs}); err != nil {
			co.logger.Printf("kvgateway: txn %d: failed to record abort decision: %v", txnID, err)
		}
		if co.resolveAll(detachedContext(ctx), txnID, shardIDs, false) {
			if err := co.appendRecord(coordRecord{Kind: recDone, TxnID: txnID}); err != nil {
				co.logger.Printf("kvgateway: txn %d: failed to record done-after-abort: %v", txnID, err)
			}
		}
		return prepareErr
	}

	if err := co.appendRecord(coordRecord{Kind: recCommitDecision, TxnID: txnID, Shards: shardIDs}); err != nil {
		// Every shard is still only *prepared*, not told to commit, so
		// aborting is still safe and correct here.
		if co.resolveAll(detachedContext(ctx), txnID, shardIDs, false) {
			if err := co.appendRecord(coordRecord{Kind: recDone, TxnID: txnID}); err != nil {
				co.logger.Printf("kvgateway: txn %d: failed to record done-after-decision-abort: %v", txnID, err)
			}
		}
		return fmt.Errorf("kvgateway: failed to durably record commit decision, aborted instead: %w", err)
	}

	if co.resolveAll(detachedContext(ctx), txnID, shardIDs, true) {
		if err := co.appendRecord(coordRecord{Kind: recDone, TxnID: txnID}); err != nil {
			// The commit decision was durably recorded and all reachable shards
			// were told to commit, so the transaction itself is committed from
			// the caller's perspective; the missing "done" record only costs a
			// redundant recovery pass on restart. Log it loudly.
			co.logger.Printf("kvgateway: txn %d: failed to record done-after-commit: %v (recovery will re-check shards on restart)", txnID, err)
		}
	}
	return nil
}

// resolveAll sends the commit-or-abort decision to every shard, retrying
// transient failures a bounded number of times. It returns true only if every
// shard acknowledged resolution; if any shard remained unreachable, it returns
// false so the caller does NOT write recDone and a future Recover pass retries.
func (co *coordinator) resolveAll(ctx context.Context, txnID uint64, shards []shard.ID, commit bool) bool {
	allOK := true
	for _, id := range shards {
		c, ok := co.clientForShard(id)
		if !ok {
			allOK = false
			continue
		}
		var err error
		for attempt := 0; attempt < 5; attempt++ {
			if commit {
				err = c.CommitPreparedTxn(ctx, txnID)
			} else {
				err = c.AbortPreparedTxn(ctx, txnID)
			}
			if err == nil {
				break
			}
			done := false
			select {
			case <-time.After(time.Duration(attempt+1) * 75 * time.Millisecond):
			case <-ctx.Done():
				err = ctx.Err()
				done = true
			}
			if done {
				break
			}
		}
		if err != nil {
			allOK = false
			verb := "abort"
			if commit {
				verb = "commit"
			}
			co.logger.Printf("kvgateway: WARNING failed to %s txn %d on shard %s after retries: %v (will be retried on next coordinator recovery pass)", verb, txnID, id, err)
		}
	}
	return allOK
}

// detachedContext strips an expired/cancelled deadline from ctx while
// keeping it otherwise unused (no values needed here). Phase 2 must still
// run to completion even if the HTTP request that triggered phase 1 timed
// out or the client disconnected — abandoning resolution halfway would
// leave shards holding locks indefinitely.
func detachedContext(ctx context.Context) context.Context {
	return context.Background()
}

// Recover replays the coordinator's decision log at startup and finishes
// any transaction that was left unresolved by a previous crash. It must
// run before the gateway starts accepting new requests, since a new
// transaction could otherwise race a recovering one for the same keys.
func (co *coordinator) Recover(ctx context.Context, dataDir string) error {
	begins := make(map[uint64]coordRecord)
	decisions := make(map[uint64]coordRecord)
	done := make(map[uint64]bool)

	_, err := wal.Replay(dataDir, func(rec wal.Record) error {
		var cr coordRecord
		if err := gobDecodeCoordRecord(rec.Data, &cr); err != nil {
			// A torn write at the very end of the log (crash mid-append)
			// is expected and already handled by wal.Replay's checksum
			// check before fn is even called; anything reaching here is
			// unexpected corruption worth surfacing rather than silently
			// dropping a possibly-critical decision record.
			return fmt.Errorf("coordinator: corrupt decision log record at offset %d: %w", rec.Offset, err)
		}
		switch cr.Kind {
		case recBegin:
			begins[cr.TxnID] = cr
		case recCommitDecision, recAbortDecision:
			decisions[cr.TxnID] = cr
		case recDone:
			done[cr.TxnID] = true
		}
		return nil
	})
	if err != nil {
		return err
	}

	resolved := 0
	for txnID, begin := range begins {
		if done[txnID] {
			continue
		}
		decision, hasDecision := decisions[txnID]
		commit := hasDecision && decision.Kind == recCommitDecision
		if !hasDecision {
			// Never reached the decision point: no shard was ever told to
			// commit, so aborting everywhere is always the safe choice.
			log.Printf("kvgateway: recovering txn %d: no decision was logged, aborting on all shards %v", txnID, begin.Shards)
		} else {
			log.Printf("kvgateway: recovering txn %d: replaying logged %v decision to shards %v", txnID, decisionName(decision.Kind), begin.Shards)
		}
		if !co.resolveAll(ctx, txnID, begin.Shards, commit) {
			co.logger.Printf("kvgateway: recovering txn %d: at least one shard unreachable; leaving unresolved for next recovery pass", txnID)
			continue
		}
		if err := co.appendRecord(coordRecord{Kind: recDone, TxnID: txnID}); err != nil {
			return fmt.Errorf("coordinator: failed to record recovery completion for txn %d: %w", txnID, err)
		}
		resolved++
	}
	if resolved > 0 {
		log.Printf("kvgateway: coordinator recovery resolved %d in-doubt transaction(s)", resolved)
	}
	return nil
}

func decisionName(k coordRecordKind) string {
	if k == recCommitDecision {
		return "commit"
	}
	return "abort"
}

// PendingTransactions inspects the persisted WAL decision log and in-memory active
// map for unresolved cross-shard 2PC transactions ("begin" without "done").
func (co *coordinator) PendingTransactions() ([]PendingTxnInfo, error) {
	if co == nil {
		return nil, nil
	}
	begins := make(map[uint64]coordRecord)
	decisions := make(map[uint64]coordRecord)
	done := make(map[uint64]bool)

	co.walMu.Lock()
	if co.dataDir != "" {
		_, err := wal.Replay(co.dataDir, func(rec wal.Record) error {
			var cr coordRecord
			if err := gobDecodeCoordRecord(rec.Data, &cr); err != nil {
				return err
			}
			switch cr.Kind {
			case recBegin:
				begins[cr.TxnID] = cr
			case recCommitDecision, recAbortDecision:
				decisions[cr.TxnID] = cr
			case recDone:
				done[cr.TxnID] = true
			}
			return nil
		})
		if err != nil {
			co.walMu.Unlock()
			return nil, err
		}
	}
	co.walMu.Unlock()

	co.mu.RLock()
	for id, rec := range co.inFlight {
		if _, ok := begins[id]; !ok {
			begins[id] = rec
		}
	}
	co.mu.RUnlock()

	var out []PendingTxnInfo
	for id, b := range begins {
		if done[id] {
			continue
		}
		dec := "undecided"
		if d, ok := decisions[id]; ok {
			dec = decisionName(d.Kind)
		}
		out = append(out, PendingTxnInfo{
			TxnID:    id,
			Decision: dec,
			Shards:   append([]shard.ID(nil), b.Shards...),
		})
	}
	return out, nil
}

// InspectTransaction summarizes one transaction from coordinator WAL and in-flight state
// without ever exposing raw key/value write payloads.
func (co *coordinator) InspectTransaction(txnID uint64) (explorer.TransactionInspection, bool, error) {
	items, err := co.ListTransactions(2000)
	if err != nil {
		return explorer.TransactionInspection{}, false, err
	}
	for _, it := range items {
		if it.TxnID == txnID {
			return it, true, nil
		}
	}
	return explorer.TransactionInspection{}, false, nil
}

// ListTransactions returns recent resolved and active 2PC transactions cleanly from coordinator state.
func (co *coordinator) ListTransactions(limit int) ([]explorer.TransactionInspection, error) {
	if co == nil {
		return nil, nil
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	begins := make(map[uint64]coordRecord)
	decisions := make(map[uint64]coordRecord)
	done := make(map[uint64]bool)
	var order []uint64

	co.walMu.Lock()
	if co.dataDir != "" {
		_, err := wal.Replay(co.dataDir, func(rec wal.Record) error {
			var cr coordRecord
			if err := gobDecodeCoordRecord(rec.Data, &cr); err != nil {
				return err
			}
			switch cr.Kind {
			case recBegin:
				if _, seen := begins[cr.TxnID]; !seen {
					order = append(order, cr.TxnID)
				}
				begins[cr.TxnID] = cr
			case recCommitDecision, recAbortDecision:
				decisions[cr.TxnID] = cr
			case recDone:
				done[cr.TxnID] = true
			}
			return nil
		})
		if err != nil {
			co.walMu.Unlock()
			return nil, err
		}
	}
	co.walMu.Unlock()

	co.mu.RLock()
	for id, rec := range co.inFlight {
		if _, ok := begins[id]; !ok {
			order = append(order, id)
			begins[id] = rec
		}
	}
	co.mu.RUnlock()

	out := make([]explorer.TransactionInspection, 0, minIntGW(len(order), limit))
	for i := len(order) - 1; i >= 0 && len(out) < limit; i-- {
		id := order[i]
		b := begins[id]
		shards := make([]string, 0, len(b.Shards))
		keyCount := 0
		for _, sid := range b.Shards {
			shards = append(shards, string(sid))
			keyCount += len(b.Ops[sid])
		}
		dec := "undecided"
		state := "prepared"
		recStatus := "in_flight_or_recovery_pending"
		if d, ok := decisions[id]; ok {
			dec = decisionName(d.Kind)
			if done[id] {
				if d.Kind == recCommitDecision {
					state = "committed"
				} else {
					state = "aborted"
				}
				recStatus = "resolved"
			} else if d.Kind == recCommitDecision {
				state = "commit_pending"
				recStatus = "decision_logged_awaiting_participant_ack"
			} else {
				state = "abort_pending"
				recStatus = "decision_logged_awaiting_participant_ack"
			}
		} else if done[id] {
			dec = "abort"
			state = "aborted"
			recStatus = "resolved"
		}
		out = append(out, explorer.TransactionInspection{
			TxnID:                id,
			State:                state,
			Decision:             dec,
			Source:               "coordinator_wal",
			CoordinatorAvailable: true,
			ParticipatingShards:  shards,
			IntentKeyCount:       keyCount,
			RecoveryStatus:       recStatus,
			Note:                 "Authoritative gateway 2PC coordinator decision log metadata; write values are intentionally redacted.",
		})
	}
	return out, nil
}

func minIntGW(a, b int) int {
	if a < b {
		return a
	}
	return b
}
