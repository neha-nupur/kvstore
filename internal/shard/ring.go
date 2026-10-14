// Package shard implements key-to-shard routing for running multiple
// independent raft clusters ("shards") behind one logical address, as
// described in PLAN.md §6.3.
//
// Scope, stated explicitly: this is shard-level routing only. Each shard is
// a fully independent raft cluster with its own leader and data directory.
// There is no cross-shard atomic transaction support — a Txn whose ops span
// more than one shard is rejected, not silently applied non-atomically. See
// cmd/kvgateway for where that check lives.
package shard

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"strconv"
)

// ID identifies one shard.
type ID string

// Ring routes keys to shards using rendezvous hashing (a.k.a. highest
// random weight, HRW): for each shard, compute a hash of (shard, key) and
// route to the shard with the highest score. Unlike naive mod-N hashing,
// adding or removing a shard only remaps keys that were assigned to that
// shard — roughly 1/N of all keys — rather than reshuffling everything.
// Unlike classic consistent hashing, there's no ring-position/virtual-node
// bookkeeping to get right.
type Ring struct {
	shards []ID
}

// NewRing builds a ring over the given shard IDs. Scoring uses SHA-256, a
// fixed, unseeded, pure function of (shard, key): the same shard ID set
// therefore always produces the same ShardFor result on any machine, in
// any process, on this or a future run, with nothing to persist and
// nothing that can drift across a restart. A non-cryptographic checksum
// such as FNV-1a was tried first and rejected: over short, structurally
// similar inputs like single-character shard IDs concatenated with
// sequential keys, its avalanche behavior was measurably poor (one shard
// in a 5-way ring over 10000 sequential keys received 3000 keys instead
// of the expected 2000), which a cryptographic hash's much stronger
// avalanche does not exhibit. Routing is not a per-request hot path, so
// the extra cost of SHA-256 over FNV is immaterial.
//
// An earlier revision of this type used hash/maphash for scoring, keyed by
// a seed drawn once via maphash.MakeSeed(). maphash.Seed is deliberately
// randomized per call and cannot be fixed to a known value: the resulting
// routing decisions were stable only for the lifetime of one process, and
// a gateway restart silently picked a new seed and therefore a different
// ShardFor mapping for keys already durably written under the old mapping,
// making previously written data unreachable through the gateway until,
// by chance, a later restart happened to route it back. Fixed by using an
// unseeded hash (see score below) so routing depends only on the shard ID
// set, not on process lifetime.
func NewRing(shards []ID) *Ring {
	cp := make([]ID, len(shards))
	copy(cp, shards)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] }) // deterministic iteration order
	return &Ring{shards: cp}
}

// Shards returns the configured shard IDs in a stable order.
func (r *Ring) Shards() []ID {
	out := make([]ID, len(r.shards))
	copy(out, r.shards)
	return out
}

func (r *Ring) score(shard ID, key string) uint64 {
	h := sha256.New()
	_, _ = h.Write([]byte(shard))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key))
	sum := h.Sum(nil)
	return binary.BigEndian.Uint64(sum[:8])
}

// ShardFor returns the shard responsible for key: the shard with the
// highest HRW score for that key. Panics if the ring has no shards, since
// there is no sensible answer — construct the Ring with at least one shard.
func (r *Ring) ShardFor(key string) ID {
	if len(r.shards) == 0 {
		panic("shard: Ring has no shards configured")
	}
	best := r.shards[0]
	bestScore := r.score(best, key)
	for _, s := range r.shards[1:] {
		if sc := r.score(s, key); sc > bestScore {
			best, bestScore = s, sc
		}
	}
	return best
}

// WithShard returns a new Ring with an additional shard added. Building a
// new Ring (rather than mutating in place) keeps Ring safe to share/read
// concurrently without locking — routing tables change rarely (a
// deliberate operator action, not a hot path), so paying an allocation on
// change in exchange for lock-free reads is the right tradeoff here.
// Because scoring is a fixed, unseeded function of (shard, key), the
// resulting Ring's routing decisions for every previously existing shard
// are identical to the original Ring's, with no seed to carry over.
func (r *Ring) WithShard(id ID) *Ring {
	shards := append(append([]ID{}, r.shards...), id)
	return NewRing(shards)
}

// itoaShard is a small helper for tests/callers that want numeric shard IDs
// without importing strconv themselves.
func itoaShard(n int) ID { return ID(strconv.Itoa(n)) }
