package shard

// Property tests for ring stability — the "no key is ever lost or moved
// unnecessarily" guarantee. When a shard is added, ONLY keys that route to
// the new shard may move; when it's removed again, every key must return
// to exactly the shard it had before. A violation here orphans data: the
// gateway would look for it on a shard that never had it.

import (
	"fmt"
	"testing"
)

func TestRingAddShardMovesOnlyOwnedKeys(t *testing.T) {
	r4 := NewRing([]ID{"s0", "s1", "s2", "s3"})
	r5 := r4.WithShard("s4")

	const n = 20000
	moved := 0
	byOldShard := map[ID]int{}
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("prop-%d", i)
		old := r4.ShardFor(key)
		now := r5.ShardFor(key)
		if old != now {
			moved++
			byOldShard[old]++
			if now != "s4" {
				t.Fatalf("key %q moved from %s to %s on shard addition — only moves INTO the new shard are allowed", key, old, now)
			}
		}
	}
	// HRW guarantees only the new shard's ~1/5 of keys move.
	if moved > n/4+1 {
		t.Fatalf("adding a shard moved %d/%d keys, want ~n/5 (%d)", moved, n, n/5)
	}
	// And the moved keys must have come proportionally from all old shards,
	// not collapsed from one (a broken score function can do that).
	if len(byOldShard) < 3 {
		t.Fatalf("moved keys came from only %d source shards: %v", len(byOldShard), byOldShard)
	}
}

func TestRingRemoveShardReturnsKeysHome(t *testing.T) {
	r4 := NewRing([]ID{"s0", "s1", "s2", "s3"})
	r5 := r4.WithShard("s4")
	r4again := NewRing(r5.Shards()[:len(r5.Shards())-1])

	const n = 20000
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("prop-%d", i)
		before := r4.ShardFor(key)
		after := r4again.ShardFor(key)
		if before != after {
			t.Fatalf("key %q did not return home after remove: %s vs %s", key, before, after)
		}
	}
}

func TestRingRepeatedReconfigCyclesAreFullyReversible(t *testing.T) {
	base := NewRing([]ID{"s0", "s1", "s2"})
	r := base
	// Cycle: add s3, add s4, drop s3, add s5, drop s4, drop s5 → must
	// land back on the base routing exactly.
	steps := []func(*Ring) *Ring{
		func(r *Ring) *Ring { return r.WithShard("s3") },
		func(r *Ring) *Ring { return r.WithShard("s4") },
		func(r *Ring) *Ring { return NewRing(withoutID(r.Shards(), "s3")) },
		func(r *Ring) *Ring { return r.WithShard("s5") },
		func(r *Ring) *Ring { return NewRing(withoutID(r.Shards(), "s4")) },
		func(r *Ring) *Ring { return NewRing(withoutID(r.Shards(), "s5")) },
	}
	// Expected shard counts after each step: add,add,drop,add,drop,drop.
	wantCounts := []int{4, 5, 4, 5, 4, 3}
	for i, step := range steps {
		r = step(r)
		if got := len(r.Shards()); got != wantCounts[i] {
			t.Fatalf("step %d: shard count = %d, want %d", i, got, wantCounts[i])
		}
	}
	for i := 0; i < 5000; i++ {
		key := fmt.Sprintf("cycle-%d", i)
		if a, b := base.ShardFor(key), r.ShardFor(key); a != b {
			t.Fatalf("key %q: base routing %s != post-cycle routing %s", key, a, b)
		}
	}
}

// withoutID returns shards minus id (preserving order); helper for the
// remove steps in the cycle test.
func withoutID(shards []ID, id ID) []ID {
	out := make([]ID, 0, len(shards))
	for _, s := range shards {
		if s != id {
			out = append(out, s)
		}
	}
	return out
}

func TestRingEmptyKeyAndUnicodeKeysRoute(t *testing.T) {
	r := NewRing([]ID{"s0", "s1", "s2"})
	// Must not panic and must return a member of the ring for awkward keys.
	for _, key := range []string{"", " ", "\x00", "héllo", "🔑", string(make([]byte, 1024))} {
		got := r.ShardFor(key)
		found := false
		for _, s := range r.Shards() {
			if s == got {
				found = true
			}
		}
		if !found {
			t.Fatalf("ShardFor(%q) returned non-member %q", key, got)
		}
	}
}
