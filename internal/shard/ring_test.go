package shard

import (
	"fmt"
	"math"
	"testing"
)

func fiveShards() []ID {
	return []ID{itoaShard(0), itoaShard(1), itoaShard(2), itoaShard(3), itoaShard(4)}
}

func TestRingDistributionIsRoughlyUniform(t *testing.T) {
	r := NewRing(fiveShards())
	counts := make(map[ID]int)
	const n = 10000
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%d", i)
		counts[r.ShardFor(key)]++
	}

	expected := float64(n) / 5
	for _, s := range r.Shards() {
		got := float64(counts[s])
		deviation := math.Abs(got-expected) / expected
		if deviation > 0.15 {
			t.Fatalf("shard %s got %d keys, expected ~%.0f (%.1f%% deviation, want <=15%%)", s, counts[s], expected, deviation*100)
		}
	}
}

func TestRingIsDeterministic(t *testing.T) {
	r := NewRing(fiveShards())
	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("key-%d", i)
		a := r.ShardFor(key)
		b := r.ShardFor(key)
		if a != b {
			t.Fatalf("ShardFor(%q) not deterministic within one Ring: %s vs %s", key, a, b)
		}
	}
}

func TestRingAddingShardRemapsOnlyAFraction(t *testing.T) {
	before := NewRing(fiveShards())
	after := before.WithShard(itoaShard(5)) // 5 -> 6 shards

	const n = 10000
	remapped := 0
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%d", i)
		if before.ShardFor(key) != after.ShardFor(key) {
			remapped++
		}
	}

	frac := float64(remapped) / n
	// Adding a 6th shard should move keys away from the 5 existing shards
	// to the new one at a rate around 1/6 (~16.7%), NOT a full reshuffle
	// (which naive mod-N hashing would cause, moving the vast majority of
	// keys). Allow a generous band since HRW is probabilistic.
	if frac < 0.08 || frac > 0.30 {
		t.Fatalf("remap fraction on shard add = %.3f, want roughly 1/6 (~0.167), sane band [0.08,0.30]", frac)
	}
}

func TestRingPanicsOnEmptyShardSet(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected ShardFor to panic on an empty ring")
		}
	}()
	r := NewRing(nil)
	r.ShardFor("x")
}

func TestParseMapAndRing(t *testing.T) {
	m, err := ParseMap("a=127.0.0.1:1|127.0.0.1:2,b=127.0.0.1:3")
	if err != nil {
		t.Fatalf("ParseMap: %v", err)
	}
	addrs, ok := m.Addrs("a")
	if !ok || len(addrs) != 2 {
		t.Fatalf("shard a addrs = %v, ok=%v", addrs, ok)
	}
	ring := m.Ring()
	if len(ring.Shards()) != 2 {
		t.Fatalf("expected 2 shards in ring, got %d", len(ring.Shards()))
	}
}

func TestParseMapRejectsMalformedInput(t *testing.T) {
	cases := []string{"", "noequals", "a=", "=addr", "a=b,c"}
	for _, c := range cases {
		if _, err := ParseMap(c); err == nil {
			t.Errorf("ParseMap(%q) expected error, got nil", c)
		}
	}
}

// TestRingIsStableAcrossIndependentInstances guards against the specific
// defect this ring implementation once had: an earlier revision seeded its
// scoring hash with maphash.MakeSeed(), which is randomized on every call
// and cannot be reproduced, so two Ring values built from the same shard
// ID set in two different processes (or the same process across a
// restart, which is exactly what happens every time cmd/kvgateway
// restarts) could disagree on ShardFor for the same key. Scoring must
// depend only on the shard ID set and the key, never on when or where the
// Ring was constructed, or previously written data becomes unreachable
// through the gateway after a restart. This test builds many independent
// Ring instances over the same shard set, the way many independent
// gateway process lifetimes would, and requires all of them to agree on
// every key.
func TestRingIsStableAcrossIndependentInstances(t *testing.T) {
	first := NewRing(fiveShards())
	for i := 0; i < 20; i++ {
		other := NewRing(fiveShards())
		for k := 0; k < 200; k++ {
			key := fmt.Sprintf("key-%d", k)
			if got, want := other.ShardFor(key), first.ShardFor(key); got != want {
				t.Fatalf("independently constructed Ring disagrees on ShardFor(%q): got %s, want %s (instance %d)", key, got, want, i)
			}
		}
	}
}
