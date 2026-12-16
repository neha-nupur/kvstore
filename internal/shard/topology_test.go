package shard

import (
	"errors"
	"testing"
)

func TestShardStateTransitions(t *testing.T) {
	if err := ValidateShardTransition(StateCreating, StateActive); err != nil {
		t.Fatalf("creating -> active should succeed: %v", err)
	}
	if err := ValidateShardTransition(StateActive, StateMigrating); err != nil {
		t.Fatalf("active -> migrating should succeed: %v", err)
	}
	if err := ValidateShardTransition(StateMigrating, StateCuttingOver); err != nil {
		t.Fatalf("migrating -> cutting_over should succeed: %v", err)
	}
	if err := ValidateShardTransition(StateCuttingOver, StateActive); err != nil {
		t.Fatalf("cutting_over -> active should succeed: %v", err)
	}
	// Illegal skip directly from creating to cutting_over or failed to migrating.
	if err := ValidateShardTransition(StateCreating, StateCuttingOver); !errors.Is(err, ErrInvalidStateChange) {
		t.Fatalf("expected ErrInvalidStateChange creating->cutting_over, got %v", err)
	}
	if err := ValidateShardTransition(StateFailed, StateMigrating); !errors.Is(err, ErrInvalidStateChange) {
		t.Fatalf("expected ErrInvalidStateChange failed->migrating, got %v", err)
	}
	if err := ValidateShardTransition(ShardState("bogus"), StateActive); !errors.Is(err, ErrInvalidStateChange) {
		t.Fatalf("expected ErrInvalidStateChange for bogus state, got %v", err)
	}
}

func TestTopologyRangeAndHRWRouting(t *testing.T) {
	rangeTopo := TopologySnapshot{
		ClusterID: "cls-1",
		Version:   3,
		Strategy:  StrategyRange,
		Shards: []ShardDescriptor{
			{ID: "shard-a", State: StateActive, KeyRange: KeyRange{StartKey: "", EndKey: "m"}, TCPAddrs: []string{"127.0.0.1:9001"}},
			{ID: "shard-b", State: StateActive, KeyRange: KeyRange{StartKey: "m", EndKey: "t"}, TCPAddrs: []string{"127.0.0.1:9002"}},
			{ID: "shard-c", State: StateActive, KeyRange: KeyRange{StartKey: "t", EndKey: ""}, TCPAddrs: []string{"127.0.0.1:9003"}},
		},
	}
	if err := rangeTopo.Validate(); err != nil {
		t.Fatalf("valid range topology rejected: %v", err)
	}

	// Exact boundary keys: EndKey is exclusive, StartKey is inclusive.
	cases := map[string]ID{
		"alpha":  "shard-a",
		"lzzzz":  "shard-a",
		"m":      "shard-b",
		"mammal": "shard-b",
		"t":      "shard-c",
		"zebra":  "shard-c",
	}
	for k, want := range cases {
		got, err := rangeTopo.ResolveShard(k)
		if err != nil || got.ID != want {
			t.Fatalf("ResolveShard(%q) = (%q, %v), want %q", k, got.ID, err, want)
		}
	}

	// Gap -> ErrUnknownShard
	gapped := TopologySnapshot{
		ClusterID: "cls-1",
		Version:   4,
		Strategy:  StrategyRange,
		Shards: []ShardDescriptor{
			{ID: "shard-a", State: StateActive, KeyRange: KeyRange{StartKey: "", EndKey: "f"}, TCPAddrs: []string{"127.0.0.1:9001"}},
			{ID: "shard-b", State: StateActive, KeyRange: KeyRange{StartKey: "m", EndKey: ""}, TCPAddrs: []string{"127.0.0.1:9002"}},
		},
	}
	if _, err := gapped.ResolveShard("k"); !errors.Is(err, ErrUnknownShard) {
		t.Fatalf("expected ErrUnknownShard for uncovered key in gap, got %v", err)
	}

	// Overlap rejected by Validate.
	overlap := TopologySnapshot{
		Version:  1,
		Strategy: StrategyRange,
		Shards: []ShardDescriptor{
			{ID: "s1", State: StateActive, KeyRange: KeyRange{StartKey: "a", EndKey: "n"}, TCPAddrs: []string{"127.0.0.1:9001"}},
			{ID: "s2", State: StateActive, KeyRange: KeyRange{StartKey: "m", EndKey: "z"}, TCPAddrs: []string{"127.0.0.1:9002"}},
		},
	}
	if err := overlap.Validate(); !errors.Is(err, ErrInvalidTopology) {
		t.Fatalf("expected ErrInvalidTopology on overlapping ranges, got %v", err)
	}

	// Offline shard fails routing with ErrShardUnavailable.
	offlineTopo := rangeTopo.Clone()
	offlineTopo.Shards[1].State = StateOffline
	if _, err := offlineTopo.ResolveShard("m"); !errors.Is(err, ErrShardUnavailable) {
		t.Fatalf("expected ErrShardUnavailable for offline shard, got %v", err)
	}

	// HRW routing parity with Ring.ShardFor & stale version guard.
	hrw := TopologySnapshot{
		ClusterID: "cls-2",
		Version:   5,
		Strategy:  StrategyHRW,
		Shards: []ShardDescriptor{
			{ID: "shard-a", State: StateActive, TCPAddrs: []string{"127.0.0.1:9001"}},
			{ID: "shard-b", State: StateActive, TCPAddrs: []string{"127.0.0.1:9002"}},
			{ID: "shard-c", State: StateCreating, TCPAddrs: []string{"127.0.0.1:9003"}},
		},
	}
	// Creating shards are excluded from active routing until promoted to active.
	r2 := NewRing([]ID{"shard-a", "shard-b"})
	for _, k := range []string{"u:1", "u:2", "u:3", "order:99"} {
		d, err := hrw.ResolveShard(k)
		if err != nil {
			t.Fatalf("hrw.ResolveShard(%q): %v", k, err)
		}
		if d.ID != r2.ShardFor(k) {
			t.Fatalf("hrw mismatch for %q: got %q want %q", k, d.ID, r2.ShardFor(k))
		}
	}
	if err := hrw.CheckClientVersion(4); !errors.Is(err, ErrStaleTopologyVersion) {
		t.Fatalf("expected ErrStaleTopologyVersion for v4 < v5, got %v", err)
	}
	if err := hrw.CheckClientVersion(5); err != nil {
		t.Fatalf("expected current version check to pass, got %v", err)
	}
	if hrw.ComputeDigest() == "" {
		t.Fatal("expected non-empty topology digest")
	}
}
