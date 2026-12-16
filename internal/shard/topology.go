package shard

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

var (
	ErrInvalidTopology      = errors.New("shard: invalid topology configuration")
	ErrUnknownShard         = errors.New("shard: unknown shard")
	ErrShardUnavailable     = errors.New("shard: shard unavailable")
	ErrInvalidStateChange   = errors.New("shard: illegal shard state transition")
	ErrStaleTopologyVersion = errors.New("shard: stale topology version")
)

type ShardState string

const (
	StateCreating    ShardState = "creating"
	StateActive      ShardState = "active"
	StateDegraded    ShardState = "degraded"
	StateMigrating   ShardState = "migrating"
	StateCuttingOver ShardState = "cutting_over"
	StateRecovering  ShardState = "recovering"
	StateOffline     ShardState = "offline"
	StateFailed      ShardState = "failed"
)

func IsValidShardState(s ShardState) bool {
	switch s {
	case StateCreating, StateActive, StateDegraded, StateMigrating,
		StateCuttingOver, StateRecovering, StateOffline, StateFailed:
		return true
	default:
		return false
	}
}

var allowedShardTransitions = map[ShardState]map[ShardState]bool{
	StateCreating: {
		StateActive:     true,
		StateDegraded:   true,
		StateRecovering: true,
		StateOffline:    true,
		StateFailed:     true,
	},
	StateActive: {
		StateDegraded:   true,
		StateMigrating:  true,
		StateRecovering: true,
		StateOffline:    true,
		StateFailed:     true,
	},
	StateDegraded: {
		StateActive:     true,
		StateMigrating:  true,
		StateRecovering: true,
		StateOffline:    true,
		StateFailed:     true,
	},
	StateMigrating: {
		StateActive:      true, // migration aborted/paused before cutover
		StateCuttingOver: true,
		StateDegraded:    true,
		StateFailed:      true,
	},
	StateCuttingOver: {
		StateActive:     true,
		StateRecovering: true,
		StateOffline:    true,
		StateFailed:     true,
	},
	StateRecovering: {
		StateActive:   true,
		StateDegraded: true,
		StateOffline:  true,
		StateFailed:   true,
	},
	StateOffline: {
		StateRecovering: true,
		StateActive:     true,
		StateCreating:   true,
		StateFailed:     true,
	},
	StateFailed: {
		StateRecovering: true,
		StateOffline:    true,
	},
}

// CanTransitionShardState reports whether transitioning a shard from cur to next is valid.
func CanTransitionShardState(cur, next ShardState) bool {
	if !IsValidShardState(cur) || !IsValidShardState(next) {
		return false
	}
	if cur == next {
		return true
	}
	return allowedShardTransitions[cur][next]
}

// ValidateShardTransition rejects illegal shard lifecycle transitions.
func ValidateShardTransition(cur, next ShardState) error {
	if !CanTransitionShardState(cur, next) {
		return fmt.Errorf("%w: %q -> %q", ErrInvalidStateChange, cur, next)
	}
	return nil
}

type RoutingStrategy string

const (
	StrategyHRW   RoutingStrategy = "hrw"
	StrategyRange RoutingStrategy = "range"
)

// KeyRange represents a half-open lexicographic range [StartKey, EndKey).
// An empty EndKey denotes +infinity (all keys >= StartKey).
type KeyRange struct {
	StartKey string `json:"start_key"`
	EndKey   string `json:"end_key"`
}

func (kr KeyRange) Contains(key string) bool {
	if kr.StartKey != "" && key < kr.StartKey {
		return false
	}
	if kr.EndKey != "" && key >= kr.EndKey {
		return false
	}
	return true
}

func (kr KeyRange) Overlaps(other KeyRange) bool {
	// Two intervals [a, b) and [c, d) overlap iff a < d (if d bounded) and c < b (if b bounded).
	if kr.EndKey != "" && other.StartKey >= kr.EndKey {
		return false
	}
	if other.EndKey != "" && kr.StartKey >= other.EndKey {
		return false
	}
	return true
}

// ShardDescriptor describes one logical shard inside a versioned TopologySnapshot.
type ShardDescriptor struct {
	ID           ID         `json:"id"`
	ClusterID    string     `json:"cluster_id,omitempty"`
	RaftGroup    string     `json:"raft_group,omitempty"`
	State        ShardState `json:"state"`
	OwnerEpoch   uint64     `json:"owner_epoch"`
	KeyRange     KeyRange   `json:"key_range"`
	TCPAddrs     []string   `json:"tcp_addrs"`
	HTTPAddrs    []string   `json:"http_addrs,omitempty"`
	MigratingTo  ID         `json:"migrating_to,omitempty"`
	LeaderNodeID uint64     `json:"leader_node_id,omitempty"`
	ReplicaCount int        `json:"replica_count,omitempty"`
	UpdatedAt    time.Time  `json:"updated_at,omitempty"`
}

func (sd ShardDescriptor) IsRoutable() bool {
	switch sd.State {
	case StateActive, StateDegraded, StateMigrating, StateCuttingOver:
		return true
	default:
		return false
	}
}

// PartitionSpec identifies a key subset being exported, fenced, verified, or moved
// during shard rebalancing (either explicit lexicographic Range or HRW destination ownership).
type PartitionSpec struct {
	Strategy      RoutingStrategy `json:"strategy"`
	Range         KeyRange        `json:"range,omitempty"`
	TargetShardID ID              `json:"target_shard_id,omitempty"`
	RingShards    []ID            `json:"ring_shards,omitempty"`
}

// MatchesKey returns true if key belongs to this partition migration slice.
func (p PartitionSpec) MatchesKey(key string) bool {
	switch p.Strategy {
	case StrategyRange:
		return p.Range.Contains(key)
	case StrategyHRW:
		if len(p.RingShards) == 0 || p.TargetShardID == "" {
			return false
		}
		return NewRing(p.RingShards).ShardFor(key) == p.TargetShardID
	default:
		return false
	}
}

// Validate checks internal consistency of PartitionSpec before executing Data Plane calls.
func (p PartitionSpec) Validate() error {
	switch p.Strategy {
	case StrategyRange:
		if p.Range.EndKey != "" && p.Range.StartKey >= p.Range.EndKey {
			return fmt.Errorf("%w: range end_key %q must exceed start_key %q", ErrInvalidTopology, p.Range.EndKey, p.Range.StartKey)
		}
		return nil
	case StrategyHRW:
		if strings.TrimSpace(string(p.TargetShardID)) == "" || len(p.RingShards) == 0 {
			return fmt.Errorf("%w: hrw partition spec requires target_shard_id and ring_shards", ErrInvalidTopology)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported partition strategy %q", ErrInvalidTopology, p.Strategy)
	}
}

// TopologySnapshot is a versioned, deterministic routing snapshot used consistently
// by the Control Plane and kvgateway.
type TopologySnapshot struct {
	ClusterID string            `json:"cluster_id"`
	Version   uint64            `json:"version"`
	Strategy  RoutingStrategy   `json:"strategy"`
	Shards    []ShardDescriptor `json:"shards"`
	UpdatedAt time.Time         `json:"updated_at"`
	Digest    string            `json:"digest,omitempty"`
}

// Clone returns a deep copy of TopologySnapshot safe for concurrent publication.
func (ts TopologySnapshot) Clone() TopologySnapshot {
	cp := ts
	cp.Shards = make([]ShardDescriptor, len(ts.Shards))
	for i, s := range ts.Shards {
		s.TCPAddrs = append([]string(nil), s.TCPAddrs...)
		s.HTTPAddrs = append([]string(nil), s.HTTPAddrs...)
		cp.Shards[i] = s
	}
	return cp
}

// ComputeDigest computes a canonical SHA-256 digest over version, strategy, and sorted shards.
func (ts TopologySnapshot) ComputeDigest() string {
	cp := ts.Clone()
	cp.Digest = ""
	cp.UpdatedAt = time.Time{}
	sort.Slice(cp.Shards, func(i, j int) bool { return cp.Shards[i].ID < cp.Shards[j].ID })
	raw, _ := json.Marshal(cp)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Validate checks shard ID uniqueness, valid states, address presence, and
// non-overlapping partition invariants for StrategyRange.
func (ts TopologySnapshot) Validate() error {
	if ts.Strategy == "" {
		ts.Strategy = StrategyHRW
	}
	if ts.Strategy != StrategyHRW && ts.Strategy != StrategyRange {
		return fmt.Errorf("%w: unknown strategy %q", ErrInvalidTopology, ts.Strategy)
	}
	if len(ts.Shards) == 0 {
		return fmt.Errorf("%w: topology must declare at least one shard", ErrInvalidTopology)
	}
	seen := make(map[ID]struct{}, len(ts.Shards))
	routable := make([]ShardDescriptor, 0, len(ts.Shards))
	for _, s := range ts.Shards {
		if strings.TrimSpace(string(s.ID)) == "" {
			return fmt.Errorf("%w: empty shard id", ErrInvalidTopology)
		}
		if _, dup := seen[s.ID]; dup {
			return fmt.Errorf("%w: duplicate shard id %q", ErrInvalidTopology, s.ID)
		}
		seen[s.ID] = struct{}{}
		if !IsValidShardState(s.State) {
			return fmt.Errorf("%w: shard %q has invalid state %q", ErrInvalidTopology, s.ID, s.State)
		}
		if s.IsRoutable() && len(s.TCPAddrs) == 0 {
			return fmt.Errorf("%w: routable shard %q must define tcp_addrs", ErrInvalidTopology, s.ID)
		}
		if ts.Strategy == StrategyRange && s.IsRoutable() {
			if s.KeyRange.EndKey != "" && s.KeyRange.StartKey >= s.KeyRange.EndKey {
				return fmt.Errorf("%w: shard %q has inverted key range [%q, %q)", ErrInvalidTopology, s.ID, s.KeyRange.StartKey, s.KeyRange.EndKey)
			}
			routable = append(routable, s)
		}
	}
	if ts.Strategy == StrategyRange {
		sort.Slice(routable, func(i, j int) bool { return routable[i].KeyRange.StartKey < routable[j].KeyRange.StartKey })
		for i := 0; i < len(routable)-1; i++ {
			a, b := routable[i], routable[i+1]
			if a.KeyRange.Overlaps(b.KeyRange) {
				return fmt.Errorf("%w: shards %q and %q have overlapping key ranges", ErrInvalidTopology, a.ID, b.ID)
			}
		}
	}
	return nil
}

// ResolveShard deterministically maps key to a routable ShardDescriptor under
// this topology snapshot's strategy and state rules.
func (ts TopologySnapshot) ResolveShard(key string) (ShardDescriptor, error) {
	strategy := ts.Strategy
	if strategy == "" {
		strategy = StrategyHRW
	}
	switch strategy {
	case StrategyRange:
		var matched *ShardDescriptor
		for i := range ts.Shards {
			s := &ts.Shards[i]
			if s.KeyRange.Contains(key) {
				matched = s
				break
			}
		}
		if matched == nil {
			return ShardDescriptor{}, fmt.Errorf("%w: no shard covers key %q at version %d", ErrUnknownShard, key, ts.Version)
		}
		if !matched.IsRoutable() {
			return *matched, fmt.Errorf("%w: shard %q is in state %q", ErrShardUnavailable, matched.ID, matched.State)
		}
		return *matched, nil

	case StrategyHRW:
		var ids []ID
		byID := make(map[ID]ShardDescriptor, len(ts.Shards))
		for _, s := range ts.Shards {
			byID[s.ID] = s
			if s.IsRoutable() {
				ids = append(ids, s.ID)
			}
		}
		if len(ids) == 0 {
			return ShardDescriptor{}, fmt.Errorf("%w: no routable shards in topology v%d", ErrShardUnavailable, ts.Version)
		}
		chosenID := NewRing(ids).ShardFor(key)
		return byID[chosenID], nil

	default:
		return ShardDescriptor{}, fmt.Errorf("%w: unsupported strategy %q", ErrInvalidTopology, ts.Strategy)
	}
}

// ToMap builds a shard.Map containing all shards that have TCP addresses defined.
func (ts TopologySnapshot) ToMap() (*Map, error) {
	addrs := make(map[ID][]string, len(ts.Shards))
	for _, s := range ts.Shards {
		if len(s.TCPAddrs) > 0 {
			addrs[s.ID] = append([]string(nil), s.TCPAddrs...)
		}
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("%w: topology has no shard addresses", ErrInvalidTopology)
	}
	return NewMap(addrs), nil
}

// CheckClientVersion verifies a caller-asserted topology version is not behind
// the gateway/server topology version (0 means caller did not pin a version).
func (ts TopologySnapshot) CheckClientVersion(clientVersion uint64) error {
	if clientVersion > 0 && clientVersion < ts.Version {
		return fmt.Errorf("%w: client topology version %d < active version %d", ErrStaleTopologyVersion, clientVersion, ts.Version)
	}
	return nil
}
