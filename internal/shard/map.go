package shard

import (
	"fmt"
	"strings"
)

// Map associates each shard ID with the TCP addresses of its backing raft
// cluster (the same address list a client.Client would take). It's the
// static routing table cmd/kvgateway loads at startup.
type Map struct {
	addrs map[ID][]string
}

// NewMap builds a Map from an already-parsed id->addresses set.
func NewMap(addrs map[ID][]string) *Map {
	cp := make(map[ID][]string, len(addrs))
	for id, a := range addrs {
		cp[id] = append([]string{}, a...)
	}
	return &Map{addrs: cp}
}

// ParseMap parses the -shards flag format used by cmd/kvgateway:
//
//	shardID=addr1|addr2|addr3,shardID2=addr1|addr2|addr3
//
// i.e. shards are comma-separated, and each shard's member addresses are
// pipe-separated (comma is already used to separate shards, so pipe avoids
// an ambiguous grammar).
func ParseMap(s string) (*Map, error) {
	addrs := make(map[ID][]string)
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("shard: empty shard map")
	}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("shard: invalid shard spec %q, want shardID=addr1|addr2|... form", part)
		}
		id := ID(strings.TrimSpace(kv[0]))
		if id == "" {
			return nil, fmt.Errorf("shard: empty shard id in spec %q", part)
		}
		var members []string
		for _, a := range strings.Split(kv[1], "|") {
			a = strings.TrimSpace(a)
			if a != "" {
				members = append(members, a)
			}
		}
		if len(members) == 0 {
			return nil, fmt.Errorf("shard: shard %q has no member addresses", id)
		}
		addrs[id] = members
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("shard: no shards parsed from %q", s)
	}
	return NewMap(addrs), nil
}

// Addrs returns the member addresses for a shard, and whether it exists.
func (m *Map) Addrs(id ID) ([]string, bool) {
	a, ok := m.addrs[id]
	return a, ok
}

// IDs returns every shard ID in the map, in a stable (sorted) order.
func (m *Map) IDs() []ID {
	out := make([]ID, 0, len(m.addrs))
	for id := range m.addrs {
		out = append(out, id)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// Ring builds a routing Ring over every shard in this Map.
func (m *Map) Ring() *Ring {
	return NewRing(m.IDs())
}
