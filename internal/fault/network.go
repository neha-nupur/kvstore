package fault

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"

	"kvstore/internal/raft"
)

var (
	ErrPartitioned = errors.New("fault: link is partitioned")
	ErrDropped     = errors.New("fault: message dropped")
	ErrNoSuchNode  = errors.New("fault: no such node registered")
	ErrNodeDown    = errors.New("fault: node is down")
)

type edge struct {
	from, to raft.NodeID
}

type SimNetwork struct {
	mu       sync.RWMutex
	handlers map[raft.NodeID]*raft.Node
	down     map[raft.NodeID]bool
	blocked  map[edge]bool
	delayMin time.Duration
	delayMax time.Duration
	dropRate float64
	rngMu    sync.Mutex
	rng      *rand.Rand
}

func NewSimNetwork() *SimNetwork {
	return &SimNetwork{
		handlers: make(map[raft.NodeID]*raft.Node),
		down:     make(map[raft.NodeID]bool),
		blocked:  make(map[edge]bool),
		rng:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (s *SimNetwork) Register(id raft.NodeID, node *raft.Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[id] = node
}

func (s *SimNetwork) Unregister(id raft.NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.handlers, id)
}

func (s *SimNetwork) SetNodeDown(id raft.NodeID, down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down[id] = down
}

func (s *SimNetwork) PartitionAsymmetric(from, to raft.NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocked[edge{from, to}] = true
}

func (s *SimNetwork) HealLink(from, to raft.NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.blocked, edge{from, to})
}

func (s *SimNetwork) PartitionGroups(groupA, groupB []raft.NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range groupA {
		for _, b := range groupB {
			s.blocked[edge{a, b}] = true
			s.blocked[edge{b, a}] = true
		}
	}
}

func (s *SimNetwork) HealAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocked = make(map[edge]bool)
}

func (s *SimNetwork) SetDelay(min, max time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delayMin, s.delayMax = min, max
}

func (s *SimNetwork) SetDropRate(p float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropRate = p
}

func (s *SimNetwork) isBlocked(from, to raft.NodeID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.blocked[edge{from, to}]
}

func (s *SimNetwork) isDown(id raft.NodeID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.down[id]
}

func (s *SimNetwork) target(id raft.NodeID) (*raft.Node, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n, ok := s.handlers[id]
	return n, ok
}

func (s *SimNetwork) latencyAndDrop(ctx context.Context) error {
	s.mu.RLock()
	min, max, drop := s.delayMin, s.delayMax, s.dropRate
	s.mu.RUnlock()

	s.rngMu.Lock()
	roll := s.rng.Float64()
	var jitter int64
	if max > min {
		jitter = s.rng.Int63n(int64(max-min) + 1)
	}
	s.rngMu.Unlock()

	if drop > 0 && roll < drop {
		return ErrDropped
	}
	if max > min {
		d := min + time.Duration(jitter)
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	} else if min > 0 {
		select {
		case <-time.After(min):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type SimTransport struct {
	self raft.NodeID
	net  *SimNetwork
}

func NewSimTransport(self raft.NodeID, net *SimNetwork) *SimTransport {
	return &SimTransport{self: self, net: net}
}

func (t *SimTransport) checkLink(ctx context.Context, target raft.NodeID) error {
	if t.net.isDown(t.self) || t.net.isDown(target) {
		return ErrNodeDown
	}
	if t.net.isBlocked(t.self, target) {
		return ErrPartitioned
	}
	return t.net.latencyAndDrop(ctx)
}

func (t *SimTransport) RequestVote(ctx context.Context, target raft.NodeID, addr string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	if err := t.checkLink(ctx, target); err != nil {
		return nil, err
	}
	node, ok := t.net.target(target)
	if !ok {
		return nil, ErrNoSuchNode
	}
	return node.HandleRequestVote(args), nil
}

func (t *SimTransport) AppendEntries(ctx context.Context, target raft.NodeID, addr string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if err := t.checkLink(ctx, target); err != nil {
		return nil, err
	}
	node, ok := t.net.target(target)
	if !ok {
		return nil, ErrNoSuchNode
	}
	return node.HandleAppendEntries(args), nil
}

func (t *SimTransport) InstallSnapshot(ctx context.Context, target raft.NodeID, addr string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	if err := t.checkLink(ctx, target); err != nil {
		return nil, err
	}
	node, ok := t.net.target(target)
	if !ok {
		return nil, ErrNoSuchNode
	}
	return node.HandleInstallSnapshot(args), nil
}

func (t *SimTransport) TimeoutNow(ctx context.Context, target raft.NodeID, addr string, args *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	if err := t.checkLink(ctx, target); err != nil {
		return nil, err
	}
	node, ok := t.net.target(target)
	if !ok {
		return nil, ErrNoSuchNode
	}
	return node.HandleTimeoutNow(args), nil
}
