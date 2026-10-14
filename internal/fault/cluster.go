package fault

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

type ClusterNode struct {
	ID      raft.NodeID
	Dir     string
	Node    *raft.Node
	Engine  *storage.Engine
	Clock   *hlc.Clock
	Storage *raft.Storage

	// running tracks liveness for Cluster.Leader/StopNode/RestartNode.
	// Written by StopNode/RestartNode and read by Leader — all under the
	// owning Cluster's mutex, never directly (see runningLocked).
	running bool
}

func (n *ClusterNode) runningLocked() bool { return n.running }

type Cluster struct {
	mu      sync.Mutex
	baseDir string
	net     *SimNetwork
	nodes   map[raft.NodeID]*ClusterNode
	voters  map[raft.NodeID]string
	optsFn  func(raft.NodeID) raft.Options
}

func NewCluster(baseDir string, ids []raft.NodeID, optsFn func(raft.NodeID) raft.Options) (*Cluster, error) {
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}
	voters := make(map[raft.NodeID]string)
	for _, id := range ids {
		voters[id] = fmt.Sprintf("sim://%d", id)
	}
	c := &Cluster{
		baseDir: baseDir,
		net:     NewSimNetwork(),
		nodes:   make(map[raft.NodeID]*ClusterNode),
		voters:  voters,
		optsFn:  optsFn,
	}
	for _, id := range ids {
		if err := c.createNode(id); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) Network() *SimNetwork { return c.net }

func (c *Cluster) createNode(id raft.NodeID) error {
	dir := filepath.Join(c.baseDir, fmt.Sprintf("node-%d", id))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	st, err := raft.OpenStorage(dir)
	if err != nil {
		return err
	}
	clock := hlc.NewClock(uint64(id), int64(500*time.Millisecond))
	engine := storage.NewEngine(clock)
	transport := NewSimTransport(id, c.net)

	opts := raft.Options{ID: id, Addr: c.voters[id]}
	if c.optsFn != nil {
		custom := c.optsFn(id)
		if custom.ElectionTimeoutMin > 0 {
			opts.ElectionTimeoutMin = custom.ElectionTimeoutMin
		}
		if custom.ElectionTimeoutMax > 0 {
			opts.ElectionTimeoutMax = custom.ElectionTimeoutMax
		}
		if custom.HeartbeatInterval > 0 {
			opts.HeartbeatInterval = custom.HeartbeatInterval
		}
		if custom.SnapshotThreshold > 0 {
			opts.SnapshotThreshold = custom.SnapshotThreshold
		}
		if custom.ProposalTimeout > 0 {
			opts.ProposalTimeout = custom.ProposalTimeout
		}
	}

	initialConfig := raft.NewConfiguration(c.voters)
	node, err := raft.NewNode(opts, st, engine, transport, initialConfig)
	if err != nil {
		return err
	}
	engine.SetNode(node)

	cn := &ClusterNode{ID: id, Dir: dir, Node: node, Engine: engine, Clock: clock, Storage: st}
	c.mu.Lock()
	c.nodes[id] = cn
	c.mu.Unlock()
	return nil
}

func (c *Cluster) StartAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, n := range c.nodes {
		n.Node.Start()
		n.running = true
		c.net.Register(id, n.Node)
		n.Engine.StartBackgroundGC(200 * time.Millisecond)
	}
}

func (c *Cluster) StopNode(id raft.NodeID) error {
	c.mu.Lock()
	n, ok := c.nodes[id]
	c.mu.Unlock()
	if !ok {
		return fmt.Errorf("no such node %d", id)
	}
	c.mu.Lock()
	running := n.runningLocked()
	c.mu.Unlock()
	if !running {
		return nil
	}
	n.Node.Stop()
	n.Engine.StopBackgroundGC()
	c.net.Unregister(id)
	if err := n.Storage.Close(); err != nil {
		return err
	}
	c.mu.Lock()
	n.running = false
	c.mu.Unlock()
	return nil
}

func (c *Cluster) RestartNode(id raft.NodeID) error {
	c.mu.Lock()
	n, ok := c.nodes[id]
	c.mu.Unlock()
	if !ok {
		return fmt.Errorf("no such node %d", id)
	}
	if n.running {
		if err := c.StopNode(id); err != nil {
			return err
		}
	}
	if err := c.createNode(id); err != nil {
		return err
	}
	c.mu.Lock()
	nn := c.nodes[id]
	nn.running = true
	c.mu.Unlock()
	nn.Node.Start()
	c.net.Register(id, nn.Node)
	nn.Engine.StartBackgroundGC(200 * time.Millisecond)
	return nil
}

func (c *Cluster) Node(id raft.NodeID) *ClusterNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *Cluster) AllIDs() []raft.NodeID {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := make([]raft.NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	return ids
}

func (c *Cluster) Leader() (*ClusterNode, bool) {
	// The race detector caught this method reading n.running unlocked
	// while StopNode/RestartNode wrote it (soak test, 2026-09): the map
	// walk and the running-flag read both need c.mu.
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.nodes {
		if n.runningLocked() && n.Node.IsLeader() {
			return n, true
		}
	}
	return nil, false
}

func (c *Cluster) WaitForLeader(timeout time.Duration) (*ClusterNode, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if n, ok := c.Leader(); ok {
			return n, true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil, false
}

func (c *Cluster) Shutdown() {
	c.mu.Lock()
	ids := make([]raft.NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		_ = c.StopNode(id)
	}
}
