package test

// Shared helpers for the E2E NL-query tests: they wire the fault-harness
// cluster into real HTTP/TCP servers so NL queries flow through the exact
// production stack (HTTP → handlers → ai engine → plan executor → raft →
// MVCC), with client traffic arriving over real TCP like kvctl would.

import (
	"fmt"

	"kvstore/internal/fault"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/transport"
)

// metricsRegistry builds a fresh metrics registry for a test HTTP server.
func metricsRegistry() *metrics.Registry {
	return metrics.NewRegistry()
}

// tcpAddrFor starts a real TCP transport server fronting the given node's
// raft/engine and returns its address. The fault harness's sim transport
// carries raft peer RPCs; this listener carries client KV traffic, the
// same separation a production node has.
func tcpAddrFor(c *fault.Cluster, id raft.NodeID) string {
	n := c.Node(id)
	if n == nil {
		return ""
	}
	srv := transport.NewServer("127.0.0.1:0", n.Node, n.Engine)
	if err := srv.Start(); err != nil {
		panic(fmt.Sprintf("tcp transport server start: %v", err))
	}
	return srv.Addr()
}
