package main

import (
	"testing"

	"kvstore/internal/raft"
)

func TestBuildInitialClusterConfigJoinMode(t *testing.T) {
	cfg, peerAddrs, err := buildInitialClusterConfig(4, "127.0.0.1:9004", "", true)
	if err != nil {
		t.Fatalf("join mode failed: %v", err)
	}
	if len(cfg.Voters) != 0 {
		t.Fatalf("expected empty voters in join mode, got %v", cfg.Voters)
	}
	if len(cfg.Learners) != 0 {
		t.Fatalf("expected empty learners in join mode, got %v", cfg.Learners)
	}
	if cfg.Joint {
		t.Fatal("expected Joint=false in join mode")
	}
	if len(peerAddrs) != 1 || peerAddrs[0] != "127.0.0.1:9004" {
		t.Fatalf("unexpected peerAddrs: %v", peerAddrs)
	}
}

func TestBuildInitialClusterConfigJoinRejectsPeers(t *testing.T) {
	if _, _, err := buildInitialClusterConfig(4, "127.0.0.1:9004", "1=127.0.0.1:9001", true); err == nil {
		t.Fatal("expected error when -join is combined with -peers")
	}
}

func TestBuildInitialClusterConfigNormalMode(t *testing.T) {
	cfg, peerAddrs, err := buildInitialClusterConfig(2, "127.0.0.1:9002", "1=127.0.0.1:9001,2=127.0.0.1:9002", false)
	if err != nil {
		t.Fatalf("normal mode failed: %v", err)
	}
	if !cfg.IsVoter(raft.NodeID(1)) || !cfg.IsVoter(raft.NodeID(2)) {
		t.Fatalf("expected voters 1 and 2, got %v", cfg.Voters)
	}
	if len(peerAddrs) != 2 {
		t.Fatalf("expected 2 peerAddrs, got %v", peerAddrs)
	}
}
