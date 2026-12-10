package cluster

import (
	"errors"
	"testing"
	"time"

	"kvstore/internal/controlplane/repository"
)

func baseCluster3() (repository.Cluster, []repository.ClusterNode) {
	now := time.Now().UTC()
	c := repository.Cluster{
		ID:                "clu_1",
		OrgID:             "org_1",
		ReplicationFactor: 3,
		Status:            "registered",
		DesiredState:      "running",
	}
	nodes := []repository.ClusterNode{
		{ID: "n1", ClusterID: "clu_1", RaftNodeID: 1, Role: "voter", Status: "active", LastSeenAt: &now},
		{ID: "n2", ClusterID: "clu_1", RaftNodeID: 2, Role: "voter", Status: "active", LastSeenAt: &now},
		{ID: "n3", ClusterID: "clu_1", RaftNodeID: 3, Role: "voter", Status: "active", LastSeenAt: &now},
	}
	return c, nodes
}

func TestEvaluateQuorum(t *testing.T) {
	now := time.Now().UTC()
	cfg, nodes := baseCluster3()

	t.Run("healthy_three_voter_cluster", func(t *testing.T) {
		snap := &ObservationSnapshot{
			ClusterID:  cfg.ID,
			CapturedAt: now.Add(-2 * time.Second),
			Nodes: []NodeObservation{
				{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, Term: 4, ObservedAt: now},
				{RaftNodeID: 2, Reachable: true, Role: "follower", IsVoter: true, Term: 4, ObservedAt: now},
				{RaftNodeID: 3, Reachable: true, Role: "follower", IsVoter: true, Term: 4, ObservedAt: now},
			},
		}
		dec := EvaluateQuorum(cfg, nodes, snap, OpRestart, now)
		if !dec.Allowed || dec.RequiredQuorum != 2 || dec.HealthyVoters != 3 || dec.LeaderNodeID != 1 {
			t.Fatalf("expected healthy cluster allowed, got %+v", dec)
		}
	})

	t.Run("one_unavailable_voter_blocks_restart_allows_stop", func(t *testing.T) {
		snap := &ObservationSnapshot{
			ClusterID:  cfg.ID,
			CapturedAt: now.Add(-1 * time.Second),
			Nodes: []NodeObservation{
				{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, Term: 4, ObservedAt: now},
				{RaftNodeID: 2, Reachable: true, Role: "follower", IsVoter: true, Term: 4, ObservedAt: now},
				{RaftNodeID: 3, Reachable: false, Role: "unknown", IsVoter: true, Error: "dial timeout", ObservedAt: now},
			},
		}
		// Restart would risk losing quorum (2-1 < 2), must be rejected.
		decRestart := EvaluateQuorum(cfg, nodes, snap, OpRestart, now)
		if decRestart.Allowed || !errors.Is(decRestart.Err, repository.ErrPreconditionFailed) {
			t.Fatalf("expected restart rejected with ErrPreconditionFailed, got %+v", decRestart)
		}
		// Stop checks current quorum (2/3 >= 2).
		decStop := EvaluateQuorum(cfg, nodes, snap, OpStop, now)
		if !decStop.Allowed || decStop.HealthyVoters != 2 {
			t.Fatalf("expected stop allowed with 2/3 healthy voters, got %+v", decStop)
		}
	})

	t.Run("insufficient_quorum", func(t *testing.T) {
		snap := &ObservationSnapshot{
			ClusterID:  cfg.ID,
			CapturedAt: now,
			Nodes: []NodeObservation{
				{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 2, Reachable: false, Role: "follower", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 3, Reachable: false, Role: "follower", IsVoter: true, ObservedAt: now},
			},
		}
		dec := EvaluateQuorum(cfg, nodes, snap, OpStop, now)
		if dec.Allowed || !errors.Is(dec.Err, repository.ErrPreconditionFailed) {
			t.Fatalf("expected insufficient quorum rejected, got %+v", dec)
		}
	})

	t.Run("missing_observations_and_no_false_positive_from_metadata", func(t *testing.T) {
		// Metadata says all 3 nodes are "active" and "voter", but live snap is nil or missing node 3.
		if dec := EvaluateQuorum(cfg, nodes, nil, OpStop, now); dec.Allowed {
			t.Fatalf("nil snapshot must fail closed")
		}
		if dec := EvaluateQuorum(cfg, nodes, &ObservationSnapshot{ClusterID: cfg.ID, CapturedAt: now}, OpStop, now); dec.Allowed {
			t.Fatalf("empty snapshot must fail closed")
		}
		partial := &ObservationSnapshot{
			ClusterID:  cfg.ID,
			CapturedAt: now,
			Nodes: []NodeObservation{
				{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 2, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
			},
		}
		if dec := EvaluateQuorum(cfg, nodes, partial, OpStop, now); dec.Allowed {
			t.Fatalf("partial snapshot missing registered node 3 must fail closed, got %+v", dec)
		}
	})

	t.Run("stale_observations_rejected", func(t *testing.T) {
		staleSnap := &ObservationSnapshot{
			ClusterID:  cfg.ID,
			CapturedAt: now.Add(-30 * time.Second),
			MaxAge:     10 * time.Second,
			Nodes: []NodeObservation{
				{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 2, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 3, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
			},
		}
		if dec := EvaluateQuorum(cfg, nodes, staleSnap, OpStop, now); dec.Allowed {
			t.Fatalf("stale snapshot must fail closed")
		}

		staleNode := &ObservationSnapshot{
			ClusterID:  cfg.ID,
			CapturedAt: now,
			MaxAge:     10 * time.Second,
			Nodes: []NodeObservation{
				{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 2, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 3, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now.Add(-20 * time.Second)},
			},
		}
		if dec := EvaluateQuorum(cfg, nodes, staleNode, OpRestart, now); dec.Allowed {
			t.Fatalf("stale node observation must fail closed")
		}
	})

	t.Run("incorrect_voter_membership_and_rf_mismatch", func(t *testing.T) {
		// Node 3 is a learner in live observation despite metadata saying voter -> only 2 voters != RF 3.
		nonVoterSnap := &ObservationSnapshot{
			ClusterID:  cfg.ID,
			CapturedAt: now,
			Nodes: []NodeObservation{
				{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 2, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 3, Reachable: true, Role: "learner", IsVoter: false, ObservedAt: now},
			},
		}
		if dec := EvaluateQuorum(cfg, nodes, nonVoterSnap, OpStop, now); dec.Allowed {
			t.Fatalf("voter membership mismatch must fail closed")
		}

		rf5 := cfg
		rf5.ReplicationFactor = 5
		allVoters := &ObservationSnapshot{
			ClusterID:  cfg.ID,
			CapturedAt: now,
			Nodes: []NodeObservation{
				{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 2, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
				{RaftNodeID: 3, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
			},
		}
		if dec := EvaluateQuorum(rf5, nodes, allVoters, OpStop, now); dec.Allowed {
			t.Fatalf("replication factor mismatch (RF=5 vs 3 voters) must fail closed")
		}
	})
}
