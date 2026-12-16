package cluster

import (
	"testing"
	"time"

	"kvstore/internal/controlplane/repository"
)

func TestEvaluateClusterDriftClassification(t *testing.T) {
	now := time.Now().UTC()
	clusterCfg := repository.Cluster{
		ID:                "clu_1",
		ReplicationFactor: 3,
	}
	regNodes := []repository.ClusterNode{
		{ID: "nod_1", RaftNodeID: 1, Name: "n1", TCPAddr: "127.0.0.1:9001", HTTPAddr: "http://127.0.0.1:8081", Role: "voter", Status: "active"},
		{ID: "nod_2", RaftNodeID: 2, Name: "n2", TCPAddr: "127.0.0.1:9002", HTTPAddr: "http://127.0.0.1:8082", Role: "voter", Status: "active"},
		{ID: "nod_3", RaftNodeID: 3, Name: "n3", TCPAddr: "127.0.0.1:9003", HTTPAddr: "http://127.0.0.1:8083", Role: "voter", Status: "active"},
	}
	obsMem := &MembershipInfo{
		Voters: []MemberInfo{
			{NodeID: 1, Addr: "127.0.0.1:9001", Role: "voter"},
			{NodeID: 2, Addr: "127.0.0.1:9002", Role: "voter"},
			{NodeID: 3, Addr: "127.0.0.1:9003", Role: "voter"},
		},
	}
	obsNodes := []NodeObservation{
		{RaftNodeID: 1, Reachable: true, Role: "leader", IsVoter: true, ObservedAt: now},
		{RaftNodeID: 2, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
		{RaftNodeID: 3, Reachable: true, Role: "follower", IsVoter: true, ObservedAt: now},
	}
	leader := int64(1)
	term := uint64(3)

	// 1. In sync
	inSync := EvaluateClusterDrift(DriftInput{
		Cluster:            clusterCfg,
		RegisteredNodes:    regNodes,
		HasObservation:     true,
		ObservedAt:         &now,
		LeaderNodeID:       &leader,
		Term:               &term,
		ObservedMembership: obsMem,
		Nodes:              obsNodes,
	})
	if inSync.Status != DriftStatusInSync || !inSync.InSync || len(inSync.Discrepancies) != 0 || !inSync.ReadOnly {
		t.Fatalf("expected in_sync read-only report, got %+v", inSync)
	}

	// 2. Stale observation must not fabricate drift
	stale := EvaluateClusterDrift(DriftInput{
		Cluster:            clusterCfg,
		RegisteredNodes:    regNodes,
		HasObservation:     true,
		ObservationStale:   true,
		ObservedAt:         &now,
		ObservedMembership: obsMem,
		Nodes:              obsNodes,
	})
	if stale.Status != DriftStatusStale {
		t.Fatalf("expected stale_telemetry status, got %s", stale.Status)
	}

	// 3. Unreachable nodes -> unreachable, not drifted
	unreach := EvaluateClusterDrift(DriftInput{
		Cluster:         clusterCfg,
		RegisteredNodes: regNodes,
		HasObservation:  true,
		ObservedAt:      &now,
		Nodes: []NodeObservation{
			{RaftNodeID: 1, Reachable: false, Error: "dial timeout"},
		},
	})
	if unreach.Status != DriftStatusUnreachable {
		t.Fatalf("expected unreachable status, got %s", unreach.Status)
	}

	// 4. Transitioning (active op or Joint consensus) avoids false positives
	trans := EvaluateClusterDrift(DriftInput{
		Cluster:            clusterCfg,
		RegisteredNodes:    regNodes,
		ActiveOperation:    &repository.ClusterOperation{ID: "op_1", OpType: repository.OpAddLearner, State: repository.OpStateRunning},
		HasObservation:     true,
		ObservedAt:         &now,
		ObservedMembership: obsMem,
		Nodes:              obsNodes,
	})
	if trans.Status != DriftStatusTransitioning || !trans.HasActiveOperation {
		t.Fatalf("expected transitioning status during active op, got %+v", trans)
	}

	// 5. Role mismatch + missing metadata + missing raft member
	driftedMem := &MembershipInfo{
		Voters: []MemberInfo{
			{NodeID: 1, Addr: "127.0.0.1:9001", Role: "voter"},
			{NodeID: 2, Addr: "127.0.0.1:9002", Role: "voter"},
		},
		Learners: []MemberInfo{
			{NodeID: 4, Addr: "127.0.0.1:9004", Role: "learner"},
		},
	}
	drifted := EvaluateClusterDrift(DriftInput{
		Cluster:            clusterCfg,
		RegisteredNodes:    regNodes, // expects 3 as voter, misses 4
		HasObservation:     true,
		ObservedAt:         &now,
		LeaderNodeID:       &leader,
		Term:               &term,
		ObservedMembership: driftedMem,
		Nodes:              obsNodes[:2],
	})
	if drifted.Status != DriftStatusDrifted || drifted.InSync {
		t.Fatalf("expected drifted status, got %+v", drifted)
	}
	codes := make(map[string]bool)
	for _, d := range drifted.Discrepancies {
		codes[d.Code] = true
	}
	if !codes["metadata_missing_from_raft"] || !codes["raft_member_missing_from_metadata"] || !codes["replication_factor_mismatch"] {
		t.Fatalf("expected missing_from_raft, missing_from_metadata, rf_mismatch; got %+v", drifted.Discrepancies)
	}
}
