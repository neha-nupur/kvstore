package cluster

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

// DriftStatus classifies metadata-vs-Raft drift honesty without conflating
// missing/stale observations or active transitions with actual drift.
type DriftStatus string

const (
	DriftStatusInSync        DriftStatus = "in_sync"
	DriftStatusDrifted       DriftStatus = "drifted"
	DriftStatusTransitioning DriftStatus = "transitioning"
	DriftStatusStale         DriftStatus = "stale_telemetry"
	DriftStatusUnreachable   DriftStatus = "unreachable"
	DriftStatusUnknown       DriftStatus = "unknown"
)

// DriftDiscrepancy describes one observed mismatch or telemetry caveat between
// Control Plane metadata and authoritative Data Plane Raft state.
type DriftDiscrepancy struct {
	Code          string `json:"code"`
	Severity      string `json:"severity"` // "info" | "warning" | "critical"
	RaftNodeID    int64  `json:"raft_node_id,omitempty"`
	NodeID        string `json:"node_id,omitempty"`
	MetadataValue string `json:"metadata_value,omitempty"`
	ObservedValue string `json:"observed_value,omitempty"`
	Summary       string `json:"summary"`
	Guidance      string `json:"guidance"`
}

// DriftReport is the read-only comparison of registered Control Plane metadata
// against authoritative Data Plane Raft membership observations.
type DriftReport struct {
	ClusterID            string             `json:"cluster_id"`
	Status               DriftStatus        `json:"status"`
	InSync               bool               `json:"in_sync"`
	ReadOnly             bool               `json:"read_only"`
	HasActiveOperation   bool               `json:"has_active_operation"`
	ActiveOperationID    string             `json:"active_operation_id,omitempty"`
	ActiveOperationState string             `json:"active_operation_state,omitempty"`
	Stale                bool               `json:"stale"`
	ObservedAt           *time.Time         `json:"observed_at,omitempty"`
	LastSuccessAt        *time.Time         `json:"last_success_at,omitempty"`
	LeaderNodeID         *int64             `json:"leader_node_id,omitempty"`
	Term                 *uint64            `json:"term,omitempty"`
	ConfiguredRF         int                `json:"configured_rf"`
	ConfiguredNodesCount int                `json:"configured_nodes_count"`
	ObservedMembership   *MembershipInfo    `json:"observed_membership,omitempty"`
	Discrepancies        []DriftDiscrepancy `json:"discrepancies"`
	Summary              string             `json:"summary"`
	Guidance             []string           `json:"guidance,omitempty"`
}

// DriftInput aggregates all authoritative inputs needed for read-only drift evaluation.
type DriftInput struct {
	Cluster            repository.Cluster
	RegisteredNodes    []repository.ClusterNode
	ActiveOperation    *repository.ClusterOperation
	HasObservation     bool
	ObservationStale   bool
	ObservedAt         *time.Time
	LastSuccessAt      *time.Time
	LeaderNodeID       *int64
	Term               *uint64
	ObservedMembership *MembershipInfo
	Nodes              []NodeObservation
}

// EvaluateClusterDrift performs a strictly read-only comparison between Control
// Plane metadata and observed Raft membership. It never mutates Raft or metadata.
func EvaluateClusterDrift(in DriftInput) DriftReport {
	activeMeta := make(map[int64]repository.ClusterNode)
	for _, n := range in.RegisteredNodes {
		if n.Status != "removed" {
			activeMeta[n.RaftNodeID] = n
		}
	}

	rep := DriftReport{
		ClusterID:            in.Cluster.ID,
		ReadOnly:             true,
		Stale:                in.ObservationStale,
		ObservedAt:           in.ObservedAt,
		LastSuccessAt:        in.LastSuccessAt,
		LeaderNodeID:         in.LeaderNodeID,
		Term:                 in.Term,
		ConfiguredRF:         in.Cluster.ReplicationFactor,
		ConfiguredNodesCount: len(activeMeta),
		ObservedMembership:   in.ObservedMembership,
		Discrepancies:        []DriftDiscrepancy{},
	}

	if in.ActiveOperation != nil && !in.ActiveOperation.State.IsTerminal() {
		rep.HasActiveOperation = true
		rep.ActiveOperationID = in.ActiveOperation.ID
		rep.ActiveOperationState = string(in.ActiveOperation.State)
		rep.Status = DriftStatusTransitioning
		rep.Summary = fmt.Sprintf("Membership operation %s (%s) is currently %s; drift evaluation deferred until transition settles.", in.ActiveOperation.ID, in.ActiveOperation.OpType, in.ActiveOperation.State)
		rep.Guidance = []string{
			"Wait for the active membership operation to reach a terminal state or trigger manual reconciliation if it is in pending_reconciliation.",
		}
		return rep
	}

	if in.ObservedMembership != nil && in.ObservedMembership.Joint {
		rep.Status = DriftStatusTransitioning
		rep.Summary = "Cluster is currently in Raft joint consensus (C_{old,new}); temporary voter overlap is expected until finalized."
		rep.Guidance = []string{
			"Wait for the Raft leader to commit the finalized configuration before evaluating drift.",
		}
		return rep
	}

	if !in.HasObservation || in.ObservedAt == nil {
		rep.Status = DriftStatusUnknown
		rep.Summary = "No live Data Plane observation is cached yet; drift cannot be confirmed from Control Plane metadata alone."
		rep.Guidance = []string{
			"Refresh cluster health to collect live Raft status from registered nodes.",
		}
		return rep
	}

	reachableCount := 0
	obsByRaftID := make(map[int64]NodeObservation, len(in.Nodes))
	observedLeaders := make(map[int64]bool)
	for _, obs := range in.Nodes {
		obsByRaftID[obs.RaftNodeID] = obs
		if obs.Reachable && obs.Error == "" {
			reachableCount++
			if strings.EqualFold(obs.Role, "leader") {
				observedLeaders[obs.RaftNodeID] = true
			}
		}
	}

	if reachableCount == 0 {
		rep.Status = DriftStatusUnreachable
		rep.Summary = "All registered nodes are unreachable; metadata-vs-Raft drift cannot be determined."
		rep.Guidance = []string{
			"Verify node HTTP endpoints and network/TLS connectivity before diagnosing membership drift.",
		}
		return rep
	}

	if in.ObservationStale {
		rep.Status = DriftStatusStale
		rep.Summary = "Cached Data Plane observations are stale; refresh cluster health before acting on drift comparisons."
		rep.Guidance = []string{
			"Run a health refresh so drift detection compares current committed Raft state.",
		}
		return rep
	}

	if in.ObservedMembership == nil {
		rep.Status = DriftStatusUnknown
		rep.Summary = "Live node status did not report structured Raft membership; unable to evaluate membership drift."
		return rep
	}

	if len(observedLeaders) > 1 {
		rep.Discrepancies = append(rep.Discrepancies, DriftDiscrepancy{
			Code:          "inconsistent_cluster_identity",
			Severity:      "critical",
			ObservedValue: fmt.Sprintf("%d leaders reporting simultaneously", len(observedLeaders)),
			Summary:       "Multiple reachable nodes claim leadership at the same time.",
			Guidance:      "Inspect network partitioning and node cluster configurations before submitting any membership change.",
		})
	}

	voters := make(map[uint64]MemberInfo, len(in.ObservedMembership.Voters))
	for _, v := range in.ObservedMembership.Voters {
		voters[v.NodeID] = v
	}
	learners := make(map[uint64]MemberInfo, len(in.ObservedMembership.Learners))
	for _, l := range in.ObservedMembership.Learners {
		learners[l.NodeID] = l
	}

	// Deterministic order over metadata nodes.
	metaIDs := make([]int64, 0, len(activeMeta))
	for id := range activeMeta {
		metaIDs = append(metaIDs, id)
	}
	sort.Slice(metaIDs, func(i, j int) bool { return metaIDs[i] < metaIDs[j] })

	for _, raftID := range metaIDs {
		meta := activeMeta[raftID]
		uid := uint64(raftID)
		if obs, ok := obsByRaftID[raftID]; ok && (!obs.Reachable || obs.Error != "") {
			code := "unreachable_node"
			sev := "warning"
			guidance := "Check kvnode process health, HTTP address, and TLS/network connectivity."
			if strings.Contains(obs.Error, "unexpected node_id") {
				code = "inconsistent_cluster_identity"
				sev = "critical"
				guidance = "Verify the registered http_addr points to the intended Raft node ID."
			}
			rep.Discrepancies = append(rep.Discrepancies, DriftDiscrepancy{
				Code:          code,
				Severity:      sev,
				RaftNodeID:    raftID,
				NodeID:        meta.ID,
				MetadataValue: meta.HTTPAddr,
				ObservedValue: obs.Error,
				Summary:       fmt.Sprintf("Registered node #%d (%s) polling error: %s", raftID, meta.Name, obs.Error),
				Guidance:      guidance,
			})
		}

		v, isVoter := voters[uid]
		l, isLearner := learners[uid]
		switch {
		case !isVoter && !isLearner:
			rep.Discrepancies = append(rep.Discrepancies, DriftDiscrepancy{
				Code:          "metadata_missing_from_raft",
				Severity:      "critical",
				RaftNodeID:    raftID,
				NodeID:        meta.ID,
				MetadataValue: meta.Role,
				ObservedValue: "absent",
				Summary:       fmt.Sprintf("Node #%d (%s) is registered in Control Plane metadata as %s but absent from authoritative Raft membership.", raftID, meta.Name, meta.Role),
				Guidance:      "If joining, add it as a learner via Cluster Operations; if already decommissioned, update Control Plane metadata.",
			})
		case isVoter && strings.EqualFold(meta.Role, "learner"):
			rep.Discrepancies = append(rep.Discrepancies, DriftDiscrepancy{
				Code:          "role_mismatch",
				Severity:      "warning",
				RaftNodeID:    raftID,
				NodeID:        meta.ID,
				MetadataValue: meta.Role,
				ObservedValue: "voter",
				Summary:       fmt.Sprintf("Node #%d (%s) metadata records role 'learner', but authoritative Raft membership has it as 'voter'.", raftID, meta.Name),
				Guidance:      "Update node metadata role to 'voter' to match committed Raft configuration.",
			})
		case isLearner && !strings.EqualFold(meta.Role, "learner"):
			rep.Discrepancies = append(rep.Discrepancies, DriftDiscrepancy{
				Code:          "role_mismatch",
				Severity:      "warning",
				RaftNodeID:    raftID,
				NodeID:        meta.ID,
				MetadataValue: meta.Role,
				ObservedValue: "learner",
				Summary:       fmt.Sprintf("Node #%d (%s) metadata records role %q, but authoritative Raft membership has it as 'learner'.", raftID, meta.Name, meta.Role),
				Guidance:      "Promote the learner via Cluster Operations or update metadata role to 'learner'.",
			})
		}

		observedAddr := v.Addr
		if !isVoter {
			observedAddr = l.Addr
		}
		if observedAddr != "" && strings.TrimSpace(meta.TCPAddr) != "" && observedAddr != strings.TrimSpace(meta.TCPAddr) {
			rep.Discrepancies = append(rep.Discrepancies, DriftDiscrepancy{
				Code:          "address_mismatch",
				Severity:      "warning",
				RaftNodeID:    raftID,
				NodeID:        meta.ID,
				MetadataValue: meta.TCPAddr,
				ObservedValue: observedAddr,
				Summary:       fmt.Sprintf("Node #%d metadata TCP address (%s) differs from Raft configuration address (%s).", raftID, meta.TCPAddr, observedAddr),
				Guidance:      "Update the Control Plane node metadata tcp_addr to match the authoritative Raft peer address.",
			})
		}
	}

	// Find Raft members missing from Control Plane metadata.
	seenRaft := make(map[uint64]MemberInfo)
	for id, v := range voters {
		seenRaft[id] = MemberInfo{NodeID: id, Addr: v.Addr, Role: "voter"}
	}
	for id, l := range learners {
		seenRaft[id] = MemberInfo{NodeID: id, Addr: l.Addr, Role: "learner"}
	}
	raftIDs := make([]uint64, 0, len(seenRaft))
	for id := range seenRaft {
		raftIDs = append(raftIDs, id)
	}
	sort.Slice(raftIDs, func(i, j int) bool { return raftIDs[i] < raftIDs[j] })
	for _, id := range raftIDs {
		if _, exists := activeMeta[int64(id)]; !exists {
			m := seenRaft[id]
			rep.Discrepancies = append(rep.Discrepancies, DriftDiscrepancy{
				Code:          "raft_member_missing_from_metadata",
				Severity:      "warning",
				RaftNodeID:    int64(id),
				MetadataValue: "unregistered",
				ObservedValue: fmt.Sprintf("%s (%s)", m.Role, m.Addr),
				Summary:       fmt.Sprintf("Authoritative Raft member #%d (%s @ %s) is missing from Control Plane metadata.", id, m.Role, m.Addr),
				Guidance:      "Register this node in Control Plane metadata or remove it via an authenticated Raft remove_member operation.",
			})
		}
	}

	if in.Cluster.ReplicationFactor > 0 && len(voters) != in.Cluster.ReplicationFactor {
		rep.Discrepancies = append(rep.Discrepancies, DriftDiscrepancy{
			Code:          "replication_factor_mismatch",
			Severity:      "warning",
			MetadataValue: fmt.Sprintf("%d", in.Cluster.ReplicationFactor),
			ObservedValue: fmt.Sprintf("%d", len(voters)),
			Summary:       fmt.Sprintf("Configured replication_factor (%d) differs from observed Raft voter count (%d).", in.Cluster.ReplicationFactor, len(voters)),
			Guidance:      "Adjust cluster replication_factor metadata or scale Raft voters safely to match desired quorum size.",
		})
	}

	if len(rep.Discrepancies) == 0 {
		rep.Status = DriftStatusInSync
		rep.InSync = true
		rep.Summary = fmt.Sprintf("Control Plane metadata matches authoritative Raft membership (%d voter(s), %d learner(s)).", len(voters), len(learners))
		return rep
	}

	rep.Status = DriftStatusDrifted
	rep.InSync = false
	rep.Summary = fmt.Sprintf("Detected %d discrepancy(ies) between Control Plane metadata and authoritative Raft state.", len(rep.Discrepancies))
	rep.Guidance = []string{
		"Drift detection is read-only. Reconcile metadata updates or run explicit authenticated Cluster Operations as appropriate.",
	}
	return rep
}
