// Package cluster implements Control Plane cluster business rules, atomic quota
// coordination, and fail-closed quorum precondition evaluation.
package cluster

import (
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

const defaultObservationMaxAge = 15 * time.Second

// LifecycleOperation identifies a cluster operation whose quorum safety
// preconditions are being evaluated.
type LifecycleOperation string

const (
	OpStop      LifecycleOperation = "stop"
	OpRestart   LifecycleOperation = "restart"
	OpPause     LifecycleOperation = "pause"
	OpDelete    LifecycleOperation = "delete"
	OpScaleDown LifecycleOperation = "scale_down"
)

// NodeObservation captures a live Data Plane observation for a single Raft node.
// Task 4.3's Data Plane connector populates this from /api/v1/status.
type NodeObservation struct {
	RaftNodeID   int64
	Reachable    bool
	Role         string // "leader" | "follower" | "candidate" | "learner" | "unknown"
	IsVoter      bool   // authoritative Raft voter membership from Data Plane observation
	Term         uint64
	CommitIndex  uint64
	AppliedIndex uint64
	ObservedAt   time.Time
	Error        string
}

// ObservationSnapshot is a point-in-time live observation across a cluster's nodes.
type ObservationSnapshot struct {
	ClusterID  string
	CapturedAt time.Time
	MaxAge     time.Duration
	Nodes      []NodeObservation
}

// QuorumDecision is the structured, fail-closed result of EvaluateQuorum.
type QuorumDecision struct {
	Allowed        bool     `json:"allowed"`
	RequiredQuorum int      `json:"required_quorum"`
	HealthyVoters  int      `json:"healthy_voters"`
	TotalVoters    int      `json:"total_voters"`
	LeaderNodeID   int64    `json:"leader_node_id,omitempty"`
	Reasons        []string `json:"reasons,omitempty"`
	Err            error    `json:"-"`
}

// EvaluateQuorum evaluates whether op is safe to perform on cluster given registered
// node metadata and an authoritative live ObservationSnapshot.
//
// It fails closed on missing, stale, incomplete, or inconsistent observations and
// never trusts metadata nodes.status, nodes.role, or nodes.last_seen_at as proof
// of live Data Plane health or Raft voter membership.
func EvaluateQuorum(
	cfg repository.Cluster,
	registeredNodes []repository.ClusterNode,
	snap *ObservationSnapshot,
	op LifecycleOperation,
	now time.Time,
) QuorumDecision {
	var reasons []string

	if cfg.ArchivedAt != nil || cfg.Status == "archived" {
		reasons = append(reasons, "cluster is archived")
		return failDecision(0, 0, 0, 0, reasons)
	}
	if cfg.ReplicationFactor < 1 {
		reasons = append(reasons, fmt.Sprintf("invalid replication_factor %d", cfg.ReplicationFactor))
		return failDecision(0, 0, 0, 0, reasons)
	}
	if snap == nil || len(snap.Nodes) == 0 {
		reasons = append(reasons, "missing live Data Plane observation snapshot")
		return failDecision(cfg.ReplicationFactor/2+1, 0, 0, 0, reasons)
	}
	if snap.ClusterID != "" && snap.ClusterID != cfg.ID {
		reasons = append(reasons, fmt.Sprintf("observation snapshot cluster_id %q does not match %q", snap.ClusterID, cfg.ID))
		return failDecision(cfg.ReplicationFactor/2+1, 0, 0, 0, reasons)
	}

	maxAge := snap.MaxAge
	if maxAge <= 0 {
		maxAge = defaultObservationMaxAge
	}
	if snap.CapturedAt.IsZero() || now.Sub(snap.CapturedAt) > maxAge || snap.CapturedAt.Sub(now) > time.Minute {
		reasons = append(reasons, "observation snapshot is stale or has invalid timestamp")
		return failDecision(cfg.ReplicationFactor/2+1, 0, 0, 0, reasons)
	}

	// Index observations by RaftNodeID and detect duplicates.
	obsByID := make(map[int64]NodeObservation, len(snap.Nodes))
	for _, o := range snap.Nodes {
		if _, dup := obsByID[o.RaftNodeID]; dup {
			reasons = append(reasons, fmt.Sprintf("duplicate observation for raft_node_id %d", o.RaftNodeID))
			continue
		}
		obsByID[o.RaftNodeID] = o
	}

	// Verify every registered active node has a corresponding observation.
	for _, rn := range registeredNodes {
		if rn.Status == "removed" {
			continue
		}
		if _, ok := obsByID[rn.RaftNodeID]; !ok {
			reasons = append(reasons, fmt.Sprintf("missing observation for registered raft_node_id %d", rn.RaftNodeID))
		}
	}

	// Count authoritative voters and healthy voters strictly from live observations.
	var totalVoters, healthyVoters, leaderCount int
	var leaderID int64
	for _, o := range snap.Nodes {
		if !o.IsVoter {
			continue
		}
		totalVoters++
		if o.ObservedAt.IsZero() || now.Sub(o.ObservedAt) > maxAge {
			reasons = append(reasons, fmt.Sprintf("stale observation for voter raft_node_id %d", o.RaftNodeID))
			continue
		}
		if !o.Reachable || o.Error != "" {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(o.Role))
		if role != "leader" && role != "follower" {
			continue
		}
		healthyVoters++
		if role == "leader" {
			leaderCount++
			leaderID = o.RaftNodeID
		}
	}

	if totalVoters == 0 {
		reasons = append(reasons, "no authoritative Raft voters present in observation snapshot")
		return failDecision(cfg.ReplicationFactor/2+1, healthyVoters, totalVoters, leaderID, reasons)
	}
	if totalVoters != cfg.ReplicationFactor {
		reasons = append(reasons, fmt.Sprintf("observed voter count (%d) does not match configured replication_factor (%d)", totalVoters, cfg.ReplicationFactor))
	}

	requiredQuorum := totalVoters/2 + 1
	if leaderCount > 1 {
		reasons = append(reasons, fmt.Sprintf("split-brain detected: %d leaders observed", leaderCount))
	} else if leaderCount == 0 {
		reasons = append(reasons, "no active Raft leader observed")
	}

	if healthyVoters < requiredQuorum {
		reasons = append(reasons, fmt.Sprintf("insufficient healthy voters (%d/%d; quorum requires %d)", healthyVoters, totalVoters, requiredQuorum))
	}

	// For operations that intentionally take a node offline while expecting cluster
	// continuity (restart/scale_down) on multi-node clusters, verify that losing one
	// voter still leaves quorum or warn explicitly if replication_factor == 1.
	if (op == OpRestart || op == OpScaleDown) && totalVoters > 1 && healthyVoters-1 < requiredQuorum && healthyVoters < totalVoters {
		reasons = append(reasons, fmt.Sprintf("%s requires at least %d healthy voters to preserve quorum margin (currently %d/%d)", op, requiredQuorum+1, healthyVoters, totalVoters))
	}

	if len(reasons) > 0 {
		return failDecision(requiredQuorum, healthyVoters, totalVoters, leaderID, reasons)
	}

	return QuorumDecision{
		Allowed:        true,
		RequiredQuorum: requiredQuorum,
		HealthyVoters:  healthyVoters,
		TotalVoters:    totalVoters,
		LeaderNodeID:   leaderID,
	}
}

func failDecision(reqQuorum, healthy, total int, leaderID int64, reasons []string) QuorumDecision {
	return QuorumDecision{
		Allowed:        false,
		RequiredQuorum: reqQuorum,
		HealthyVoters:  healthy,
		TotalVoters:    total,
		LeaderNodeID:   leaderID,
		Reasons:        reasons,
		Err:            fmt.Errorf("%w: %s", repository.ErrPreconditionFailed, strings.Join(reasons, "; ")),
	}
}
