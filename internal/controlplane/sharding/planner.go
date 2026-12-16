// Package sharding implements Phase 8 multi-shard topology validation,
// capacity-aware deterministic shard placement planning, fenced live shard
// rebalancing, 2PC safety barriers, recovery, and observability.
package sharding

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/shard"
)

// PlacementRequest specifies constraints for placing replicas of a shard.
type PlacementRequest struct {
	ShardID                       string   `json:"shard_id"`
	ReplicationFactor             int      `json:"replication_factor"`
	MinCPUCores                   *float64 `json:"min_cpu_cores,omitempty"`
	MinMemMB                      *int64   `json:"min_mem_mb,omitempty"`
	MinDiskMB                     *int64   `json:"min_disk_mb,omitempty"`
	RequireFailureDomainDiversity bool     `json:"require_failure_domain_diversity"`
	MaxShardsPerNode              int      `json:"max_shards_per_node,omitempty"`
}

type NodeEvaluation struct {
	NodeID           string   `json:"node_id"`
	RaftNodeID       int64    `json:"raft_node_id"`
	NodeName         string   `json:"node_name"`
	HTTPAddr         string   `json:"http_addr,omitempty"`
	TCPAddr          string   `json:"tcp_addr"`
	FailureDomain    string   `json:"failure_domain"`
	Selected         bool     `json:"selected"`
	Score            float64  `json:"score"`
	TelemetryStatus  string   `json:"telemetry_status"` // measured | partial | unknown
	ExistingReplicas int      `json:"existing_replicas"`
	ReservedSlots    int      `json:"reserved_slots"`
	CPUCapacity      *float64 `json:"cpu_capacity,omitempty"`
	MemCapacityMB    *int64   `json:"mem_capacity_mb,omitempty"`
	DiskCapacityMB   *int64   `json:"disk_capacity_mb,omitempty"`
	Reason           string   `json:"reason"`
}

type PlacementPlan struct {
	ClusterID       string           `json:"cluster_id"`
	ShardID         string           `json:"shard_id"`
	Feasible        bool             `json:"feasible"`
	SelectedNodes   []NodeEvaluation `json:"selected_nodes"`
	AllEvaluations  []NodeEvaluation `json:"all_evaluations"`
	RejectionReason string           `json:"rejection_reason,omitempty"`
	PlannedAt       time.Time        `json:"planned_at"`
}

type ImbalanceShardMetric struct {
	ShardID         string           `json:"shard_id"`
	State           shard.ShardState `json:"state"`
	KeyRangeStart   string           `json:"key_range_start"`
	KeyRangeEnd     string           `json:"key_range_end"`
	ObservedKeys    *int64           `json:"observed_keys,omitempty"`
	ObservedBytes   *int64           `json:"observed_bytes,omitempty"`
	ReplicaCount    int              `json:"replica_count"`
	TelemetryStatus string           `json:"telemetry_status"`
}

type RebalanceRecommendation struct {
	SourceShardID string `json:"source_shard_id"`
	TargetShardID string `json:"target_shard_id"`
	Reason        string `json:"reason"`
}

type ImbalanceReport struct {
	ClusterID         string                    `json:"cluster_id"`
	TopologyVersion   uint64                    `json:"topology_version"`
	Strategy          shard.RoutingStrategy     `json:"strategy"`
	Balanced          bool                      `json:"balanced"`
	ImbalanceRatio    *float64                  `json:"imbalance_ratio,omitempty"`
	TelemetryComplete bool                      `json:"telemetry_complete"`
	Shards            []ImbalanceShardMetric    `json:"shards"`
	Recommendations   []RebalanceRecommendation `json:"recommendations,omitempty"`
	Explanation       string                    `json:"explanation"`
}

// Planner evaluates cluster nodes, placements, capacity reservations, and live
// Data Plane observations deterministically. Unknown telemetry is surfaced
// explicitly and never fabricated as zero.
type Planner struct {
	clusters repository.ClusterRepository
	sharding repository.ShardingRepository
	dp       interface {
		FetchNodeStatus(ctx context.Context, baseEndpoint string) (dataplane.NodeStatus, error)
	}
}

func NewPlanner(
	clusters repository.ClusterRepository,
	sharding repository.ShardingRepository,
	dp interface {
		FetchNodeStatus(ctx context.Context, baseEndpoint string) (dataplane.NodeStatus, error)
	},
) *Planner {
	return &Planner{clusters: clusters, sharding: sharding, dp: dp}
}

func (p *Planner) PlanPlacement(ctx context.Context, orgID, clusterID string, req PlacementRequest) (PlacementPlan, error) {
	if strings.TrimSpace(req.ShardID) == "" {
		req.ShardID = "shard-new"
	}
	if req.ReplicationFactor <= 0 {
		req.ReplicationFactor = 3
	}
	if req.MaxShardsPerNode <= 0 {
		req.MaxShardsPerNode = 16
	}

	clusterMeta, err := p.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return PlacementPlan{}, err
	}
	if clusterMeta.ArchivedAt != nil || clusterMeta.Status == "archived" {
		return PlacementPlan{}, fmt.Errorf("%w: cannot plan placement on archived cluster", repository.ErrPreconditionFailed)
	}

	nodesPage, err := p.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 500})
	if err != nil {
		return PlacementPlan{}, err
	}
	placements, err := p.sharding.ListShardPlacements(ctx, orgID, clusterID, "")
	if err != nil {
		return PlacementPlan{}, err
	}
	reservations, err := p.sharding.ListActiveReservations(ctx, orgID, clusterID)
	if err != nil {
		return PlacementPlan{}, err
	}

	replicasByNode := make(map[string]int)
	domainByNode := make(map[string]string)
	cpuByNode := make(map[string]*float64)
	memByNode := make(map[string]*int64)
	diskByNode := make(map[string]*int64)
	alreadyOnShard := make(map[string]bool)
	usedDomainsForShard := make(map[string]bool)

	for _, pl := range placements {
		if pl.NodeID != "" {
			replicasByNode[pl.NodeID]++
			if pl.FailureDomain != "" {
				domainByNode[pl.NodeID] = pl.FailureDomain
			}
			if pl.CPUCapacity != nil {
				cpuByNode[pl.NodeID] = pl.CPUCapacity
			}
			if pl.MemCapacityMB != nil {
				memByNode[pl.NodeID] = pl.MemCapacityMB
			}
			if pl.DiskCapacityMB != nil {
				diskByNode[pl.NodeID] = pl.DiskCapacityMB
			}
			if pl.ShardID == req.ShardID {
				alreadyOnShard[pl.NodeID] = true
				if pl.FailureDomain != "" {
					usedDomainsForShard[pl.FailureDomain] = true
				}
			}
		}
	}

	reservedByNode := make(map[string]int)
	for _, r := range reservations {
		if r.TargetNodeID != "" {
			reservedByNode[r.TargetNodeID] += r.ReservedShards
		}
	}

	// Deterministic node ordering prior to evaluation.
	nodes := append([]repository.ClusterNode(nil), nodesPage.Items...)
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].RaftNodeID != nodes[j].RaftNodeID {
			return nodes[i].RaftNodeID < nodes[j].RaftNodeID
		}
		return nodes[i].ID < nodes[j].ID
	})

	evals := make([]NodeEvaluation, 0, len(nodes))
	eligible := make([]NodeEvaluation, 0, len(nodes))

	for _, n := range nodes {
		dom := domainByNode[n.ID]
		if dom == "" {
			dom = "default"
		}
		cpu := cpuByNode[n.ID]
		mem := memByNode[n.ID]
		disk := diskByNode[n.ID]
		telStatus := "unknown"
		if cpu != nil && mem != nil && disk != nil {
			telStatus = "measured"
		} else if cpu != nil || mem != nil || disk != nil {
			telStatus = "partial"
		}

		ev := NodeEvaluation{
			NodeID:           n.ID,
			RaftNodeID:       n.RaftNodeID,
			NodeName:         n.Name,
			HTTPAddr:         n.HTTPAddr,
			TCPAddr:          n.TCPAddr,
			FailureDomain:    dom,
			TelemetryStatus:  telStatus,
			ExistingReplicas: replicasByNode[n.ID],
			ReservedSlots:    reservedByNode[n.ID],
			CPUCapacity:      cpu,
			MemCapacityMB:    mem,
			DiskCapacityMB:   disk,
		}

		if n.Status == "removed" || n.Status == "unreachable" || n.Status == "degraded" {
			ev.Reason = fmt.Sprintf("rejected: node metadata status is %q", n.Status)
			evals = append(evals, ev)
			continue
		}
		if alreadyOnShard[n.ID] {
			ev.Reason = "rejected: node already hosts a replica of target shard"
			evals = append(evals, ev)
			continue
		}
		totalLoad := ev.ExistingReplicas + ev.ReservedSlots
		if totalLoad >= req.MaxShardsPerNode {
			ev.Reason = fmt.Sprintf("rejected: node load+reserved (%d) >= max_shards_per_node (%d)", totalLoad, req.MaxShardsPerNode)
			evals = append(evals, ev)
			continue
		}
		if req.MinCPUCores != nil {
			if cpu == nil || *cpu < *req.MinCPUCores {
				ev.Reason = "rejected: CPU capacity unknown or below minimum threshold"
				evals = append(evals, ev)
				continue
			}
		}
		if req.MinMemMB != nil {
			if mem == nil || *mem < *req.MinMemMB {
				ev.Reason = "rejected: memory capacity unknown or below minimum threshold"
				evals = append(evals, ev)
				continue
			}
		}
		if req.MinDiskMB != nil {
			if disk == nil || *disk < *req.MinDiskMB {
				ev.Reason = "rejected: disk capacity unknown or below minimum threshold"
				evals = append(evals, ev)
				continue
			}
		}

		// Live Data Plane reachability probe when HTTP endpoint exists.
		if p.dp != nil && strings.TrimSpace(n.HTTPAddr) != "" {
			if _, lErr := p.dp.FetchNodeStatus(ctx, n.HTTPAddr); lErr != nil {
				ev.Reason = fmt.Sprintf("rejected: live Data Plane probe failed (%v)", lErr)
				evals = append(evals, ev)
				continue
			}
		}

		score := 100.0 - float64(totalLoad)*10.0
		if telStatus == "measured" {
			score += 5.0
		}
		if usedDomainsForShard[dom] {
			score -= 25.0
		}
		ev.Score = score
		ev.Reason = fmt.Sprintf("eligible (replicas=%d, reserved=%d, domain=%s, telemetry=%s)", ev.ExistingReplicas, ev.ReservedSlots, dom, telStatus)
		eligible = append(eligible, ev)
		evals = append(evals, ev)
	}

	sort.Slice(eligible, func(i, j int) bool {
		if eligible[i].Score != eligible[j].Score {
			return eligible[i].Score > eligible[j].Score
		}
		if eligible[i].FailureDomain != eligible[j].FailureDomain {
			return eligible[i].FailureDomain < eligible[j].FailureDomain
		}
		return eligible[i].RaftNodeID < eligible[j].RaftNodeID
	})

	selected := make([]NodeEvaluation, 0, req.ReplicationFactor)
	chosenDomains := make(map[string]bool)
	for _, dom := range keysSorted(usedDomainsForShard) {
		chosenDomains[dom] = true
	}

	// Pass 1: maximize distinct failure domains first.
	for i := range eligible {
		if len(selected) >= req.ReplicationFactor {
			break
		}
		if !chosenDomains[eligible[i].FailureDomain] {
			eligible[i].Selected = true
			selected = append(selected, eligible[i])
			chosenDomains[eligible[i].FailureDomain] = true
		}
	}
	// Pass 2: fill remaining replica slots unless failure-domain diversity strictly forbids it.
	if !req.RequireFailureDomainDiversity {
		selectedIDs := make(map[string]bool, len(selected))
		for _, s := range selected {
			selectedIDs[s.NodeID] = true
		}
		for i := range eligible {
			if len(selected) >= req.ReplicationFactor {
				break
			}
			if !selectedIDs[eligible[i].NodeID] {
				eligible[i].Selected = true
				selected = append(selected, eligible[i])
				selectedIDs[eligible[i].NodeID] = true
			}
		}
	}

	// Sync Selected flag back into AllEvaluations for operator diagnostics.
	selMap := make(map[string]bool, len(selected))
	for _, s := range selected {
		selMap[s.NodeID] = true
	}
	for i := range evals {
		if selMap[evals[i].NodeID] {
			evals[i].Selected = true
			evals[i].Reason = "selected: " + evals[i].Reason
		}
	}

	feasible := len(selected) >= req.ReplicationFactor
	var rej string
	if !feasible {
		rej = fmt.Sprintf("only %d eligible node(s) matched constraints for replication_factor=%d", len(selected), req.ReplicationFactor)
	}

	return PlacementPlan{
		ClusterID:       clusterID,
		ShardID:         req.ShardID,
		Feasible:        feasible,
		SelectedNodes:   selected,
		AllEvaluations:  evals,
		RejectionReason: rej,
		PlannedAt:       time.Now().UTC(),
	}, nil
}

func keysSorted(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// AnalyzeImbalance inspects shard key counts, replica counts, and active state
// to produce deterministic rebalance recommendations without inventing zero metrics.
func (p *Planner) AnalyzeImbalance(ctx context.Context, orgID, clusterID string) (ImbalanceReport, error) {
	topo, err := p.sharding.GetCurrentTopology(ctx, orgID, clusterID)
	if err != nil {
		topo = shard.TopologySnapshot{ClusterID: clusterID, Version: 0, Strategy: shard.StrategyHRW}
	}
	shards, err := p.sharding.ListShards(ctx, orgID, clusterID)
	if err != nil {
		return ImbalanceReport{}, err
	}
	placements, err := p.sharding.ListShardPlacements(ctx, orgID, clusterID, "")
	if err != nil {
		return ImbalanceReport{}, err
	}
	plCount := make(map[string]int)
	for _, pl := range placements {
		plCount[pl.ShardID]++
	}

	rep := ImbalanceReport{
		ClusterID:         clusterID,
		TopologyVersion:   topo.Version,
		Strategy:          topo.Strategy,
		Balanced:          true,
		TelemetryComplete: len(shards) > 0,
	}

	var minKeys, maxKeys int64 = -1, -1
	var minShard, maxShard string
	for _, s := range shards {
		tel := "unknown"
		if s.ObservedKeys != nil {
			tel = "measured"
			v := *s.ObservedKeys
			if minKeys < 0 || v < minKeys {
				minKeys = v
				minShard = s.ShardID
			}
			if v > maxKeys {
				maxKeys = v
				maxShard = s.ShardID
			}
		} else {
			rep.TelemetryComplete = false
		}
		rep.Shards = append(rep.Shards, ImbalanceShardMetric{
			ShardID:         s.ShardID,
			State:           s.State,
			KeyRangeStart:   s.KeyRangeStart,
			KeyRangeEnd:     s.KeyRangeEnd,
			ObservedKeys:    s.ObservedKeys,
			ObservedBytes:   s.ObservedBytes,
			ReplicaCount:    plCount[s.ShardID],
			TelemetryStatus: tel,
		})
	}

	if len(shards) == 0 {
		rep.Explanation = "No shards registered for this cluster yet."
		return rep, nil
	}
	if !rep.TelemetryComplete {
		rep.Explanation = "Live key/byte telemetry missing on one or more shards; ratio not fabricated."
		return rep, nil
	}
	if minKeys >= 0 && maxKeys > 0 {
		ratio := float64(maxKeys) / float64(max(minKeys, 1))
		rep.ImbalanceRatio = &ratio
		if ratio > 1.5 && maxShard != "" && minShard != "" && maxShard != minShard {
			rep.Balanced = false
			rep.Recommendations = append(rep.Recommendations, RebalanceRecommendation{
				SourceShardID: maxShard,
				TargetShardID: minShard,
				Reason:        fmt.Sprintf("observed key imbalance %.2fx (%s=%d keys vs %s=%d keys)", ratio, maxShard, maxKeys, minShard, minKeys),
			})
			rep.Explanation = fmt.Sprintf("Imbalance detected (%.2fx): %s holds %d keys while %s holds %d.", ratio, maxShard, maxKeys, minShard, minKeys)
			return rep, nil
		}
	}
	rep.Explanation = "Measured shard distribution is balanced within threshold (<= 1.5x)."
	return rep, nil
}
