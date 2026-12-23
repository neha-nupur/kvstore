package infra

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"kvstore/internal/controlplane/repository"
)

// EvaluateAutoscaling integrates cluster health, replication lag, and Phase 11
// OLS forecasts against policy bounds, cooldowns, and Raft quorum invariants.
// It NEVER scales down voters solely on CPU utilization and distinguishes manual
// recommendation mode from automated_guarded execution.
func (s *Service) EvaluateAutoscaling(ctx context.Context, orgID, clusterID, component, actorID string) (repository.AutoscalingEvent, error) {
	if component == "" {
		component = "dataplane_node"
	}
	pol, err := s.repo.GetAutoscalingPolicy(ctx, orgID, clusterID, component)
	if err != nil {
		return repository.AutoscalingEvent{}, err
	}
	if !pol.Enabled {
		return repository.AutoscalingEvent{}, fmt.Errorf("%w: autoscaling policy disabled", repository.ErrConflict)
	}
	if pol.LastScaledAt != nil && time.Since(*pol.LastScaledAt) < time.Duration(pol.CooldownSec)*time.Second {
		return s.repo.CreateAutoscalingEvent(ctx, repository.AutoscalingEvent{
			OrgID: orgID, ClusterID: clusterID, PolicyID: pol.ID,
			Action: "recommend_only", Status: "blocked", Confidence: 0.9,
			Reason: fmt.Sprintf("cooldown active (%ds remaining)", int(time.Duration(pol.CooldownSec)*time.Second-time.Since(*pol.LastScaledAt))/int(time.Second)),
			CreatedBy: actorID,
		})
	}

	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return repository.AutoscalingEvent{}, err
	}
	nodes, err := s.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		return repository.AutoscalingEvent{}, err
	}
	nodeCount := len(nodes.Items)

	type evItem struct {
		Signal string  `json:"signal"`
		Value  float64 `json:"value"`
		Detail string  `json:"detail"`
	}
	var evidence []evItem
	highPressure := false
	lowPressure := true
	quorumOK := true
	maxLag := int64(0)

	if s.dpAgg != nil {
		health, hErr := s.dpAgg.RefreshCluster(ctx, orgID, clusterID)
		if hErr == nil {
			quorumOK = hasClusterQuorum(health, nodeCount)
			if health.MaxLogLag != nil {
				maxLag = int64(*health.MaxLogLag)
			}
			for _, n := range health.Nodes {
				if n.LogLag != nil && int64(*n.LogLag) > maxLag {
					maxLag = int64(*n.LogLag)
				}
			}
			evidence = append(evidence, evItem{Signal: "observed_nodes", Value: float64(len(health.Nodes)), Detail: string(health.Health)})
			evidence = append(evidence, evItem{Signal: "max_replication_lag", Value: float64(maxLag), Detail: fmt.Sprintf("threshold=%d", pol.LagHighEntries)})
			if maxLag > pol.LagHighEntries && pol.LagHighEntries > 0 {
				lowPressure = false
			}
		}
	}

	// Consult Phase 11 OLS capacity/latency forecasts for predictive pressure signals.
	confidence := 0.35
	if s.forecasts != nil {
		fcs, _ := s.forecasts.ListForecasts(ctx, orgID, clusterID, 24)
		for _, f := range fcs {
			if f.InsufficientData {
				continue
			}
			evidence = append(evidence, evItem{Signal: "forecast:" + f.TargetMetric, Value: f.ProjectedVal, Detail: fmt.Sprintf("r2=%.2f", f.RSquared)})
			if f.RSquared >= 0.4 {
				confidence = maxFloat(confidence, 0.75)
			}
			if stringsContainsAny(f.TargetMetric, "latency") && f.ProjectedVal > pol.LatencyHighMS {
				highPressure = true
				lowPressure = false
			}
			if stringsContainsAny(f.TargetMetric, "wal", "storage", "bytes") && f.ProjectedVal > pol.StorageHighPct {
				highPressure = true
				lowPressure = false
			}
		}
	}

	action := "recommend_only"
	status := "recommended"
	reason := "cluster operating within autoscaling policy thresholds"

	if len(evidence) == 0 || confidence < 0.4 {
		action = "unavailable"
		reason = "insufficient live telemetry or forecast evidence (confidence below threshold); no automated scaling action taken"
	} else if !quorumOK {
		status = "blocked"
		action = "recommend_only"
		reason = "quorum safety gate blocked scaling while cluster quorum is unhealthy"
	} else if highPressure && nodeCount < pol.MaxNodes {
		action = "scale_out_learner"
		if component == "gateway" {
			action = "scale_gateway"
		}
		reason = fmt.Sprintf("predicted latency/capacity threshold exceeded (%d/%d max nodes); safe scale-out via learner->promote", nodeCount, pol.MaxNodes)
	} else if lowPressure && nodeCount > pol.MinNodes && maxLag == 0 && len(evidence) >= 2 {
		// Raft safety: only recommend voter drain when lag=0 and nodeCount > minNodes and multiple signals confirm low load.
		action = "scale_in_drain"
		reason = fmt.Sprintf("sustained low load with zero replication lag above min_nodes (%d > %d); requires safe drain before voter removal", nodeCount, pol.MinNodes)
	}

	evB, _ := json.Marshal(evidence)
	return s.repo.CreateAutoscalingEvent(ctx, repository.AutoscalingEvent{
		OrgID: orgID, ClusterID: clusterID, PolicyID: pol.ID,
		Action: action, EvidenceJSON: string(evB), Confidence: confidence,
		Status: status, Reason: reason, CreatedBy: actorID,
	})
}

func stringsContainsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if len(sub) > 0 && containsFold(s, sub) {
			return true
		}
	}
	return false
}

func containsFold(s, sub string) bool {
	if len(sub) > len(s) {
		return false
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		match := true
		for j := 0; j < len(sub); j++ {
			c1, c2 := s[i+j], sub[j]
			if c1 >= 'A' && c1 <= 'Z' {
				c1 += 32
			}
			if c2 >= 'A' && c2 <= 'Z' {
				c2 += 32
			}
			if c1 != c2 {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
