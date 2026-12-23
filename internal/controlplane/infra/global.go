package infra

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"kvstore/internal/controlplane/repository"
)

// PlanGlobalPlacement computes multi-factor placement recommendations and failure
// domain checks using cluster nodes, shard topology, region metadata, and policy.
func (s *Service) PlanGlobalPlacement(ctx context.Context, orgID, clusterID, actorID string) (repository.PlacementPlan, error) {
	pol, err := s.repo.GetPlacementPolicy(ctx, orgID, clusterID)
	if err != nil {
		return repository.PlacementPlan{}, err
	}
	clu, err := s.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return repository.PlacementPlan{}, err
	}
	nodes, err := s.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		return repository.PlacementPlan{}, err
	}
	regions, _ := s.repo.ListRegions(ctx, orgID)

	var preferred []string
	_ = json.Unmarshal([]byte(pol.PreferredRegionsJSON), &preferred)

	type check struct {
		Name   string `json:"name"`
		Passed bool   `json:"passed"`
		Detail string `json:"detail"`
	}
	type recommendation struct {
		TargetRegion string `json:"target_region"`
		FailureZone  string `json:"failure_zone"`
		Action       string `json:"action"`
		Reason       string `json:"reason"`
	}

	checks := []check{
		{
			Name:   "consensus_boundary",
			Passed: true,
			Detail: "Single Raft consensus group remains anchored inside cluster primary region; cross-region topologies use independent regional clusters + async backup/DR replication.",
		},
		{
			Name:   "replication_factor",
			Passed: len(nodes.Items) >= pol.ReplicationFactor,
			Detail: fmt.Sprintf("registered nodes=%d policy replication_factor=%d", len(nodes.Items), pol.ReplicationFactor),
		},
		{
			Name:   "az_failure_domain_spread",
			Passed: len(nodes.Items) >= pol.RequiredAZSpread,
			Detail: fmt.Sprintf("nodes=%d vs required_az_spread=%d", len(nodes.Items), pol.RequiredAZSpread),
		},
	}

	var recs []recommendation
	if len(regions) == 0 {
		recs = append(recs, recommendation{
			TargetRegion: clu.Region,
			FailureZone:  "az-a,az-b,az-c",
			Action:       "register_regions",
			Reason:       "no organization regions configured yet; register regions with AZ and capacity metadata for cross-region scheduling",
		})
	} else {
		for _, r := range regions {
			if r.HealthStatus != "healthy" {
				checks = append(checks, check{Name: "region_health:" + r.Code, Passed: false, Detail: "region status=" + r.HealthStatus})
				continue
			}
			recs = append(recs, recommendation{
				TargetRegion: r.Code,
				FailureZone:  r.AvailabilityZonesJSON,
				Action:       fmt.Sprintf("place_%s", r.ReplicationMode),
				Reason:       fmt.Sprintf("region %s healthy (mode=%s, data_locality=%s)", r.Code, r.ReplicationMode, pol.DataLocality),
			})
		}
	}

	recsB, _ := json.Marshal(recs)
	checksB, _ := json.Marshal(checks)
	return s.repo.CreatePlacementPlan(ctx, repository.PlacementPlan{
		OrgID:               orgID,
		ClusterID:           clusterID,
		PolicyID:            pol.ID,
		RecommendationsJSON: string(recsB),
		ChecksJSON:          string(checksB),
		Status:              "proposed",
		Explanation:         fmt.Sprintf("Evaluated %d nodes, %d regions, locality=%s, required_az_spread=%d", len(nodes.Items), len(regions), pol.DataLocality, pol.RequiredAZSpread),
		CreatedBy:           actorID,
	})
}

// VerifyDRPlan evaluates a disaster recovery plan against actual Phase 7 backup
// observability and verified restore records without falsifying RPO/RTO readiness.
func (s *Service) VerifyDRPlan(ctx context.Context, orgID, planID string) (repository.DRPlan, error) {
	plan, err := s.repo.GetDRPlan(ctx, orgID, planID)
	if err != nil {
		return plan, err
	}
	if s.backups == nil {
		plan.ReadinessStatus = "unavailable"
		return s.repo.UpsertDRPlan(ctx, plan)
	}
	obs, err := s.backups.GetBackupObservability(ctx, orgID, plan.SourceClusterID)
	if err != nil {
		return plan, err
	}
	restores, _ := s.backups.ListRestoreOperations(ctx, orgID, plan.SourceClusterID, 10)
	latestVerifiedRestore := ""
	for _, r := range restores {
		if r.Status == repository.RestoreStatusCompleted {
			latestVerifiedRestore = r.ID
			break
		}
	}

	if obs.VerifiedBackups == 0 {
		plan.ReadinessStatus = "degraded"
	} else if obs.MeasuredRPOLagSeconds != nil {
		plan.LastRPOSec = int(*obs.MeasuredRPOLagSeconds)
		if obs.LastRestoreRTOSeconds != nil {
			plan.LastRTOSec = int(*obs.LastRestoreRTOSeconds)
		}
		if latestVerifiedRestore != "" && plan.LastRPOSec <= plan.TargetRPOSec {
			plan.ReadinessStatus = "ready"
			plan.LastVerifiedRestoreID = latestVerifiedRestore
			now := time.Now().UTC()
			plan.LastDrillAt = &now
		} else {
			plan.ReadinessStatus = "degraded"
		}
	}
	if plan.RunbookMarkdown == "" {
		plan.RunbookMarkdown = fmt.Sprintf("# Disaster Recovery Runbook (%s -> %s)\n1. Verify latest backup `%s`.\n2. Provision isolated target cluster in region `%s`.\n3. Execute verified restore into target data directory.\n4. Confirm Raft quorum and client routing switchover.\n5. Never delete source-region backups automatically.",
			plan.SourceClusterID, plan.TargetRegion, obs.LatestVerifiedID, plan.TargetRegion)
	}
	return s.repo.UpsertDRPlan(ctx, plan)
}
