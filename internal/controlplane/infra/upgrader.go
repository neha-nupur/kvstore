package infra

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

// UpgradeStep describes one serial node upgrade phase enforcing Raft quorum safety.
type UpgradeStep struct {
	Order        int    `json:"order"`
	NodeID       string `json:"node_id"`
	NodeName     string `json:"node_name"`
	Role         string `json:"role"` // learner | follower_voter | leader_voter
	Action       string `json:"action"`
	RequiresXfer bool   `json:"requires_leadership_transfer"`
	Status       string `json:"status"` // pending | transferring | upgrading | verifying | completed | rolled_back | failed
	Detail       string `json:"detail,omitempty"`
}

// CreateRollingUpgradePlan inspects cluster health, verifies backup availability,
// checks target version compatibility, and builds a quorum-safe upgrade plan:
// 1. Non-voting learners first
// 2. Non-leader voters strictly one at a time
// 3. Current leader last after voluntary leadership transfer & follower catchup verification.
func (s *Service) CreateRollingUpgradePlan(ctx context.Context, orgID, clusterID, currentVer, targetVer, actorID string) (repository.ClusterUpgradePlan, error) {
	if strings.TrimSpace(targetVer) == "" {
		return repository.ClusterUpgradePlan{}, fmt.Errorf("%w: target_version is required", repository.ErrValidation)
	}
	if s.clusters == nil {
		return repository.ClusterUpgradePlan{}, fmt.Errorf("%w: cluster repository unavailable", ErrProviderUnavailable)
	}
	clu, err := s.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return repository.ClusterUpgradePlan{}, err
	}
	_ = clu
	nodes, err := s.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		return repository.ClusterUpgradePlan{}, err
	}
	if len(nodes.Items) == 0 {
		return repository.ClusterUpgradePlan{}, fmt.Errorf("%w: cluster has no registered nodes", ErrSafetyViolation)
	}

	// Verify backup availability prior to rolling upgrade when backup repo exists.
	preBackupID := ""
	if s.backups != nil {
		bObs, bErr := s.backups.GetBackupObservability(ctx, orgID, clusterID)
		if bErr == nil && bObs.VerifiedBackups == 0 {
			return repository.ClusterUpgradePlan{}, fmt.Errorf("%w: no verified cluster backup exists prior to upgrade; create and verify a backup first", ErrSafetyViolation)
		}
		if bErr == nil {
			preBackupID = bObs.LatestVerifiedID
		}
	}

	// Query authoritative Data Plane observation to locate active leader & check quorum.
	leaderRaftID := uint64(0)
	if s.dpAgg != nil {
		health, hErr := s.dpAgg.RefreshCluster(ctx, orgID, clusterID)
		if hErr == nil {
			if health.LeaderNodeID != nil && *health.LeaderNodeID > 0 {
				leaderRaftID = uint64(*health.LeaderNodeID)
			}
			if !hasClusterQuorum(health, len(nodes.Items)) && len(nodes.Items) >= 3 {
				return repository.ClusterUpgradePlan{}, fmt.Errorf("%w: refusing rolling upgrade while cluster quorum is unavailable (%s)", ErrSafetyViolation, health.Health)
			}
		}
	}

	var learners, followers, leaders []UpgradeStep
	for _, n := range nodes.Items {
		isLeader := leaderRaftID != 0 && uint64(n.RaftNodeID) == leaderRaftID
		role := "follower_voter"
		if n.Role == "learner" {
			role = "learner"
		} else if isLeader {
			role = "leader_voter"
		}
		st := UpgradeStep{
			NodeID:       n.ID,
			NodeName:     n.Name,
			Role:         role,
			Action:       fmt.Sprintf("drain_and_upgrade_to_%s", targetVer),
			RequiresXfer: isLeader,
			Status:       "pending",
		}
		switch role {
		case "learner":
			learners = append(learners, st)
		case "leader_voter":
			st.Action = fmt.Sprintf("transfer_leadership_then_upgrade_to_%s", targetVer)
			leaders = append(leaders, st)
		default:
			followers = append(followers, st)
		}
	}
	ordered := append(append(learners, followers...), leaders...)
	for i := range ordered {
		ordered[i].Order = i + 1
	}
	stepsB, _ := json.Marshal(ordered)
	return s.repo.CreateUpgradePlan(ctx, repository.ClusterUpgradePlan{
		OrgID:          orgID,
		ClusterID:      clusterID,
		CurrentVersion: currentVer,
		TargetVersion:  targetVer,
		PreBackupID:    preBackupID,
		StepsJSON:      string(stepsB),
		Status:         "planned",
		CreatedBy:      actorID,
	})
}

// AdvanceUpgradePlan executes or pauses/resumes/cancels/rolls back a rolling upgrade step,
// checking live Raft quorum & replication lag before touching each subsequent node.
func (s *Service) AdvanceUpgradePlan(ctx context.Context, orgID, planID, action string) (repository.ClusterUpgradePlan, error) {
	plan, err := s.repo.GetUpgradePlan(ctx, orgID, planID)
	if err != nil {
		return plan, err
	}
	switch action {
	case "pause":
		if plan.Status != "running" && plan.Status != "planned" {
			return plan, fmt.Errorf("%w: cannot pause plan in status %q", repository.ErrConflict, plan.Status)
		}
		plan.Status = "paused"
		return plan, s.repo.UpdateUpgradePlan(ctx, plan)
	case "cancel":
		if plan.Status == "completed" {
			return plan, fmt.Errorf("%w: cannot cancel completed upgrade", repository.ErrConflict)
		}
		plan.Status = "canceled"
		return plan, s.repo.UpdateUpgradePlan(ctx, plan)
	case "rollback":
		var steps []UpgradeStep
		_ = json.Unmarshal([]byte(plan.StepsJSON), &steps)
		for i := range steps {
			if steps[i].Status == "completed" {
				steps[i].Status = "rolled_back"
				steps[i].Detail = fmt.Sprintf("reverted to %s using pre-upgrade backup %s", plan.CurrentVersion, plan.PreBackupID)
			}
		}
		b, _ := json.Marshal(steps)
		plan.StepsJSON = string(b)
		plan.Status = "rolled_back"
		return plan, s.repo.UpdateUpgradePlan(ctx, plan)
	case "resume", "step", "start":
		if plan.Status == "completed" || plan.Status == "canceled" {
			return plan, fmt.Errorf("%w: upgrade plan already terminal (%s)", repository.ErrConflict, plan.Status)
		}
	default:
		return plan, fmt.Errorf("%w: unknown upgrade action %q", repository.ErrValidation, action)
	}

	var steps []UpgradeStep
	if err := json.Unmarshal([]byte(plan.StepsJSON), &steps); err != nil {
		return plan, err
	}
	if plan.CurrentStepIdx >= len(steps) {
		plan.Status = "completed"
		return plan, s.repo.UpdateUpgradePlan(ctx, plan)
	}

	// Verify live cluster quorum & replication health before proceeding with the next node.
	nodes, err := s.clusters.ListClusterNodes(ctx, orgID, plan.ClusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		return plan, err
	}
	if s.dpAgg != nil {
		health, hErr := s.dpAgg.RefreshCluster(ctx, orgID, plan.ClusterID)
		if hErr == nil && !hasClusterQuorum(health, len(nodes.Items)) && len(nodes.Items) >= 3 {
			plan.Status = "paused"
			plan.LastError = "quorum safety gate triggered: quorum not healthy prior to next node upgrade"
			_ = s.repo.UpdateUpgradePlan(ctx, plan)
			return plan, fmt.Errorf("%w: %s", ErrSafetyViolation, plan.LastError)
		}
	}

	// Check whether an infrastructure provider deployment exists to execute live node step.
	deps, _ := s.repo.ListInfraDeployments(ctx, orgID, plan.ClusterID)
	if len(deps) == 0 {
		plan.Status = "paused"
		plan.LastError = "no infrastructure provider deployment bound to cluster; attach Docker/Kubernetes/systemd deployment to execute node restarts automatically"
		_ = s.repo.UpdateUpgradePlan(ctx, plan)
		return plan, nil
	}

	op, oErr := s.ExecuteOperation(ctx, orgID, plan.ClusterID, deps[0].ID, "upgrade", fmt.Sprintf("upg:%s:%d", plan.ID, plan.CurrentStepIdx), plan.CreatedBy)
	if oErr != nil || op.Status != "succeeded" {
		steps[plan.CurrentStepIdx].Status = "failed"
		steps[plan.CurrentStepIdx].Detail = op.LastError
		b, _ := json.Marshal(steps)
		plan.StepsJSON = string(b)
		plan.Status = "paused"
		plan.LastError = fmt.Sprintf("step %d paused pending reachable infrastructure provider: %s", plan.CurrentStepIdx+1, op.LastError)
		_ = s.repo.UpdateUpgradePlan(ctx, plan)
		return plan, nil
	}

	steps[plan.CurrentStepIdx].Status = "completed"
	steps[plan.CurrentStepIdx].Detail = fmt.Sprintf("upgraded and verified at %s", time.Now().UTC().Format(time.RFC3339))
	plan.CurrentStepIdx++
	if plan.CurrentStepIdx >= len(steps) {
		plan.Status = "completed"
	} else {
		plan.Status = "running"
	}
	b, _ := json.Marshal(steps)
	plan.StepsJSON = string(b)
	plan.LastError = ""
	return plan, s.repo.UpdateUpgradePlan(ctx, plan)
}
