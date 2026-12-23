package api

import (
	"fmt"
	"net/http"
	"strings"

	"kvstore/internal/controlplane/infra"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerInfraRoutes() {
	// Providers
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/infra/providers", s.requireOrgPerm(rbac.PermInfraRead, s.handleListInfraProviders))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/infra/providers", s.requireOrgPerm(rbac.PermInfraProvision, s.handleCreateInfraProvider))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/infra/providers/{providerId}/check", s.requireOrgPerm(rbac.PermInfraRead, s.handleCheckInfraProvider))
	s.mux.HandleFunc("DELETE /api/v2/orgs/{orgId}/infra/providers/{providerId}", s.requireOrgPerm(rbac.PermInfraProvision, s.handleDeleteInfraProvider))

	// Deployments & Provisioning Operations
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/infra/deployments", s.requireOrgPerm(rbac.PermInfraRead, s.handleListInfraDeployments))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/infra/deployments", s.requireOrgPerm(rbac.PermInfraProvision, s.handleCreateInfraDeployment))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/infra/operations", s.requireOrgPerm(rbac.PermInfraRead, s.handleListInfraOperations))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/infra/deployments/{deploymentId}/operations", s.requireOrgPerm(rbac.PermInfraProvision, s.handleExecuteInfraOperation))

	// Rolling Upgrades
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/clusters/{clusterId}/upgrades", s.requireOrgPerm(rbac.PermInfraRead, s.handleListUpgradePlans))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/clusters/{clusterId}/upgrades", s.requireOrgPerm(rbac.PermInfraUpgrade, s.handleCreateUpgradePlan))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/upgrades/{planId}/action", s.requireOrgPerm(rbac.PermInfraUpgrade, s.handleAdvanceUpgradePlan))

	// Autoscaling
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/clusters/{clusterId}/autoscaling", s.requireOrgPerm(rbac.PermInfraRead, s.handleGetAutoscalingState))
	s.mux.HandleFunc("PUT /api/v2/orgs/{orgId}/clusters/{clusterId}/autoscaling/policy", s.requireOrgPerm(rbac.PermInfraScale, s.handleUpsertAutoscalingPolicy))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/clusters/{clusterId}/autoscaling/evaluate", s.requireOrgPerm(rbac.PermInfraScale, s.handleEvaluateAutoscaling))

	// Multi-Region & Global Placement
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/infra/regions", s.requireOrgPerm(rbac.PermInfraRead, s.handleListRegions))
	s.mux.HandleFunc("PUT /api/v2/orgs/{orgId}/infra/regions", s.requireOrgPerm(rbac.PermInfraPlacement, s.handleUpsertRegion))
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/clusters/{clusterId}/placement", s.requireOrgPerm(rbac.PermInfraRead, s.handleGetPlacementState))
	s.mux.HandleFunc("PUT /api/v2/orgs/{orgId}/clusters/{clusterId}/placement/policy", s.requireOrgPerm(rbac.PermInfraPlacement, s.handleUpsertPlacementPolicy))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/clusters/{clusterId}/placement/plan", s.requireOrgPerm(rbac.PermInfraPlacement, s.handleCreatePlacementPlan))

	// Disaster Recovery
	s.mux.HandleFunc("GET /api/v2/orgs/{orgId}/infra/dr-plans", s.requireOrgPerm(rbac.PermInfraRead, s.handleListDRPlans))
	s.mux.HandleFunc("PUT /api/v2/orgs/{orgId}/infra/dr-plans", s.requireOrgPerm(rbac.PermInfraDR, s.handleUpsertDRPlan))
	s.mux.HandleFunc("POST /api/v2/orgs/{orgId}/infra/dr-plans/{planId}/verify", s.requireOrgPerm(rbac.PermInfraDR, s.handleVerifyDRPlan))
}

func (s *Server) requireInfra(w http.ResponseWriter, r *http.Request) bool {
	if s.infraSvc == nil || s.infraRepo == nil {
		writeError(w, r, http.StatusServiceUnavailable, "infra_unavailable", "infrastructure service not configured")
		return false
	}
	return true
}

func (s *Server) handleListInfraProviders(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	items, err := s.infraRepo.ListInfraProviders(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.InfraProvider{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleCreateInfraProvider(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		Name        string `json:"name"`
		Kind        string `json:"kind"`
		Endpoint    string `json:"endpoint"`
		Namespace   string `json:"namespace"`
		ConfigJSON  string `json:"config_json"`
		Credentials string `json:"credentials"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	credEnc := ""
	if in.Credentials != "" && s.kmsSvc != nil {
		credEnc, _ = s.kmsSvc.SealOrgSecret(r.Context(), orgID, in.Credentials, "infra:"+in.Name)
	}
	created, err := s.infraRepo.CreateInfraProvider(r.Context(), repository.InfraProvider{
		OrgID: orgID, Name: in.Name, Kind: in.Kind, Endpoint: in.Endpoint, Namespace: in.Namespace,
		ConfigJSON: in.ConfigJSON, CredentialsEnc: credEnc, CreatedBy: scope.ActorUserID,
	})
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.provider_created", "infra_provider", created.ID, "success", `{"kind":"`+created.Kind+`"}`)
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleCheckInfraProvider(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	p, err := s.infraSvc.CheckProvider(r.Context(), r.PathValue("orgId"), r.PathValue("providerId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleDeleteInfraProvider(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	pid := r.PathValue("providerId")
	if r.URL.Query().Get("confirm") != "true" {
		writeError(w, r, http.StatusBadRequest, "confirmation_required", "pass ?confirm=true to delete an infrastructure provider")
		return
	}
	if err := s.infraRepo.DeleteInfraProvider(r.Context(), orgID, pid); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.provider_deleted", "infra_provider", pid, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

func (s *Server) handleListInfraDeployments(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	items, err := s.infraRepo.ListInfraDeployments(r.Context(), r.PathValue("orgId"), r.URL.Query().Get("cluster_id"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.InfraDeployment{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleCreateInfraDeployment(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	var in struct {
		ClusterID       string `json:"cluster_id"`
		ProviderID      string `json:"provider_id"`
		TargetVersion   string `json:"target_version"`
		DesiredNodes    int    `json:"desired_nodes"`
		DesiredReplicas int    `json:"desired_replicas"`
		SpecJSON        string `json:"spec_json"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	prov, err := s.infraRepo.GetInfraProvider(r.Context(), orgID, in.ProviderID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	dep, err := s.infraRepo.CreateInfraDeployment(r.Context(), repository.InfraDeployment{
		OrgID: orgID, ClusterID: in.ClusterID, ProviderID: in.ProviderID, ProviderKind: prov.Kind,
		TargetVersion: in.TargetVersion, DesiredNodes: in.DesiredNodes, DesiredReplicas: in.DesiredReplicas,
		SpecJSON: in.SpecJSON, CreatedBy: scope.ActorUserID,
	})
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.deployment_created", "infra_deployment", dep.ID, "success", "{}")
	writeJSON(w, http.StatusCreated, dep)
}

func (s *Server) handleListInfraOperations(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	items, err := s.infraRepo.ListInfraOperations(r.Context(), r.PathValue("orgId"), r.URL.Query().Get("cluster_id"), 50)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.InfraOperation{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleExecuteInfraOperation(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	did := r.PathValue("deploymentId")
	var in struct {
		OperationType  string `json:"operation_type"`
		IdempotencyKey string `json:"idempotency_key"`
		Confirm        bool   `json:"confirm"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if (in.OperationType == "stop" || in.OperationType == "decommission" || in.OperationType == "rollback") && !in.Confirm {
		writeError(w, r, http.StatusBadRequest, "confirmation_required", fmt.Sprintf("operation %q is disruptive and requires confirm=true", in.OperationType))
		return
	}
	dep, err := s.infraRepo.GetInfraDeployment(r.Context(), orgID, did)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	op, err := s.infraSvc.ExecuteOperation(r.Context(), orgID, dep.ClusterID, did, in.OperationType, in.IdempotencyKey, scope.ActorUserID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.operation_"+in.OperationType, "infra_operation", op.ID, op.Status, "{}")
	writeJSON(w, http.StatusOK, op)
}

func (s *Server) handleListUpgradePlans(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	items, err := s.infraRepo.ListUpgradePlans(r.Context(), r.PathValue("orgId"), r.PathValue("clusterId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.ClusterUpgradePlan{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleCreateUpgradePlan(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	cid := r.PathValue("clusterId")
	var in struct {
		CurrentVersion string `json:"current_version"`
		TargetVersion  string `json:"target_version"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	plan, err := s.infraSvc.CreateRollingUpgradePlan(r.Context(), orgID, cid, in.CurrentVersion, in.TargetVersion, scope.ActorUserID)
	if err != nil {
		if strings.Contains(err.Error(), infra.ErrSafetyViolation.Error()) {
			writeError(w, r, http.StatusConflict, "safety_gate_blocked", err.Error())
			return
		}
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.upgrade_planned", "upgrade_plan", plan.ID, "success", `{"target":"`+in.TargetVersion+`"}`) {
		return
	}
	writeJSON(w, http.StatusCreated, plan)
}

func (s *Server) handleAdvanceUpgradePlan(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	pid := r.PathValue("planId")
	var in struct {
		Action  string `json:"action"`
		Confirm bool   `json:"confirm"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if (in.Action == "rollback" || in.Action == "cancel") && !in.Confirm {
		writeError(w, r, http.StatusBadRequest, "confirmation_required", "rollback/cancel requires confirm=true")
		return
	}
	plan, err := s.infraSvc.AdvanceUpgradePlan(r.Context(), orgID, pid, in.Action)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.upgrade_"+in.Action, "upgrade_plan", pid, plan.Status, "{}")
	writeJSON(w, http.StatusOK, plan)
}

func (s *Server) handleGetAutoscalingState(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	orgID := r.PathValue("orgId")
	cid := r.PathValue("clusterId")
	pols, err := s.infraRepo.ListAutoscalingPolicies(r.Context(), orgID, cid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	evs, err := s.infraRepo.ListAutoscalingEvents(r.Context(), orgID, cid, 30)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if pols == nil {
		pols = []repository.AutoscalingPolicy{}
	}
	if evs == nil {
		evs = []repository.AutoscalingEvent{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"policies": pols, "events": evs})
}

func (s *Server) handleUpsertAutoscalingPolicy(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	cid := r.PathValue("clusterId")
	var in repository.AutoscalingPolicy
	if !decodeJSONBody(w, r, &in) {
		return
	}
	in.OrgID = orgID
	in.ClusterID = cid
	in.UpdatedBy = scope.ActorUserID
	saved, err := s.infraRepo.UpsertAutoscalingPolicy(r.Context(), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.autoscaling_policy_updated", "cluster", cid, "success", "{}")
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleEvaluateAutoscaling(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in struct {
		Component string `json:"component"`
	}
	_ = decodeJSONBody(w, r, &in)
	ev, err := s.infraSvc.EvaluateAutoscaling(r.Context(), r.PathValue("orgId"), r.PathValue("clusterId"), in.Component, scope.ActorUserID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func (s *Server) handleListRegions(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	items, err := s.infraRepo.ListRegions(r.Context(), r.PathValue("orgId"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.Region{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleUpsertRegion(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	orgID := r.PathValue("orgId")
	var in repository.Region
	if !decodeJSONBody(w, r, &in) {
		return
	}
	in.OrgID = orgID
	saved, err := s.infraRepo.UpsertRegion(r.Context(), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleGetPlacementState(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	orgID := r.PathValue("orgId")
	cid := r.PathValue("clusterId")
	pol, err := s.infraRepo.GetPlacementPolicy(r.Context(), orgID, cid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	plans, err := s.infraRepo.ListPlacementPlans(r.Context(), orgID, cid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if plans == nil {
		plans = []repository.PlacementPlan{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"policy": pol, "plans": plans})
}

func (s *Server) handleUpsertPlacementPolicy(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in repository.PlacementPolicy
	if !decodeJSONBody(w, r, &in) {
		return
	}
	in.OrgID = r.PathValue("orgId")
	in.ClusterID = r.PathValue("clusterId")
	in.UpdatedBy = scope.ActorUserID
	saved, err := s.infraRepo.UpsertPlacementPolicy(r.Context(), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleCreatePlacementPlan(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	plan, err := s.infraSvc.PlanGlobalPlacement(r.Context(), r.PathValue("orgId"), r.PathValue("clusterId"), scope.ActorUserID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, plan)
}

func (s *Server) handleListDRPlans(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	items, err := s.infraRepo.ListDRPlans(r.Context(), r.PathValue("orgId"), r.URL.Query().Get("cluster_id"))
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if items == nil {
		items = []repository.DRPlan{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleUpsertDRPlan(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in repository.DRPlan
	if !decodeJSONBody(w, r, &in) {
		return
	}
	in.OrgID = r.PathValue("orgId")
	in.UpdatedBy = scope.ActorUserID
	saved, err := s.infraRepo.UpsertDRPlan(r.Context(), in)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, in.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.dr_plan_updated", "dr_plan", saved.ID, "success", "{}")
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleVerifyDRPlan(w http.ResponseWriter, r *http.Request) {
	if !s.requireInfra(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	orgID := r.PathValue("orgId")
	pid := r.PathValue("planId")
	res, err := s.infraSvc.VerifyDRPlan(r.Context(), orgID, pid)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	_ = s.audit(r, orgID, scope.ActorUserID, scope.ActorAPIKeyID, "infra.dr_verified", "dr_plan", pid, res.ReadinessStatus, "{}")
	writeJSON(w, http.StatusOK, res)
}
