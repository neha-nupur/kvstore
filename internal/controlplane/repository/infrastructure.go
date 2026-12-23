package repository

import (
	"context"
	"time"
)

// InfraProvider configures an external infrastructure backend (Docker, Docker Compose,
// Kubernetes, or Linux systemd).
type InfraProvider struct {
	ID             string     `json:"id"`
	OrgID          string     `json:"org_id"`
	Name           string     `json:"name"`
	Kind           string     `json:"kind"` // docker | docker_compose | kubernetes | systemd
	Endpoint       string     `json:"endpoint"`
	Namespace      string     `json:"namespace"`
	ConfigJSON     string     `json:"config_json"`
	CredentialsEnc string     `json:"-"`
	HasCredentials bool       `json:"has_credentials"`
	Status         string     `json:"status"` // configured | reachable | unavailable
	LastError      string     `json:"last_error,omitempty"`
	LastCheckedAt  *time.Time `json:"last_checked_at,omitempty"`
	CreatedBy      string     `json:"created_by"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// InfraDeployment tracks desired vs verified runtime deployment state for a cluster.
type InfraDeployment struct {
	ID              string     `json:"id"`
	OrgID           string     `json:"org_id"`
	ClusterID       string     `json:"cluster_id"`
	ProviderID      string     `json:"provider_id"`
	ProviderKind    string     `json:"provider_kind"`
	TargetVersion   string     `json:"target_version"`
	DesiredNodes    int        `json:"desired_nodes"`
	DesiredReplicas int        `json:"desired_replicas"`
	DesiredState    string     `json:"desired_state"`
	ObservedState   string     `json:"observed_state"`
	ManifestHash    string     `json:"manifest_hash"`
	SpecJSON        string     `json:"spec_json"`
	LastError       string     `json:"last_error,omitempty"`
	VerifiedAt      *time.Time `json:"verified_at,omitempty"`
	CreatedBy       string     `json:"created_by"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

// InfraOperation persists idempotent provisioning/upgrade/lifecycle workflows.
type InfraOperation struct {
	ID             string     `json:"id"`
	OrgID          string     `json:"org_id"`
	ClusterID      string     `json:"cluster_id,omitempty"`
	DeploymentID   string     `json:"deployment_id,omitempty"`
	OperationType  string     `json:"operation_type"` // provision | configure | start | stop | restart | inspect | upgrade | rollback | decommission
	IdempotencyKey string     `json:"idempotency_key,omitempty"`
	TargetJSON     string     `json:"target_json"`
	Status         string     `json:"status"` // pending | running | verifying | succeeded | failed | rolled_back | canceled
	StepsJSON      string     `json:"steps_json"`
	LastError      string     `json:"last_error,omitempty"`
	ActorUserID    string     `json:"actor_user_id"`
	StartedAt      time.Time  `json:"started_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// ClusterUpgradePlan tracks quorum-safe rolling upgrade ordering and state.
type ClusterUpgradePlan struct {
	ID             string    `json:"id"`
	OrgID          string    `json:"org_id"`
	ClusterID      string    `json:"cluster_id"`
	CurrentVersion string    `json:"current_version"`
	TargetVersion  string    `json:"target_version"`
	PreBackupID    string    `json:"pre_backup_id,omitempty"`
	StepsJSON      string    `json:"steps_json"`
	Status         string    `json:"status"` // planned | running | paused | completed | failed | rolled_back | canceled
	CurrentStepIdx int       `json:"current_step_idx"`
	LastError      string    `json:"last_error,omitempty"`
	CreatedBy      string    `json:"created_by"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// AutoscalingPolicy configures bounds, thresholds, hysteresis, and approval mode.
type AutoscalingPolicy struct {
	ID             string     `json:"id"`
	OrgID          string     `json:"org_id"`
	ClusterID      string     `json:"cluster_id"`
	Component      string     `json:"component"` // dataplane_node | gateway | controlplane
	Mode           string     `json:"mode"`      // manual | automated_guarded
	MinNodes       int        `json:"min_nodes"`
	MaxNodes       int        `json:"max_nodes"`
	CooldownSec    int        `json:"cooldown_sec"`
	HysteresisPct  float64    `json:"hysteresis_pct"`
	CPUHighPct     float64    `json:"cpu_high_pct"`
	StorageHighPct float64    `json:"storage_high_pct"`
	LatencyHighMS  float64    `json:"latency_high_ms"`
	LagHighEntries int64      `json:"lag_high_entries"`
	Enabled        bool       `json:"enabled"`
	LastScaledAt   *time.Time `json:"last_scaled_at,omitempty"`
	UpdatedBy      string     `json:"updated_by"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// AutoscalingEvent captures evidence-backed scaling decisions and confidence.
type AutoscalingEvent struct {
	ID           string     `json:"id"`
	OrgID        string     `json:"org_id"`
	ClusterID    string     `json:"cluster_id"`
	PolicyID     string     `json:"policy_id"`
	Action       string     `json:"action"` // scale_out_learner | scale_in_drain | scale_gateway | recommend_only | unavailable
	EvidenceJSON string     `json:"evidence_json"`
	Confidence   float64    `json:"confidence"`
	Status       string     `json:"status"` // recommended | approved | executing | completed | rejected | blocked
	Reason       string     `json:"reason"`
	OperationID  string     `json:"operation_id,omitempty"`
	CreatedBy    string     `json:"created_by"`
	CreatedAt    time.Time  `json:"created_at"`
	CompletedAt  *time.Time `json:"completed_at,omitempty"`
}

// Region represents cloud/datacenter region metadata & health within a tenant.
type Region struct {
	ID                    string    `json:"id"`
	OrgID                 string    `json:"org_id"`
	Code                  string    `json:"code"`
	Name                  string    `json:"name"`
	AvailabilityZonesJSON string    `json:"availability_zones_json"`
	HealthStatus          string    `json:"health_status"` // healthy | degraded | unavailable
	CapacityJSON          string    `json:"capacity_json"`
	LatencyMatrixJSON     string    `json:"latency_matrix_json"`
	ReplicationMode       string    `json:"replication_mode"` // independent_clusters | async_dr
	UpdatedAt             time.Time `json:"updated_at"`
}

// PlacementPolicy expresses desired regional distribution and failure-domain spread.
type PlacementPolicy struct {
	ID                   string    `json:"id"`
	OrgID                string    `json:"org_id"`
	ClusterID            string    `json:"cluster_id"`
	PreferredRegionsJSON string    `json:"preferred_regions_json"`
	RequiredAZSpread     int       `json:"required_az_spread"`
	ReplicationFactor    int       `json:"replication_factor"`
	MaxLatencyMS         float64   `json:"max_latency_ms"`
	MinFreeDiskGB        int       `json:"min_free_disk_gb"`
	DataLocality         string    `json:"data_locality"`
	UpdatedBy            string    `json:"updated_by"`
	UpdatedAt            time.Time `json:"updated_at"`
}

// PlacementPlan records multi-factor global scheduling recommendations and checks.
type PlacementPlan struct {
	ID                  string    `json:"id"`
	OrgID               string    `json:"org_id"`
	ClusterID           string    `json:"cluster_id"`
	PolicyID            string    `json:"policy_id"`
	RecommendationsJSON string    `json:"recommendations_json"`
	ChecksJSON          string    `json:"checks_json"`
	Status              string    `json:"status"`
	Explanation         string    `json:"explanation"`
	CreatedBy           string    `json:"created_by"`
	CreatedAt           time.Time `json:"created_at"`
}

// DRPlan integrates backups, restores, target regions, RPO/RTO tracking, and drills.
type DRPlan struct {
	ID                    string     `json:"id"`
	OrgID                 string     `json:"org_id"`
	SourceClusterID       string     `json:"source_cluster_id"`
	TargetRegion          string     `json:"target_region"`
	BackupPolicyID        string     `json:"backup_policy_id"`
	TargetRPOSec          int        `json:"target_rpo_sec"`
	TargetRTOSec          int        `json:"target_rto_sec"`
	LastRPOSec            int        `json:"last_rpo_sec"`
	LastRTOSec            int        `json:"last_rto_sec"`
	ReadinessStatus       string     `json:"readiness_status"` // unverified | ready | degraded | unavailable
	LastDrillAt           *time.Time `json:"last_drill_at,omitempty"`
	LastVerifiedRestoreID string     `json:"last_verified_restore_id,omitempty"`
	RunbookMarkdown       string     `json:"runbook_markdown"`
	UpdatedBy             string     `json:"updated_by"`
	UpdatedAt             time.Time  `json:"updated_at"`
}

// InfrastructureRepository manages Phase 13 provisioning, upgrade, autoscaling, placement, and DR persistence.
type InfrastructureRepository interface {
	CreateInfraProvider(ctx context.Context, p InfraProvider) (InfraProvider, error)
	GetInfraProvider(ctx context.Context, orgID, providerID string) (InfraProvider, error)
	ListInfraProviders(ctx context.Context, orgID string) ([]InfraProvider, error)
	UpdateInfraProviderStatus(ctx context.Context, orgID, providerID, status, lastErr string) error
	DeleteInfraProvider(ctx context.Context, orgID, providerID string) error

	CreateInfraDeployment(ctx context.Context, d InfraDeployment) (InfraDeployment, error)
	GetInfraDeployment(ctx context.Context, orgID, deploymentID string) (InfraDeployment, error)
	ListInfraDeployments(ctx context.Context, orgID, clusterID string) ([]InfraDeployment, error)
	UpdateInfraDeploymentState(ctx context.Context, orgID, deploymentID, observed, specJSON, manifestHash, lastErr string) error

	CreateInfraOperation(ctx context.Context, op InfraOperation) (InfraOperation, error)
	GetInfraOperation(ctx context.Context, orgID, opID string) (InfraOperation, error)
	FindInfraOperationByIdempotencyKey(ctx context.Context, orgID, key string) (InfraOperation, error)
	ListInfraOperations(ctx context.Context, orgID, clusterID string, limit int) ([]InfraOperation, error)
	UpdateInfraOperation(ctx context.Context, op InfraOperation) error

	CreateUpgradePlan(ctx context.Context, p ClusterUpgradePlan) (ClusterUpgradePlan, error)
	GetUpgradePlan(ctx context.Context, orgID, planID string) (ClusterUpgradePlan, error)
	ListUpgradePlans(ctx context.Context, orgID, clusterID string) ([]ClusterUpgradePlan, error)
	UpdateUpgradePlan(ctx context.Context, p ClusterUpgradePlan) error

	UpsertAutoscalingPolicy(ctx context.Context, p AutoscalingPolicy) (AutoscalingPolicy, error)
	GetAutoscalingPolicy(ctx context.Context, orgID, clusterID, component string) (AutoscalingPolicy, error)
	ListAutoscalingPolicies(ctx context.Context, orgID, clusterID string) ([]AutoscalingPolicy, error)
	CreateAutoscalingEvent(ctx context.Context, ev AutoscalingEvent) (AutoscalingEvent, error)
	ListAutoscalingEvents(ctx context.Context, orgID, clusterID string, limit int) ([]AutoscalingEvent, error)
	UpdateAutoscalingEvent(ctx context.Context, ev AutoscalingEvent) error

	UpsertRegion(ctx context.Context, r Region) (Region, error)
	ListRegions(ctx context.Context, orgID string) ([]Region, error)
	UpsertPlacementPolicy(ctx context.Context, p PlacementPolicy) (PlacementPolicy, error)
	GetPlacementPolicy(ctx context.Context, orgID, clusterID string) (PlacementPolicy, error)
	CreatePlacementPlan(ctx context.Context, p PlacementPlan) (PlacementPlan, error)
	ListPlacementPlans(ctx context.Context, orgID, clusterID string) ([]PlacementPlan, error)

	UpsertDRPlan(ctx context.Context, p DRPlan) (DRPlan, error)
	GetDRPlan(ctx context.Context, orgID, planID string) (DRPlan, error)
	ListDRPlans(ctx context.Context, orgID, sourceClusterID string) ([]DRPlan, error)
}
