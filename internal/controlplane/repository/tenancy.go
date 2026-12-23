package repository

import (
	"context"
	"errors"
	"time"
)

// Domain sentinel errors mapped cleanly to HTTP status codes in internal/controlplane/api.
var (
	ErrNotFound           = errors.New("repository: resource not found")
	ErrConflict           = errors.New("repository: resource already exists")
	ErrValidation         = errors.New("repository: invalid input")
	ErrPreconditionFailed = errors.New("repository: precondition failed")
	ErrQuotaExceeded      = errors.New("repository: organization quota exceeded")
	ErrUnauthorized       = errors.New("repository: unauthorized")
	ErrForbidden          = errors.New("repository: forbidden")
)

// Page wraps paginated list responses.
type Page[T any] struct {
	Items  []T `json:"items"`
	Total  int `json:"total"`
	Limit  int `json:"limit"`
	Offset int `json:"offset"`
}

type ListOptions struct {
	Limit  int
	Offset int
}

// Organization is a top-level tenant workspace.
type Organization struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Slug          string    `json:"slug"`
	Description   string    `json:"description"`
	LogoURL       string    `json:"logo_url"`
	Plan          string    `json:"plan"`
	Status        string    `json:"status"` // active | archived | deactivated
	RetentionDays int       `json:"retention_days"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type CreateOrgInput struct {
	Name          string `json:"name"`
	Slug          string `json:"slug"`
	Description   string `json:"description"`
	LogoURL       string `json:"logo_url"`
	Plan          string `json:"plan"`
	RetentionDays int    `json:"retention_days"`
}

type UpdateOrgInput struct {
	Name          *string `json:"name,omitempty"`
	Description   *string `json:"description,omitempty"`
	LogoURL       *string `json:"logo_url,omitempty"`
	Plan          *string `json:"plan,omitempty"`
	Status        *string `json:"status,omitempty"`
	RetentionDays *int    `json:"retention_days,omitempty"`
}

// Project groups environments and clusters within an organization.
type Project struct {
	ID          string    `json:"id"`
	OrgID       string    `json:"org_id"`
	Name        string    `json:"name"`
	Slug        string    `json:"slug"`
	Description string    `json:"description"`
	Status      string    `json:"status"` // active | archived
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type CreateProjectInput struct {
	Name        string `json:"name"`
	Slug        string `json:"slug"`
	Description string `json:"description"`
}

type UpdateProjectInput struct {
	Name        *string `json:"name,omitempty"`
	Description *string `json:"description,omitempty"`
	Status      *string `json:"status,omitempty"`
}

// Environment belongs to a Project (development | staging | production).
type Environment struct {
	ID        string    `json:"id"`
	ProjectID string    `json:"project_id"`
	Name      string    `json:"name"`
	Kind      string    `json:"kind"` // development | staging | production
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type CreateEnvironmentInput struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}

type UpdateEnvironmentInput struct {
	Name *string `json:"name,omitempty"`
	Kind *string `json:"kind,omitempty"`
}

// Team groups users within an organization.
type Team struct {
	ID          string    `json:"id"`
	OrgID       string    `json:"org_id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Status      string    `json:"status"` // active | archived
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type CreateTeamInput struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

type UpdateTeamInput struct {
	Name        *string `json:"name,omitempty"`
	Description *string `json:"description,omitempty"`
	Status      *string `json:"status,omitempty"`
}

// User is a minimal identity record for team membership (auth/RBAC added in Phase 3).
type User struct {
	ID        string    `json:"id"`
	Email     string    `json:"email"`
	Name      string    `json:"name"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type TeamMember struct {
	TeamID  string    `json:"team_id"`
	UserID  string    `json:"user_id"`
	Email   string    `json:"email"`
	Name    string    `json:"name"`
	AddedAt time.Time `json:"added_at"`
}

// OrgQuotas defines configurable limits for an organization.
type OrgQuotas struct {
	OrgID                 string    `json:"org_id"`
	MaxProjects           int       `json:"max_projects"`
	MaxClusters           int       `json:"max_clusters"`
	MaxNodes              int       `json:"max_nodes"`
	MaxStorageBytes       int64     `json:"max_storage_bytes"`
	MaxAPIRequestsPerMin  int       `json:"max_api_requests_per_min"`
	MaxTeamMembers        int       `json:"max_team_members"`
	UpdatedAt             time.Time `json:"updated_at"`
}

type UpdateQuotasInput struct {
	MaxProjects          *int   `json:"max_projects,omitempty"`
	MaxClusters          *int   `json:"max_clusters,omitempty"`
	MaxNodes             *int   `json:"max_nodes,omitempty"`
	MaxStorageBytes      *int64 `json:"max_storage_bytes,omitempty"`
	MaxAPIRequestsPerMin *int   `json:"max_api_requests_per_min,omitempty"`
	MaxTeamMembers       *int   `json:"max_team_members,omitempty"`
}

// OrgUsage distinguishes measured usage from not-yet-available metrics (nil).
type OrgUsage struct {
	ProjectsCount       int    `json:"projects_count"`
	EnvironmentsCount   int    `json:"environments_count"`
	TeamsCount          int    `json:"teams_count"`
	TeamMembersCount    int    `json:"team_members_count"`
	ClustersCount       *int   `json:"clusters_count"`
	NodesCount          *int   `json:"nodes_count"`
	StorageBytes        *int64 `json:"storage_bytes"`
	APIRequestsPerMin   *int   `json:"api_requests_per_min"`
}

type QuotaReport struct {
	Quotas OrgQuotas `json:"quotas"`
	Usage  OrgUsage  `json:"usage"`
}

// BillingProvider is a clean extension hook for future subscription/billing integration.
type BillingProvider interface {
	PlanName() string
}

// TenancyRepository enforces organization-scoped persistence for all Phase 2 entities.
type TenancyRepository interface {
	CreateOrganization(ctx context.Context, in CreateOrgInput) (Organization, error)
	ListOrganizations(ctx context.Context, opts ListOptions) (Page[Organization], error)
	GetOrganization(ctx context.Context, orgID string) (Organization, error)
	UpdateOrganization(ctx context.Context, orgID string, in UpdateOrgInput) (Organization, error)
	DeleteOrganization(ctx context.Context, orgID string, force bool) error

	CreateProject(ctx context.Context, orgID string, in CreateProjectInput) (Project, error)
	ListProjects(ctx context.Context, orgID string, opts ListOptions) (Page[Project], error)
	GetProject(ctx context.Context, orgID, projectID string) (Project, error)
	UpdateProject(ctx context.Context, orgID, projectID string, in UpdateProjectInput) (Project, error)
	DeleteProject(ctx context.Context, orgID, projectID string) error

	CreateEnvironment(ctx context.Context, orgID, projectID string, in CreateEnvironmentInput) (Environment, error)
	ListEnvironments(ctx context.Context, orgID, projectID string, opts ListOptions) (Page[Environment], error)
	UpdateEnvironment(ctx context.Context, orgID, projectID, envID string, in UpdateEnvironmentInput) (Environment, error)
	DeleteEnvironment(ctx context.Context, orgID, projectID, envID string) error

	CreateTeam(ctx context.Context, orgID string, in CreateTeamInput) (Team, error)
	ListTeams(ctx context.Context, orgID string, opts ListOptions) (Page[Team], error)
	GetTeam(ctx context.Context, orgID, teamID string) (Team, error)
	UpdateTeam(ctx context.Context, orgID, teamID string, in UpdateTeamInput) (Team, error)
	DeleteTeam(ctx context.Context, orgID, teamID string) error

	AddTeamMember(ctx context.Context, orgID, teamID, email, name string) (TeamMember, error)
	ListTeamMembers(ctx context.Context, orgID, teamID string, opts ListOptions) (Page[TeamMember], error)
	RemoveTeamMember(ctx context.Context, orgID, teamID, userID string) error

	GetQuotaReport(ctx context.Context, orgID string) (QuotaReport, error)
	UpdateQuotas(ctx context.Context, orgID string, in UpdateQuotasInput) (OrgQuotas, error)
}
