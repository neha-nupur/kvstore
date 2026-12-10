package repository

import (
	"context"
	"time"
)

// Cluster represents registered tenant-scoped KVStore cluster metadata.
// Cluster registration metadata is distinct from live Data Plane provisioning.
type Cluster struct {
	ID                string     `json:"id"`
	OrgID             string     `json:"org_id"`
	ProjectID         string     `json:"project_id"`
	EnvironmentID     string     `json:"environment_id"`
	Name              string     `json:"name"`
	Slug              string     `json:"slug"`
	Description       string     `json:"description"`
	Region            string     `json:"region"`
	GatewayURL        string     `json:"gateway_url,omitempty"`
	ReplicationFactor int        `json:"replication_factor"`
	Status            string     `json:"status"`         // registered | provisioning | active | paused | stopped | archived
	DesiredState      string     `json:"desired_state"`  // running | paused | stopped | archived
	ObservedState     string     `json:"observed_state"` // unknown | healthy | degraded | unreachable | stopped
	ConfigJSON        string     `json:"config_json"`
	LastHealthAt      *time.Time `json:"last_health_at,omitempty"`
	LastError         string     `json:"last_error,omitempty"`
	ArchivedAt        *time.Time `json:"archived_at,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

type CreateClusterInput struct {
	ProjectID         string `json:"project_id"`
	EnvironmentID     string `json:"environment_id"`
	Name              string `json:"name"`
	Slug              string `json:"slug"`
	Description       string `json:"description"`
	Region            string `json:"region"`
	GatewayURL        string `json:"gateway_url"`
	ReplicationFactor int    `json:"replication_factor"`
	DesiredState      string `json:"desired_state"`
	ConfigJSON        string `json:"config_json"`
}

type UpdateClusterInput struct {
	Name              *string    `json:"name,omitempty"`
	Description       *string    `json:"description,omitempty"`
	Region            *string    `json:"region,omitempty"`
	GatewayURL        *string    `json:"gateway_url,omitempty"`
	ReplicationFactor *int       `json:"replication_factor,omitempty"`
	Status            *string    `json:"status,omitempty"`
	DesiredState      *string    `json:"desired_state,omitempty"`
	ObservedState     *string    `json:"observed_state,omitempty"`
	ConfigJSON        *string    `json:"config_json,omitempty"`
	LastHealthAt      *time.Time `json:"last_health_at,omitempty"`
	LastError         *string    `json:"last_error,omitempty"`
}

type ClusterFilter struct {
	ProjectID       string
	EnvironmentID   string
	Status          string
	IncludeArchived bool
}

// ClusterNode represents registered node metadata belonging to a cluster.
type ClusterNode struct {
	ID         string     `json:"id"`
	ClusterID  string     `json:"cluster_id"`
	RaftNodeID int64      `json:"raft_node_id"`
	Name       string     `json:"name"`
	TCPAddr    string     `json:"tcp_addr"`
	HTTPAddr   string     `json:"http_addr,omitempty"`
	Role       string     `json:"role"`   // voter | learner | leader | follower
	Status     string     `json:"status"` // registered | active | degraded | unreachable | removed
	LastSeenAt *time.Time `json:"last_seen_at,omitempty"`
	LastError  string     `json:"last_error,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}

type CreateNodeInput struct {
	RaftNodeID int64  `json:"raft_node_id"`
	Name       string `json:"name"`
	TCPAddr    string `json:"tcp_addr"`
	HTTPAddr   string `json:"http_addr"`
	Role       string `json:"role"`
}

type UpdateNodeInput struct {
	Name       *string    `json:"name,omitempty"`
	TCPAddr    *string    `json:"tcp_addr,omitempty"`
	HTTPAddr   *string    `json:"http_addr,omitempty"`
	Role       *string    `json:"role,omitempty"`
	Status     *string    `json:"status,omitempty"`
	LastSeenAt *time.Time `json:"last_seen_at,omitempty"`
	LastError  *string    `json:"last_error,omitempty"`
}

// ClusterRepository manages tenant-scoped cluster and node metadata.
// Every operation must verify organization ownership.
type ClusterRepository interface {
	CreateCluster(ctx context.Context, orgID string, in CreateClusterInput) (Cluster, error)
	GetCluster(ctx context.Context, orgID, clusterID string) (Cluster, error)
	ListClusters(ctx context.Context, orgID string, filter ClusterFilter, opts ListOptions) (Page[Cluster], error)
	UpdateCluster(ctx context.Context, orgID, clusterID string, in UpdateClusterInput) (Cluster, error)
	ArchiveCluster(ctx context.Context, orgID, clusterID string) (Cluster, error)

	CreateClusterNode(ctx context.Context, orgID, clusterID string, in CreateNodeInput) (ClusterNode, error)
	GetClusterNode(ctx context.Context, orgID, clusterID, nodeID string) (ClusterNode, error)
	ListClusterNodes(ctx context.Context, orgID, clusterID string, opts ListOptions) (Page[ClusterNode], error)
	UpdateClusterNode(ctx context.Context, orgID, clusterID, nodeID string, in UpdateNodeInput) (ClusterNode, error)
}
