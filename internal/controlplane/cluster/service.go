package cluster

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

// Service enforces cluster metadata lifecycle rules, atomic quota checks,
// quorum safety precondition validation, and fail-closed security auditing.
// It does not provision or terminate Data Plane processes.
type Service struct {
	clusters repository.ClusterRepository
	audit    repository.SecurityRepository
}

// NewService constructs a Cluster Service backed by clusters and optional audit logging.
func NewService(clusters repository.ClusterRepository, audit repository.SecurityRepository) *Service {
	return &Service{
		clusters: clusters,
		audit:    audit,
	}
}

func validateGatewayURL(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: gateway_url must be a valid http or https URL", repository.ErrValidation)
	}
	if u.User != nil {
		return fmt.Errorf("%w: gateway_url must not contain embedded credentials", repository.ErrValidation)
	}
	return nil
}

func validateNodeHTTPAddr(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			return fmt.Errorf("%w: invalid node http_addr", repository.ErrValidation)
		}
	}
	return nil
}

func (s *Service) requireAudit(ctx context.Context, orgID, eventType, resType, resID, outcome, meta string) error {
	if s.audit == nil {
		return nil
	}
	var actorUserID, actorKeyID string
	if scope, ok := tenancy.FromContext(ctx); ok {
		actorUserID = scope.ActorUserID
		actorKeyID = scope.ActorAPIKeyID
	}
	return s.audit.AppendAuditEvent(ctx, repository.AuditEvent{
		OrgID:         orgID,
		ActorUserID:   actorUserID,
		ActorAPIKeyID: actorKeyID,
		EventType:     eventType,
		ResourceType:  resType,
		ResourceID:    resID,
		Outcome:       outcome,
		MetadataJSON:  meta,
	})
}

// RegisterCluster registers tenant-scoped cluster metadata after validating inputs
// and enforcing organization max_clusters atomically.
func (s *Service) RegisterCluster(ctx context.Context, orgID string, in repository.CreateClusterInput) (repository.Cluster, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Cluster{}, err
	}
	if err := validateGatewayURL(in.GatewayURL); err != nil {
		return repository.Cluster{}, err
	}
	c, err := s.clusters.CreateCluster(ctx, orgID, in)
	if err != nil {
		return repository.Cluster{}, err
	}
	if err := s.requireAudit(ctx, orgID, "cluster.registered", "cluster", c.ID, "success", fmt.Sprintf(`{"slug":%q,"replication_factor":%d}`, c.Slug, c.ReplicationFactor)); err != nil {
		return repository.Cluster{}, fmt.Errorf("audit persistence failed: %w", err)
	}
	return c, nil
}

func (s *Service) GetCluster(ctx context.Context, orgID, clusterID string) (repository.Cluster, error) {
	return s.clusters.GetCluster(ctx, orgID, clusterID)
}

func (s *Service) ListClusters(ctx context.Context, orgID string, filter repository.ClusterFilter, opts repository.ListOptions) (repository.Page[repository.Cluster], error) {
	return s.clusters.ListClusters(ctx, orgID, filter, opts)
}

// UpdateClusterMetadata updates permitted cluster registration metadata.
// It forbids fabricating live runtime health via metadata updates.
func (s *Service) UpdateClusterMetadata(ctx context.Context, orgID, clusterID string, in repository.UpdateClusterInput) (repository.Cluster, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Cluster{}, err
	}
	if in.GatewayURL != nil {
		if err := validateGatewayURL(*in.GatewayURL); err != nil {
			return repository.Cluster{}, err
		}
	}
	if in.ObservedState != nil || in.LastHealthAt != nil {
		return repository.Cluster{}, fmt.Errorf("%w: observed runtime health cannot be set via metadata update", repository.ErrValidation)
	}
	c, err := s.clusters.UpdateCluster(ctx, orgID, clusterID, in)
	if err != nil {
		return repository.Cluster{}, err
	}
	if err := s.requireAudit(ctx, orgID, "cluster.updated", "cluster", c.ID, "success", "{}"); err != nil {
		return repository.Cluster{}, fmt.Errorf("audit persistence failed: %w", err)
	}
	return c, nil
}

func (s *Service) ArchiveCluster(ctx context.Context, orgID, clusterID string) (repository.Cluster, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Cluster{}, err
	}
	c, err := s.clusters.ArchiveCluster(ctx, orgID, clusterID)
	if err != nil {
		return repository.Cluster{}, err
	}
	if err := s.requireAudit(ctx, orgID, "cluster.archived", "cluster", c.ID, "success", "{}"); err != nil {
		return repository.Cluster{}, fmt.Errorf("audit persistence failed: %w", err)
	}
	return c, nil
}

// RegisterNode registers node metadata under a cluster while enforcing max_nodes atomically.
func (s *Service) RegisterNode(ctx context.Context, orgID, clusterID string, in repository.CreateNodeInput) (repository.ClusterNode, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterNode{}, err
	}
	if err := validateNodeHTTPAddr(in.HTTPAddr); err != nil {
		return repository.ClusterNode{}, err
	}
	n, err := s.clusters.CreateClusterNode(ctx, orgID, clusterID, in)
	if err != nil {
		return repository.ClusterNode{}, err
	}
	if err := s.requireAudit(ctx, orgID, "node.registered", "node", n.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"raft_node_id":%d}`, clusterID, n.RaftNodeID)); err != nil {
		return repository.ClusterNode{}, fmt.Errorf("audit persistence failed: %w", err)
	}
	return n, nil
}

func (s *Service) GetNode(ctx context.Context, orgID, clusterID, nodeID string) (repository.ClusterNode, error) {
	return s.clusters.GetClusterNode(ctx, orgID, clusterID, nodeID)
}

func (s *Service) ListNodes(ctx context.Context, orgID, clusterID string, opts repository.ListOptions) (repository.Page[repository.ClusterNode], error) {
	return s.clusters.ListClusterNodes(ctx, orgID, clusterID, opts)
}

func (s *Service) UpdateNodeMetadata(ctx context.Context, orgID, clusterID, nodeID string, in repository.UpdateNodeInput) (repository.ClusterNode, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterNode{}, err
	}
	if in.HTTPAddr != nil {
		if err := validateNodeHTTPAddr(*in.HTTPAddr); err != nil {
			return repository.ClusterNode{}, err
		}
	}
	n, err := s.clusters.UpdateClusterNode(ctx, orgID, clusterID, nodeID, in)
	if err != nil {
		return repository.ClusterNode{}, err
	}
	if err := s.requireAudit(ctx, orgID, "node.updated", "node", n.ID, "success", fmt.Sprintf(`{"cluster_id":%q}`, clusterID)); err != nil {
		return repository.ClusterNode{}, fmt.Errorf("audit persistence failed: %w", err)
	}
	return n, nil
}

// ValidateLifecyclePreconditions checks whether a cluster satisfies quorum safety
// preconditions for op given an authoritative live observation snapshot.
// It never executes lifecycle actions against the Data Plane.
func (s *Service) ValidateLifecyclePreconditions(
	ctx context.Context,
	orgID, clusterID string,
	op LifecycleOperation,
	snap *ObservationSnapshot,
) (QuorumDecision, error) {
	c, err := s.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return QuorumDecision{}, err
	}
	nodesPage, err := s.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		return QuorumDecision{}, err
	}
	dec := EvaluateQuorum(c, nodesPage.Items, snap, op, time.Now().UTC())
	if !dec.Allowed {
		return dec, dec.Err
	}
	return dec, nil
}
