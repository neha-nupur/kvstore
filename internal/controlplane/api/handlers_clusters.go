package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerClusterRoutes() {
	s.mux.HandleFunc("POST /api/v2/clusters", s.requireClusterPerm(rbac.PermClusterWrite, s.handleRegisterCluster))
	s.mux.HandleFunc("GET /api/v2/clusters", s.requireClusterPerm(rbac.PermClusterRead, s.handleListClusters))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}", s.requireClusterPerm(rbac.PermClusterRead, s.handleGetCluster))
	s.mux.HandleFunc("PATCH /api/v2/clusters/{clusterId}", s.requireClusterPerm(rbac.PermClusterWrite, s.handleUpdateCluster))
	s.mux.HandleFunc("DELETE /api/v2/clusters/{clusterId}", s.requireClusterPerm(rbac.PermClusterArchive, s.handleArchiveCluster))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/health", s.requireClusterPerm(rbac.PermClusterHealthRead, s.handleGetClusterHealth))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/health/refresh", s.requireClusterPerm(rbac.PermClusterHealthRefresh, s.handleRefreshClusterHealth))

	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/nodes", s.requireClusterPerm(rbac.PermNodeWrite, s.handleRegisterClusterNode))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/nodes", s.requireClusterPerm(rbac.PermNodeRead, s.handleListClusterNodes))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/nodes/{nodeId}", s.requireClusterPerm(rbac.PermNodeRead, s.handleGetClusterNode))
	s.mux.HandleFunc("PATCH /api/v2/clusters/{clusterId}/nodes/{nodeId}", s.requireClusterPerm(rbac.PermNodeWrite, s.handleUpdateClusterNode))

	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/quorum/validate", s.requireClusterPerm(rbac.PermClusterQuorumValidate, s.handleValidateClusterQuorum))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/drift", s.requireClusterPerm(rbac.PermClusterDriftRead, s.handleGetClusterDrift))
	s.mux.HandleFunc("GET /api/v2/nodes", s.requireClusterPerm(rbac.PermNodeRead, s.handleListOrgNodes))
}

func (s *Server) requireClusters(w http.ResponseWriter, r *http.Request) bool {
	if s.clusters == nil {
		writeError(w, r, http.StatusServiceUnavailable, "clusters_unavailable", "cluster service is not configured")
		return false
	}
	return true
}

// requireClusterPerm resolves the authenticated caller's organization from
// server-side identity/membership (never trusting client-supplied org headers
// as authorization proof) and enforces perm via RBAC.
func (s *Server) requireClusterPerm(perm string, next http.HandlerFunc) http.HandlerFunc {
	return s.requireAuth(func(w http.ResponseWriter, r *http.Request) {
		if !s.apiLimiter.Allow("api:" + clientIP(r)) {
			writeError(w, r, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
			return
		}
		if s.sec == nil {
			next(w, r)
			return
		}
		scope, _ := tenancy.FromContext(r.Context())
		requestedOrg := strings.TrimSpace(r.URL.Query().Get("org_id"))
		if requestedOrg == "" {
			requestedOrg = strings.TrimSpace(r.Header.Get("X-Org-ID"))
		}

		if scope.AuthType == "apikey" {
			if requestedOrg != "" && requestedOrg != scope.OrgID {
				s.audit(r, scope.OrgID, "", scope.ActorAPIKeyID, "authz.denied", "organization", requestedOrg, "denied", `{"perm":"`+perm+`","reason":"org_selector_mismatch"}`)
				writeError(w, r, http.StatusForbidden, "forbidden", "API key cannot access another organization")
				return
			}
			if !slices.Contains(scope.Scopes, perm) {
				s.audit(r, scope.OrgID, "", scope.ActorAPIKeyID, "authz.denied", "organization", scope.OrgID, "denied", `{"perm":"`+perm+`"}`)
				writeError(w, r, http.StatusForbidden, "forbidden", "insufficient API key scope")
				return
			}
			callerKey, err := s.sec.GetAPIKey(r.Context(), scope.OrgID, scope.ActorAPIKeyID)
			if err != nil || callerKey.RevokedAt != nil {
				s.audit(r, scope.OrgID, "", scope.ActorAPIKeyID, "authz.denied", "organization", scope.OrgID, "denied", `{"perm":"`+perm+`","reason":"key_unavailable"}`)
				writeError(w, r, http.StatusForbidden, "forbidden", "API key unavailable")
				return
			}
			mem, err := s.sec.GetOrgMembership(r.Context(), scope.OrgID, callerKey.CreatedBy)
			if err != nil || !rbac.HasPermission(mem.RoleName, perm) {
				s.audit(r, scope.OrgID, "", scope.ActorAPIKeyID, "authz.denied", "organization", scope.OrgID, "denied", `{"perm":"`+perm+`","reason":"creator_membership_insufficient"}`)
				writeError(w, r, http.StatusForbidden, "forbidden", "API key creator membership no longer grants requested permission")
				return
			}
			next(w, r.WithContext(tenancy.WithScope(r.Context(), scope)))
			return
		}

		orgID := requestedOrg
		if orgID == "" {
			orgIDs, err := s.sec.ListUserOrgIDs(r.Context(), scope.ActorUserID)
			if err != nil {
				s.writeRepoError(w, r, err)
				return
			}
			switch len(orgIDs) {
			case 0:
				s.audit(r, "", scope.ActorUserID, "", "authz.denied", "organization", "", "denied", `{"perm":"`+perm+`","reason":"no_membership"}`)
				writeError(w, r, http.StatusForbidden, "forbidden", "no active organization membership")
				return
			case 1:
				orgID = orgIDs[0]
			default:
				writeError(w, r, http.StatusBadRequest, "missing_org", "multiple organization memberships; specify org_id query parameter or X-Org-ID header")
				return
			}
		}

		mem, err := s.sec.GetOrgMembership(r.Context(), orgID, scope.ActorUserID)
		if err != nil {
			s.audit(r, orgID, scope.ActorUserID, "", "authz.denied", "organization", orgID, "denied", `{"perm":"`+perm+`"}`)
			writeError(w, r, http.StatusForbidden, "forbidden", "access to organization forbidden")
			return
		}
		if !rbac.HasPermission(mem.RoleName, perm) {
			s.audit(r, orgID, scope.ActorUserID, "", "authz.denied", "organization", orgID, "denied", `{"perm":"`+perm+`","role":"`+mem.RoleName+`"}`)
			writeError(w, r, http.StatusForbidden, "forbidden", "insufficient permissions")
			return
		}
		scope.OrgID = orgID
		scope.Role = mem.RoleName
		next(w, r.WithContext(tenancy.WithScope(r.Context(), scope)))
	})
}

func (s *Server) handleRegisterCluster(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in repository.CreateClusterInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	c, err := s.clusters.RegisterCluster(r.Context(), scope.OrgID, in)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.registered", "cluster", c.ID, "success", `{"slug":"`+c.Slug+`","replication_factor":`+strconv.Itoa(c.ReplicationFactor)+`}`) {
		return
	}
	writeJSON(w, http.StatusCreated, c)
}

func (s *Server) handleListClusters(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	filter := repository.ClusterFilter{
		ProjectID:       strings.TrimSpace(r.URL.Query().Get("project_id")),
		EnvironmentID:   strings.TrimSpace(r.URL.Query().Get("environment_id")),
		Status:          strings.TrimSpace(r.URL.Query().Get("status")),
		IncludeArchived: strings.EqualFold(r.URL.Query().Get("include_archived"), "true"),
	}
	page, err := s.clusters.ListClusters(r.Context(), scope.OrgID, filter, parsePageOpts(r))
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGetCluster(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	c, err := s.clusters.GetCluster(r.Context(), scope.OrgID, r.PathValue("clusterId"))
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, c)
}

func (s *Server) handleUpdateCluster(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")

	// Dedicated DTO strictly limits updatable metadata fields; unknown/protected
	// fields (observed_state, last_health_at, status, archived_at, org_id) are rejected.
	var in struct {
		Name              *string `json:"name"`
		Description       *string `json:"description"`
		Region            *string `json:"region"`
		GatewayURL        *string `json:"gateway_url"`
		ReplicationFactor *int    `json:"replication_factor"`
		DesiredState      *string `json:"desired_state"`
		ConfigJSON        *string `json:"config_json"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	c, err := s.clusters.UpdateClusterMetadata(r.Context(), scope.OrgID, clusterID, repository.UpdateClusterInput{
		Name:              in.Name,
		Description:       in.Description,
		Region:            in.Region,
		GatewayURL:        in.GatewayURL,
		ReplicationFactor: in.ReplicationFactor,
		DesiredState:      in.DesiredState,
		ConfigJSON:        in.ConfigJSON,
	})
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.updated", "cluster", c.ID, "success", "{}") {
		return
	}
	writeJSON(w, http.StatusOK, c)
}

func (s *Server) handleArchiveCluster(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	c, err := s.clusters.ArchiveCluster(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.archived", "cluster", c.ID, "success", "{}") {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"archived": true,
		"cluster":  c,
	})
}

func (s *Server) handleRegisterClusterNode(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var in repository.CreateNodeInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	n, err := s.clusters.RegisterNode(r.Context(), scope.OrgID, clusterID, in)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "node.registered", "node", n.ID, "success", `{"cluster_id":"`+clusterID+`"}`) {
		return
	}
	writeJSON(w, http.StatusCreated, n)
}

func (s *Server) handleListClusterNodes(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	page, err := s.clusters.ListNodes(r.Context(), scope.OrgID, r.PathValue("clusterId"), parsePageOpts(r))
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGetClusterNode(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	n, err := s.clusters.GetNode(r.Context(), scope.OrgID, r.PathValue("clusterId"), r.PathValue("nodeId"))
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, n)
}

func (s *Server) handleUpdateClusterNode(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	nodeID := r.PathValue("nodeId")

	var in struct {
		Name     *string `json:"name"`
		TCPAddr  *string `json:"tcp_addr"`
		HTTPAddr *string `json:"http_addr"`
		Role     *string `json:"role"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	n, err := s.clusters.UpdateNodeMetadata(r.Context(), scope.OrgID, clusterID, nodeID, repository.UpdateNodeInput{
		Name:     in.Name,
		TCPAddr:  in.TCPAddr,
		HTTPAddr: in.HTTPAddr,
		Role:     in.Role,
	})
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "node.updated", "node", n.ID, "success", `{"cluster_id":"`+clusterID+`"}`) {
		return
	}
	writeJSON(w, http.StatusOK, n)
}

type clusterHealthAPIResponse struct {
	ClusterID          string                       `json:"cluster_id"`
	Health             dataplane.ClusterHealthState `json:"health"`
	Stale              bool                         `json:"stale"`
	ObservedAt         *time.Time                   `json:"observed_at,omitempty"`
	LastSuccessAt      *time.Time                   `json:"last_success_at,omitempty"`
	RegisteredNodes    int                          `json:"registered_nodes"`
	ReachableNodes     int                          `json:"reachable_nodes"`
	HealthyVoters      int                          `json:"healthy_voters"`
	LeaderNodeID       *int64                       `json:"leader_node_id,omitempty"`
	Term               *uint64                      `json:"term,omitempty"`
	CommitIndex        *uint64                      `json:"commit_index,omitempty"`
	AppliedIndex       *uint64                      `json:"applied_index,omitempty"`
	MaxLogLag          *uint64                      `json:"max_log_lag,omitempty"`
	ObservedMembership *dataplane.MembershipInfo    `json:"observed_membership,omitempty"`
	Quorum             cluster.QuorumDecision       `json:"quorum"`
	Nodes              []dataplane.NodeHealth       `json:"nodes"`
	Gateway            *dataplane.GatewayHealth     `json:"gateway,omitempty"`
	Reasons            []string                     `json:"reasons,omitempty"`
	PollingError       string                       `json:"polling_error,omitempty"`
}

func (s *Server) buildHealthAPIResponse(
	cfg repository.Cluster,
	nodes []repository.ClusterNode,
	rep *dataplane.ClusterHealthReport,
	now time.Time,
) clusterHealthAPIResponse {
	activeRegistered := 0
	for _, n := range nodes {
		if n.Status != "removed" {
			activeRegistered++
		}
	}

	if rep == nil {
		dec := cluster.EvaluateQuorum(cfg, nodes, nil, cluster.OpStop, now)
		return clusterHealthAPIResponse{
			ClusterID:       cfg.ID,
			Health:          dataplane.HealthUnknown,
			Stale:           false,
			RegisteredNodes: activeRegistered,
			ReachableNodes:  0,
			HealthyVoters:   0,
			Quorum:          dec,
			Nodes:           []dataplane.NodeHealth{},
			Reasons:         []string{"no live observation collected yet; trigger health refresh"},
		}
	}

	reachable := 0
	for _, nh := range rep.Nodes {
		if nh.Reachable {
			reachable++
		}
	}
	snap := s.dp.BuildObservationSnapshot(*rep)
	dec := cluster.EvaluateQuorum(cfg, nodes, snap, cluster.OpStop, now)

	obsAt := rep.ObservedAt
	return clusterHealthAPIResponse{
		ClusterID:          cfg.ID,
		Health:             rep.Health,
		Stale:              rep.Stale,
		ObservedAt:         &obsAt,
		LastSuccessAt:      rep.LastSuccessAt,
		RegisteredNodes:    activeRegistered,
		ReachableNodes:     reachable,
		HealthyVoters:      dec.HealthyVoters,
		LeaderNodeID:       rep.LeaderNodeID,
		Term:               rep.Term,
		CommitIndex:        rep.CommitIndex,
		AppliedIndex:       rep.AppliedIndex,
		MaxLogLag:          rep.MaxLogLag,
		ObservedMembership: rep.ObservedMembership,
		Quorum:             dec,
		Nodes:              rep.Nodes,
		Gateway:            rep.Gateway,
		Reasons:            rep.Reasons,
		PollingError:       rep.PollingError,
	}
}

func (s *Server) handleGetClusterHealth(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) || s.dp == nil {
		if s.dp == nil {
			writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "data plane aggregator is not configured")
		}
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")

	cfg, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	nodesPage, err := s.clusters.ListNodes(r.Context(), scope.OrgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}

	now := time.Now().UTC()
	rep, ok, err := s.dp.GetCachedHealth(r.Context(), scope.OrgID, clusterID, now)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	var repPtr *dataplane.ClusterHealthReport
	if ok {
		repPtr = &rep
	}
	writeJSON(w, http.StatusOK, s.buildHealthAPIResponse(cfg, nodesPage.Items, repPtr, now))
}

func (s *Server) handleRefreshClusterHealth(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) || s.dp == nil {
		if s.dp == nil {
			writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "data plane aggregator is not configured")
		}
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")

	cfg, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	nodesPage, err := s.clusters.ListNodes(r.Context(), scope.OrgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}

	rep, err := s.dp.RefreshCluster(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.health_refreshed", "cluster", clusterID, "failure", "{}")
		s.writeClusterError(w, r, err)
		return
	}
	_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.health_refreshed", "cluster", clusterID, "success", `{"health":"`+string(rep.Health)+`"}`)
	writeJSON(w, http.StatusOK, s.buildHealthAPIResponse(cfg, nodesPage.Items, &rep, time.Now().UTC()))
}

func (s *Server) handleValidateClusterQuorum(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) || s.dp == nil {
		if s.dp == nil {
			writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "data plane aggregator is not configured")
		}
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")

	var in struct {
		Operation string `json:"operation"`
	}
	if r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, maxControlBodyBytes)
		decErr := decodeOptionalJSON(r.Body, &in)
		if decErr != nil {
			writeError(w, r, http.StatusBadRequest, "invalid_json", "invalid request body")
			return
		}
	}

	op := cluster.OpRestart
	if strings.TrimSpace(in.Operation) != "" {
		switch cluster.LifecycleOperation(strings.ToLower(strings.TrimSpace(in.Operation))) {
		case cluster.OpStop, cluster.OpRestart, cluster.OpPause, cluster.OpDelete, cluster.OpScaleDown:
			op = cluster.LifecycleOperation(strings.ToLower(strings.TrimSpace(in.Operation)))
		default:
			writeError(w, r, http.StatusBadRequest, "validation_error", "unsupported lifecycle operation")
			return
		}
	}

	now := time.Now().UTC()
	rep, hasObs, err := s.dp.GetCachedHealth(r.Context(), scope.OrgID, clusterID, now)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	var snap *cluster.ObservationSnapshot
	if hasObs {
		snap = s.dp.BuildObservationSnapshot(rep)
	}

	dec, err := s.clusters.ValidateLifecyclePreconditions(r.Context(), scope.OrgID, clusterID, op, snap)
	if err != nil && !errors.Is(err, repository.ErrPreconditionFailed) {
		s.writeClusterError(w, r, err)
		return
	}

	outcome := "success"
	if !dec.Allowed {
		outcome = "denied"
	}
	_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.quorum_validated", "cluster", clusterID, outcome, `{"operation":"`+string(op)+`"}`)

	var obsAt *time.Time
	if hasObs {
		t := rep.ObservedAt
		obsAt = &t
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"cluster_id":            clusterID,
		"operation":             op,
		"observation_available": hasObs,
		"stale":                 hasObs && rep.Stale,
		"observed_at":           obsAt,
		"decision":              dec,
	})
}

func decodeOptionalJSON(body io.Reader, dst any) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

func (s *Server) writeClusterError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, repository.ErrQuotaExceeded) {
		writeError(w, r, http.StatusConflict, "quota_exceeded", err.Error())
		return
	}
	s.writeRepoError(w, r, err)
}

type nodeConsoleItem struct {
	ClusterID            string                               `json:"cluster_id"`
	ClusterName          string                               `json:"cluster_name"`
	ClusterSlug          string                               `json:"cluster_slug"`
	ClusterHealth        dataplane.ClusterHealthState         `json:"cluster_health,omitempty"`
	Node                 repository.ClusterNode               `json:"node"`
	ObservationAvailable bool                                 `json:"observation_available"`
	Stale                bool                                 `json:"stale"`
	ObservedAt           *time.Time                           `json:"observed_at,omitempty"`
	LastSuccessAt        *time.Time                           `json:"last_success_at,omitempty"`
	Reachable            bool                                 `json:"reachable"`
	ObservedRole         string                               `json:"observed_role,omitempty"`
	ObservedMemberRole   string                               `json:"observed_member_role,omitempty"` // voter | learner | unknown
	IsVoter              *bool                                `json:"is_voter,omitempty"`
	IsLearner            *bool                                `json:"is_learner,omitempty"`
	Leader               *uint64                              `json:"leader,omitempty"`
	HasLeader            *bool                                `json:"has_leader,omitempty"`
	Term                 *uint64                              `json:"term,omitempty"`
	CommitIndex          *uint64                              `json:"commit_index,omitempty"`
	AppliedIndex         *uint64                              `json:"applied_index,omitempty"`
	LastLogIndex         *uint64                              `json:"last_log_index,omitempty"`
	LogLag               *uint64                              `json:"log_lag,omitempty"`
	MatchIndex           *uint64                              `json:"match_index,omitempty"`
	NextIndex            *uint64                              `json:"next_index,omitempty"`
	PeerLag              *uint64                              `json:"peer_lag,omitempty"`
	ReplicationProgress  []dataplane.ReplicationProgressEntry `json:"replication_progress,omitempty"`
	Error                string                               `json:"error,omitempty"`
}

func (s *Server) handleListOrgNodes(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	filterClusterID := strings.TrimSpace(r.URL.Query().Get("cluster_id"))
	if filterClusterID != "" {
		if _, ok := validateAPIIdentifier("cluster_id", filterClusterID); !ok {
			writeError(w, r, http.StatusBadRequest, "validation_error", "invalid cluster_id filter")
			return
		}
	}

	var clusters []repository.Cluster
	if filterClusterID != "" {
		cl, err := s.clusters.GetCluster(r.Context(), scope.OrgID, filterClusterID)
		if err != nil {
			s.writeClusterError(w, r, err)
			return
		}
		clusters = []repository.Cluster{cl}
	} else {
		clPage, err := s.clusters.ListClusters(r.Context(), scope.OrgID, repository.ClusterFilter{}, repository.ListOptions{Limit: 100})
		if err != nil {
			s.writeClusterError(w, r, err)
			return
		}
		clusters = clPage.Items
	}

	now := time.Now().UTC()
	items := make([]nodeConsoleItem, 0)
	for _, cl := range clusters {
		nodesPage, err := s.clusters.ListNodes(r.Context(), scope.OrgID, cl.ID, repository.ListOptions{Limit: 100})
		if err != nil {
			s.writeClusterError(w, r, err)
			return
		}
		var rep *dataplane.ClusterHealthReport
		if s.dp != nil {
			if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("refresh")), "true") {
				if rRep, rErr := s.dp.RefreshCluster(r.Context(), scope.OrgID, cl.ID); rErr == nil {
					rep = &rRep
				}
			}
			if rep == nil {
				if cRep, ok, cErr := s.dp.GetCachedHealth(r.Context(), scope.OrgID, cl.ID, now); cErr == nil && ok {
					rep = &cRep
				}
			}
		}

		liveByRaftID := make(map[int64]dataplane.NodeHealth)
		leaderProgressByRaftID := make(map[uint64]dataplane.ReplicationProgressEntry)
		if rep != nil {
			for _, nh := range rep.Nodes {
				liveByRaftID[nh.RaftNodeID] = nh
				if nh.Reachable && nh.Role == "leader" {
					for _, rp := range nh.ReplicationProgress {
						leaderProgressByRaftID[rp.NodeID] = rp
					}
				}
			}
		}

		for _, n := range nodesPage.Items {
			item := nodeConsoleItem{
				ClusterID:   cl.ID,
				ClusterName: cl.Name,
				ClusterSlug: cl.Slug,
				Node:        n,
			}
			if rep != nil {
				item.ClusterHealth = rep.Health
				item.Stale = rep.Stale
				if nh, ok := liveByRaftID[n.RaftNodeID]; ok {
					item.ObservationAvailable = true
					obsAt := nh.ObservedAt
					item.ObservedAt = &obsAt
					item.LastSuccessAt = nh.LastSuccessAt
					item.Reachable = nh.Reachable
					item.ObservedRole = nh.Role
					isV := nh.IsVoter
					isL := nh.IsLearner
					item.IsVoter = &isV
					item.IsLearner = &isL
					switch {
					case nh.IsVoter:
						item.ObservedMemberRole = "voter"
					case nh.IsLearner:
						item.ObservedMemberRole = "learner"
					case nh.Reachable:
						item.ObservedMemberRole = "non_member"
					default:
						item.ObservedMemberRole = "unknown"
					}
					item.Leader = nh.Leader
					item.HasLeader = nh.HasLeader
					item.Term = nh.Term
					item.CommitIndex = nh.CommitIndex
					item.AppliedIndex = nh.AppliedIndex
					item.LastLogIndex = nh.LastLogIndex
					item.LogLag = nh.LogLag
					item.ReplicationProgress = nh.ReplicationProgress
					item.Error = nh.Error
				}
				if rp, ok := leaderProgressByRaftID[uint64(n.RaftNodeID)]; ok {
					mIdx := rp.MatchIndex
					nIdx := rp.NextIndex
					lag := rp.Lag
					item.MatchIndex = &mIdx
					item.NextIndex = &nIdx
					item.PeerLag = &lag
				}
			}
			items = append(items, item)
		}
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].ClusterName != items[j].ClusterName {
			return items[i].ClusterName < items[j].ClusterName
		}
		return items[i].Node.RaftNodeID < items[j].Node.RaftNodeID
	})

	opts := parsePageOpts(r)
	total := len(items)
	start := opts.Offset
	if start > total {
		start = total
	}
	end := start + opts.Limit
	if end > total {
		end = total
	}
	writeJSON(w, http.StatusOK, repository.Page[nodeConsoleItem]{
		Items:  items[start:end],
		Total:  total,
		Limit:  opts.Limit,
		Offset: opts.Offset,
	})
}

func (s *Server) handleGetClusterDrift(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusters(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID, ok := validateAPIIdentifier("cluster_id", r.PathValue("clusterId"))
	if !ok {
		writeError(w, r, http.StatusBadRequest, "validation_error", "invalid clusterId path parameter")
		return
	}

	cfg, err := s.clusters.GetCluster(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	nodesPage, err := s.clusters.ListNodes(r.Context(), scope.OrgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}

	var activeOp *repository.ClusterOperation
	if s.ops != nil {
		opPage, opErr := s.ops.ListOperations(r.Context(), scope.OrgID, clusterID, repository.OperationFilter{}, repository.ListOptions{Limit: 20})
		if opErr == nil {
			for i := range opPage.Items {
				if !opPage.Items[i].State.IsTerminal() {
					cp := opPage.Items[i]
					activeOp = &cp
					break
				}
			}
		}
	}

	now := time.Now().UTC()
	var rep dataplane.ClusterHealthReport
	var hasObs bool
	if s.dp != nil {
		if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("refresh")), "true") {
			if !s.hasEffectivePermission(r.Context(), scope, rbac.PermClusterHealthRefresh) {
				writeError(w, r, http.StatusForbidden, "forbidden", "cluster:health:refresh permission required to force refresh")
				return
			}
			rRep, rErr := s.dp.RefreshCluster(r.Context(), scope.OrgID, clusterID)
			if rErr == nil {
				rep = rRep
				hasObs = true
			}
		}
		if !hasObs {
			cRep, okObs, cErr := s.dp.GetCachedHealth(r.Context(), scope.OrgID, clusterID, now)
			if cErr != nil {
				s.writeClusterError(w, r, cErr)
				return
			}
			if okObs {
				rep = cRep
				hasObs = true
			}
		}
	}

	in := cluster.DriftInput{
		Cluster:         cfg,
		RegisteredNodes: nodesPage.Items,
		ActiveOperation: activeOp,
		HasObservation:  hasObs,
	}
	if hasObs {
		obsAt := rep.ObservedAt
		in.ObservationStale = rep.Stale
		in.ObservedAt = &obsAt
		in.LastSuccessAt = rep.LastSuccessAt
		in.LeaderNodeID = rep.LeaderNodeID
		in.Term = rep.Term
		if rep.ObservedMembership != nil {
			m := cluster.MembershipInfo{Joint: rep.ObservedMembership.Joint}
			for _, v := range rep.ObservedMembership.Voters {
				m.Voters = append(m.Voters, cluster.MemberInfo{NodeID: v.NodeID, Addr: v.Addr, Role: v.Role})
			}
			for _, v := range rep.ObservedMembership.OldVoters {
				m.OldVoters = append(m.OldVoters, cluster.MemberInfo{NodeID: v.NodeID, Addr: v.Addr, Role: v.Role})
			}
			for _, l := range rep.ObservedMembership.Learners {
				m.Learners = append(m.Learners, cluster.MemberInfo{NodeID: l.NodeID, Addr: l.Addr, Role: l.Role})
			}
			in.ObservedMembership = &m
		}
		snap := s.dp.BuildObservationSnapshot(rep)
		if snap != nil {
			in.Nodes = snap.Nodes
		}
	}

	drift := cluster.EvaluateClusterDrift(in)
	if drift.Status == cluster.DriftStatusDrifted {
		codes := make([]string, 0, len(drift.Discrepancies))
		for _, d := range drift.Discrepancies {
			codes = append(codes, fmt.Sprintf("%s:%d", d.Code, d.RaftNodeID))
		}
		sig := string(drift.Status) + "|" + strings.Join(codes, ",")
		s.driftAuditMu.Lock()
		prevSig := s.lastDriftHash[clusterID]
		s.lastDriftHash[clusterID] = sig
		s.driftAuditMu.Unlock()
		if prevSig != sig {
			_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "cluster.drift_detected", "cluster", clusterID, "warning", fmt.Sprintf(`{"discrepancies":%d,"codes":%q}`, len(drift.Discrepancies), strings.Join(codes, ",")))
		}
	} else if drift.Status == cluster.DriftStatusInSync {
		s.driftAuditMu.Lock()
		delete(s.lastDriftHash, clusterID)
		s.driftAuditMu.Unlock()
	}

	writeJSON(w, http.StatusOK, drift)
}
