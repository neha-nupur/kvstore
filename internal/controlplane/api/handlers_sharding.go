package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/sharding"
	"kvstore/internal/controlplane/tenancy"
	"kvstore/internal/shard"
)

func (s *Server) registerShardingRoutes() {
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/shards", s.requireClusterPerm(rbac.PermShardRead, s.handleListShards))
	s.mux.HandleFunc("PUT /api/v2/clusters/{clusterId}/shards/{shardId}", s.requireClusterPerm(rbac.PermShardWrite, s.handleUpsertShard))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/shards/{shardId}", s.requireClusterPerm(rbac.PermShardRead, s.handleGetShard))

	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/topology", s.requireClusterPerm(rbac.PermTopologyRead, s.handleGetClusterTopology))
	s.mux.HandleFunc("PUT /api/v2/clusters/{clusterId}/topology", s.requireClusterPerm(rbac.PermTopologyManage, s.handlePublishClusterTopology))

	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/placements", s.requireClusterPerm(rbac.PermShardRead, s.handleListShardPlacements))
	s.mux.HandleFunc("PUT /api/v2/clusters/{clusterId}/placements", s.requireClusterPerm(rbac.PermShardWrite, s.handleUpsertShardPlacement))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/placement/plan", s.requireClusterPerm(rbac.PermShardPlan, s.handlePlanShardPlacement))

	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/rebalance/dry-run", s.requireClusterPerm(rbac.PermShardPlan, s.handleDryRunRebalance))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/migrations", s.requireClusterPerm(rbac.PermShardRead, s.handleListShardMigrations))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/migrations", s.requireClusterPerm(rbac.PermShardRebalance, s.handleStartShardMigration))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/migrations/{migrationId}", s.requireClusterPerm(rbac.PermShardRead, s.handleGetShardMigration))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/migrations/{migrationId}/pause", s.requireClusterPerm(rbac.PermShardRebalance, s.handlePauseShardMigration))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/migrations/{migrationId}/resume", s.requireClusterPerm(rbac.PermShardRebalance, s.handleResumeShardMigration))
	s.mux.HandleFunc("POST /api/v2/clusters/{clusterId}/migrations/{migrationId}/cancel", s.requireClusterPerm(rbac.PermShardRebalance, s.handleCancelShardMigration))

	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/sharding/observability", s.requireClusterPerm(rbac.PermShardRead, s.handleShardingObservability))
}

func (s *Server) requireSharding(w http.ResponseWriter, r *http.Request) bool {
	if s.sharding == nil {
		writeError(w, r, http.StatusServiceUnavailable, "sharding_unavailable", "sharding service is not configured")
		return false
	}
	return true
}

func (s *Server) writeShardingError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, repository.ErrNotFound), errors.Is(err, shard.ErrUnknownShard):
		writeError(w, r, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, repository.ErrValidation), errors.Is(err, shard.ErrInvalidTopology):
		writeError(w, r, http.StatusBadRequest, "validation_error", err.Error())
	case errors.Is(err, repository.ErrConflict),
		errors.Is(err, repository.ErrClusterLocked),
		errors.Is(err, repository.ErrStaleWorker),
		errors.Is(err, shard.ErrInvalidStateChange),
		errors.Is(err, shard.ErrStaleTopologyVersion):
		writeError(w, r, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, repository.ErrPreconditionFailed):
		writeError(w, r, http.StatusUnprocessableEntity, "precondition_failed", err.Error())
	case errors.Is(err, dataplane.ErrUnreachable), errors.Is(err, dataplane.ErrEndpointRejected):
		writeError(w, r, http.StatusBadGateway, "dataplane_unreachable", err.Error())
	default:
		writeError(w, r, http.StatusInternalServerError, "sharding_error", err.Error())
	}
}

func (s *Server) handleListShards(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	items, err := s.sharding.ListShards(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleGetShard(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	rec, err := s.sharding.GetShard(r.Context(), scope.OrgID, r.PathValue("clusterId"), r.PathValue("shardId"))
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) handleUpsertShard(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	shardID := r.PathValue("shardId")
	var in struct {
		RaftGroup       string           `json:"raft_group"`
		KeyRangeStart   string           `json:"key_range_start"`
		KeyRangeEnd     string           `json:"key_range_end"`
		State           shard.ShardState `json:"state"`
		OwnerEpoch      uint64           `json:"owner_epoch"`
		TopologyVersion uint64           `json:"topology_version"`
		TCPAddrs        []string         `json:"tcp_addrs"`
		HTTPAddrs       []string         `json:"http_addrs"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	rec, err := s.sharding.UpsertShard(r.Context(), scope.OrgID, clusterID, repository.UpsertShardInput{
		ShardID:         shardID,
		RaftGroup:       in.RaftGroup,
		KeyRangeStart:   in.KeyRangeStart,
		KeyRangeEnd:     in.KeyRangeEnd,
		State:           in.State,
		OwnerEpoch:      in.OwnerEpoch,
		TopologyVersion: in.TopologyVersion,
		TCPAddrs:        in.TCPAddrs,
		HTTPAddrs:       in.HTTPAddrs,
	})
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) handleGetClusterTopology(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	snap, err := s.sharding.GetTopology(r.Context(), scope.OrgID, clusterID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			writeJSON(w, http.StatusOK, map[string]any{
				"configured": false,
				"cluster_id": clusterID,
				"history":    []repository.TopologyVersionRecord{},
				"ownership":  []repository.ShardOwnershipEvent{},
			})
			return
		}
		s.writeShardingError(w, r, err)
		return
	}
	history, _ := s.sharding.ListTopologyHistory(r.Context(), scope.OrgID, clusterID, 20)
	ownership, _ := s.sharding.ListOwnershipHistory(r.Context(), scope.OrgID, clusterID, 30)
	writeJSON(w, http.StatusOK, map[string]any{
		"configured": true,
		"topology":   snap,
		"history":    history,
		"ownership":  ownership,
	})
}

func (s *Server) handlePublishClusterTopology(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var snap shard.TopologySnapshot
	if !decodeJSONBody(w, r, &snap) {
		return
	}
	pub, err := s.sharding.PublishTopology(r.Context(), scope.OrgID, clusterID, snap)
	if err != nil {
		if errors.Is(err, dataplane.ErrUnreachable) || errors.Is(err, dataplane.ErrEndpointRejected) {
			writeJSON(w, http.StatusAccepted, map[string]any{"topology": pub, "gateway_reload_warning": err.Error()})
			return
		}
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"topology": pub})
}

func (s *Server) handleListShardPlacements(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	shardFilter := strings.TrimSpace(r.URL.Query().Get("shard_id"))
	items, err := s.sharding.ListPlacements(r.Context(), scope.OrgID, clusterID, shardFilter)
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleUpsertShardPlacement(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var in repository.UpsertShardPlacementInput
	if !decodeJSONBody(w, r, &in) {
		return
	}
	pl, err := s.sharding.UpsertPlacement(r.Context(), scope.OrgID, clusterID, in)
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, pl)
}

func (s *Server) handlePlanShardPlacement(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var req sharding.PlacementRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	plan, err := s.sharding.Planner().PlanPlacement(r.Context(), scope.OrgID, clusterID, req)
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (s *Server) handleDryRunRebalance(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var req sharding.RebalanceRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	res, err := s.sharding.DryRunRebalance(r.Context(), scope.OrgID, clusterID, req)
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleListShardMigrations(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.sharding.ListMigrations(r.Context(), scope.OrgID, r.PathValue("clusterId"), limit)
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (s *Server) handleStartShardMigration(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	var req sharding.RebalanceRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.IdempotencyKey) == "" {
		req.IdempotencyKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	mig, created, err := s.sharding.StartMigration(r.Context(), scope.OrgID, clusterID, req)
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	code := http.StatusAccepted
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, mig)
}

func (s *Server) handleGetShardMigration(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	mig, steps, err := s.sharding.GetMigrationDetail(r.Context(), scope.OrgID, r.PathValue("clusterId"), r.PathValue("migrationId"))
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"migration": mig, "steps": steps})
}

func (s *Server) handlePauseShardMigration(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	mig, err := s.sharding.PauseMigration(r.Context(), scope.OrgID, r.PathValue("clusterId"), r.PathValue("migrationId"))
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, mig)
}

func (s *Server) handleResumeShardMigration(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var body struct {
		CleanupSource bool `json:"cleanup_source"`
	}
	_ = decodeJSONBody(w, r, &body)
	mig, err := s.sharding.ResumeMigration(r.Context(), scope.OrgID, r.PathValue("clusterId"), r.PathValue("migrationId"), body.CleanupSource)
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, mig)
}

func (s *Server) handleCancelShardMigration(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	mig, err := s.sharding.CancelMigration(r.Context(), scope.OrgID, r.PathValue("clusterId"), r.PathValue("migrationId"))
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, mig)
}

func (s *Server) handleShardingObservability(w http.ResponseWriter, r *http.Request) {
	if !s.requireSharding(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	sum, err := s.sharding.GetObservability(r.Context(), scope.OrgID, r.PathValue("clusterId"))
	if err != nil {
		s.writeShardingError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sum)
}
