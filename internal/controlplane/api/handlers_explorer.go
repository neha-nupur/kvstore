package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
	"kvstore/internal/dpauth"
	"kvstore/internal/explorer"
	"kvstore/internal/shard"
)

const cpExplorerTimeout = 8 * time.Second

func (s *Server) registerExplorerRoutes() {
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/keys", s.requireClusterPerm(rbac.PermDataKeysList, s.handleCPDataListKeys))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/key", s.requireClusterPerm(rbac.PermDataRead, s.handleCPDataInspectKey))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/versions", s.requireClusterPerm(rbac.PermDataHistoryRead, s.handleCPDataKeyHistory))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/version", s.requireClusterPerm(rbac.PermDataHistoryRead, s.handleCPDataKeyVersion))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/compare", s.requireClusterPerm(rbac.PermDataHistoryRead, s.handleCPDataCompareVersions))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/metadata", s.requireClusterPerm(rbac.PermDataMetadataRead, s.handleCPDataKeyMetadata))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/transactions", s.requireClusterPerm(rbac.PermDataTxnsRead, s.handleCPDataListTxns))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/transactions/{txnId}", s.requireClusterPerm(rbac.PermDataTxnsRead, s.handleCPDataInspectTxn))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/shards/{shardId}/statistics", s.requireClusterPerm(rbac.PermDataMetadataRead, s.handleCPDataShardStats))
	s.mux.HandleFunc("GET /api/v2/clusters/{clusterId}/data/export", s.requireClusterPerm(rbac.PermDataExport, s.handleCPDataExport))
}

func (s *Server) explorerClient() *dataplane.Client {
	if s.dpClient != nil {
		return s.dpClient
	}
	if s.dp != nil {
		return s.dp.Client()
	}
	return nil
}

type explorerTargetSet struct {
	cluster    repository.Cluster
	gatewayURL string
	shardHTTPs map[string][]string
	nodeHTTPs  []string
	topology   *shard.TopologySnapshot
}

func (s *Server) resolveClusterExplorerTargets(ctx context.Context, orgID, clusterID string) (explorerTargetSet, error) {
	if s.clusters == nil {
		return explorerTargetSet{}, repository.ErrNotFound
	}
	cfg, err := s.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return explorerTargetSet{}, err
	}
	nodesPage, err := s.clusters.ListNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 200})
	if err != nil {
		return explorerTargetSet{}, err
	}

	out := explorerTargetSet{
		cluster:    cfg,
		gatewayURL: strings.TrimSpace(cfg.GatewayURL),
		shardHTTPs: make(map[string][]string),
	}
	for _, n := range nodesPage.Items {
		if n.Status == "removed" {
			continue
		}
		ep := strings.TrimSpace(n.HTTPAddr)
		if ep == "" {
			continue
		}
		if strings.EqualFold(n.Role, "gateway") && out.gatewayURL == "" {
			out.gatewayURL = ep
			continue
		}
		out.nodeHTTPs = append(out.nodeHTTPs, ep)
	}
	if s.sharding != nil {
		if topo, err := s.sharding.GetTopology(ctx, orgID, clusterID); err == nil {
			out.topology = &topo
			for _, sd := range topo.Shards {
				if len(sd.HTTPAddrs) > 0 {
					out.shardHTTPs[string(sd.ID)] = append([]string(nil), sd.HTTPAddrs...)
				}
			}
		} else if shards, err := s.sharding.ListShards(ctx, orgID, clusterID); err == nil {
			for _, sd := range shards {
				if len(sd.HTTPAddrs) > 0 {
					out.shardHTTPs[sd.ShardID] = append([]string(nil), sd.HTTPAddrs...)
				}
			}
		}
	}
	return out, nil
}

func (s *Server) selectEndpointsForKey(targets explorerTargetSet, key, shardOverride string) ([]string, string, uint64) {
	if shardOverride != "" {
		if eps := targets.shardHTTPs[shardOverride]; len(eps) > 0 {
			var ver uint64
			if targets.topology != nil {
				ver = targets.topology.Version
			}
			return eps, shardOverride, ver
		}
	}
	if targets.gatewayURL != "" {
		var ver uint64
		if targets.topology != nil {
			ver = targets.topology.Version
		}
		return []string{targets.gatewayURL}, "", ver
	}
	if targets.topology != nil {
		if sd, err := targets.topology.ResolveShard(key); err == nil && len(sd.HTTPAddrs) > 0 {
			return sd.HTTPAddrs, string(sd.ID), targets.topology.Version
		}
	}
	for sid, eps := range targets.shardHTTPs {
		if len(eps) > 0 {
			return eps, sid, 0
		}
	}
	return targets.nodeHTTPs, "", 0
}

func (s *Server) forwardSingleExplorerRequest(w http.ResponseWriter, r *http.Request, action, dpScope, dpPath, keyHint string) {
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	cli := s.explorerClient()
	if !s.requireClusters(w, r) || cli == nil {
		if cli == nil {
			writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "data plane client is not configured")
		}
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), cpExplorerTimeout)
	defer cancel()
	targets, err := s.resolveClusterExplorerTargets(ctx, scope.OrgID, clusterID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}

	shardOverride := strings.TrimSpace(r.URL.Query().Get("shard_id"))
	endpoints, shardID, _ := s.selectEndpointsForKey(targets, keyHint, shardOverride)
	if len(endpoints) == 0 {
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, action, "cluster", clusterID, "failure", `{"reason":"no_dataplane_endpoints"}`)
		writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "cluster has no reachable gateway or node HTTP endpoints registered")
		return
	}

	clientTopoVer := r.Header.Get("X-KV-Topology-Version")
	var lastErr error
	var raw dataplane.RawResponse
	succeeded := false
	for _, ep := range endpoints {
		resp, ferr := cli.FetchExplorerRaw(ctx, ep, dpPath, r.URL.RawQuery, scope.OrgID, clusterID, dpScope, clientTopoVer, 2<<20)
		if ferr != nil {
			lastErr = ferr
			continue
		}
		raw = resp
		succeeded = true
		if resp.StatusCode < 500 {
			break
		}
	}
	if !succeeded {
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, action, "cluster", clusterID, "failure", `{"reason":"dataplane_unreachable"}`)
		s.writeClusterError(w, r, lastErr)
		return
	}

	if raw.TopologyVersion != "" {
		w.Header().Set("X-KV-Topology-Version", raw.TopologyVersion)
	}
	ct := raw.ContentType
	if ct == "" {
		ct = "application/json; charset=utf-8"
	}
	w.Header().Set("Content-Type", ct)
	w.WriteHeader(raw.StatusCode)
	_, _ = w.Write(raw.Body)

	outcome := "success"
	if raw.StatusCode >= 400 {
		outcome = "failure"
	}
	meta, _ := json.Marshal(map[string]any{
		"status_code": raw.StatusCode,
		"shard_id":    shardID,
	})
	_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, action, "cluster", clusterID, outcome, string(meta))
}

func extractKeyHintFromQuery(r *http.Request) string {
	if k := r.URL.Query().Get("key"); k != "" {
		return k
	}
	return r.URL.Query().Get("key_b64")
}

func (s *Server) handleCPDataInspectKey(w http.ResponseWriter, r *http.Request) {
	s.forwardSingleExplorerRequest(w, r, "data.key.read", dpauth.ScopeDataRead, "/api/v1/data/key", extractKeyHintFromQuery(r))
}

func (s *Server) handleCPDataKeyHistory(w http.ResponseWriter, r *http.Request) {
	s.forwardSingleExplorerRequest(w, r, "data.history.read", dpauth.ScopeDataHistoryRead, "/api/v1/data/versions", extractKeyHintFromQuery(r))
}

func (s *Server) handleCPDataKeyVersion(w http.ResponseWriter, r *http.Request) {
	s.forwardSingleExplorerRequest(w, r, "data.version.read", dpauth.ScopeDataHistoryRead, "/api/v1/data/version", extractKeyHintFromQuery(r))
}

func (s *Server) handleCPDataCompareVersions(w http.ResponseWriter, r *http.Request) {
	s.forwardSingleExplorerRequest(w, r, "data.version.compare", dpauth.ScopeDataHistoryRead, "/api/v1/data/compare", extractKeyHintFromQuery(r))
}

func (s *Server) handleCPDataKeyMetadata(w http.ResponseWriter, r *http.Request) {
	s.forwardSingleExplorerRequest(w, r, "data.metadata.read", dpauth.ScopeDataMetadataRead, "/api/v1/data/metadata", extractKeyHintFromQuery(r))
}

func (s *Server) handleCPDataListTxns(w http.ResponseWriter, r *http.Request) {
	s.forwardSingleExplorerRequest(w, r, "data.transactions.list", dpauth.ScopeDataTxnsRead, "/api/v1/data/transactions", "")
}

func (s *Server) handleCPDataInspectTxn(w http.ResponseWriter, r *http.Request) {
	txnID := url.PathEscape(r.PathValue("txnId"))
	s.forwardSingleExplorerRequest(w, r, "data.transactions.read", dpauth.ScopeDataTxnsRead, "/api/v1/data/transactions/"+txnID, "")
}

func (s *Server) handleCPDataShardStats(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("shardId")
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	cli := s.explorerClient()
	if !s.requireClusters(w, r) || cli == nil {
		if cli == nil {
			writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "data plane client is not configured")
		}
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), cpExplorerTimeout)
	defer cancel()
	targets, err := s.resolveClusterExplorerTargets(ctx, scope.OrgID, clusterID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	endpoints, _, _ := s.selectEndpointsForKey(targets, "", sid)
	if len(endpoints) == 0 {
		writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "no endpoints registered for shard")
		return
	}
	path := "/api/v1/data/shards/" + url.PathEscape(sid) + "/statistics"
	var lastErr error
	for _, ep := range endpoints {
		raw, ferr := cli.FetchExplorerRaw(ctx, ep, path, r.URL.RawQuery, scope.OrgID, clusterID, dpauth.ScopeDataMetadataRead, r.Header.Get("X-KV-Topology-Version"), 1<<20)
		if ferr != nil {
			lastErr = ferr
			continue
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(raw.StatusCode)
		_, _ = w.Write(raw.Body)
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "data.shard.stats", "shard", sid, "success", "{}")
		return
	}
	s.writeClusterError(w, r, lastErr)
}

func (s *Server) handleCPDataListKeys(w http.ResponseWriter, r *http.Request) {
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	cli := s.explorerClient()
	if !s.requireClusters(w, r) || cli == nil {
		if cli == nil {
			writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "data plane client is not configured")
		}
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), cpExplorerTimeout)
	defer cancel()
	targets, err := s.resolveClusterExplorerTargets(ctx, scope.OrgID, clusterID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}

	// Gateway handles authoritative multi-shard scatter-gather natively.
	if targets.gatewayURL != "" {
		raw, ferr := cli.FetchExplorerRaw(ctx, targets.gatewayURL, "/api/v1/data/keys", r.URL.RawQuery, scope.OrgID, clusterID, dpauth.ScopeDataKeysList, r.Header.Get("X-KV-Topology-Version"), 2<<20)
		if ferr != nil {
			_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "data.keys.list", "cluster", clusterID, "failure", "{}")
			s.writeClusterError(w, r, ferr)
			return
		}
		if raw.TopologyVersion != "" {
			w.Header().Set("X-KV-Topology-Version", raw.TopologyVersion)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(raw.StatusCode)
		_, _ = w.Write(raw.Body)
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "data.keys.list", "cluster", clusterID, "success", `{"via":"gateway"}`)
		return
	}

	// Direct-shard scatter-gather fallback when no gateway is registered.
	if len(targets.shardHTTPs) == 0 && len(targets.nodeHTTPs) == 0 {
		writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "cluster has no registered HTTP endpoints")
		return
	}

	shardTargets := make(map[string][]string)
	shardFilter := strings.TrimSpace(r.URL.Query().Get("shard_id"))
	if len(targets.shardHTTPs) > 0 {
		for sid, eps := range targets.shardHTTPs {
			if shardFilter != "" && sid != shardFilter {
				continue
			}
			shardTargets[sid] = eps
		}
	} else {
		shardTargets["default"] = targets.nodeHTTPs
	}

	type sResult struct {
		sid string
		res *explorer.KeyListResult
		err error
	}
	results := make([]sResult, 0, len(shardTargets))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for sid, eps := range shardTargets {
		sid := sid
		eps := eps
		wg.Add(1)
		go func() {
			defer wg.Done()
			var res explorer.KeyListResult
			var lastErr error
			for _, ep := range eps {
				raw, ferr := cli.FetchExplorerRaw(ctx, ep, "/api/v1/data/keys", r.URL.RawQuery, scope.OrgID, clusterID, dpauth.ScopeDataKeysList, "", 2<<20)
				if ferr != nil {
					lastErr = ferr
					continue
				}
				if raw.StatusCode != http.StatusOK {
					lastErr = fmt.Errorf("shard %s returned HTTP %d", sid, raw.StatusCode)
					continue
				}
				if uerr := json.Unmarshal(raw.Body, &res); uerr != nil {
					lastErr = uerr
					continue
				}
				lastErr = nil
				break
			}
			mu.Lock()
			if lastErr != nil {
				results = append(results, sResult{sid: sid, err: lastErr})
			} else {
				cp := res
				results = append(results, sResult{sid: sid, res: &cp})
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	merged := explorer.KeyListResult{
		Limit:       explorer.DefaultPageSize,
		Consistency: explorer.ConsistencyLocal,
		CursorModel: "controlplane_multi_shard_best_effort",
	}
	if lim, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && lim > 0 && lim <= explorer.MaxPageSize {
		merged.Limit = lim
	}
	for _, sr := range results {
		if sr.err != nil {
			merged.Partial = true
			merged.UnavailableShards = append(merged.UnavailableShards, sr.sid)
			merged.ShardStatuses = append(merged.ShardStatuses, explorer.ShardQueryStatus{ShardID: sr.sid, Available: false, Error: sr.err.Error()})
			merged.Warnings = append(merged.Warnings, fmt.Sprintf("shard %s unavailable: %v", sr.sid, sr.err))
			continue
		}
		merged.Consistency = sr.res.Consistency
		merged.KeysScanned += sr.res.KeysScanned
		if sr.res.HasMore {
			merged.HasMore = true
			if merged.NextCursor == "" {
				merged.NextCursor = sr.res.NextCursor
			}
		}
		merged.ShardStatuses = append(merged.ShardStatuses, explorer.ShardQueryStatus{ShardID: sr.sid, Available: true, Scanned: sr.res.KeysScanned, Returned: len(sr.res.Items)})
		for _, it := range sr.res.Items {
			it.ShardID = sr.sid
			merged.Items = append(merged.Items, it)
		}
	}
	sort.Slice(merged.Items, func(i, j int) bool { return merged.Items[i].Key < merged.Items[j].Key })
	if len(merged.Items) > merged.Limit {
		merged.Items = merged.Items[:merged.Limit]
		merged.HasMore = true
	}
	merged.Returned = len(merged.Items)
	_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "data.keys.list", "cluster", clusterID, "success", fmt.Sprintf(`{"partial":%v}`, merged.Partial))
	writeJSON(w, http.StatusOK, merged)
}

func (s *Server) handleCPDataExport(w http.ResponseWriter, r *http.Request) {
	scope, _ := tenancy.FromContext(r.Context())
	clusterID := r.PathValue("clusterId")
	cli := s.explorerClient()
	if !s.requireClusters(w, r) || cli == nil {
		if cli == nil {
			writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "data plane client is not configured")
		}
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	targets, err := s.resolveClusterExplorerTargets(ctx, scope.OrgID, clusterID)
	if err != nil {
		s.writeClusterError(w, r, err)
		return
	}
	endpoints, _, _ := s.selectEndpointsForKey(targets, "", strings.TrimSpace(r.URL.Query().Get("shard_id")))
	if len(endpoints) == 0 {
		writeError(w, r, http.StatusServiceUnavailable, "dataplane_unavailable", "no reachable export endpoint registered")
		return
	}
	_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "data.export.start", "cluster", clusterID, "success", "{}")
	var lastErr error
	for _, ep := range endpoints {
		raw, ferr := cli.FetchExplorerRaw(ctx, ep, "/api/v1/data/export", r.URL.RawQuery, scope.OrgID, clusterID, dpauth.ScopeDataExport, r.Header.Get("X-KV-Topology-Version"), explorer.MaxExportBytes+65536)
		if ferr != nil {
			lastErr = ferr
			continue
		}
		w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s-export.ndjson"`, clusterID))
		w.WriteHeader(raw.StatusCode)
		_, _ = w.Write(raw.Body)
		outcome := "success"
		if raw.StatusCode >= 400 {
			outcome = "failure"
		}
		_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "data.export.complete", "cluster", clusterID, outcome, fmt.Sprintf(`{"bytes":%d}`, len(raw.Body)))
		return
	}
	_ = s.audit(r, scope.OrgID, scope.ActorUserID, scope.ActorAPIKeyID, "data.export.complete", "cluster", clusterID, "failure", "{}")
	s.writeClusterError(w, r, lastErr)
}

var _ = errors.Is
