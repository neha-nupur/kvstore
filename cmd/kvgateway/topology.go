package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"kvstore/internal/client"
	"kvstore/internal/dpauth"
	"kvstore/internal/shard"
	"kvstore/internal/transport"
)

type cachedIdemEntry struct {
	ReqHash   string
	Status    int
	BodyJSON  []byte
	ExpiresAt time.Time
}

type gatewayRoutingStats struct {
	TopologyVersion      uint64    `json:"topology_version"`
	Strategy             string    `json:"strategy"`
	ShardCount           int       `json:"shard_count"`
	UpdatedAt            time.Time `json:"updated_at"`
	RoutingErrors        uint64    `json:"routing_errors"`
	StaleTopologyRejects uint64    `json:"stale_topology_rejects"`
	FencedWritesRejected uint64    `json:"fenced_writes_rejected"`
	DuplicateWriteHits   uint64    `json:"duplicate_write_hits"`
	LastReloadError      string    `json:"last_reload_error,omitempty"`
}

func initialTopologyFromMap(m *shard.Map) shard.TopologySnapshot {
	ids := m.IDs()
	descs := make([]shard.ShardDescriptor, 0, len(ids))
	for _, id := range ids {
		addrs, _ := m.Addrs(id)
		descs = append(descs, shard.ShardDescriptor{
			ID:           id,
			State:        shard.StateActive,
			OwnerEpoch:   1,
			TCPAddrs:     append([]string(nil), addrs...),
			ReplicaCount: len(addrs),
		})
	}
	snap := shard.TopologySnapshot{
		Version:   1,
		Strategy:  shard.StrategyHRW,
		Shards:    descs,
		UpdatedAt: time.Now().UTC(),
	}
	snap.Digest = snap.ComputeDigest()
	return snap
}

// WithTopologyRefresher attaches an optional pull callback invoked (rate-limited
// by ttl) when the topology cache is stale or a routing error suggests an update.
func (g *gatewayBackend) WithTopologyRefresher(fn func(context.Context) (shard.TopologySnapshot, error), ttl time.Duration) *gatewayBackend {
	g.topoMu.Lock()
	g.topoRefresher = fn
	if ttl > 0 {
		g.topoTTL = ttl
	}
	g.topoMu.Unlock()
	return g
}

// ReloadTopology validates and atomically installs a new versioned shard
// topology snapshot, rebuilding shard client pools and updating 2PC coordinator clients.
func (g *gatewayBackend) ReloadTopology(topo shard.TopologySnapshot) error {
	if err := topo.Validate(); err != nil {
		g.diagMu.Lock()
		g.lastReloadError = err.Error()
		g.diagMu.Unlock()
		return err
	}
	if topo.Strategy == "" {
		topo.Strategy = shard.StrategyHRW
	}
	if topo.Version == 0 {
		topo.Version = 1
	}

	g.topoMu.Lock()
	defer g.topoMu.Unlock()

	if topo.Version < g.topology.Version {
		err := fmt.Errorf("%w: new version %d < current version %d", shard.ErrStaleTopologyVersion, topo.Version, g.topology.Version)
		g.diagMu.Lock()
		g.lastReloadError = err.Error()
		g.diagMu.Unlock()
		return err
	}

	newClients := make(map[shard.ID]*client.Client, len(topo.Shards))
	newIDs := make([]shard.ID, 0, len(topo.Shards))
	for _, s := range topo.Shards {
		newIDs = append(newIDs, s.ID)
		c := client.New(s.TCPAddrs)
		if g.tcpTLS != nil {
			c = c.WithTLS(g.tcpTLS)
		}
		newClients[s.ID] = c
	}

	cp := topo.Clone()
	if cp.UpdatedAt.IsZero() {
		cp.UpdatedAt = time.Now().UTC()
	}
	cp.Digest = cp.ComputeDigest()

	g.topology = cp
	g.ring = shard.NewRing(newIDs)
	g.clients = newClients
	g.topoUpdatedAt = time.Now().UTC()
	if g.coord != nil {
		g.coord.SetClients(newClients)
	}

	g.statusMu.Lock()
	for id := range g.statusCache {
		if _, exists := newClients[id]; !exists {
			delete(g.statusCache, id)
		}
	}
	g.statusMu.Unlock()

	g.diagMu.Lock()
	g.lastReloadError = ""
	g.diagMu.Unlock()
	return nil
}

func (g *gatewayBackend) currentTopology() (shard.TopologySnapshot, map[shard.ID]*client.Client) {
	g.topoMu.RLock()
	defer g.topoMu.RUnlock()
	cp := make(map[shard.ID]*client.Client, len(g.clients))
	for k, v := range g.clients {
		cp[k] = v
	}
	return g.topology.Clone(), cp
}

func (g *gatewayBackend) maybeRefreshTopology(ctx context.Context, force bool) {
	g.topoMu.RLock()
	fn := g.topoRefresher
	updatedAt := g.topoUpdatedAt
	ttl := g.topoTTL
	g.topoMu.RUnlock()
	if fn == nil {
		return
	}
	if !force && ttl > 0 && time.Since(updatedAt) < ttl {
		return
	}
	if !g.topoRefreshMu.TryLock() {
		return
	}
	defer g.topoRefreshMu.Unlock()

	rCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if nextTopo, err := fn(rCtx); err == nil {
		_ = g.ReloadTopology(nextTopo)
	}
}

func parseClientTopoVersion(r *http.Request) (uint64, error) {
	raw := strings.TrimSpace(r.Header.Get("X-KV-Topology-Version"))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid X-KV-Topology-Version header")
	}
	return v, nil
}

func (g *gatewayBackend) resolveKeyTarget(ctx context.Context, key string, clientVer uint64) (shard.ShardDescriptor, *client.Client, uint64, error) {
	g.maybeRefreshTopology(ctx, false)

	g.topoMu.RLock()
	topo := g.topology
	cMap := g.clients
	if clientVer > topo.Version && g.topoRefresher != nil {
		g.topoMu.RUnlock()
		g.maybeRefreshTopology(ctx, true)
		g.topoMu.RLock()
		topo = g.topology
		cMap = g.clients
	}
	if err := topo.CheckClientVersion(clientVer); err != nil {
		ver := topo.Version
		g.topoMu.RUnlock()
		g.diagMu.Lock()
		g.staleTopologyRejects++
		g.diagMu.Unlock()
		return shard.ShardDescriptor{}, nil, ver, err
	}
	sd, err := topo.ResolveShard(key)
	ver := topo.Version
	cli := cMap[sd.ID]
	g.topoMu.RUnlock()

	if err != nil {
		if g.topoRefresher != nil {
			g.maybeRefreshTopology(ctx, true)
			g.topoMu.RLock()
			topo = g.topology
			cMap = g.clients
			sd2, err2 := topo.ResolveShard(key)
			ver = topo.Version
			cli = cMap[sd2.ID]
			g.topoMu.RUnlock()
			if err2 == nil && cli != nil {
				return sd2, cli, ver, nil
			}
		}
		return sd, nil, ver, err
	}
	if cli == nil {
		return sd, nil, ver, fmt.Errorf("%w: no client configured for shard %q", shard.ErrShardUnavailable, sd.ID)
	}
	return sd, cli, ver, nil
}

func (g *gatewayBackend) groupByShardChecked(ctx context.Context, ops []transport.KVOp, clientVer uint64) (map[shard.ID][]transport.KVOp, uint64, error) {
	g.maybeRefreshTopology(ctx, false)
	g.topoMu.RLock()
	topo := g.topology
	if err := topo.CheckClientVersion(clientVer); err != nil {
		ver := topo.Version
		g.topoMu.RUnlock()
		g.diagMu.Lock()
		g.staleTopologyRejects++
		g.diagMu.Unlock()
		return nil, ver, err
	}
	ver := topo.Version
	out := make(map[shard.ID][]transport.KVOp)
	for _, op := range ops {
		sd, err := topo.ResolveShard(op.Key)
		if err != nil {
			g.topoMu.RUnlock()
			return nil, ver, err
		}
		out[sd.ID] = append(out[sd.ID], op)
	}
	g.topoMu.RUnlock()
	return out, ver, nil
}

func (g *gatewayBackend) writeRoutingError(w http.ResponseWriter, ver uint64, sd shard.ShardDescriptor, err error) {
	if ver > 0 {
		w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(ver, 10))
	}
	g.diagMu.Lock()
	g.routingErrors++
	switch {
	case strings.Contains(err.Error(), "range fenced"):
		g.fencedWritesRejected++
	}
	g.diagMu.Unlock()
	reg := g.metricsRegistry()
	reg.Counter("gateway_routing_errors_total").Inc()
	if errors.Is(err, shard.ErrStaleTopologyVersion) {
		reg.Counter("gateway_stale_topology_rejects_total").Inc()
	}
	if strings.Contains(err.Error(), "range fenced") {
		reg.Counter("gateway_fenced_writes_rejected_total").Inc()
	}

	code := "shard_unavailable"
	status := http.StatusServiceUnavailable
	switch {
	case errors.Is(err, shard.ErrStaleTopologyVersion):
		code = "routing_stale"
		status = http.StatusConflict
	case errors.Is(err, shard.ErrUnknownShard):
		code = "unknown_shard"
		status = http.StatusNotFound
	case strings.Contains(err.Error(), "range fenced"):
		code = "shard_fenced"
		status = http.StatusConflict
	case sd.State == shard.StateMigrating:
		code = "shard_migrating"
	case sd.State == shard.StateCuttingOver:
		code = "shard_cutting_over"
	}
	writeJSON(w, status, map[string]any{
		"error":            err.Error(),
		"code":             code,
		"topology_version": ver,
		"shard_id":         sd.ID,
		"shard_state":      sd.State,
	})
}

func idempotencyDigest(method, path string, body []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(method))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(path))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

func (g *gatewayBackend) checkWriteIdempotency(w http.ResponseWriter, r *http.Request, digest string) (idemKey string, replayed bool) {
	idemKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		return "", false
	}
	if len(idemKey) > 128 {
		writeJSONError(w, http.StatusBadRequest, "Idempotency-Key exceeds 128 characters")
		return "", true
	}
	scopeKey := r.Method + "|" + r.URL.Path + "|" + idemKey
	now := time.Now().UTC()

	g.idemMu.Lock()
	defer g.idemMu.Unlock()
	if g.idemCache == nil {
		g.idemCache = make(map[string]cachedIdemEntry)
	}
	for k, e := range g.idemCache {
		if !now.Before(e.ExpiresAt) {
			delete(g.idemCache, k)
		}
	}
	if prev, ok := g.idemCache[scopeKey]; ok {
		if prev.ReqHash != digest {
			g.metricsRegistry().Counter("gateway_idempotency_conflicts_total").Inc()
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": "Idempotency-Key reused with different request payload",
				"code":  "idempotency_conflict",
			})
			return "", true
		}
		g.diagMu.Lock()
		g.duplicateWriteHits++
		g.diagMu.Unlock()
		g.metricsRegistry().Counter("gateway_duplicate_write_hits_total").Inc()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Idempotent-Replay", "true")
		w.WriteHeader(prev.Status)
		_, _ = w.Write(prev.BodyJSON)
		return "", true
	}
	return scopeKey, false
}

func (g *gatewayBackend) recordWriteIdempotency(scopeKey, digest string, status int, body any) {
	if scopeKey == "" {
		return
	}
	raw, _ := json.Marshal(body)
	now := time.Now().UTC()
	g.idemMu.Lock()
	defer g.idemMu.Unlock()
	if g.idemCache == nil {
		g.idemCache = make(map[string]cachedIdemEntry)
	}
	if len(g.idemCache) >= 4096 {
		for k := range g.idemCache {
			delete(g.idemCache, k)
			if len(g.idemCache) < 3500 {
				break
			}
		}
	}
	g.idemCache[scopeKey] = cachedIdemEntry{
		ReqHash:   digest,
		Status:    status,
		BodyJSON:  raw,
		ExpiresAt: now.Add(5 * time.Minute),
	}
}

func (g *gatewayBackend) handleTopologyReload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "topology reload requires POST")
		return
	}
	bodyBytes, ok := g.verifyAdminHMACLimit(w, r, 1<<20)
	if !ok {
		return
	}
	var topo shard.TopologySnapshot
	if err := json.Unmarshal(bodyBytes, &topo); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid topology JSON: "+err.Error())
		return
	}
	if err := g.ReloadTopology(topo); err != nil {
		if errors.Is(err, shard.ErrStaleTopologyVersion) {
			writeJSONError(w, http.StatusConflict, err.Error())
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	pCtx, cancel := context.WithTimeout(r.Context(), 1500*time.Millisecond)
	g.refreshAllShards(pCtx)
	cancel()

	cur, _ := g.currentTopology()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":               true,
		"topology_version": cur.Version,
		"strategy":         cur.Strategy,
		"shard_count":      len(cur.Shards),
		"digest":           cur.Digest,
	})
}

func (g *gatewayBackend) handleGetTopology(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "topology requires GET")
		return
	}
	if !g.authorizeClient(w, r, dpauth.ScopeStatusRead) {
		return
	}
	topo, _ := g.currentTopology()
	g.diagMu.Lock()
	stats := gatewayRoutingStats{
		TopologyVersion:      topo.Version,
		Strategy:             string(topo.Strategy),
		ShardCount:           len(topo.Shards),
		UpdatedAt:            topo.UpdatedAt,
		RoutingErrors:        g.routingErrors,
		StaleTopologyRejects: g.staleTopologyRejects,
		FencedWritesRejected: g.fencedWritesRejected,
		DuplicateWriteHits:   g.duplicateWriteHits,
		LastReloadError:      g.lastReloadError,
	}
	g.diagMu.Unlock()
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topo.Version, 10))
	writeJSON(w, http.StatusOK, map[string]any{
		"topology": topo,
		"stats":    stats,
	})
}

func (g *gatewayBackend) handlePendingXTxns(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "xtxn pending requires GET")
		return
	}
	if _, ok := g.verifyAdminHMACLimit(w, r, 4096); !ok {
		return
	}
	if g.coord == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":            true,
			"enabled":       false,
			"pending_count": 0,
		})
		return
	}
	pending, err := g.coord.PendingTransactions()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed reading coordinator WAL: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":            true,
		"enabled":       true,
		"pending_count": len(pending),
		"pending_txns":  pending,
	})
}
