// Command kvgateway is a lightweight HTTP router in front of multiple
// independent kvnode raft clusters ("shards"), as designed in PLAN.md §6.3.
//
// Scope, stated explicitly (see also internal/shard's package doc): each
// shard is a fully independent raft cluster. kvgateway computes which
// shard a key belongs to via rendezvous hashing and forwards the request
// there using the same internal/client leader-discovery logic every other
// entry point in this project uses. There is NO cross-shard atomic
// transaction support — a /api/v1/txn whose ops span more than one shard
// is rejected with a clear error, not silently applied non-atomically.
//
// kvgateway is deliberately a separate, smaller binary from kvnode rather
// than a mode of internal/httpapi.Server: that package's status/keys
// endpoints assume a local raft.Node and storage.Engine, which a pure
// router doesn't have. Keeping them separate avoids adding optional-nil
// branches to the already-tested per-node HTTP surface for a shape it was
// never designed around.
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"kvstore/internal/backup"
	"kvstore/internal/client"
	"kvstore/internal/dpauth"
	"kvstore/internal/metrics"
	"kvstore/internal/shard"
	"kvstore/internal/telemetry"
	"kvstore/internal/tlsutil"
	"kvstore/internal/transport"
)

// gatewayBackend routes each key to its shard's client.Client via the
// rendezvous-hash ring, and rejects any Txn whose ops don't all land on
// the same shard.
type gatewayBackend struct {
	topoMu        sync.RWMutex
	topoRefreshMu sync.Mutex
	topology      shard.TopologySnapshot
	topoUpdatedAt time.Time
	topoTTL       time.Duration
	topoRefresher func(context.Context) (shard.TopologySnapshot, error)
	ring          *shard.Ring
	clients       map[shard.ID]*client.Client
	tcpTLS        *tls.Config
	coord         *coordinator // nil until WithCoordinator is called (see main)
	coordDir      string

	clientAuth     *dpauth.Verifier
	requireAuth    bool
	allowInsecure  bool
	adminSecret    string
	adminNonceMu   sync.Mutex
	adminNonces    map[string]time.Time
	statusStaleDur time.Duration

	statusMu    sync.RWMutex
	statusCache map[shard.ID]shardObservedState
	pollMu      sync.Mutex
	polling     bool

	idemMu    sync.Mutex
	idemCache map[string]cachedIdemEntry

	metrics *metrics.Registry

	diagMu               sync.Mutex
	routingErrors        uint64
	staleTopologyRejects uint64
	fencedWritesRejected uint64
	duplicateWriteHits   uint64
	lastReloadError      string
}

type gatewayMemberDetail struct {
	NodeID   uint64 `json:"node_id"`
	Addr     string `json:"addr"`
	Role     string `json:"role"`
	RaftRole string `json:"raft_role"`
	IsLeader bool   `json:"is_leader,omitempty"`
}

type shardObservedState struct {
	Members    []string
	Details    []gatewayMemberDetail
	LeaderID   uint64
	Term       uint64
	Joint      bool
	Available  bool
	ObservedAt time.Time
	Error      string
}

// WithCoordinator attaches a 2PC coordinator for the /api/v1/xtxn
// cross-shard endpoint. Separate from newGatewayBackend because the
// coordinator needs a data directory and does crash-recovery I/O at
// construction time — callers that only need same-shard routing (most
// tests) can skip it entirely.
func (g *gatewayBackend) WithCoordinator(co *coordinator) *gatewayBackend {
	g.coord = co
	return g
}

func newGatewayBackend(m *shard.Map, cliTLS ...*tls.Config) *gatewayBackend {
	var tcpTLS *tls.Config
	if len(cliTLS) > 0 {
		tcpTLS = cliTLS[0]
	}
	clients := make(map[shard.ID]*client.Client, len(m.IDs()))
	for _, id := range m.IDs() {
		addrs, _ := m.Addrs(id)
		c := client.New(addrs)
		if tcpTLS != nil {
			c = c.WithTLS(tcpTLS)
		}
		clients[id] = c
	}
	return &gatewayBackend{
		topology:       initialTopologyFromMap(m),
		topoUpdatedAt:  time.Now().UTC(),
		topoTTL:        15 * time.Second,
		ring:           m.Ring(),
		clients:        clients,
		tcpTLS:         tcpTLS,
		adminNonces:    make(map[string]time.Time),
		statusStaleDur: 10 * time.Second,
		statusCache:    make(map[shard.ID]shardObservedState),
		idemCache:      make(map[string]cachedIdemEntry),
		metrics:        metrics.NewRegistry(),
	}
}

func (g *gatewayBackend) WithAuth(verifier *dpauth.Verifier, requireAuth, allowInsecureHTTP bool, adminSecret string) *gatewayBackend {
	g.clientAuth = verifier
	g.requireAuth = requireAuth
	g.allowInsecure = allowInsecureHTTP
	g.adminSecret = adminSecret
	return g
}

func (g *gatewayBackend) refreshAllShards(ctx context.Context) {
	g.pollMu.Lock()
	if g.polling {
		g.pollMu.Unlock()
		return
	}
	g.polling = true
	g.pollMu.Unlock()
	defer func() {
		g.pollMu.Lock()
		g.polling = false
		g.pollMu.Unlock()
	}()

	topoSnapshot, cMap := g.currentTopology()
	ids := make([]shard.ID, 0, len(topoSnapshot.Shards))
	for _, s := range topoSnapshot.Shards {
		ids = append(ids, s.ID)
	}
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for _, id := range ids {
		id := id
		c := cMap[id]
		if c == nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()

			now := time.Now().UTC()
			summary, err := c.InspectShardStatus(ctx)
			var st shardObservedState
			st.ObservedAt = now
			if err != nil {
				st.Available = false
				st.Error = err.Error()
			} else if summary == nil {
				st.Available = false
				st.Error = "shard returned no structured membership"
			} else {
				st.Available = true
				st.LeaderID = summary.Leader
				st.Term = summary.Term
				st.Joint = summary.Joint

				members := make([]string, 0, len(summary.Voters)+len(summary.Learners))
				details := make([]gatewayMemberDetail, 0, len(summary.Voters)+len(summary.Learners))
				for _, v := range summary.Voters {
					isLeader := summary.HasLeader && v.NodeID == summary.Leader
					raftRole := "follower"
					if isLeader {
						raftRole = "leader"
					}
					members = append(members, fmt.Sprintf("%d=%s (%s,%s)", v.NodeID, v.Addr, v.Role, raftRole))
					details = append(details, gatewayMemberDetail{
						NodeID:   v.NodeID,
						Addr:     v.Addr,
						Role:     v.Role,
						RaftRole: raftRole,
						IsLeader: isLeader,
					})
				}
				for _, l := range summary.Learners {
					members = append(members, fmt.Sprintf("%d=%s (learner)", l.NodeID, l.Addr))
					details = append(details, gatewayMemberDetail{
						NodeID:   l.NodeID,
						Addr:     l.Addr,
						Role:     "learner",
						RaftRole: "learner",
					})
				}
				st.Members = members
				st.Details = details
			}
			g.statusMu.Lock()
			// Never overwrite good members with fabricated static config on failure; record explicit unavailable/error.
			g.statusCache[id] = st
			g.statusMu.Unlock()
		}()
	}
	wg.Wait()
}

func (g *gatewayBackend) StartMembershipPoller(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 3 * time.Second
	}
	if 3*interval > g.statusStaleDur {
		g.statusMu.Lock()
		g.statusStaleDur = 3 * interval
		g.statusMu.Unlock()
	}
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				g.refreshAllShards(pCtx)
				cancel()
			}
		}
	}()
}

// groupByShard partitions ops by the shard each key routes to — the first
// step of turning a flat op list into per-shard work for the coordinator.
func (g *gatewayBackend) groupByShard(ops []transport.KVOp) map[shard.ID][]transport.KVOp {
	out := make(map[shard.ID][]transport.KVOp)
	for _, op := range ops {
		id := g.ring.ShardFor(op.Key)
		out[id] = append(out[id], op)
	}
	return out
}

func (g *gatewayBackend) clientFor(key string) (shard.ID, *client.Client) {
	sd, cli, _, err := g.resolveKeyTarget(context.Background(), key, 0)
	if err != nil {
		g.topoMu.RLock()
		id := g.ring.ShardFor(key)
		c := g.clients[id]
		g.topoMu.RUnlock()
		return id, c
	}
	return sd.ID, cli
}

func (g *gatewayBackend) Get(ctx context.Context, key string) ([]byte, bool, error) {
	_, c := g.clientFor(key)
	return c.Get(ctx, key)
}

func (g *gatewayBackend) Put(ctx context.Context, key string, value []byte) error {
	_, c := g.clientFor(key)
	return c.Put(ctx, key, value)
}

func (g *gatewayBackend) Delete(ctx context.Context, key string) error {
	_, c := g.clientFor(key)
	return c.Delete(ctx, key)
}

// Txn requires every op to land on the same shard — cross-shard atomic
// transactions are an explicit non-goal (see package doc). Rejecting
// clearly here is far better than silently forwarding a partial,
// non-atomic multi-shard write.
func (g *gatewayBackend) Txn(ctx context.Context, ops []transport.KVOp) error {
	if len(ops) == 0 {
		return fmt.Errorf("kvgateway: txn requires at least one op")
	}
	firstShard, c := g.clientFor(ops[0].Key)
	for _, op := range ops[1:] {
		if s := g.ring.ShardFor(op.Key); s != firstShard {
			return fmt.Errorf(
				"kvgateway: txn spans multiple shards (key %q -> shard %s, key %q -> shard %s); cross-shard atomic transactions are not supported",
				ops[0].Key, firstShard, op.Key, s,
			)
		}
	}
	return c.Txn(ctx, ops)
}

const opTimeout = 5 * time.Second

// xtxnTimeout is longer than opTimeout: a cross-shard transaction does a
// full two-phase-commit round (durable log write, N prepares, durable
// decision, N resolves) rather than one shard round trip.
const xtxnTimeout = 15 * time.Second

// isMaxBytesError reports whether err came from an http.MaxBytesReader
// tripping its cap (mirrors internal/httpapi's helper; the concrete error
// type differs across Go versions, so match the documented message).
func isMaxBytesError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "request body too large")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (g *gatewayBackend) authorizeClient(w http.ResponseWriter, r *http.Request, requiredScope string) bool {
	if g.clientAuth == nil {
		if g.requireAuth {
			writeJSONError(w, http.StatusServiceUnavailable, "client authentication is required but verifier is not configured")
			return false
		}
		return true
	}
	if r.TLS == nil && !g.allowInsecure && !isLoopbackGatewayAddr(r.RemoteAddr) {
		writeJSONError(w, http.StatusForbidden, "TLS is required for non-loopback gateway client requests")
		return false
	}
	if q := r.URL.Query(); q.Get("token") != "" || q.Get("secret") != "" || q.Get("signature") != "" {
		writeJSONError(w, http.StatusUnauthorized, "credentials must not be supplied via query parameters")
		return false
	}
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authz, "Bearer ") {
		writeJSONError(w, http.StatusUnauthorized, "client authentication required")
		return false
	}
	tok := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
	if tok == "" {
		writeJSONError(w, http.StatusUnauthorized, "client authentication required")
		return false
	}
	if g.adminSecret != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(g.adminSecret)) == 1 {
		writeJSONError(w, http.StatusUnauthorized, "admin secret cannot be used as a client credential")
		return false
	}
	if _, err := g.clientAuth.Verify(tok, requiredScope); err != nil {
		switch {
		case errors.Is(err, dpauth.ErrMissingScope), errors.Is(err, dpauth.ErrTenantMismatch):
			writeJSONError(w, http.StatusForbidden, err.Error())
		default:
			writeJSONError(w, http.StatusUnauthorized, err.Error())
		}
		return false
	}
	return true
}

func (g *gatewayBackend) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "health requires GET")
		return
	}
	topo, _ := g.currentTopology()
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topo.Version, 10))
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                  "ok",
		"service":                 "kvgateway",
		"topology_version":        topo.Version,
		"routing_strategy":        topo.Strategy,
		"shard_count":             len(topo.Shards),
		"cross_shard_txn_enabled": g.coord != nil,
	})
}

func (g *gatewayBackend) handleKV(w http.ResponseWriter, r *http.Request) {
	reg := g.metricsRegistry()
	reg.Counter("gateway_kv_requests_total").Inc()
	stopKVTimer := reg.Histogram("gateway_kv_latency_ms").StartTimer()
	defer stopKVTimer()

	switch r.Method {
	case http.MethodGet:
		if !g.authorizeClient(w, r, dpauth.ScopeKVRead) {
			return
		}
	case http.MethodPut, http.MethodDelete:
		if !g.authorizeClient(w, r, dpauth.ScopeKVWrite) {
			return
		}
	}
	key := strings.TrimPrefix(r.URL.Path, "/api/v1/kv/")
	if key == "" {
		writeJSONError(w, http.StatusBadRequest, "missing key in path /api/v1/kv/{key}")
		return
	}
	if len(key) > maxKeyBytes {
		writeJSONError(w, http.StatusRequestURITooLong, fmt.Sprintf("key is %d bytes, cap is %d", len(key), maxKeyBytes))
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), opTimeout)
	defer cancel()

	sd, cli, topoVer, routeErr := g.resolveKeyTarget(ctx, key, clientVer)
	if routeErr != nil {
		g.writeRoutingError(w, topoVer, sd, routeErr)
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topoVer, 10))

	switch r.Method {
	case http.MethodGet:
		val, found, err := cli.Get(ctx, key)
		if err != nil {
			g.writeRoutingError(w, topoVer, sd, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"key":              key,
			"value":            string(val),
			"found":            found,
			"shard":            sd.ID,
			"topology_version": topoVer,
		})

	case http.MethodPut:
		r.Body = http.MaxBytesReader(w, r.Body, maxKVBodyBytes)
		rawBody, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			if isMaxBytesError(readErr) {
				writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds cap")
				return
			}
			writeJSONError(w, http.StatusBadRequest, "failed reading body: "+readErr.Error())
			return
		}
		reqHash := idempotencyDigest(r.Method, r.URL.Path, rawBody)
		idemScope, replayed := g.checkWriteIdempotency(w, r, reqHash)
		if replayed {
			return
		}
		var body struct {
			Value string `json:"value"`
		}
		if err := json.Unmarshal(rawBody, &body); err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		if len(body.Value) > maxValueBytes {
			writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("value is %d bytes, cap is %d", len(body.Value), maxValueBytes))
			return
		}
		if err := cli.Put(ctx, key, []byte(body.Value)); err != nil {
			g.writeRoutingError(w, topoVer, sd, err)
			return
		}
		respObj := map[string]any{"ok": true, "shard": sd.ID, "topology_version": topoVer}
		g.recordWriteIdempotency(idemScope, reqHash, http.StatusOK, respObj)
		writeJSON(w, http.StatusOK, respObj)

	case http.MethodDelete:
		reqHash := idempotencyDigest(r.Method, r.URL.Path, nil)
		idemScope, replayed := g.checkWriteIdempotency(w, r, reqHash)
		if replayed {
			return
		}
		if err := cli.Delete(ctx, key); err != nil {
			g.writeRoutingError(w, topoVer, sd, err)
			return
		}
		respObj := map[string]any{"ok": true, "shard": sd.ID, "topology_version": topoVer}
		g.recordWriteIdempotency(idemScope, reqHash, http.StatusOK, respObj)
		writeJSON(w, http.StatusOK, respObj)

	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

type txnOpJSON struct {
	Kind  string `json:"kind"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

func (g *gatewayBackend) handleTxn(w http.ResponseWriter, r *http.Request) {
	if !g.authorizeClient(w, r, dpauth.ScopeKVWrite) {
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSONError(w, http.StatusMethodNotAllowed, "txn requires POST")
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	rawBody, readErr := io.ReadAll(http.MaxBytesReader(w, r.Body, maxTxnBodyBytes))
	if readErr != nil {
		if isMaxBytesError(readErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds cap")
			return
		}
		writeJSONError(w, http.StatusBadRequest, "failed reading body: "+readErr.Error())
		return
	}
	reqHash := idempotencyDigest(r.Method, r.URL.Path, rawBody)
	idemScope, replayed := g.checkWriteIdempotency(w, r, reqHash)
	if replayed {
		return
	}
	var body struct {
		Ops []txnOpJSON `json:"ops"`
	}
	if err := json.Unmarshal(rawBody, &body); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if len(body.Ops) == 0 {
		writeJSONError(w, http.StatusBadRequest, "txn requires at least one op")
		return
	}
	if len(body.Ops) > maxTxnOps {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("txn has %d ops, cap is %d", len(body.Ops), maxTxnOps))
		return
	}
	ops := make([]transport.KVOp, 0, len(body.Ops))
	for _, op := range body.Ops {
		switch op.Kind {
		case "put":
			if len(op.Key) > maxKeyBytes {
				writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("txn op key is %d bytes, cap is %d", len(op.Key), maxKeyBytes))
				return
			}
			if len(op.Value) > maxValueBytes {
				writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("txn op value is %d bytes, cap is %d", len(op.Value), maxValueBytes))
				return
			}
			ops = append(ops, transport.KVOp{Kind: transport.OpPut, Key: op.Key, Value: []byte(op.Value)})
		case "delete":
			ops = append(ops, transport.KVOp{Kind: transport.OpDelete, Key: op.Key})
		default:
			writeJSONError(w, http.StatusBadRequest, "unknown txn op kind: "+op.Kind)
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), opTimeout)
	defer cancel()
	grouped, topoVer, routeErr := g.groupByShardChecked(ctx, ops, clientVer)
	if routeErr != nil {
		g.writeRoutingError(w, topoVer, shard.ShardDescriptor{}, routeErr)
		return
	}
	if len(grouped) > 1 {
		keys := make([]shard.ID, 0, len(grouped))
		for id := range grouped {
			keys = append(keys, id)
		}
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("kvgateway: txn spans multiple shards %v; use /api/v1/xtxn", keys))
		return
	}
	var targetShard shard.ID
	for id := range grouped {
		targetShard = id
	}
	_, cMap := g.currentTopology()
	cli := cMap[targetShard]
	if cli == nil {
		g.writeRoutingError(w, topoVer, shard.ShardDescriptor{ID: targetShard}, shard.ErrShardUnavailable)
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topoVer, 10))
	if err := cli.Txn(ctx, ops); err != nil {
		if strings.Contains(err.Error(), "range fenced") {
			g.writeRoutingError(w, topoVer, shard.ShardDescriptor{ID: targetShard}, err)
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	respObj := map[string]any{"ok": true, "shard": targetShard, "topology_version": topoVer}
	g.recordWriteIdempotency(idemScope, reqHash, http.StatusOK, respObj)
	writeJSON(w, http.StatusOK, respObj)
}

// handleXTxn is the cross-shard counterpart to handleTxn: unlike
// /api/v1/txn, it accepts (and requires, to justify the overhead)
// transactions whose ops span more than one shard, executing them
// atomically via the coordinator's two-phase commit. See coordinator.go.
func (g *gatewayBackend) handleXTxn(w http.ResponseWriter, r *http.Request) {
	if !g.authorizeClient(w, r, dpauth.ScopeKVWrite) {
		return
	}
	if g.coord == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "cross-shard transactions are not enabled on this gateway (started without -data-dir)")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSONError(w, http.StatusMethodNotAllowed, "xtxn requires POST")
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	rawBody, readErr := io.ReadAll(http.MaxBytesReader(w, r.Body, maxTxnBodyBytes))
	if readErr != nil {
		if isMaxBytesError(readErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds cap")
			return
		}
		writeJSONError(w, http.StatusBadRequest, "failed reading body: "+readErr.Error())
		return
	}
	reqHash := idempotencyDigest(r.Method, r.URL.Path, rawBody)
	idemScope, replayed := g.checkWriteIdempotency(w, r, reqHash)
	if replayed {
		return
	}
	var body struct {
		Ops []txnOpJSON `json:"ops"`
	}
	if err := json.Unmarshal(rawBody, &body); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if len(body.Ops) == 0 {
		writeJSONError(w, http.StatusBadRequest, "xtxn requires at least one op")
		return
	}
	if len(body.Ops) > maxTxnOps {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("xtxn has %d ops, cap is %d", len(body.Ops), maxTxnOps))
		return
	}
	ops := make([]transport.KVOp, 0, len(body.Ops))
	for _, op := range body.Ops {
		if op.Key == "" {
			writeJSONError(w, http.StatusBadRequest, "xtxn op requires a non-empty key")
			return
		}
		if len(op.Key) > maxKeyBytes {
			writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("xtxn op key is %d bytes, cap is %d", len(op.Key), maxKeyBytes))
			return
		}
		switch op.Kind {
		case "put":
			if len(op.Value) > maxValueBytes {
				writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("xtxn op value is %d bytes, cap is %d", len(op.Value), maxValueBytes))
				return
			}
			ops = append(ops, transport.KVOp{Kind: transport.OpPut, Key: op.Key, Value: []byte(op.Value)})
		case "delete":
			ops = append(ops, transport.KVOp{Kind: transport.OpDelete, Key: op.Key})
		default:
			writeJSONError(w, http.StatusBadRequest, "unknown txn op kind: "+op.Kind)
			return
		}
	}

	g.metricsRegistry().Counter("gateway_xtxn_total").Inc()
	stopXTxnTimer := g.metricsRegistry().Histogram("gateway_xtxn_latency_ms").StartTimer()
	defer stopXTxnTimer()

	ctx, cancel := context.WithTimeout(r.Context(), xtxnTimeout)
	defer cancel()
	opsByShard, topoVer, routeErr := g.groupByShardChecked(ctx, ops, clientVer)
	if routeErr != nil {
		g.metricsRegistry().Counter("gateway_xtxn_aborted_total").Inc()
		g.writeRoutingError(w, topoVer, shard.ShardDescriptor{}, routeErr)
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topoVer, 10))
	if err := g.coord.ExecuteCrossShard(ctx, opsByShard); err != nil {
		g.metricsRegistry().Counter("gateway_xtxn_aborted_total").Inc()
		if strings.Contains(err.Error(), "range fenced") {
			g.writeRoutingError(w, topoVer, shard.ShardDescriptor{}, err)
			return
		}
		writeJSONError(w, http.StatusConflict, err.Error())
		return
	}
	g.metricsRegistry().Counter("gateway_xtxn_committed_total").Inc()

	shards := make([]string, 0, len(opsByShard))
	for id := range opsByShard {
		shards = append(shards, string(id))
	}
	respObj := map[string]any{"ok": true, "shards": shards, "topology_version": topoVer}
	g.recordWriteIdempotency(idemScope, reqHash, http.StatusOK, respObj)
	writeJSON(w, http.StatusOK, respObj)
}

func (g *gatewayBackend) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "status requires GET")
		return
	}
	if !g.authorizeClient(w, r, dpauth.ScopeStatusRead) {
		return
	}
	// Trigger bounded refresh when cache is cold or stale, without blocking indefinitely.
	topo, cMap := g.currentTopology()
	needsRefresh := false
	g.statusMu.RLock()
	if len(g.statusCache) < len(cMap) {
		needsRefresh = true
	} else {
		now := time.Now().UTC()
		for _, sd := range topo.Shards {
			obs, ok := g.statusCache[sd.ID]
			if !ok || now.Sub(obs.ObservedAt) > g.statusStaleDur {
				needsRefresh = true
				break
			}
		}
	}
	g.statusMu.RUnlock()
	if needsRefresh {
		pCtx, cancel := context.WithTimeout(r.Context(), 1500*time.Millisecond)
		g.refreshAllShards(pCtx)
		cancel()
	}

	type shardInfo struct {
		ID         string                `json:"id"`
		Members    []string              `json:"members"`
		Details    []gatewayMemberDetail `json:"details,omitempty"`
		LeaderID   uint64                `json:"leader_id,omitempty"`
		Term       uint64                `json:"term,omitempty"`
		Joint      bool                  `json:"joint,omitempty"`
		Available  bool                  `json:"available"`
		Stale      bool                  `json:"stale"`
		ObservedAt *time.Time            `json:"observed_at,omitempty"`
		Error      string                `json:"error,omitempty"`
	}
	now := time.Now().UTC()
	out := make([]shardInfo, 0, len(topo.Shards))
	g.statusMu.RLock()
	for _, sd := range topo.Shards {
		id := sd.ID
		obs, ok := g.statusCache[id]
		if !ok {
			out = append(out, shardInfo{
				ID:        string(id),
				Members:   []string{},
				Available: false,
				Stale:     true,
				Error:     "no live shard observation available",
			})
			continue
		}
		t := obs.ObservedAt
		stale := now.Sub(obs.ObservedAt) > g.statusStaleDur
		members := obs.Members
		if members == nil {
			members = []string{}
		}
		out = append(out, shardInfo{
			ID:         string(id),
			Members:    members,
			Details:    obs.Details,
			LeaderID:   obs.LeaderID,
			Term:       obs.Term,
			Joint:      obs.Joint,
			Available:  obs.Available,
			Stale:      stale,
			ObservedAt: &t,
			Error:      obs.Error,
		})
	}
	g.statusMu.RUnlock()
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topo.Version, 10))
	writeJSON(w, http.StatusOK, map[string]any{
		"shards":                  out,
		"shard_count":             len(out),
		"topology_version":        topo.Version,
		"routing_strategy":        topo.Strategy,
		"cross_shard_txn_enabled": g.coord != nil,
	})
}

func isLoopbackGatewayAddr(remoteAddr string) bool {
	if remoteAddr == "" {
		return false
	}
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	ip := net.ParseIP(strings.TrimSpace(strings.Trim(host, "[]")))
	return ip != nil && ip.IsLoopback()
}

func (g *gatewayBackend) WithCoordinatorDir(dir string) *gatewayBackend {
	g.coordDir = dir
	return g
}

func (g *gatewayBackend) verifyAdminHMAC(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	return g.verifyAdminHMACLimit(w, r, 4096)
}

func (g *gatewayBackend) verifyAdminHMACLimit(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, bool) {
	if g.adminSecret == "" {
		writeJSONError(w, http.StatusServiceUnavailable, "gateway admin secret is not configured")
		return nil, false
	}
	if r.TLS == nil && !g.allowInsecure && !isLoopbackGatewayAddr(r.RemoteAddr) {
		writeJSONError(w, http.StatusForbidden, "TLS is required for non-loopback gateway admin requests")
		return nil, false
	}
	tsRaw := r.Header.Get("X-KV-Timestamp")
	nonce := strings.TrimSpace(r.Header.Get("X-KV-Nonce"))
	sigHex := strings.TrimSpace(r.Header.Get("X-KV-Signature"))
	if tsRaw == "" || nonce == "" || sigHex == "" || len(nonce) > 128 {
		writeJSONError(w, http.StatusUnauthorized, "missing admin authentication headers")
		return nil, false
	}
	unixSec, err := strconv.ParseInt(strings.TrimSpace(tsRaw), 10, 64)
	if err != nil {
		writeJSONError(w, http.StatusUnauthorized, "invalid admin timestamp")
		return nil, false
	}
	now := time.Now().UTC()
	skew := now.Sub(time.Unix(unixSec, 0).UTC())
	if skew < 0 {
		skew = -skew
	}
	if skew > 60*time.Second {
		writeJSONError(w, http.StatusUnauthorized, "expired admin request timestamp")
		return nil, false
	}
	gotSig, err := hex.DecodeString(sigHex)
	if err != nil || len(gotSig) != sha256.Size {
		writeJSONError(w, http.StatusUnauthorized, "invalid admin signature")
		return nil, false
	}
	bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, maxBytes))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read request body")
		return nil, false
	}
	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	bodySum := sha256.Sum256(bodyBytes)
	canonical := strings.ToUpper(r.Method) + "\n" + r.URL.Path + "\n" + tsRaw + "\n" + nonce + "\n" + hex.EncodeToString(bodySum[:])
	mac := hmac.New(sha256.New, []byte(g.adminSecret))
	_, _ = mac.Write([]byte(canonical))
	if !hmac.Equal(gotSig, mac.Sum(nil)) {
		writeJSONError(w, http.StatusUnauthorized, "invalid admin signature")
		return nil, false
	}
	g.adminNonceMu.Lock()
	for k, exp := range g.adminNonces {
		if !now.Before(exp) {
			delete(g.adminNonces, k)
		}
	}
	if _, seen := g.adminNonces[nonce]; seen {
		g.adminNonceMu.Unlock()
		writeJSONError(w, http.StatusUnauthorized, "replayed admin request nonce")
		return nil, false
	}
	g.adminNonces[nonce] = now.Add(2 * time.Minute)
	g.adminNonceMu.Unlock()
	return bodyBytes, true
}

func (g *gatewayBackend) handleRevokeClientToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "revocations requires POST")
		return
	}
	bodyBytes, ok := g.verifyAdminHMAC(w, r)
	if !ok {
		return
	}

	var body struct {
		JTI       string `json:"jti"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.Unmarshal(bodyBytes, &body); err != nil || strings.TrimSpace(body.JTI) == "" {
		writeJSONError(w, http.StatusBadRequest, "valid jti is required")
		return
	}
	var exp time.Time
	if strings.TrimSpace(body.ExpiresAt) != "" {
		if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(body.ExpiresAt)); err == nil {
			exp = parsed
		} else {
			writeJSONError(w, http.StatusBadRequest, "invalid expires_at timestamp")
			return
		}
	}
	if g.clientAuth != nil {
		if err := g.clientAuth.Revoke(strings.TrimSpace(body.JTI), exp); err != nil {
			writeJSONError(w, http.StatusInternalServerError, "failed to record revocation")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "jti": strings.TrimSpace(body.JTI)})
}

func (g *gatewayBackend) handleExportCoordinatorWAL(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "coordinator-wal export requires GET")
		return
	}
	if _, ok := g.verifyAdminHMAC(w, r); !ok {
		return
	}
	if g.coord == nil || strings.TrimSpace(g.coordDir) == "" {
		writeJSONError(w, http.StatusServiceUnavailable, "gateway 2PC coordinator is not configured")
		return
	}
	raw, err := backup.ExportGatewayCoordinatorWAL(g.coordDir)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed reading coordinator WAL: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":              true,
		"coordinator_wal": raw,
		"size_bytes":      len(raw),
	})
}

type gatewaySecurityConfig struct {
	Env              string
	ListenAddr       string
	HTTPSEnabled     bool
	HTTPCertFile     string
	HTTPKeyFile      string
	HTTPClientCAFile string
	HTTPMinVersion   string
	TCPTLSEnabled    bool
	TCPCertFile      string
	TCPKeyFile       string
	TCPClientCAFile  string
	ClientAuthSecret string
	AdminSecret      string
	ShardsRaw        string
}

func validateGatewayPreflight(cfg gatewaySecurityConfig) (*tls.Config, *tls.Config, error) {
	if strings.TrimSpace(cfg.ShardsRaw) == "" {
		return nil, nil, errors.New("gateway preflight: -shards must not be empty")
	}
	if _, err := shard.ParseMap(cfg.ShardsRaw); err != nil {
		return nil, nil, fmt.Errorf("gateway preflight: invalid -shards: %w", err)
	}
	if _, _, err := net.SplitHostPort(strings.TrimSpace(cfg.ListenAddr)); err != nil {
		return nil, nil, fmt.Errorf("gateway preflight: invalid -http-listen %q: %w", cfg.ListenAddr, err)
	}
	isProd := strings.EqualFold(strings.TrimSpace(cfg.Env), "production")
	if strings.TrimSpace(cfg.Env) != "" && !isProd && !strings.EqualFold(strings.TrimSpace(cfg.Env), "development") {
		return nil, nil, fmt.Errorf("gateway preflight: unsupported -env %q (want development or production)", cfg.Env)
	}
	if !cfg.HTTPSEnabled {
		if strings.TrimSpace(cfg.HTTPCertFile) != "" || strings.TrimSpace(cfg.HTTPKeyFile) != "" || strings.TrimSpace(cfg.HTTPClientCAFile) != "" {
			return nil, nil, errors.New("gateway preflight: -http-tls-cert/-http-tls-key/-http-tls-client-ca require -http-tls")
		}
		if isProd {
			return nil, nil, errors.New("gateway preflight: production mode forbids plaintext HTTP; enable -http-tls with valid -http-tls-cert and -http-tls-key")
		}
		if !isLoopbackGatewayAddr(cfg.ListenAddr) {
			return nil, nil, fmt.Errorf("gateway preflight: plaintext HTTP listen on non-loopback address %q is forbidden without -http-tls", cfg.ListenAddr)
		}
	}
	var httpTLS *tls.Config
	if cfg.HTTPSEnabled {
		var err error
		httpTLS, err = tlsutil.BuildHTTPSServerTLSConfig(tlsutil.HTTPSOptions{
			CertFile:     cfg.HTTPCertFile,
			KeyFile:      cfg.HTTPKeyFile,
			ClientCAFile: cfg.HTTPClientCAFile,
			MinVersion:   cfg.HTTPMinVersion,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("gateway preflight: invalid HTTPS TLS config: %w", err)
		}
	}
	var tcpTLS *tls.Config
	if cfg.TCPTLSEnabled {
		if (strings.TrimSpace(cfg.TCPCertFile) == "") != (strings.TrimSpace(cfg.TCPKeyFile) == "") {
			return nil, nil, errors.New("gateway preflight: -tls-cert and -tls-key must both be set or both empty")
		}
		var err error
		tcpTLS, err = tlsutil.ClientTLSConfig(tlsutil.Config{
			CertFile:     cfg.TCPCertFile,
			KeyFile:      cfg.TCPKeyFile,
			ClientCAFile: cfg.TCPClientCAFile,
			InsecureSkip: !isProd && strings.TrimSpace(cfg.TCPCertFile) == "" && strings.TrimSpace(cfg.TCPClientCAFile) == "",
		})
		if err != nil {
			return nil, nil, fmt.Errorf("gateway preflight: invalid upstream TCP TLS config: %w", err)
		}
	}
	if isProd || strings.TrimSpace(cfg.ClientAuthSecret) != "" {
		if err := dpauth.ValidateDistinctSecret(cfg.ClientAuthSecret, cfg.AdminSecret, isProd); err != nil {
			return nil, nil, fmt.Errorf("gateway preflight: client auth config failed: %w", err)
		}
	}
	if isProd && len(strings.TrimSpace(cfg.AdminSecret)) < dpauth.MinProdSecretLen {
		return nil, nil, fmt.Errorf("gateway preflight: production mode requires -admin-secret / KVGATEWAY_ADMIN_SECRET >= %d bytes", dpauth.MinProdSecretLen)
	}
	return httpTLS, tcpTLS, nil
}

func envOrDefault(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envBool(k string) bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv(k)), "true")
}

func (g *gatewayBackend) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/health", g.handleHealth)
	mux.HandleFunc("/api/v1/kv/", g.handleKV)
	mux.HandleFunc("/api/v1/txn", g.handleTxn)
	mux.HandleFunc("/api/v1/xtxn", g.handleXTxn)
	mux.HandleFunc("/api/v1/status", g.handleStatus)
	mux.HandleFunc("/api/v1/metrics", g.handleMetricsProm)
	mux.HandleFunc("/api/v1/metrics.json", g.handleMetricsJSON)
	mux.HandleFunc("/api/v1/cluster/revocations", g.handleRevokeClientToken)
	mux.HandleFunc("/api/v1/cluster/coordinator-wal", g.handleExportCoordinatorWAL)
	mux.HandleFunc("/api/v1/cluster/topology/reload", g.handleTopologyReload)
	mux.HandleFunc("/api/v1/cluster/topology", g.handleGetTopology)
	mux.HandleFunc("/api/v1/cluster/xtxn/pending", g.handlePendingXTxns)
	mux.HandleFunc("/api/v1/data/", g.handleDataExplorer)
	return mux
}

func (g *gatewayBackend) handleMetricsProm(w http.ResponseWriter, r *http.Request) {
	if !g.authorizeClient(w, r, dpauth.ScopeMetricsRead) {
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = fmt.Fprint(w, g.metricsRegistry().RenderProm())
}

func (g *gatewayBackend) handleMetricsJSON(w http.ResponseWriter, r *http.Request) {
	if !g.authorizeClient(w, r, dpauth.ScopeMetricsRead) {
		return
	}
	writeJSON(w, http.StatusOK, g.metricsRegistry().Snapshot())
}

func (g *gatewayBackend) metricsRegistry() *metrics.Registry {
	if g.metrics == nil {
		g.metrics = metrics.NewRegistry()
	}
	return g.metrics
}

func (g *gatewayBackend) ShardAvailabilityCounts() (total, available, stale, pending2PC int) {
	topo, _ := g.currentTopology()
	total = len(topo.Shards)
	now := time.Now().UTC()
	g.statusMu.RLock()
	for _, sd := range topo.Shards {
		if obs, ok := g.statusCache[sd.ID]; ok {
			if obs.Available {
				available++
			}
			if now.Sub(obs.ObservedAt) > g.statusStaleDur {
				stale++
			}
		} else {
			stale++
		}
	}
	g.statusMu.RUnlock()
	if g.coord != nil {
		if list, err := g.coord.PendingTransactions(); err == nil {
			pending2PC = len(list)
		}
	}
	return total, available, stale, pending2PC
}

func main() {
	var (
		envFlag          = flag.String("env", envOrDefault("KVGATEWAY_ENV", "development"), "runtime environment: development|production (env KVGATEWAY_ENV)")
		preflightFlag    = flag.Bool("preflight", false, "run production/startup configuration preflight checks and exit")
		listenAddr       = flag.String("http-listen", envOrDefault("KVGATEWAY_HTTP_LISTEN", "127.0.0.1:8090"), "address for the gateway's HTTP/HTTPS API")
		shardsFlag       = flag.String("shards", os.Getenv("KVGATEWAY_SHARDS"), "shard map: shardID=addr1|addr2|addr3,shardID2=addr1|addr2|addr3 (see internal/shard.ParseMap)")
		dataDir          = flag.String("data-dir", os.Getenv("KVGATEWAY_DATA_DIR"), "directory for the coordinator's durable 2PC decision log; required to enable /api/v1/xtxn cross-shard transactions")
		httpTLSFlag      = flag.Bool("http-tls", envBool("KVGATEWAY_HTTP_TLS"), "enable native HTTPS on kvgateway (required in production)")
		httpTLSCert      = flag.String("http-tls-cert", os.Getenv("KVGATEWAY_HTTP_TLS_CERT"), "PEM certificate file for kvgateway HTTPS")
		httpTLSKey       = flag.String("http-tls-key", os.Getenv("KVGATEWAY_HTTP_TLS_KEY"), "PEM private key file for kvgateway HTTPS")
		httpTLSCA        = flag.String("http-tls-client-ca", os.Getenv("KVGATEWAY_HTTP_TLS_CLIENT_CA"), "optional PEM client CA file for kvgateway HTTPS mTLS")
		httpTLSMin       = flag.String("http-tls-min-version", envOrDefault("KVGATEWAY_HTTP_TLS_MIN_VERSION", "1.2"), "minimum TLS version for HTTPS: 1.2|1.3")
		tcpTLSFlag       = flag.Bool("tls", envBool("KVGATEWAY_TLS"), "enable TLS for upstream TCP shard connections")
		tcpTLSCert       = flag.String("tls-cert", os.Getenv("KVGATEWAY_TLS_CERT"), "PEM client certificate file for upstream shard TCP mTLS")
		tcpTLSKey        = flag.String("tls-key", os.Getenv("KVGATEWAY_TLS_KEY"), "PEM client private key file for upstream shard TCP mTLS")
		tcpTLSCA         = flag.String("tls-client-ca", os.Getenv("KVGATEWAY_TLS_CA"), "PEM CA file to verify upstream shard TCP certificates")
		clientAuthSecret = flag.String("client-auth-secret", os.Getenv("KVGATEWAY_CLIENT_AUTH_SECRET"), "dedicated HMAC signing secret for Data Plane KV client tokens (distinct from admin secret)")
		clientRevFile    = flag.String("client-auth-revocations", os.Getenv("KVGATEWAY_CLIENT_AUTH_REVOCATIONS"), "optional file path for persistent client credential revocations")
		adminSecret      = flag.String("admin-secret", os.Getenv("KVGATEWAY_ADMIN_SECRET"), "HMAC-SHA256 admin secret for revocation pushes to kvgateway")
		pollInterval     = flag.Duration("status-poll-interval", 3*time.Second, "background interval for live shard membership observation")
		telemetryURL     = flag.String("telemetry-url", os.Getenv("KVGATEWAY_TELEMETRY_URL"), "optional Control Plane base URL for asynchronous gateway telemetry shipping")
		telemetryOrgID   = flag.String("telemetry-org", os.Getenv("KVGATEWAY_TELEMETRY_ORG"), "organization ID bound to telemetry sender credentials")
		telemetryCluster = flag.String("telemetry-cluster", os.Getenv("KVGATEWAY_TELEMETRY_CLUSTER"), "cluster ID bound to telemetry sender credentials")
		telemetryInt     = flag.Duration("telemetry-interval", 10*time.Second, "gateway telemetry collection and push interval")
		telemetryToken   = flag.String("telemetry-token", os.Getenv("KVGATEWAY_TELEMETRY_TOKEN"), "short-lived dpauth Bearer token for gateway telemetry ingestion")
	)
	flag.Parse()

	httpTLS, tcpTLS, err := validateGatewayPreflight(gatewaySecurityConfig{
		Env:              *envFlag,
		ListenAddr:       *listenAddr,
		HTTPSEnabled:     *httpTLSFlag,
		HTTPCertFile:     *httpTLSCert,
		HTTPKeyFile:      *httpTLSKey,
		HTTPClientCAFile: *httpTLSCA,
		HTTPMinVersion:   *httpTLSMin,
		TCPTLSEnabled:    *tcpTLSFlag,
		TCPCertFile:      *tcpTLSCert,
		TCPKeyFile:       *tcpTLSKey,
		TCPClientCAFile:  *tcpTLSCA,
		ClientAuthSecret: *clientAuthSecret,
		AdminSecret:      *adminSecret,
		ShardsRaw:        *shardsFlag,
	})
	if err != nil {
		log.Fatalf("%v", err)
	}
	if *preflightFlag {
		fmt.Printf("kvgateway preflight OK (env=%s, https=%v, client_auth=%v, upstream_tcp_tls=%v)\n", *envFlag, *httpTLSFlag, strings.TrimSpace(*clientAuthSecret) != "", *tcpTLSFlag)
		return
	}

	m, err := shard.ParseMap(*shardsFlag)
	if err != nil {
		log.Fatalf("bad -shards: %v", err)
	}
	backend := newGatewayBackend(m, tcpTLS)
	isProd := strings.EqualFold(strings.TrimSpace(*envFlag), "production")
	var verifier *dpauth.Verifier
	if strings.TrimSpace(*clientAuthSecret) != "" {
		verifier, err = dpauth.NewSingleKeyVerifier(*clientAuthSecret, *clientRevFile)
		if err != nil {
			log.Fatalf("kvgateway: client auth verifier: %v", err)
		}
	}
	backend.WithAuth(verifier, isProd, false, *adminSecret)
	log.Printf("kvgateway: routing %d shards: %v (env=%s, https=%v, client_auth=%v)", len(m.IDs()), m.IDs(), *envFlag, *httpTLSFlag, verifier != nil)

	var coord *coordinator
	if strings.TrimSpace(*dataDir) != "" {
		var err error
		coord, err = newCoordinator(*dataDir, backend.clients, backend.ring)
		if err != nil {
			log.Fatalf("kvgateway: opening coordinator: %v", err)
		}
		defer func() { _ = coord.Close() }()
		recoverCtx, recoverCancel := context.WithTimeout(context.Background(), 60*time.Second)
		if err := coord.Recover(recoverCtx, *dataDir); err != nil {
			recoverCancel()
			log.Fatalf("kvgateway: coordinator recovery failed: %v", err)
		}
		recoverCancel()
		backend.WithCoordinator(coord).WithCoordinatorDir(*dataDir)
		log.Printf("kvgateway: cross-shard transactions enabled (decision log: %s)", *dataDir)
	} else {
		log.Printf("kvgateway: no -data-dir given, /api/v1/xtxn (cross-shard transactions) is disabled")
	}

	pollCtx, pollCancel := context.WithCancel(context.Background())
	defer pollCancel()
	backend.StartMembershipPoller(pollCtx, *pollInterval)

	var gwShipper *telemetry.Shipper
	if strings.TrimSpace(*telemetryURL) != "" && strings.TrimSpace(*telemetryOrgID) != "" && strings.TrimSpace(*telemetryCluster) != "" {
		var authAuth *dpauth.Authority
		if strings.TrimSpace(*clientAuthSecret) != "" {
			authAuth, _ = dpauth.NewAuthority(*clientAuthSecret)
		}
		if authAuth != nil || strings.TrimSpace(*telemetryToken) != "" {
			gwShipper = telemetry.NewShipper(telemetry.ShipperConfig{
				EndpointURL:     *telemetryURL,
				OrgID:           *telemetryOrgID,
				ClusterID:       *telemetryCluster,
				SenderID:        "gateway-primary",
				SenderRole:      "kvgateway",
				AuthAuthority:   authAuth,
				StaticToken:     *telemetryToken,
				CollectInterval: *telemetryInt,
				Metrics:         backend.metricsRegistry(),
				Sampler: func(now time.Time) []telemetry.Sample {
					return telemetry.CollectGatewaySamples(backend.metricsRegistry(), backend, now)
				},
			})
			gwShipper.Start(pollCtx)
		}
	}

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatalf("kvgateway: listen %s failed: %v", *listenAddr, err)
	}
	serveLn := ln
	if httpTLS != nil {
		serveLn = tls.NewListener(ln, httpTLS)
	}
	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           backend.handler(),
		TLSConfig:         httpTLS,
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(serveLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()
	scheme := "http"
	if httpTLS != nil {
		scheme = "https"
	}
	log.Printf("kvgateway: listening on %s://%s", scheme, ln.Addr().String())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	select {
	case serveErr := <-errCh:
		if serveErr != nil {
			log.Fatalf("kvgateway: serve failed: %v", serveErr)
		}
	case sig := <-sigCh:
		log.Printf("kvgateway: shutdown signal received (%s)", sig)
	}
	pollCancel()
	if gwShipper != nil {
		gwShipper.Stop()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("kvgateway: shutdown error: %v", err)
	}
}
