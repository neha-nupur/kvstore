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
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"kvstore/internal/client"
	"kvstore/internal/shard"
	"kvstore/internal/transport"
)

// gatewayBackend routes each key to its shard's client.Client via the
// rendezvous-hash ring, and rejects any Txn whose ops don't all land on
// the same shard.
type gatewayBackend struct {
	ring    *shard.Ring
	clients map[shard.ID]*client.Client
	coord   *coordinator // nil until WithCoordinator is called (see main)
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

func newGatewayBackend(m *shard.Map) *gatewayBackend {
	clients := make(map[shard.ID]*client.Client, len(m.IDs()))
	for _, id := range m.IDs() {
		addrs, _ := m.Addrs(id)
		clients[id] = client.New(addrs)
	}
	return &gatewayBackend{ring: m.Ring(), clients: clients}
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
	id := g.ring.ShardFor(key)
	return id, g.clients[id]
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

func (g *gatewayBackend) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/api/v1/kv/")
	if key == "" {
		writeJSONError(w, http.StatusBadRequest, "missing key in path /api/v1/kv/{key}")
		return
	}
	if len(key) > maxKeyBytes {
		writeJSONError(w, http.StatusRequestURITooLong, fmt.Sprintf("key is %d bytes, cap is %d", len(key), maxKeyBytes))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), opTimeout)
	defer cancel()

	switch r.Method {
	case http.MethodGet:
		val, found, err := g.Get(ctx, key)
		if err != nil {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		shardID, _ := g.clientFor(key)
		writeJSON(w, http.StatusOK, map[string]any{"key": key, "value": string(val), "found": found, "shard": shardID})

	case http.MethodPut:
		var body struct {
			Value string `json:"value"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxKVBodyBytes)
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			if isMaxBytesError(err) {
				writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds cap")
				return
			}
			writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		if len(body.Value) > maxValueBytes {
			writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("value is %d bytes, cap is %d", len(body.Value), maxValueBytes))
			return
		}
		if err := g.Put(ctx, key, []byte(body.Value)); err != nil {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})

	case http.MethodDelete:
		if err := g.Delete(ctx, key); err != nil {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})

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
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSONError(w, http.StatusMethodNotAllowed, "txn requires POST")
		return
	}
	var body struct {
		Ops []txnOpJSON `json:"ops"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxTxnBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		if isMaxBytesError(err) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds cap")
			return
		}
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
	if err := g.Txn(ctx, ops); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// handleXTxn is the cross-shard counterpart to handleTxn: unlike
// /api/v1/txn, it accepts (and requires, to justify the overhead)
// transactions whose ops span more than one shard, executing them
// atomically via the coordinator's two-phase commit. See coordinator.go.
func (g *gatewayBackend) handleXTxn(w http.ResponseWriter, r *http.Request) {
	if g.coord == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "cross-shard transactions are not enabled on this gateway (started without -data-dir)")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSONError(w, http.StatusMethodNotAllowed, "xtxn requires POST")
		return
	}
	var body struct {
		Ops []txnOpJSON `json:"ops"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxTxnBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		if isMaxBytesError(err) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds cap")
			return
		}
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

	opsByShard := g.groupByShard(ops)
	ctx, cancel := context.WithTimeout(r.Context(), xtxnTimeout)
	defer cancel()
	if err := g.coord.ExecuteCrossShard(ctx, opsByShard); err != nil {
		writeJSONError(w, http.StatusConflict, err.Error())
		return
	}

	shards := make([]string, 0, len(opsByShard))
	for id := range opsByShard {
		shards = append(shards, string(id))
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "shards": shards})
}

func (g *gatewayBackend) handleStatus(w http.ResponseWriter, r *http.Request) {
	type shardInfo struct {
		ID      string   `json:"id"`
		Members []string `json:"members"`
	}
	out := make([]shardInfo, 0, len(g.clients))
	for _, id := range g.ring.Shards() {
		out = append(out, shardInfo{ID: string(id)})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"shards": out, "shard_count": len(out),
		"cross_shard_txn_enabled": g.coord != nil,
	})
}

func main() {
	var (
		listenAddr = flag.String("http-listen", "127.0.0.1:8090", "address for the gateway's HTTP API")
		shardsFlag = flag.String("shards", "", "shard map: shardID=addr1|addr2|addr3,shardID2=addr1|addr2|addr3 (see internal/shard.ParseMap)")
		dataDir    = flag.String("data-dir", "", "directory for the coordinator's durable 2PC decision log; required to enable /api/v1/xtxn cross-shard transactions")
	)
	flag.Parse()

	if strings.TrimSpace(*shardsFlag) == "" {
		log.Fatalf("must supply -shards")
	}
	m, err := shard.ParseMap(*shardsFlag)
	if err != nil {
		log.Fatalf("bad -shards: %v", err)
	}
	backend := newGatewayBackend(m)
	log.Printf("kvgateway: routing %d shards: %v", len(m.IDs()), m.IDs())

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
		backend.WithCoordinator(coord)
		log.Printf("kvgateway: cross-shard transactions enabled (decision log: %s)", *dataDir)
	} else {
		log.Printf("kvgateway: no -data-dir given, /api/v1/xtxn (cross-shard transactions) is disabled")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/kv/", backend.handleKV)
	mux.HandleFunc("/api/v1/txn", backend.handleTxn)
	mux.HandleFunc("/api/v1/xtxn", backend.handleXTxn)
	mux.HandleFunc("/api/v1/status", backend.handleStatus)

	srv := &http.Server{Addr: *listenAddr, Handler: mux, ReadTimeout: 10 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("kvgateway: serve failed: %v", err)
		}
	}()
	log.Printf("kvgateway: listening on %s", *listenAddr)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh
	log.Printf("kvgateway: shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
