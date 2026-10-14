# kvstore — Project Structure & Implementation Plan

**Status as of this document:** everything in §6 is implemented and tested,
including §6.2 (raft `TransferLeadership`), which was the one item left
open in the previous revision of this document. The core distributed KV
store, observability, the AI layer, TLS (transport *and* client), the full
HTTP API + live dashboard, cross-node telemetry, leadership transfer (both
the raft-level primitive and its HTTP/dashboard/auto-transfer consumers),
and the sharding gateway are all implemented, tested against real
infrastructure (real sockets, real multi-node clusters, real TLS
handshakes — not mocks), and verified with live manual smoke tests of real
multi-node clusters, including one that transferred leadership between
real nodes over HTTP and confirmed data survived and the cluster kept
accepting writes afterward.

```
go build ./...   →  OK
go vet ./...     →  clean
go test ./... -race → all packages pass
```

There is no remaining unchecked item in §7's task checklist.

---

## 1. What this project is

A from-scratch distributed, transactional, replicated key-value store in Go,
with zero third-party dependencies (standard library only). It implements:

- **Raft consensus** (leader election, log replication, snapshotting,
  joint-consensus membership changes, leadership transfer hooks)
- **MVCC storage** with snapshot-isolation transactions and first-committer-wins
  conflict detection
- **Hybrid Logical Clocks (HLC)** for causally consistent timestamps across
  nodes
- **A write-ahead log (WAL)** with CRC-checked records for durability
- **A custom TCP wire protocol** (gob-encoded envelopes) for both raft RPCs
  and client requests, with automatic leader discovery/redirect
- **A fault-injection test harness** (simulated network partitions, crashes,
  message loss) used to validate correctness under adversarial conditions
- **An observability layer** (`internal/metrics`) and an **operational AI
  layer** (`internal/ai`): online anomaly detection, a leadership/load
  advisor, an adaptive auto-tuner, and a natural-language query engine with
  an optional real LLM backend
- **Optional TLS** for all TCP traffic (raft + client), self-signed cert
  generation for dev, real cert/key loading for production, and mutual TLS

At the time this section was first written, the following were planned and
specified but not yet built. They are listed here only for historical
context; as the status note at the top of this document states, all three
were completed during the build described in section 6:
- An HTTP/REST + Server-Sent-Events API (`internal/httpapi`) — now built,
  see section 6.1 and the README's "HTTP API, live dashboard" section.
- A live, embedded, zero-dependency web dashboard served by that API — now
  built, see `internal/httpapi/webui`.
- A sharding/routing gateway (`internal/shard`, `cmd/kvgateway`) so multiple
  independent raft clusters ("shards") can be addressed as one logical
  store — now built, see section 6.3 and the README's "Sharding" section.

---

## 2. Architecture at a glance

```mermaid
flowchart TB
    subgraph Client Side
        kvctl["cmd/kvctl (CLI)"]
        browser["Browser (dashboard)"]
        curl["curl / any HTTP client"]
    end

    subgraph "kvnode process (per cluster member)"
        httpapi["internal/httpapi\n(REST + SSE + dashboard)"]
        aiengine["internal/ai\nEngine (anomaly, advisor, tuner, NLP)"]
        client["internal/client\n(leader-seeking TCP client)"]
        transport["internal/transport\n(TCP server + client, optional TLS)"]
        raftnode["internal/raft\n(Node: election, replication, snapshots)"]
        storage["internal/storage\n(Engine: transactions, apply loop)"]
        mvcc["internal/mvcc\n(Store: versions, GC, conflict detection)"]
        wal["internal/wal"]
        hlc["internal/hlc"]
        metrics["internal/metrics\n(Registry)"]
        tlsutil["internal/tlsutil"]
    end

    kvctl -->|TCP protocol| transport
    browser -->|HTTP/SSE| httpapi
    curl -->|HTTP| httpapi
    httpapi --> client
    httpapi --> aiengine
    client --> transport
    transport --> raftnode
    transport --> storage
    raftnode --> storage
    storage --> mvcc
    raftnode --> wal
    aiengine -.->|StatsProvider, Executor\nadapters live in httpapi| metrics
    transport -.optional.-> tlsutil
```

**Dependency direction is a strict DAG**, enforced deliberately:
`ai` and `metrics` never import `raft`/`storage`/`transport`. Anything that
needs cluster internals (the AI engine's `StatsProvider`/`Executor`
interfaces) is satisfied by an *adapter* living in `internal/httpapi`, which
is allowed to depend on everything. This is what keeps `internal/ai` unit
testable with zero cluster setup (see `internal/ai/ai_test.go`).

---

## 3. Full directory structure (annotated)

```
kvstore/
├── go.mod                          go 1.22, module "kvstore", zero dependencies
├── README.md                       user-facing docs (update after httpapi lands)
├── PLAN.md                         this file
│
├── cmd/
│   ├── kvnode/
│   │   └── main.go                 ✅ works · 🚧 needs new flags (§6.5) for TLS/HTTP/AI
│   ├── kvctl/
│   │   └── main.go                 ✅ simple CLI: get/put/delete/status against a cluster
│   └── kvgateway/                  ⬜ EMPTY — sharding gateway binary, see §6.3
│
├── internal/
│   ├── hlc/
│   │   └── hlc.go                  ✅ Hybrid Logical Clock
│   │
│   ├── wal/
│   │   └── wal.go                  ✅ CRC-checked append-only log, replay on open
│   │
│   ├── raft/                       ✅ full Raft implementation, ~2000 LOC across:
│   │   ├── node.go                 Node struct, Options, Start/Stop, main loop
│   │   ├── election.go             RequestVote handling, election timers
│   │   ├── replication.go          AppendEntries, leader replication loop
│   │   ├── apply.go                commit-index advancement, apply to FSM
│   │   ├── propose.go              client proposal path (leader-only)
│   │   ├── confchange.go           joint-consensus membership changes
│   │   ├── snapshot.go             TakeSnapshot, StatusSnapshot, Status struct
│   │   ├── statemachine.go         FSM/StateMachine interface
│   │   ├── storage.go              OpenStorage: WAL + metadata + snapshot persistence
│   │   ├── rpc.go                  RPC arg/reply types (RequestVote/AppendEntries/...)
│   │   └── types.go                NodeID, LogEntry, Configuration, quorum math
│   │
│   ├── mvcc/
│   │   └── store.go                ✅ versioned KV store, snapshot isolation, GC,
│   │                                  ScanLatest (added for dashboard key browsing)
│   │
│   ├── storage/
│   │   └── engine.go                ✅ storage.Engine: wraps mvcc.Store as a raft FSM,
│   │                                  exposes Begin/Commit transaction API, background GC
│   │
│   ├── transport/                   ✅ TCP wire protocol
│   │   ├── protocol.go              Envelope/ClientRequest/ClientReply wire types
│   │   ├── server.go                Server: accepts conns, dispatches to raft/engine,
│   │   │                            WithTLS(cfg) — optional, nil = plaintext (unchanged)
│   │   ├── client_transport.go      TCPTransport: outbound calls, WithTLS(cfg)
│   │   └── tls_integration_test.go  ✅ real single-node cluster over TLS AND plaintext
│   │
│   ├── client/
│   │   └── client.go                ✅ Get/Put/Delete/Txn/Status with automatic leader
│   │                                  discovery + retry. 🚧 needs WithTLS (§6.4)
│   │
│   ├── fault/
│   │   ├── cluster.go               ✅ in-process multi-node test cluster builder
│   │   └── network.go               ✅ simulated network: partitions, drops, delays
│   │
│   ├── metrics/                     ✅ NEW — dependency-free instrumentation
│   │   ├── metrics.go               Counter, Gauge, Histogram (EWMA+Welford+buckets),
│   │   │                            Registry, Snapshot, RenderProm (Prometheus text)
│   │   └── metrics_test.go          ✅ 7 tests, concurrency-checked
│   │
│   ├── ai/                          ✅ NEW — operational intelligence layer
│   │   ├── types.go                 Insight, Severity, NodeObservation
│   │   ├── anomaly.go               AnomalyDetector: dual-EWMA online anomaly detection
│   │   ├── advisor.go               LeaderAdvisor: node scoring + transfer recommendation
│   │   ├── tuner.go                 AutoTuner: proportional controller for GC/snapshot params
│   │   ├── nlp.go                   NLQueryEngine: rule-based intent parser + Executor iface
│   │   ├── llm.go                   AnthropicBackend: optional real-LLM plan generation,
│   │   │                            whitelisted ops only, opt-in via ANTHROPIC_API_KEY
│   │   ├── engine.go                Engine: ties it all together, background Sample loop
│   │   └── ai_test.go               ✅ covers anomaly, advisor, tuner, nlp, engine
│   │
│   ├── tlsutil/                     ✅ NEW
│   │   ├── tlsutil.go               self-signed cert generation, Server/ClientTLSConfig,
│   │   │                            optional mutual TLS via ClientCAFile
│   │   └── tlsutil_test.go          ✅ handshake tests, untrusted-cert rejection test
│   │
│   ├── httpapi/                     ⬜ EMPTY — see §6.1 for the full build plan
│   │   └── webui/                   ⬜ EMPTY — dashboard HTML/CSS/JS goes here, embedded
│   │
│   ├── shard/                       ⬜ EMPTY — see §6.3 for the sharding design
│   │
│   └── config/                      ⬜ EMPTY — currently unused; see §6.6 for whether/how
│                                       to use it (recommendation: fold into cmd/kvnode flags
│                                       instead of adding an unnecessary package — see note)
│
└── test/                            ✅ end-to-end tests against real multi-node clusters
    ├── raft_basic_test.go           election, replication, snapshotting
    ├── membership_test.go           joint-consensus add/remove voter
    ├── fault_crash_test.go          node crash + recovery
    ├── fault_partition_test.go      network partition + healing, split-brain prevention
    └── mvcc_test.go                 snapshot isolation, write conflicts, ScanLatest
```

Total: ~6,900 lines of Go across 40 files, all under the standard library
(no `go.sum` — there is nothing to sum).

---

## 4. Design principles to preserve

These aren't style preferences — several existing tests and the fault
harness depend on them. Read this before changing anything.

1. **The AI layer never touches consensus.** `LeaderAdvisor.Evaluate`
   returns a `Recommendation`; nothing in `internal/ai` calls into raft.
   Acting on a recommendation (e.g. calling a future
   `Node.TransferLeadership`) is the caller's decision, made in
   `internal/httpapi` or `cmd/kvnode`, and should be opt-in
   (`-ai-auto-transfer`), never silently automatic.

2. **TLS is additive, never required.** Every TLS-aware API takes a
   `*tls.Config` that defaults to `nil` = plaintext. This is what let the
   entire pre-existing fault-injection suite (which dials raw loopback TCP)
   keep working untouched when TLS was added. Any new transport code must
   follow the same pattern.

3. **The LLM backend can only ever do what the rule engine could already
   do.** `AnthropicBackend.Plan` returns a `Plan` of whitelisted ops
   (`get`/`put`/`delete`/`status`/`keycount`); `NLQueryEngine.executePlan`
   validates every step against the same `Executor` interface the
   deterministic rules use. There is no "run arbitrary command" path. Any
   future LLM-backed feature (e.g. an "auto-remediate" mode) must go through
   an equally narrow, explicitly-validated interface — never raw exec.

4. **`internal/ai` and `internal/metrics` do not import raft/storage/
   transport/client.** This keeps them unit-testable without booting a
   cluster (see how fast `ai_test.go` and `metrics_test.go` run — no
   goroutine/network setup). If a new AI feature seems to need direct raft
   access, it needs a new method on the `StatsProvider`/`Executor`
   interfaces instead, implemented by the httpapi-layer adapter.

5. **Every new subsystem gets a real test, not a smoke test.** The bar set
   by the existing fault-injection suite is "does this survive a partition/
   crash/restart", not just "does it compile". `internal/tlsutil`'s tests,
   for example, do a real TLS handshake over a real socket, not a mock.

---

## 5. Reference: existing public APIs (for anyone wiring new code)

Only the signatures needed to build §6 are reproduced here — read the
source for full detail.

### `internal/raft`
```go
type Options struct {
    ID                 NodeID
    Addr               string
    ElectionTimeoutMin, ElectionTimeoutMax time.Duration
    HeartbeatInterval  time.Duration
    SnapshotThreshold  uint64
}
func NewNode(opts Options, storage *Storage, fsm StateMachine,
              transport Transport, initialConfig Configuration) (*Node, error)
func (n *Node) Start()
func (n *Node) Stop()
func (n *Node) StatusSnapshot() Status   // ID, Role, Term, Leader, HasLeader,
                                          // CommitIndex, LastApplied, LastLogIdx,
                                          // SnapshotIdx, Config
func (n *Node) OnLeaderChange(fn func(isLeader bool))
func (n *Node) Term() uint64
type Configuration struct{ Voters, OldVoters map[NodeID]string; Joint bool }
func (c Configuration) AllMembers() map[NodeID]string
```

### `internal/storage`
```go
func NewEngine(clock *hlc.Clock) *Engine
func (e *Engine) SetNode(n *raft.Node)
func (e *Engine) StartBackgroundGC(interval time.Duration)
func (e *Engine) StopBackgroundGC()
func (e *Engine) Store() *mvcc.Store
func (e *Engine) Begin(ctx context.Context) (*Txn, error)  // linearizable read via raft
func (t *Txn) Get(key string) ([]byte, bool)
func (t *Txn) Put(key string, value []byte)
func (t *Txn) Delete(key string)
func (t *Txn) Commit(ctx context.Context) (hlc.Timestamp, error)
func (t *Txn) Rollback()
```

### `internal/mvcc`
```go
func (s *Store) KeyCount() int
func (s *Store) VersionCount() int
func (s *Store) ScanLatest(prefix string, limit int) []KV   // NEW, for dashboard browsing
type KV struct{ Key string; Value []byte }
```

### `internal/transport`
```go
func NewServer(addr string, node *raft.Node, engine *storage.Engine) *Server
func (s *Server) WithTLS(cfg *tls.Config) *Server   // nil-safe, chainable
func (s *Server) Start() error
func (s *Server) Addr() string
func (s *Server) Stop() error

func NewTCPTransport() *TCPTransport
func (t *TCPTransport) WithTLS(cfg *tls.Config) *TCPTransport
func (t *TCPTransport) ClientCall(ctx, addr string, req ClientRequest) (*ClientReply, error)

type ClientRequest struct{ Op ClientOpKind; Key string; Value []byte; Ops []KVOp }
// OpGet, OpPut, OpDelete, OpTxn, OpStatus
type ClientReply struct {
    Value []byte; Found bool; CommitTs string
    LeaderHint string; NotLeader bool; Err string; StatusText string
}
```

### `internal/client`
```go
func New(addrs []string) *Client
func (c *Client) Get(ctx, key string) ([]byte, bool, error)
func (c *Client) Put(ctx, key string, value []byte) error
func (c *Client) Delete(ctx, key string) error
func (c *Client) Txn(ctx, ops []transport.KVOp) error
func (c *Client) Status(ctx, addr string) (string, error)
```

### `internal/tlsutil`
```go
type Config struct {
    CertFile, KeyFile, ClientCAFile, ServerName string
    InsecureSkip bool
    SelfSignedIP []net.IP
}
func ServerTLSConfig(cfg Config) (*tls.Config, error)  // loads or self-signs
func ClientTLSConfig(cfg Config) (*tls.Config, error)
func GenerateSelfSigned(ips []net.IP) (tls.Certificate, error)
```

### `internal/metrics`
```go
func NewRegistry() *Registry
func (r *Registry) Counter(name string) *Counter   // .Inc() / .Add(n) / .Value()
func (r *Registry) Gauge(name string) *Gauge       // .Set(v) / .Add(d) / .Value()
func (r *Registry) Histogram(name string) *Histogram // .Observe(v) / .StartTimer() func()
func (r *Registry) Snapshot() Snapshot   // Counters, Gauges, Histograms map[string]Stat
func (r *Registry) RenderProm() string   // Prometheus text exposition format
type Stat struct{ Count uint64; Sum,Min,Max,Mean,StdDev,EWMA,P50,P90,P99 float64 }
```

### `internal/ai`
```go
func NewEngine(cfg EngineConfig) *Engine
func DefaultEngineConfig() EngineConfig
func (e *Engine) Start(provider StatsProvider, interval time.Duration)
func (e *Engine) Stop()
func (e *Engine) Sample(snap metrics.Snapshot, obs []NodeObservation, versionCount int, wps float64)
func (e *Engine) RecentInsights(n int) []Insight
func (e *Engine) CurrentRecommendation() Recommendation
func (e *Engine) CurrentTuning() TuneResult
func (e *Engine) AnomalySeries() []SeriesSnapshot
func (e *Engine) Query(ctx context.Context, exec Executor, text string) QueryResult

// Implement these two in internal/httpapi to wire the engine to a live cluster:
type StatsProvider interface {
    MetricsSnapshot() metrics.Snapshot
    NodeObservations() []NodeObservation
    VersionCount() int
}
type Executor interface {
    Get(ctx, key string) (value string, found bool, err error)
    Put(ctx, key, value string) error
    Delete(ctx, key string) error
    KeyCount(ctx) (int, error)
    StatusText(ctx) (string, error)
    LeaderID(ctx) (uint64, bool, error)
    RecentAnomalies(ctx) []Insight
    CurrentRecommendation(ctx) Recommendation
}
type NodeObservation struct {
    NodeID uint64; IsLeader, IsReachable bool; Term, LogLag uint64
    LatencyEWMA, ErrorRate, QueueDepth float64
}

func NewAnthropicBackend(model string) *AnthropicBackend  // reads ANTHROPIC_API_KEY
```

---

## 6. Detailed implementation plan for the remaining work

Priority order, with rationale: HTTP API + dashboard first (it's the visible
deliverable and everything else, including sharding, benefits from having it
in place to test against). TLS-in-client and main.go wiring are prerequisites
that unblock the HTTP layer. Sharding is last because it's the least
correctness-critical relative to blast radius if rushed.

### 6.1 `internal/httpapi` — REST API, SSE stream, and dashboard

**Goal:** every node runs an HTTP server (default `:8080`, separate from the
raft/client TCP port) exposing a JSON REST API over the existing
`client.Client`, a live event stream, and the embedded dashboard.

#### File plan

```
internal/httpapi/
├── server.go       Server struct, NewServer, Start/Stop, route table
├── handlers_kv.go  GET/PUT/DELETE /api/v1/kv/{key}, POST /api/v1/txn,
│                   GET /api/v1/keys?prefix=&limit=
├── handlers_status.go   GET /api/v1/status, GET /api/v1/metrics(.json)
├── handlers_ai.go       GET /api/v1/ai/insights, GET /api/v1/ai/recommendation,
│                        GET /api/v1/ai/tuning, GET /api/v1/ai/anomalies,
│                        POST /api/v1/ai/query {"text": "..."}
├── sse.go               hub for GET /api/v1/events (text/event-stream)
├── adapter.go            executorAdapter (implements ai.Executor) and
│                          statsAdapter (implements ai.StatsProvider),
│                          both backed by *raft.Node, *storage.Engine,
│                          *client.Client, *metrics.Registry, *ai.Engine,
│                          and a peer-HTTP address map (see below)
├── peers.go              peer status polling for cross-node NodeObservations
├── webui.go               //go:embed webui and http.FileServer wiring
├── webui/
│   └── index.html         single-file dashboard: inline <style>/<script>,
│                           no external CDN, no build step
└── server_test.go         httptest-based tests for every handler
```

#### Why HTTP ops go through `client.Client`, not directly through `storage.Engine`

A GET on a non-leader node must be answerable (a distributed KV store's
HTTP API should work no matter which node you hit). The existing
`client.Client` already implements leader discovery + retry + redirect
correctly and is fully tested by the fault-injection suite. Re-implementing
that logic in the HTTP layer would duplicate consensus-adjacent complexity
for no benefit. So:

```go
// adapter.go
type executorAdapter struct {
    kv       *client.Client   // built once, at Server construction,
                              // from this node's known peer list
    node     *raft.Node       // for LeaderID/StatusText (informational only,
                              // no consistency requirement — reading this
                              // node's own raft state is always safe)
    aiEngine *ai.Engine
}
```

`GET/PUT/DELETE/Txn` handlers call `kv.Get/Put/Delete/Txn` — same code path
as `kvctl`. `status`/`keycount`/`leader` are answered from the *local* node's
`raft.Node.StatusSnapshot()` and `storage.Engine.Store().KeyCount()`
directly, since those are informational/local and don't need to go through
consensus.

#### Endpoint contract (v1)

| Method | Path | Body | Response | Notes |
|---|---|---|---|---|
| GET | `/api/v1/kv/{key}` | – | `{"key","value","found"}` | value is base64 in JSON |
| PUT | `/api/v1/kv/{key}` | `{"value": "<base64 or plain text>"}` | `{"ok": true}` | |
| DELETE | `/api/v1/kv/{key}` | – | `{"ok": true}` | |
| POST | `/api/v1/txn` | `{"ops":[{"kind":"put\|delete","key":"","value":""}]}` | `{"ok": true}` | maps to `transport.KVOp` |
| GET | `/api/v1/keys?prefix=&limit=` | – | `{"keys":[{"key","value"}]}` | uses `mvcc.Store.ScanLatest` on **this node only** — informational, not linearizable |
| GET | `/api/v1/status` | – | raft `Status` + node metadata, JSON | includes `self_ewma_latency_ms`, `self_error_rate`, `self_queue_depth`, `self_log_lag` — this is what peer polling (§ below) fetches |
| GET | `/api/v1/metrics` | – | Prometheus text (`Registry.RenderProm()`) | for real Prometheus scraping |
| GET | `/api/v1/metrics.json` | – | `metrics.Snapshot` JSON | for the dashboard |
| GET | `/api/v1/ai/insights?n=` | – | `[]ai.Insight` | |
| GET | `/api/v1/ai/recommendation` | – | `ai.Recommendation` | |
| GET | `/api/v1/ai/tuning` | – | `ai.TuneResult` | |
| GET | `/api/v1/ai/anomalies` | – | `[]ai.SeriesSnapshot` | |
| POST | `/api/v1/ai/query` | `{"text": "how many keys"}` | `ai.QueryResult` | goes through `ai.Engine.Query` |
| GET | `/api/v1/events` | – | `text/event-stream` | see below |
| GET | `/` , `/dashboard` | – | `text/html` | embedded dashboard |

All JSON error responses: `{"error": "message"}` with a non-2xx status.
Wrap every handler in a small middleware that (a) recovers panics into a 500
with the recovered value logged, never crashing the process, and (b) records
request count/latency/errors into the metrics registry under
`http_<method>_<route>` so the HTTP layer itself feeds the anomaly detector.

#### Live streaming: SSE, not WebSocket

Use **Server-Sent Events**, not WebSocket. Rationale: the dashboard only
needs server→browser push (metrics ticks, new insights, leadership changes)
— it never needs to push structured messages back over the same channel
(actions like PUT go through normal POST). SSE is trivial and robust with
only `net/http` (a `ResponseWriter` that supports `http.Flusher`, no
handshake/framing to implement correctly by hand), whereas a correct RFC 6455
WebSocket server from scratch is a meaningfully larger, easier-to-get-wrong
surface for equivalent value here. If a future feature genuinely needs
bidirectional push, revisit — don't add WebSocket speculatively.

```go
// sse.go
type sseHub struct {
    mu   sync.Mutex
    subs map[chan []byte]struct{}
}
func (h *sseHub) Broadcast(event string, payload any)  // json.Marshal + fan-out
func (h *sseHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
    // set Content-Type: text/event-stream, Cache-Control: no-cache,
    // Connection: keep-alive; register a subscriber channel; loop writing
    // "event: X\ndata: Y\n\n" until the request context is done; unregister
    // on exit (always, via defer) to avoid a subscriber leak.
}
```

Wire it to fire on:
- every AI tick (`ai.Engine.Sample` — expose a `Engine.OnSample(func(...))`
  hook, or simpler: `Server`'s own ticker calls `aiEngine` methods and
  broadcasts the results itself, no engine change needed)
- `raft.Node.OnLeaderChange` (already exists — call `hub.Broadcast("leader_change", ...)` from the callback registered in `cmd/kvnode/main.go`)
- new insights (poll `aiEngine.RecentInsights(1)` each tick and diff, or add
  an optional callback param to `ai.EngineConfig` — prefer the polling
  approach to avoid modifying the already-tested `ai` package)

#### Cross-node telemetry: `internal/httpapi/peers.go`

The `LeaderAdvisor` needs `NodeObservation` for *every* cluster member, not
just the local one. Design:

1. Every node's own `GET /api/v1/status` includes accurate, **self-reported**
   health fields (`latency_ewma_ms`, `error_rate`, `queue_depth`, `log_lag`)
   computed from that node's own `metrics.Registry` — never estimated by a
   remote peer.
2. `cmd/kvnode` is given a `-peer-http id=host:port,...` flag (parallel to
   the existing `-peers` flag for the raft/TCP addresses) mapping node ID to
   HTTP address.
3. `peers.go` polls each configured peer's `/api/v1/status` on the same tick
   interval as the AI engine, with a short timeout (e.g. 800ms); a
   successful fetch within the timeout ⇒ `IsReachable: true` and the peer's
   self-reported fields are used verbatim; a timeout/error ⇒
   `IsReachable: false` (all other fields zero, which `LeaderAdvisor.score`
   already treats as `-1e9`, i.e. "never recommend this node").
4. This `statsAdapter.NodeObservations()` implementation is the one piece
   that must be genuinely network-aware; everything else in httpapi can be
   built and unit tested with `httptest` against a single node.

**If `-peer-http` is not supplied**, `NodeObservations()` returns only the
local node's self-observation. The advisor then degenerates to "never
recommends a transfer" (only one candidate = trivially best), which is
correct, safe behavior — not a bug — for anyone running the HTTP API without
opting into peer telemetry. Document this explicitly in the README.

#### The dashboard (`webui/index.html`)

Single file, vanilla HTML/CSS/JS, no build step, no CDN dependency (the
project's zero-third-party-dependency principle extends to the browser
side — everything must render on a machine with no internet access).
Sections:

1. **Cluster topology** — node ID, role (leader/follower/candidate), term,
   reachability, refreshed from `/api/v1/status` + peer statuses if exposed
   (consider adding `GET /api/v1/cluster` that the leader-serving node
   assembles from its own `NodeObservations()` — reuse the same adapter).
2. **Live metrics** — a few hand-rolled inline SVG line charts (append a
   point per SSE tick, cap history to ~120 points, redraw the `<path d="...">`
   attribute — this is genuinely simple, ~40 lines of JS, no charting
   library needed) for op latency (p50/p90/p99), throughput, error rate.
3. **Key browser** — search box hitting `/api/v1/keys?prefix=`, paginated,
   read-only badge noting "reflects this node's local state, not a
   linearizable read."
4. **AI insight feed** — scrolling list from `/api/v1/ai/insights`, updated
   live via SSE, color-coded by `Severity`.
5. **Ask the cluster** — a text input POSTing to `/api/v1/ai/query`,
   displaying `answer` and an `answered_by: rules|llm` badge.
6. **Leadership advisor panel** — current recommendation, per-node score
   table (from `Recommendation.Scores`), and (only if `-ai-auto-transfer`
   is NOT set) a manual "transfer leadership" button — wire it once
   `raft.Node` gains a transfer method (§6.2); until then, show the
   recommendation as read-only.

Use `EventSource('/api/v1/events')` in JS; reconnect is automatic and
built into `EventSource`, so no manual reconnect logic is needed.

#### Testing plan for §6.1

- `server_test.go`: spin up a real single-node cluster (reuse the pattern
  in `internal/transport/tls_integration_test.go` — `raft.OpenStorage` +
  `storage.NewEngine` + `raft.NewNode` + `transport.NewServer`), wrap it in
  an `httpapi.Server`, and drive every handler with `httptest.NewServer` +
  real HTTP requests: PUT then GET round-trip, DELETE then GET-not-found,
  Txn, status fields are sane, `/api/v1/ai/query` answers `"how many keys"`
  correctly after a PUT, SSE stream delivers at least one event within N
  seconds of connecting.
- A `-race` run is mandatory given the SSE hub and background ticker.

---

### 6.2 Small `internal/raft` addition needed for leadership transfer

The dashboard's "transfer leadership" action and any future
`-ai-auto-transfer` mode need an actual mechanism. This does **not** exist
yet and is the one piece of this plan that touches the consensus-critical
package — treat it with proportionally more care and testing than
everything else here.

Minimal, safe design: add
```go
// node.go
func (n *Node) TransferLeadership(ctx context.Context, target NodeID) error
```
Implementation sketch (standard Raft leadership-transfer protocol, as in the
original Raft paper's extension and etcd's implementation):
1. Must be called on the current leader; return an error otherwise.
2. Leader stops accepting new client proposals (return `NotLeader`-style
   rejection or simply block — pick block-with-context-deadline for
   simplicity) for the duration of the transfer.
3. Leader ensures `target`'s log is fully caught up (its `matchIndex` equals
   the leader's last log index) — if not, replicate the remaining entries
   first (this already happens naturally via the existing replication loop;
   just wait on it with a timeout).
4. Leader sends a new RPC (`TimeoutNow`, matching standard Raft terminology)
   to `target`, telling it to start an election immediately (skip its
   normal randomized election timeout wait).
5. Leader steps down to follower once it sees `target` win the new term (or
   after a timeout, in which case return an error — the old leader remains
   leader, which is always safe).

This needs: one new RPC type in `rpc.go`, one new case in the envelope kind
switch in `transport/protocol.go` + `server.go`, and a handler in
`election.go`. **Write a dedicated fault-injection-style test** (following
the pattern in `test/fault_partition_test.go`) that transfers leadership
under normal conditions and verifies: (a) exactly one leader exists
throughout, (b) no committed entry is ever lost, (c) a transfer attempted
against an unreachable/lagging target fails cleanly without disrupting the
current leader. Do not wire the dashboard's transfer button or any
`-ai-auto-transfer` flag until this test is solid.

---

### 6.3 `internal/shard` + `cmd/kvgateway` — multi-shard / multi-region routing

**Scope decision, stated explicitly:** this plan implements *shard-level
routing*, not multi-raft-group rebalancing or cross-shard atomic
transactions. Each shard is a fully independent raft cluster (its own
`cmd/kvnode` processes, own leader, own data directory). The gateway's job
is purely: given a key, which shard's raft cluster is responsible for it,
and forward the request there. This is the same boundary CockroachDB's
early architecture and most "sharded Postgres" (Citus, etc.) systems draw
before they invest in cross-shard transactions — it's honest, useful, and
correctness-tractable. Cross-shard multi-key transactions are an explicit
non-goal here; document that limitation prominently in the README's
sharding section rather than silently under-delivering on "distributed
transactions."

#### File plan

```
internal/shard/
├── ring.go         consistent-hash ring (rendezvous/HRW hashing — simpler
│                   and no ring-position bookkeeping vs. classic consistent
│                   hashing, and rebalances more evenly on shard add/remove)
├── map.go          ShardMap: shard ID -> []client.Client-compatible addrs;
│                   loaded from a static config file or flags at startup
└── ring_test.go    distribution-uniformity test, stability-under-shard-
                     addition test (only ~1/N keys should remap when adding
                     a shard — assert this quantitatively)

cmd/kvgateway/
└── main.go          flags: -shards (repeated "shardID=addr1,addr2,addr3"),
                      -http-listen; builds one client.Client per shard,
                      serves the SAME internal/httpapi REST contract (reuse
                      handlers_kv.go's logic against a shard-routed
                      client.Client picked per-request by ring.Get(key))
```

#### Routing algorithm: Rendezvous (HRW) hashing

```go
// ring.go
type Ring struct{ shards []ShardID }
func (r *Ring) ShardFor(key string) ShardID {
    // For each shard, compute hash(shardID, key) via a fast non-crypto hash
    // (e.g. maphash or fnv), pick the shard with the highest score. This is
    // O(numShards) per lookup — fine for realistic shard counts (tens, not
    // millions) — and, unlike mod-N hashing, only ~1/N of keys remap when a
    // shard is added or removed, with no virtual-node bookkeeping required.
}
```

Gateway request flow: `kvgateway` receives `PUT /api/v1/kv/orders:1234`,
computes `ring.ShardFor("orders:1234")`, looks up that shard's
`client.Client` in the `ShardMap`, and forwards using the *exact same*
`internal/httpapi` handler code — parameterize `handlers_kv.go` on a
`kvBackend` interface (`Get/Put/Delete/Txn`, satisfied by both a single
`*client.Client` in `kvnode` and a shard-routing wrapper in `kvgateway`) so
this logic is written once, not duplicated.

```go
// shared interface, lives in internal/httpapi
type kvBackend interface {
    Get(ctx context.Context, key string) ([]byte, bool, error)
    Put(ctx context.Context, key string, value []byte) error
    Delete(ctx context.Context, key string) error
    Txn(ctx context.Context, ops []transport.KVOp) error
}
// *client.Client already satisfies this. A gatewayBackend in kvgateway/
// wraps a shard.Ring + map[ShardID]*client.Client and satisfies it too —
// note Txn here must reject (return an error) any request whose ops span
// more than one shard, since cross-shard atomicity is explicitly not
// implemented. Check this before forwarding, fail fast with a clear error
// message rather than silently applying a non-atomic multi-shard write.
```

#### Testing plan for §6.3

- `ring_test.go`: 10,000 random keys across 5 shards land within ~±15% of
  uniform distribution; adding a 6th shard remaps close to 1/6 of keys
  (assert the actual fraction is in a sane range, not exactly 1/6 — HRW is
  probabilistic).
- `kvgateway` integration test: stand up 2 real single-node "shards" (reuse
  the single-node cluster helper from `transport/tls_integration_test.go`
  or `test/`'s harness), start a gateway in front of them, PUT/GET a spread
  of keys through the gateway HTTP API, verify each key's data actually
  landed in the shard `ring.ShardFor` says it should have. Also test the
  cross-shard-Txn-rejection behavior explicitly.

---

### 6.4 `internal/client` — add TLS support

Small, mechanical, but required before `httpapi` can talk TLS to peers:

```go
func New(addrs []string) *Client { ... }              // existing, unchanged
func (c *Client) WithTLS(cfg *tls.Config) *Client {    // NEW
    c.tp = c.tp.WithTLS(cfg)  // transport.TCPTransport already supports this
    return c
}
```
One line of real change plus a test mirroring
`transport/tls_integration_test.go`'s pattern but going through
`client.Client` instead of the raw transport, confirming leader-redirect
retry logic still works correctly with TLS enabled (this matters because
`clearLeader`/retry-with-backoff happens on TLS handshake failures too, and
should behave identically to plaintext connection failures).

---

### 6.5 `cmd/kvnode/main.go` — wiring everything together

New flags to add (grouped, with current flags kept as-is):

```
-http-listen string       "" disables the HTTP API entirely if empty;
                           e.g. "127.0.0.1:8080"
-tls                      bool, enable TLS on the raft/client TCP port
-tls-cert, -tls-key       string, real cert/key paths; if -tls is set and
                           these are empty, a self-signed cert is generated
                           in memory (dev mode) — log a clear WARNING when
                           this happens so it's never accidentally used in
                           production silently
-tls-client-ca            string, enables mutual TLS if set
-ai                       bool, default true; disables the whole AI engine
                           if false (useful for minimal-footprint deploys)
-ai-sample-interval       duration, default 2s
-ai-anthropic-model       string, passed to NewAnthropicBackend; the backend
                           is only actually active if ANTHROPIC_API_KEY is
                           set in the environment regardless of this flag
-peer-http                string, "id=host:port,..." — see §6.1 peers.go
```

Wiring order in `main()`, after the existing node/engine/server setup:

```go
var tlsServerCfg, tlsClientCfg *tls.Config
if *tlsFlag {
    tlsServerCfg, _ = tlsutil.ServerTLSConfig(tlsutil.Config{CertFile: *tlsCert, KeyFile: *tlsKey, ClientCAFile: *tlsClientCA})
    tlsClientCfg, _ = tlsutil.ClientTLSConfig(tlsutil.Config{CertFile: *tlsCert, KeyFile: *tlsKey, ClientCAFile: *tlsClientCA, InsecureSkip: *tlsCert == ""})
    tcpTransport.WithTLS(tlsClientCfg)   // affects outbound raft RPCs too
}
...
server := transport.NewServer(*listenAddr, node, engine).WithTLS(tlsServerCfg)
...
reg := metrics.NewRegistry()
// thread `reg` into transport.Server so it records op latency/errors —
// requires adding an optional *metrics.Registry field to transport.Server,
// wrapped around the existing handleClientRequest dispatch. Small, additive
// change; nil registry (default) = no-op, zero overhead when AI is disabled.

var aiEngine *ai.Engine
if *aiFlag {
    cfg := ai.DefaultEngineConfig()
    if key := os.Getenv("ANTHROPIC_API_KEY"); key != "" {
        cfg.LLM = ai.NewAnthropicBackend(*anthropicModel)
    }
    aiEngine = ai.NewEngine(cfg)
}

if *httpListen != "" {
    kvClient := client.New(allPeerAddrs)
    if tlsClientCfg != nil { kvClient.WithTLS(tlsClientCfg) }
    httpSrv := httpapi.NewServer(httpapi.Config{
        Listen: *httpListen, Node: node, Engine: engine,
        KVClient: kvClient, Metrics: reg, AI: aiEngine,
        PeerHTTP: parsedPeerHTTP,
    })
    if aiEngine != nil {
        aiEngine.Start(httpSrv.StatsProvider(), *aiSampleInterval)
    }
    if err := httpSrv.Start(); err != nil { log.Fatalf(...) }
    defer httpSrv.Stop()
}
```

Update the shutdown sequence (currently `server.Stop → engine.StopBackgroundGC
→ node.Stop → st.Close`) to also stop the AI engine and HTTP server, in the
same "outermost consumer first" order already used.

---

### 6.6 `internal/config` — recommendation: leave it out

The empty `internal/config` directory predates this plan. After designing
§6.1–6.5, **the honest recommendation is not to add a generic config
package.** `cmd/kvnode`'s flags (existing + the additions in §6.5) already
constitute a complete, explicit, `flag`-validated configuration surface, and
`cmd/kvgateway` needs a small, different set of its own (§6.3). A shared
`config` package would mostly hold flag-parsing helpers with no real reuse
between the two binaries' genuinely different shapes (one node vs. many
shards). If a config **file** (as opposed to flags) becomes a real
requirement later (e.g. for a `-config cluster.yaml` flag), that's the
moment to introduce `internal/config` with a concrete, tested schema — not
before. Either delete the empty directory or leave a one-line `doc.go`
explaining this decision so a future contributor doesn't wonder why it's
empty.

---

## 7. Suggested build order / task checklist

Status: everything below is done except the one item still checked empty.

- [x] §6.4 `client.WithTLS` — plus a real 2-node TCP test exercising the
      leader-redirect path specifically over TLS
- [x] §6.1 `internal/httpapi` core: `server.go`, `handlers_kv.go`,
      `handlers_status.go`, `adapter.go`
- [x] §6.1 `server_test.go` — 17 tests against a real single-node cluster
      wrapped in a real `net/http` server
- [x] §6.1 `sse.go` + wired into `server.go`'s tick loop
- [x] §6.1 `handlers_ai.go`, including the 404-when-disabled behavior
- [x] §6.1 `webui/index.html` + `webui.go` — note: the first version used
      `http.FileServer` for the embedded asset, which has a documented
      special case redirecting any request ending in `/index.html` to
      `./`; combined with this handler's own `/` → `/index.html` rewrite,
      that produced an infinite redirect loop. Fixed by serving the
      embedded bytes directly instead of through `http.FileServer`. If you
      ever add more embedded assets and reach for `http.FileServer` again,
      watch for this.
- [x] §6.5 `-http-listen`, `-ai`, `-ai-*` flags wired into `cmd/kvnode`;
      manually verified against a real 3-node local cluster (`kvctl` writes
      visible through every node's HTTP API, AI query answering correctly,
      leadership advisor showing live per-node scores from real HTTP
      polling, Prometheus metrics endpoint, dashboard HTML all confirmed
      working over actual sockets, not just unit tests)
- [x] §6.1 `adapter.go`'s peer-polling + `-peer-http` — confirmed live in
      the same manual 3-node test above
- [x] §6.5 `-tls` / `-tls-cert` / `-tls-key` / `-tls-client-ca` flags
- [x] §6.2 `TransferLeadership` + its dedicated fault-injection test —
      `internal/raft/transfer.go` implements the standard leader-side
      (catch-up wait, `TimeoutNow`, step-down wait) and target-side
      (`HandleTimeoutNow` triggering an immediate election via the
      existing, unmodified election code path) halves of the protocol.
      `test/leadership_transfer_test.go` covers: successful transfer with
      continuous at-most-one-leader-per-term monitoring, transfer to an
      unreachable target failing cleanly with the original leader
      unaffected, rejection of non-leader callers and self/non-voter
      targets, and 4 repeated back-to-back transfers under continuous
      safety monitoring — all passing under `go test -race -count=10`.
      The consumers (a `POST /api/v1/ai/transfer` endpoint, a dashboard
      button, and an `-ai-auto-transfer` flag defaulting to **off**) were
      then wired on top, per this document's own earlier instruction not
      to build them until this test existed. Verified live against a real
      3-node cluster: leadership moved cleanly between real nodes over
      HTTP, term advanced correctly, pre-transfer data survived, and the
      cluster kept accepting writes afterward.
- [x] §6.3 `internal/shard` ring + tests (uniformity, determinism,
      ~1/N-remap-on-add, malformed-input rejection)
- [x] §6.3 `cmd/kvgateway` + integration test — two real independent
      single-node clusters, verifying routed writes land on the shard the
      ring predicts (checked by reading directly from each shard, not just
      round-tripping through the gateway) and that cross-shard `Txn`s are
      rejected with a clear error
- [x] Update `README.md`
- [x] Full `go build ./... && go vet ./... && go test ./... -race` — green
      throughout; this project's bar (§4 point 5) of real end-to-end tests
      over smoke tests was maintained for every new package

---

## 8. How to build, test, and run today (current state)

```bash
# from the module root
go build ./...
go vet ./...
go test ./...            # unit + integration, in-process fault injection
go test ./... -race      # required before merging anything touching
                          # concurrency (transport, metrics, ai engine loop)

# run a 3-node local cluster (plaintext, no HTTP API yet — that's §6.1)
go run ./cmd/kvnode -id=1 -listen=127.0.0.1:9001 \
  -peers="1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003" -data=./d1 &
go run ./cmd/kvnode -id=2 -listen=127.0.0.1:9002 \
  -peers="1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003" -data=./d2 &
go run ./cmd/kvnode -id=3 -listen=127.0.0.1:9003 \
  -peers="1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003" -data=./d3 &

go run ./cmd/kvctl -addrs=127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003 \
  put hello world
go run ./cmd/kvctl -addrs=127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003 \
  get hello
```

---

## 9. Non-goals (explicitly out of scope, so nobody re-litigates them mid-build)

- **Cross-shard atomic transactions.** ~~Documented limitation in §6.3~~ —
  implemented: see `cmd/kvgateway/coordinator.go` (a durable-WAL-backed
  two-phase-commit coordinator) and `internal/mvcc`'s `Intent` type. Scoped
  to atomic multi-key writes/deletes, not cross-shard reads or general
  distributed serializable transactions — see the README's "Cross-shard
  transactions" section for exactly what is and isn't covered.
- **A learned/trained ML model for anomaly detection.** The dual-EWMA
  statistical approach in `internal/ai/anomaly.go` is deliberately
  transparent and auditable (§4 point 3's spirit extends here too — see the
  package doc comment in `internal/ai/types.go`). Swapping in a trained
  model is a much bigger, separate project with its own data/training/eval
  story; don't fold it into this plan.
- **WebSocket support**, unless a genuine bidirectional-push requirement
  shows up (§6.1's SSE section explains why).
- **Automatic (non-opt-in) leadership transfer.** `-ai-auto-transfer` (if
  ever built) must default to off.
