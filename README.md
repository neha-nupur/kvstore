# kvstore — a distributed transactional key-value store

A from-scratch implementation of a Raft-replicated, MVCC-based, snapshot-isolated
key-value store in Go, using only the standard library. No external
dependencies — no gRPC, no BoltDB, no third-party Raft library. Every layer
(WAL, consensus, MVCC, HLC, wire protocol, transport, client) is hand-built so
that the whole system's correctness can be reasoned about, tested, and
fault-injected end to end.

Beyond the core consensus/storage engine, the system includes optional TLS,
a metrics/observability layer, an operational AI subsystem (anomaly
detection with multivariate correlation and trend forecasting, a
leadership advisor, an adaptive tuner, and a natural-language query
interface with optional LLM-grounded root-cause diagnosis), an HTTP API
with a live embedded dashboard, and a sharding gateway with real
cross-shard two-phase-commit transactions for running multiple independent
clusters behind one logical address. See `PLAN.md` for the original
architecture reference, package-by-package API documentation, and the
design decisions behind each piece, and see `PROJECT_OVERVIEW.md` for a
single, self-contained, plain-language explanation of the entire project
end to end, intended to be readable by someone with no prior exposure to
this codebase.

## Architecture

```
cmd/kvnode        server binary: one cluster member (raft + storage + TCP +
                   optional TLS + optional HTTP API/dashboard/AI)
cmd/kvctl         CLI client
cmd/kvgateway     HTTP router in front of multiple independent kvnode
                   clusters ("shards"), see "Sharding" below

internal/hlc      hybrid logical clock (physical + logical + node id)
internal/wal      generic checksummed, fsync'd, crash-safe append log
internal/raft     Raft consensus: election, replication, snapshotting,
                  log compaction, joint-consensus membership changes
internal/mvcc     versioned key-value store, snapshot isolation,
                  first-committer-wins conflict detection, GC
internal/storage  the Raft state machine: wires MVCC + HLC + Raft into a
                  transactional Begin/Get/Put/Delete/Commit API
internal/transport wire protocol + TCP client/server (raft RPCs and
                   client KV requests share one connection-per-call
                   protocol), with optional TLS and optional metrics
internal/client   Go client library: leader discovery, retry, redirection,
                  optional TLS
internal/metrics  dependency-free counters/gauges/EWMA+Welford histograms,
                  Prometheus text export
internal/ai       operational AI layer: online anomaly detection with
                  multivariate correlation and trend forecasting, a
                  leadership/load advisor, an adaptive auto-tuner, and a
                  natural-language query engine (rule-based, with an
                  optional real LLM fallback and LLM-grounded root-cause
                  diagnosis)
internal/tlsutil  self-signed cert generation, TLS config builders
                  (including optional mutual TLS)
internal/httpapi  HTTP REST API, Server-Sent-Events live stream, and the
                  embedded browser dashboard
internal/shard    rendezvous-hash (SHA-256, unseeded) routing ring for
                   cmd/kvgateway
internal/fault    in-process simulated network (partitions, delay, drop,
                  node kill/restart) + a multi-node cluster test harness
test/             the fault-injection and correctness test suite
PLAN.md           detailed architecture/design-decision reference and the
                   implementation plan this feature set was built from
```

### Consensus (`internal/raft`)

A complete single-decree-per-slot Raft implementation:

- Leader election with randomized timeouts, term/log up-to-date checks.
- Log replication with the standard conflict-index/conflict-term fast
  back-off optimization.
- Log compaction and snapshot transfer (`InstallSnapshot`) for lagging or
  restarted followers.
- Dynamic cluster membership via **joint consensus**: `ProposeConfChange`
  appends a joint `(Cold, Cnew)` configuration entry, which takes effect
  immediately on append (not on commit, per the Raft dissertation); once
  committed, the leader automatically proposes the finalizing entry that
  drops `Cold`. Quorum during the joint period requires majorities of
  *both* configurations.
- All durable state (log entries, `(term, votedFor)`, snapshots, and the
  current configuration) is written through `internal/wal`, which
  checksums every record and fsyncs before acknowledging.

### MVCC & transactions (`internal/mvcc`, `internal/storage`)

- Every key stores a version chain `[]Version{Value, Ts, TxnID, Deleted}`
  ordered by HLC timestamp.
- `Txn.Get` reads its own writes first, then the latest committed version
  at-or-before its snapshot (`BeginTs`) — standard snapshot isolation.
- `Txn.Commit` proposes the transaction's write set through Raft as a
  single log entry. Each replica (including the leader, which applies its
  own proposals the same way as everyone else) deterministically re-checks
  for write-write conflicts against the *current* MVCC state at apply
  time: if any written key has a version committed after `BeginTs`, the
  transaction aborts (**first-committer-wins**). This check happens at
  apply time, not propose time, so all replicas reach the same decision.
- Transaction IDs are derived deterministically from the HLC begin-
  timestamp tuple `(Physical, Logical, NodeID)`, which is globally unique
  by construction — see bug #3 below for why this matters.
- Garbage collection reclaims versions older than the oldest still-active
  transaction's snapshot (`Engine.gcHorizon`), never removing a key's last
  remaining version.

### Hybrid Logical Clock (`internal/hlc`)

Standard HLC: `Now()` advances the logical counter if the physical clock
hasn't moved; `Update(remote)` folds in a received timestamp while
preserving causality. Includes a pluggable physical-clock function and an
`InjectSkew` hook so tests can simulate arbitrary clock drift between
nodes.

Every timestamp used for transaction `BeginTs`/`CommitTs` is produced by
`Now()` on the node handling that transaction; `Update(remote)` itself is
implemented and unit tested (`TestHLCPreservesCausalOrderUnderClockSkew`
calls it directly to simulate what a peer's timestamp arriving over the
wire would do), but nothing in the wire protocol or Raft RPC set currently
carries a peer's HLC timestamp for a receiving node to fold in through
`Update`. In practice, cross-node ordering therefore rests on the
`(Physical, Logical, NodeID)` tuple compare plus each node's physical
clock staying within `-max-clock-skew` of the others (for example via
NTP), not on active HLC message-passing synchronization. This is listed
as a known limitation in "Known gaps and limitations" below rather than
silently left implicit.

### Networking (`internal/transport`)

A minimal connection-per-call protocol: `gob`-encode an `Envelope` over a
fresh TCP connection, get back an `EnvelopeReply`. Simple, but not the
bottleneck for a system whose real work is the Raft/MVCC logic — and it
kept the whole system dependency-free. The same server dispatches both
internal Raft RPCs and client KV requests (`Get`/`Put`/`Delete`/`Txn`),
with `NotLeader` replies carrying a `LeaderHint` so clients redirect
automatically.

TLS is optional and additive throughout: `transport.Server.WithTLS`,
`transport.TCPTransport.WithTLS`, and `client.Client.WithTLS` all take a
`*tls.Config` that defaults to `nil` (plaintext, unchanged behavior). See
`internal/tlsutil` for self-signed cert generation (development) and real
cert/key loading with optional mutual TLS (production).

### Observability (`internal/metrics`)

A small dependency-free instrumentation library: counters, gauges, and
histograms that track count/sum/min/max, mean/stddev via Welford's online
algorithm, an EWMA for "what's happening right now", and approximate
quantiles via fixed logarithmic buckets — the same technique
Prometheus/HdrHistogram use. `transport.Server.WithMetrics` records
per-operation latency and error counts for every client request; the
result is exposed both as Prometheus text (`/api/v1/metrics`) and JSON
(`/api/v1/metrics.json`) once the HTTP API is enabled.

### Operational AI (`internal/ai`)

An operational-intelligence layer built from transparent, auditable
statistical techniques — not an opaque trained model — because an operator
needs to know *why* the system flagged something:

- **Anomaly detection** (`anomaly.go`): a dual-EWMA scheme per metric
  series — a slow-moving baseline (mean + variance) representing "normal"
  and a fast-moving EWMA representing "right now". A robust, clipped
  variance update keeps a sustained anomaly from dragging its own baseline
  up and masking itself, which a naive single-estimator approach does.
- **Multivariate correlation and trend forecasting** (`correlation.go`):
  every series' raw (not just EWMA-smoothed) recent history is retained in
  a bounded ring buffer, tagged by sampling round. When a critical anomaly
  fires, `CorrelatedSeries` computes the Pearson correlation coefficient
  against every other tracked series over their shared rounds, turning "X
  spiked" into "X spiked, and so did Y, Z at the same moments (r=0.87)" —
  recorded as its own `"correlation"` insight, no LLM involved. Separately,
  `Forecast` fits a least-squares line through a series' history and
  projects it forward N sampling rounds, reporting an R² goodness-of-fit
  alongside the projection so a low-confidence trend is never presented as
  a confident one (exposed via `GET /api/v1/ai/forecast?series=...` and the
  NL query "forecast \<metric\>").
- **Leadership/load advisor** (`advisor.go`): scores every cluster node on
  latency, error rate, replication lag, and queue depth, and recommends a
  leadership transfer when a follower is clearly healthier than the
  current leader — advisory only, with hysteresis against flapping. It
  never touches consensus directly.
- **Adaptive auto-tuner** (`tuner.go`): a proportional feedback controller
  that adjusts GC interval / snapshot threshold based on observed write
  rate and MVCC version bloat.
- **Natural-language query engine** (`nlp.go`, `llm.go`): a deterministic
  rule-based intent parser handles common questions ("how many keys",
  "who is the leader", "show anomalies", "forecast \<metric\>") with zero
  external dependency. If `ANTHROPIC_API_KEY` is set in the environment, an
  optional real LLM backend (`AnthropicBackend`) handles anything the rules
  can't, but it can only ever return a *plan* built from the same
  whitelisted, validated operations the rule engine uses — there is no
  "run arbitrary command" path, by construction.
- **LLM-grounded root-cause diagnosis** (`llm.go`'s `DiagnosisBackend`,
  wired in `engine.go`): stricter and narrower than the query planner
  above. When a critical anomaly and its correlated signals are both
  found, the engine (rate-limited, asynchronous, never blocking the
  sampling loop) can hand that *already-computed, grounded* evidence to
  the LLM and ask for a root-cause hypothesis and a suggested next step.
  Unlike `Plan`, `Diagnose` returns prose only — never anything that
  executes — and a failed or unavailable LLM call degrades to silence:
  the deterministic anomaly + correlation insights already recorded stand
  on their own regardless.

`internal/ai` never imports raft/storage/transport/client — it's unit
tested in complete isolation (see `internal/ai/ai_test.go`). Cluster access
is provided by an adapter in `internal/httpapi` implementing the package's
two narrow interfaces, `ai.StatsProvider` and `ai.Executor`.

### HTTP API, live dashboard, and cross-node telemetry (`internal/httpapi`)

Every node can optionally run an HTTP server (`-http-listen`) exposing:

| Route | Purpose |
|---|---|
| `GET/PUT/DELETE /api/v1/kv/{key}` | KV operations, forwarded through the same leader-seeking `client.Client` kvctl uses |
| `POST /api/v1/txn` | multi-key transaction |
| `GET /api/v1/keys?prefix=&limit=` | browse this node's local state (not linearizable — clearly labeled) |
| `GET /api/v1/status` | this node's raft/storage/health status, including self-reported latency/error-rate/queue-depth/log-lag |
| `GET /api/v1/metrics`, `/api/v1/metrics.json` | Prometheus text / JSON metrics snapshot |
| `GET /api/v1/ai/insights`, `/recommendation`, `/tuning`, `/anomalies` | AI subsystem state (404 if `-ai=false`); the insight feed includes `"anomaly"`, `"correlation"`, `"advisor"`, `"tuner"`, `"query"`, and (when an LLM backend is configured) `"diagnosis"` kinds |
| `GET /api/v1/ai/forecast?series=&horizon=` | least-squares trend projection for a tracked metric series (404 if untracked or too little history) |
| `POST /api/v1/ai/query` `{"text": "..."}` | natural-language query |
| `POST /api/v1/ai/transfer` `{"target": <id>}` | ask this node (must be the current leader) to transfer leadership to `target`; goes through the same safety checks (log catch-up, hysteresis) as an automatic transfer, and is the endpoint the dashboard's transfer button and `-ai-auto-transfer` both drive |
| `GET /api/v1/events` | Server-Sent-Events live stream (metrics/status/insights/recommendation ticks) |
| `GET /` , `/dashboard` | the embedded browser dashboard |

SSE was chosen over WebSocket deliberately: the dashboard only needs
server→browser push, `EventSource` handles reconnection automatically, and
a correct SSE server needs nothing beyond `net/http`.

The **leadership advisor's cross-node scoring** works by having every
node's `/api/v1/status` report its own, locally-measured health, and
having each node poll its peers' HTTP addresses (`-peer-http`) to build a
full picture — never guessing at a peer's health, always trusting what
that peer measured about itself. Without `-peer-http` configured, the
advisor sees only the local node and correctly never recommends a
transfer — a documented, safe default, not a bug.

The dashboard itself is a single embedded HTML file (inline CSS/JS, no CDN
dependency) with a "cluster ring" visualization that's a literal rendering
of Raft heartbeats (nodes arranged in a circle, spokes to the leader,
pulsing on each tick), live sparkline charts for latency/throughput/error
rate, a key browser, an AI insight feed, and a natural-language query box.

### Sharding (`internal/shard`, `cmd/kvgateway`)

For workloads too large for one Raft cluster, `cmd/kvgateway` routes
requests across multiple independent kvnode clusters ("shards") using
rendezvous (HRW) hashing (`internal/shard/ring.go`): for each shard, hash
`(shard, key)` with SHA-256 and route to the highest-scoring shard. Unlike
naive mod-N hashing, adding or removing a shard only remaps the fraction
of keys that belonged to that shard, not everything. Scoring is a fixed,
unseeded function of the shard ID and the key, so any process that
constructs a `Ring` over the same shard ID set reaches the same routing
decision for a given key, including the same process across a restart —
see bug #5 below for why this was not always true.

**Scope, stated explicitly:** each shard is a fully independent Raft
cluster with its own leader and data directory. `kvgateway` still rejects
(with a clear error, before forwarding anything) any `/api/v1/txn` whose
operations span more than one shard — that endpoint remains a single-shard
fast path. Cross-shard atomicity instead has its own dedicated endpoint,
`/api/v1/xtxn`, backed by a real two-phase-commit coordinator — see
"Cross-shard transactions" below.

```
./kvgateway -http-listen 127.0.0.1:8090 \
  -data-dir /var/lib/kvgateway/coord \
  -shards "a=127.0.0.1:9001|127.0.0.1:9002|127.0.0.1:9003,b=127.0.0.1:9101|127.0.0.1:9102|127.0.0.1:9103"
```

`-data-dir` is optional; omit it and the gateway still serves ordinary
routed reads/writes and single-shard `/api/v1/txn`, it just answers
`503` on `/api/v1/xtxn` since there's nowhere durable to log 2PC decisions.

### Cross-shard transactions (`cmd/kvgateway/coordinator.go`)

`POST /api/v1/xtxn` with a body of `{"ops":[{"kind":"put","key":"...","value":"..."},...]}`
atomically applies puts/deletes across as many shards as the keys land on,
using two-phase commit:

1. The coordinator durably logs (fsync) a "begin" record naming every
   shard involved, *before* contacting any of them.
2. **Prepare:** each shard is asked to lock its keys (`internal/mvcc`'s
   `Intent` mechanism — see that file's doc comments). A prepared write is
   invisible to readers until resolved; any shard's "no" vote aborts the
   whole transaction.
3. The coordinator durably logs the commit-or-abort **decision** before
   telling a single shard to act on it — this is the actual atomicity
   boundary: once this record is fsync'd, the outcome is fixed even if the
   coordinator crashes immediately afterward.
4. **Resolve:** the coordinator tells every shard to commit or abort,
   retrying past transient failures, and finally logs "done."

If the gateway crashes mid-transaction, the next startup replays the
decision log and finishes exactly where it left off — recovery defaults to
**abort** for any transaction with no durably-recorded decision, which is
always safe (a shard that was never told to commit was never asked to make
anything visible). See `cmd/kvgateway/coordinator.go`'s package doc and
`cmd/kvgateway/coordinator_test.go` (including a real crash-recovery test
that closes the coordinator mid-transaction and reopens it).

This deliberately does **not** add cross-shard *reads* or general
serializable multi-statement transactions — it's atomic multi-key
writes/deletes across shards, which is the piece most applications
actually need (e.g. "move a value from key A on shard 1 to key B on shard
2, all-or-nothing").

## Building and running

```
go build ./...

# 3-node cluster on localhost, with the HTTP API + dashboard + AI enabled
# and cross-node telemetry for the leadership advisor
PEERS="1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003"
PEERHTTP="1=127.0.0.1:8081,2=127.0.0.1:8082,3=127.0.0.1:8083"

./kvnode -id 1 -listen 127.0.0.1:9001 -peers "$PEERS" -data ./data1 \
  -http-listen 127.0.0.1:8081 -peer-http "$PEERHTTP" &
./kvnode -id 2 -listen 127.0.0.1:9002 -peers "$PEERS" -data ./data2 \
  -http-listen 127.0.0.1:8082 -peer-http "$PEERHTTP" &
./kvnode -id 3 -listen 127.0.0.1:9003 -peers "$PEERS" -data ./data3 \
  -http-listen 127.0.0.1:8083 -peer-http "$PEERHTTP" &

# open http://127.0.0.1:8081/dashboard in a browser, or:
./kvctl -addrs 127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003 put foo bar
./kvctl -addrs 127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003 get foo
curl http://127.0.0.1:8081/api/v1/kv/foo
curl -X POST -d '{"text":"how many keys"}' http://127.0.0.1:8081/api/v1/ai/query
```

Notable `kvnode` flags beyond `-id`/`-listen`/`-peers`/`-data`:

| Flag | Default | Purpose |
|---|---|---|
| `-http-listen` | (disabled) | address for the HTTP API + dashboard |
| `-ai` | `true` | enable the AI subsystem (only matters if `-http-listen` is set) |
| `-ai-sample-interval` | `2s` | AI engine sampling cadence |
| `-ai-anthropic-model` | – | model name for the optional LLM NL-query fallback; only active if `ANTHROPIC_API_KEY` is set |
| `-ai-auto-transfer` | `false` | if this node is leader, automatically act on the leadership advisor's transfer recommendations instead of only displaying them; still goes through the same `TransferLeadership` safety checks (log catch-up, hysteresis) as a manual transfer, and requires `-ai` and `-http-listen` to be set |
| `-peer-http` | – | `id=host:port,...` peer HTTP addresses, for the leadership advisor's cross-node scoring |
| `-tls` | `false` | enable TLS on the raft/client TCP port |
| `-tls-cert`, `-tls-key` | – | real cert/key; if empty while `-tls` is set, a self-signed dev cert is generated in memory (a startup warning is logged) |
| `-tls-client-ca` | – | enables mutual TLS when set |
| `-snapshot-threshold` | `2000` | number of applied log entries between automatic Raft snapshots |
| `-election-min`, `-election-max` | `200ms`, `400ms` | randomized election timeout range |
| `-heartbeat` | `60ms` | leader heartbeat interval |
| `-max-clock-skew` | `500ms` | maximum tolerated HLC drift against a remote timestamp passed to `hlc.Clock.Update` (see "Hybrid Logical Clock" above for the caveat on when `Update` is actually invoked) |
| `-gc-interval` | `5s` | interval between MVCC garbage collection passes |

### Running it online (Docker)

```
docker compose up --build
```

Brings up a real deployed topology: two independent 3-node Raft shards
(`shard-a`, `shard-b`, six `kvnode` containers total, one named volume each
for durable data) plus a `kvgateway` container with cross-shard 2PC enabled
(`-data-dir` set, so its decision log survives a container restart too).
See `docker-compose.yml`'s header comment for example `curl` commands
(including a cross-shard `/api/v1/xtxn`) and dashboard URLs. Set
`ANTHROPIC_API_KEY` in your shell before `up` to enable the AI query box's
LLM fallback on every node; everything else works with zero external
services or API keys.

## Testing

```
go test ./...                    # everything: raft/mvcc/httpapi/ai/shard/...
go test ./... -race              # concurrency-safety sweep, required before
                                   # merging anything touching concurrency
go test ./test/... -v            # just the fault-injection suite
```

Every package added after the original core system (`internal/metrics`,
`internal/ai`, `internal/tlsutil`, `internal/httpapi`, `internal/shard`,
`cmd/kvgateway`) is tested against **real** infrastructure, not mocks: real
TCP sockets and real TLS handshakes for `tlsutil`/transport, a real
single-node raft cluster wrapped in a real `net/http` server for
`httpapi`, and two real independent raft clusters for the `kvgateway`
routing-correctness test (which reads directly from each shard afterward
to confirm data landed where the hash ring said it would, not just that a
round-trip through the gateway happened to work).

The suite (`test/`) is organized in the same spirit as the design doc's
fault-injection section:

- `raft_basic_test.go` — leader election, log replication, log compaction
  with snapshot transfer to a lagging follower.
- `fault_partition_test.go` — full network partitions (verifying no
  split-brain and that the minority side cannot commit), asymmetric
  partitions, and a lossy network (15% drop, 5–40ms jitter) under
  sustained write load, with full data-integrity verification afterward.
- `fault_crash_test.go` — whole-cluster crash and restart with durability
  verification, rolling single-node crashes under continuous load, and
  HLC causal-order preservation under injected clock skew.
- `membership_test.go` — adding a voter via joint consensus and verifying
  it receives replicated writes once the configuration finalizes.
- `mvcc_test.go` — snapshot isolation / first-committer-wins conflict
  behavior, disjoint writes never conflicting, and GC never evicting a
  version an active reader still needs.

All tests use `internal/fault.Cluster`, which runs real `raft.Node` +
`storage.Engine` instances with real on-disk WAL/snapshot storage (via
`t.TempDir()`) connected by `internal/fault.SimNetwork`, an in-process
transport supporting arbitrary partitions, per-message delay/jitter, drop
rates, and node kill/restart — so "restart" genuinely re-opens and replays
the WAL from disk, exercising the same code path a real process crash
would.

## Bugs found by fault injection

Building this the way the project called for — write a piece, then try to
break it — surfaced four real defects before any of them could have
reached a "working" demo. They're recorded here with the exact symptom,
root cause, and fix, in the order found:

**1. Split-vote miscounting (safety violation).**
`startElection`'s per-peer goroutine recorded a vote as granted
(`votes[peerID] = true`) without checking `reply.VoteGranted`, so a
rejected vote was counted the same as an accepted one. Under any real
contested election (near-simultaneous candidates), a candidate could
"win" with zero actual votes, and — reproduced directly — two different
nodes independently declared themselves leader for the same term. Fixed
by checking `reply.VoteGranted` before recording the vote in
`internal/raft/election.go`. Verified with 40+ repeated fresh runs
checking "at most one leader per term" cluster-wide.

**2. Leader's own match-index never advances (silent commit stall).**
The leader updates `matchIndex[peer]` only inside the replication reply
handler, and `matchIndex[self]` was set exactly once, at the moment of
becoming leader — before its own log had grown past that point. Every
subsequent commit-index computation therefore undercounted the leader's
own (trivially up-to-date) vote by one. With any follower down, this
made every proposal hang until `ProposalTimeout`, because the leader
could never reach the quorum threshold on its own. Fixed by refreshing
`matchIndex[n.id] = lastIndexLocked()` at the top of
`advanceCommitIndexLocked`, and calling that function immediately after
a local append so single-node (and otherwise trivially-satisfiable)
proposals commit without waiting on a peer round-trip.

**3. Transaction IDs collide across leadership changes and restarts.**
`TxnID` was assigned from a per-`Engine` (i.e. per-node, per-process)
counter starting at 0. Since only the current leader calls `Begin()`,
and leadership regularly moves between nodes (or a node restarts and
becomes leader again with a fresh, zeroed counter), two entirely
different transactions — on different nodes, or the same node before
and after a crash — could be assigned the same `TxnID`. The apply-time
idempotency check (`AlreadyApplied(TxnID)`, meant to make retried
proposals safe to reapply) would then treat the second transaction as a
duplicate of the first and silently skip actually writing it, even
though the client's `Commit()` call returned success. Reproduced via a
30-write crash/restart test that intermittently lost early keys after a
leadership handover. Fixed by deriving `TxnID` deterministically from
the transaction's HLC begin-timestamp `(Physical, Logical, NodeID)`
tuple in `internal/storage/engine.go` — a value that is unique across
the whole cluster and across restarts by construction, since HLC
physical time never resets and every timestamp carries its issuing
node's id.

**4. Two data races under `-race`, both in code paths the earlier fixes
made easier to exercise.** `raft.Storage.AppendEntries` mutated the WAL
through `s.log` without holding `s.mu`, while `CompactLogUpTo` (called
from snapshotting) replaces `s.log` under the lock — a classic
unsynchronized pointer swap racing with a concurrent writer. Separately,
`fault.SimNetwork.latencyAndDrop` called methods on a shared
`*rand.Rand` from multiple concurrent replication goroutines;
`math/rand.Rand` is explicitly not safe for concurrent use. Fixed by
locking `s.mu` around all of `Storage`'s WAL access (`AppendEntries`,
`Close`) and adding a dedicated mutex around the shared RNG in the fault
harness. Confirmed clean across multiple `go test -race` runs of the
full suite afterward.

**5. Shard routing was not actually stable across a gateway restart
(found during the audit that produced this revision of the README, not by
the original fault-injection suite).** `internal/shard/ring.go` scored
each `(shard, key)` pair with `hash/maphash`, seeded once via
`maphash.MakeSeed()` when a `Ring` was constructed. `maphash.MakeSeed()`
is randomized on every call by design and cannot be reproduced, so a
`Ring` built from the same shard ID set in a later process, including the
very same `cmd/kvgateway` binary after a restart, picked a different seed
and therefore could compute a different `ShardFor` answer for the same
key. Since each shard is durable, independent storage, this meant a
gateway restart could silently point a key's future reads and writes at a
different shard than the one its earlier data actually lived on, making
that data effectively unreachable through the gateway, with no error of
any kind, until pure chance produced the original mapping again. No
existing test exercised this because `cmd/kvgateway/coordinator_test.go`'s
restart test only reopens the 2PC decision log, never a fresh `Ring`, and
`internal/shard/ring_test.go`'s determinism test only checked repeated
calls against one already-constructed `Ring`, not agreement across
independently constructed ones. Fixed by scoring with SHA-256 instead, a
fixed, unseeded function of the shard ID and the key with no per-process
state at all, so the same shard set always produces the same routing
table by construction. A first attempt at a fix used FNV-1a, also
unseeded, but measurement showed materially uneven distribution over
structurally similar short inputs — 3000 keys landing on one shard out of
five instead of the expected 2000 over 10000 sequential keys — so SHA-256
was used instead once that was measured, not assumed. A new regression
test, `TestRingIsStableAcrossIndependentInstances`, builds twenty
independent `Ring` values over the same shard set and requires all of
them to agree on every tested key; it fails immediately against the old
`maphash`-seeded implementation and passes against the current one.

None of these were found by code review — all four original bugs came
from actually running the fault-injection tests repeatedly (the
vote-counting and match-index bugs needed dozens of runs to surface; the
TxnID bug needed an actual leadership change mid-test to trigger) and,
for #3 in particular, from refusing to accept "the test is flaky" as an
answer and instead tracing the exact sequence of raft log indices, terms,
and match-index maps until the real mechanism was clear. Bug #5 came from
the same discipline applied during documentation review: reading a
docstring's claim ("the seed is fixed per-process... every gateway
process routing for the same shard set must be constructed the same way
to agree on where a key belongs") and actually checking whether the code
beneath it made that claim true, rather than accepting a confident-sounding
comment at face value.

## Known gaps and limitations

An audit of this codebase (`go build ./...`, `go vet ./...`, and
`go test ./... -race` all pass cleanly across every package both before
and after the fixes below) found one genuine functional defect, in shard
routing stability, written up as bug #5 above. The remaining items below
are documentation and cleanliness gaps that this revision of the README
fixes or records, plus one genuine design gap between what is implemented
and what the original prose implied, listed here so nobody has to
rediscover them:

1. **`internal/httpapi`, the dashboard, and `internal/shard`/`cmd/kvgateway`
   were fully implemented, but `PLAN.md` still described them in one place
   as "planned and specified but not yet built" and labeled the HTTP API
   `*** NOT YET BUILT ***` in its architecture diagram, contradicting that
   same document's own opening status note. Corrected; that section is now
   marked explicitly as historical context.
2. **`POST /api/v1/ai/transfer`** was implemented and tested
   (`server_test.go`) but missing from the HTTP routes table. Added above.
3. **`-ai-auto-transfer`**, and the core tuning flags `-snapshot-threshold`,
   `-election-min`/`-election-max`, `-heartbeat`, `-max-clock-skew`, and
   `-gc-interval`, all exist in `cmd/kvnode/main.go` but were missing from
   the flags table. Added above.
4. **`internal/config` was an empty, unexplained directory.** `PLAN.md`
   section 6.6 had already recommended either deleting it or leaving a
   one-line `doc.go` explaining the decision not to add a generic config
   package; neither had been done. A `doc.go` recording that reasoning has
   now been added.
5. **`hlc.Clock.Update` is implemented and unit tested but not wired into
   any production message path** (see the "Hybrid Logical Clock" section
   above for the full explanation). This is a real gap between the
   original prose's implication of active cross-node HLC synchronization
   and what the code does today; it does not affect correctness of the
   properties this system actually relies on (transaction ordering via the
   unique `(Physical, Logical, NodeID)` tuple), but it means the
   `-max-clock-skew` flag and `hlc.ErrClockDriftExceeded` are effectively
   dormant in production, only exercised directly by
   `TestHLCPreservesCausalOrderUnderClockSkew`. Wiring a peer timestamp
   into the wire protocol so `Update` runs on every RPC round trip is a
   reasonable follow-up but is a protocol change, not a documentation fix,
   so it is recorded here rather than made silently.
6. **Shard routing was not stable across a `kvgateway` restart.** This one
   was an actual functional defect, not a documentation gap, found and
   fixed during this audit. It is written up as bug #5 in "Bugs found by
   fault injection" above, in the same format as the four bugs the
   original test suite found, alongside the regression test added to
   prevent it recurring.
7. **No `LICENSE` file.** Left as a decision for the project owner rather
   than assumed; recommended before any public distribution.
8. **No `.gitignore`.** Added, covering the compiled binaries and the
   `./data*`/`./d1`-`./d3` directories this README's own run instructions
   create.
