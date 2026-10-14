# Findings — Correctness Audit

Every finding from the Part 1 audit, with severity, reproduction, and status.
"Fixed" entries all carry before/after test evidence (see the named tests and
the final summary). Categories: **Fixed**, **Documented** (pre-existing
behavior preserved deliberately, with a test pinning it), **Open** (known,
not yet fixed).

## Raft core (internal/raft)

### F1. Unlocked `currentTerm` reads in `HandleInstallSnapshot` — **Fixed**
- **Severity:** critical (race-detector violation; can return a stale/torn term to a leader mid-install, corrupting the install handshake).
- **Repro:** `go test ./test/ -run TestElectionStormNoDataRace -race` fired `WARNING: DATA RACE` at `replication.go` (early-return and success-return paths read `n.currentTerm` after `n.mu.Unlock()`).
- **Fix:** term captured under the lock in both return paths.
- **Evidence:** storm test failed with data race before, passes 10×+ under `-race` after.

### F2. Vote-tally map written from RPC goroutines without sync — **Fixed**
- **Severity:** critical (concurrent map write; two overlapping elections crash the process).
- **Repro:** election storm (concurrent `ForceElection` + TimeoutNow) under `-race`.
- **Fix:** `startElection`/`runPreVote` tally votes with per-goroutine local state aggregated under `n.mu`; stale `n.config` reads during the count eliminated.
- **Evidence:** storm test red → green ×5 consecutive `-race` runs.

### F3. Snapshot save+compact raced with concurrent appends (data loss window) — **Fixed**
- **Severity:** critical (durability). `TakeSnapshot` mutated the in-memory log under `n.mu` but compacted the WAL *outside* the lock, reading a slice whose backing array `HandleAppendEntries` could be writing; worse, entries appended between snapshot and compaction were deleted from durable storage by the rewrite.
- **Fix:** save+compaction moved fully under `n.mu` (same lock order `HandleInstallSnapshot` uses).
- **Evidence:** storm test race report through `storage.CompactLogUpTo` before; green after.

### F4. No pre-vote phase (disruptive-server protection missing) — **Fixed**
- **Severity:** high. A partitioned node incremented its term unboundedly (1 → 16 in the repro) and destabilized the cluster on rejoin.
- **Repro (red):** `test/rejoin_prevote_test.go` — isolated node's term ballooned while partitioned; on rejoin the incumbent leader was deposed despite being healthy.
- **Fix:** full pre-vote phase per the Raft dissertation §9.6:
  - `runPreVote` probes with `Term+1` but non-binding semantics; real election only on quorum grants.
  - `hasLiveLeader` check in `HandleRequestVote`'s pre-vote branch (voters reject probes while hearing from a live leader); a leader grants based on role, not its (always-stale) election deadline.
  - `TimeoutNow` (leadership transfer) **skips** pre-vote — the leader already verified catch-up; also verified transfer regression tests stay green.
  - Failed pre-vote never touches `electionDeadline` (that timer means exactly "last heard from leader"); probe-spam prevention via a separate `preVoteBackoffUntil` tick-side gate. The naive "reset the deadline on failure" approach caused a livelock that made `TestFullNetworkPartitionNoSplitBrain` flaky — root-caused and removed.
- **Evidence:** `TestStaleRejoiningNodeDoesNotDisruptCluster` red → green ×10 under `-race`; `TestFullNetworkPartitionNoSplitBrain` and `TestLogReplicationAndRead` regressions fixed and green ×10 in the full fault suite.

### F5. Unbounded replication fan-out (no backpressure) — **Fixed**
- **Severity:** high (memory exhaustion + matchIndex regressions). Every heartbeat spawned a fresh `replicateToPeer` goroutine per peer with no in-flight guard: 50 concurrent RPCs/sec against a slow follower, interleaved out-of-order replies.
- **Repro (red):** `internal/raft/backpressure_test.go` — peak in-flight AppendEntries = 19 (linear growth at 10ms heartbeat) with the guard disabled.
- **Fix:** per-peer in-flight slot, released on **every** exit path (audit found 6 paths; an initial version leaked the slot on the transport-error path — caught and fixed before merge).
- **Evidence:** red peak=19 → green peak=1, ×5 `-race` runs; full fault suite ×10 green.

### F6. Silent WAL append failures (durability) — **Fixed**
- **Severity:** high. `_ = n.storage.AppendEntries(...)` in four places (leader no-op, propose, follower append, snapshot-install compact) plus `SaveHardState`/`SaveConfiguration`: a disk failure let in-memory state advance and entries commit with **no durable local record**, silently.
- **Fix:** every durable-write error now increments `Status.WALFailures` and logs loudly. The node keeps serving (Raft's in-memory log remains the protocol source of truth; peers can still commit), but the failure is observable.
- **Evidence:** `internal/raft/wal_failure_test.go` — closed-storage proposal previously invisible; now `WALFailures >= 1` and a log line appear.

### F7. Leader's own committed value can lag its store in tests — **Documented**
- **Severity:** low (test-contract issue, not a protocol bug). `applyLoop` applies asynchronously (20ms ticker + signal); a follower can legitimately have `commitIndex == leader's` while `lastApplied` lags. The leader, however, applies before `Commit()` returns (`applyCommitted` sets `lastApplied` before delivering the proposal result).
- **Action:** `TestLogReplicationAndRead` rewritten to assert the real invariant (leader immediately consistent; followers bounded-converge) instead of racy immediate follower reads. Flakiness (4/50 at count=50) eliminated without weakening the assertion.

## MVCC / storage

### M1. Write skew passed (no read-set validation) — **Fixed**
- **Severity:** critical for the documented isolation story. `CommitRequest.ReadSet` was populated but never validated; two interleaved txns could each read the other's key and write disjoint keys, violating the on-call invariant.
- **Repro (red):** `test/mvcc_write_skew_test.go` — both txns committed, `x=-10, y=-10`.
- **Fix:** first-committer-wins read-set validation in `ApplyCommit` (a read key written by any txn committed in `(beginTs, commitTs]` conflicts → abort).
- **Evidence:** red (both commit) → green (second txn rejected as `Conflict`).

### M2. `appliedTxns` unbounded growth — **Fixed**
- **Severity:** medium (memory leak on every committed txn, forever).
- **Fix:** bounded retention — a commit only needs dedup against entries a replay could still deliver; pruned against the GC horizon with an idempotency guard so pruning can't break log-replay dedup.
- **Evidence:** `internal/mvcc/store_test.go` white-box growth test.

### M3. Abandoned transactions pin the GC horizon forever — **Fixed**
- **Severity:** medium (a leaked/abandoned txn stops all version GC → unbounded version growth).
- **Fix:** `Engine.EvictAbandonedTxns` + periodic sweeper in the existing GC goroutine expires `activeTxns` older than a max age.
- **Evidence:** `internal/storage/engine_test.go` — pinned horizon released after eviction; GC proceeds.

### M4. My own GC-boundary regression, caught by the fault suite — **Fixed**
- **Severity:** critical (transient). During M2 I "fixed" the GC keep-boundary to default to wiping versions when none were at-or-before the horizon; with HLC lag between nodes, freshly committed versions were wiped while reads were in flight. `TestNonOverlappingWritesNeverConflict` and `TestTxnConflictRetries` failed ~intermittently under load ordering.
- **Root cause analysis:** the original conservative default (keep everything when no version ≤ horizon) is correct: readers at any ts ≥ horizon may need those versions.
- **Fix:** boundary reverted (conservative default), appliedTxns pruning kept.
- **Evidence:** fault suite ×10 green after revert (326s, 0 failures); isolated 360-iteration run green.

## Transport / 2PC coordinator

### T1. Silent `_ =` error swallows in the 2PC coordinator — **Fixed**
- **Severity:** medium. Abort/done WAL records around the caller-visible prepare error were dropped on the floor (staticcheck SA4010 on the dead `prepared` tracking also found here).
- **Fix:** logged loudly with txn context; dead `prepared` slice removed with a comment explaining why (abort resolves all shards; `AbortPrepared` on an unprepared shard is a documented no-op).

## HTTP API

### H1. Unbounded request bodies and query params — **Fixed**
- **Severity:** high (DoS). Every JSON decode read unbounded `r.Body`; keys/values flow into the raft log on every follower.
- **Fix (with red tests in `internal/httpapi/hardening_test.go`):** `http.MaxBytesReader` on KV PUT (1MiB), txn (4MiB), AI query (8KiB); value cap 64KiB (413), key cap 256B (414), txn op cap 128 (400); `limit`/`n`/`horizon` clamped to ≤1000. All 8 tests failed against the old server, pass now.
- **Breaking change:** none for valid requests; oversized/invalid requests that previously "worked" (or hung) now get 413/414/400. Wire protocol unchanged.

### H2. Malformed leadership-transfer body silently used the recommendation — **Fixed**
- **Severity:** medium (operator surprise). `{"target":"nope"}` was silently ignored and the *current AI recommendation's* target was transferred to.
- **Fix:** present-but-invalid JSON body → 400. Empty body still valid (falls back to recommendation).

## AI / LLM (summary — full detail in the AI section of the final report)

### A1. Lenient model-reply parsing (prompt-injection hazard) — **Fixed**
- Code fences / prose-wrapped JSON were stripped silently; unknown fields and trailing data accepted. Now a strict ONLY-JSON contract: fences → error, prose → error, unknown fields → error (`DisallowUnknownFields`), trailing data → error, multiple text blocks → error, body > cap → error. Documented decision: **reject**, not strip (leniency is exactly where an injected payload hides).
- **Evidence:** full response-shape matrix in `internal/ai/llm_test.go`.

### A2. Plan whitelist enforced at one layer only — **Fixed**
- `ValidatePlan` (op whitelist, key/value/step caps) now enforced both in `AnthropicBackend.Plan` and re-checked in `NLQueryEngine.Query` before any step executes; poison-input tests (`internal/ai/nlp_test.go`) prove injected ops (`exec`), fake JSON plans, oversized values, and duplicate-JSON smuggling never reach the executor.

### A3. No LLM cost guard — **Fixed**
- `planRateLimiter` (max 2 in-flight, 20/min default) with `ErrLLMRateLimited`; graceful degradation to rules; counted separately in `LLMStats.RateLimited`.

### A4. Unavailable backend could attempt network calls — **Fixed (pinned by test)**
- `noTransportRoundTripper` fails the test if any transport call is attempted while `Available()==false`; zero network calls proven.

### A5. No usage observability — **Fixed**
- `QueryUsageStats` (rules vs llm vs llm-failures) + backend `LLMStats` (calls/errors/rate-limited/latency percentiles) exposed at `GET /api/v1/ai/usage`; decision logging on every backend call (`kind=... outcome=... duration_ms=...`, never prompt/response contents).

## Sharding / gateway audit

### S1. Ring-change stability was under-tested — **Fixed (property tests added)**
- **Severity:** medium. The maphash-seed incident recorded in ring.go's doc
  (a restart silently re-routed existing data) shows exactly what a routing
  regression costs. Existing tests covered distribution and one add, but not
  the full ownership-invariant.
- **Added** (`internal/shard/ring_property_test.go`):
  `TestRingAddShardMovesOnlyOwnedKeys` (adding a shard may only move keys
  INTO it, ≤ ~1/N of keys, sourced proportionally),
  `TestRingRemoveShardReturnsKeysHome` (every key returns to its exact
  pre-change owner), `TestRingRepeatedReconfigCyclesAreFullyReversible`
  (add/add/drop/add/drop/drop lands back on base routing for 5k keys), and
  `TestRingEmptyKeyAndUnicodeKeysRoute` (empty/NUL/unicode keys).
- All pass; the ring's HRW implementation was already correct — these pin
  the invariant against future regression.

### G1. Gateway handlers had unbounded bodies — **Fixed**
- **Severity:** high (same DoS class fixed in httpapi, still open at the
  gateway edge). Red tests: oversize PUT value / 2MiB body / 301-byte key /
  oversize txn value all returned 200 before.
- **Fix:** `cmd/kvgateway/limits.go` mirrors httpapi's caps (same numbers,
  so a request passing the gateway can't be rejected at the shard for size);
  `MaxBytesReader` + 413/414 on KV PUT, txn (with per-op key/value caps and
  the 128-op cap).
- All four red tests now pass under `-race`; full kvgateway suite ×3 green.

### S2. Shard-outage isolation — **Verified (test pinned, no bug found)**
- When one shard's cluster is killed, its keys must error loudly and
  promptly while the other shard's keys keep working with zero errors and
  zero data disturbance. `TestGatewayShardOutageIsolatesErrorsToDeadShard`
  proves this holds today (passed pre-change); kept as a regression pin.
- Scope note: this design has NO active rebalancing — routing is a pure
  function of the shard ID set (see ring.go's doc), so the Part 1 ask about
  "hammering reads/writes during an active rebalance" reduces to the ring-
  stability property tests in S1 plus the outage test here; there is no
  in-flight shard-move machinery to test.

## Part 2 additions (verified)

### P1. Porcupine linearizability harness — **Added**
- `test/linearizability_test.go`: 6 concurrent clients record a real GET/PUT
  history against the live 5-node cluster while partitions churn; the history
  is checked by github.com/anishathalye/porcupine against a sequential
  register model. Soundness of the history is preserved by retry-to-success
  (idempotent same-value re-put) for writes — an errored put may or may not
  have taken effect, so it can't be dropped — while errored reads (which had
  no effect) may be omitted.
- **Teeth test**: `TestLinearizabilityCheckerDetectsStaleReads` proves the
  model rejects a stale read after a completed put AND accepts the corrected
  history (guards against a trivially-accepting checker).
- Result: 360-op histories verified linearizable ×3 consecutive runs under
  `-race` with active partition churn.

### P2. 60s race-detector soak — **Added; caught a real race**
- `test/soak_test.go`: concurrent writers + lost-write verification +
  readers + leadership transfers + minority crash/restart + partition churn,
  60s under `-race`. Caught `fault.Cluster.Leader()` reading `running`
  unlocked vs `StopNode`/`RestartNode` writes — fixed under `c.mu`.
- Result: green ×2 (5,160 writes, 0 errors, 0 lost writes).

## Dashboard / NL-query hardening pass

### H1. NL rule ordering: generic "get" rule swallowed fixed phrases — **Fixed**
- **Severity:** medium (functional; every "show anomalies"-style query was
  misread as a key lookup).
- **Repro:** `go test ./internal/ai/ -run TestNLQueryDocumentedPhrasesHitIntendedRules`
  — pre-fix: `query "show anomalies": intent="get", want "anomalies"
  (answer: "there is no key \"anomalies\" in the store")`. Same for
  "show recommendation".
- **Fix:** fixed-phrase/no-capture rules (help, key_count, status, leader,
  anomalies, recommend, forecast) now precede the generic get/set/delete
  capture rules in `buildRules()`; added the missing "show recommendation"
  alternative to the recommend pattern. Explicit-get escape hatch
  ("get anomalies") still reaches the get rule — pinned by the same test.

### H2. Dashboard scoreTable was dead static HTML — **Fixed**
- **Severity:** low (misleading UI; no data-path effect).
- **Repro:** `go test -tags integration ./internal/httpapi/ -run
  TestDashboardScoreTablePopulated` — pre-fix: the placeholder row
  ("enable -ai and -peer-http for multi-node scoring") persisted even when
  applyRecommendation had real per-node fitness.
- **Fix:** new `renderScoreTable(scores, leaderId)` in webui/index.html,
  called from both applyRecommendation paths; rows are node id + fitness
  sorted best-first, leader flagged. Values written via textContent (never
  interpolated into innerHTML), so node labels cannot inject markup.
  Placeholder returns only when there is genuinely no score data.
  DOM-level regression tests run the shipped inline JS verbatim under
  goja (github.com/dop251/goja, integration build tag).

### H3. LLM failure was indistinguishable from "no rule matched" — **Fixed**
- **Severity:** medium (operability; e.g. a typo'd -ai-anthropic-model
  producing API 404s looked identical to uncovered queries).
- **Repro:** `go test ./internal/ai/ -run TestNLQueryLLMFailureMessageDistinctFromNoRuleMatch`
  — pre-fix: both paths returned the identical "I didn't recognize that"
  copy.
- **Fix:** when a backend is configured+available but Plan() errors, Query
  now returns the distinct, deterministic message "the AI assistant is
  enabled but the request failed; falling back to rule-based matching" plus
  help text, with Intent "llm_failure". Raw backend error strings still
  never reach the caller (pinned by test); usage stats still count
  llm_failure. The invalid-plan (poisoned plan) path keeps the generic
  unrecognized copy — no LLM attempt observable to the user there — and its
  existing tests are unchanged.

## Open / documented-not-fixed

### O4. Provider lock-in / paid-API dependency — **Fixed**
- **Severity:** medium (operability + cost; the Anthropic account had no
  credits, so the NL query path could never use the LLM in practice).
- **Fix:** OpenAICompatBackend (internal/ai/llm_openai.go) speaks the OpenAI
  Chat Completions wire format, natively supporting Google Gemini's
  FREE-tier OpenAI-compatible endpoint (GEMINI_API_KEY, default model
  gemini-2.5-flash) and, via NewOpenAICompatBackend, any other OpenAI-
  compatible provider (Groq free tier, OpenRouter :free, local Ollama).
  Identical safety contract to AnthropicBackend: strict JSON-only reply,
  DisallowUnknownFields + no trailing data, whitelist/size validation,
  in-flight + per-minute rate limiting, error-cause log lines without
  payload. kvnode prefers GEMINI_API_KEY, falls back to ANTHROPIC_API_KEY.
  Tests: 8 new (response matrix, poisoned plan, timeout, stats/log cause,
  rate limit, no-key, engine E2E) + live Gemini E2E under -tags
  integration. Note: "OpenAI the company" is NOT free — the win here is the
  OpenAI-compatible *format*, which free providers also speak.

### O3. outcome=error LLM log lines omitted the failure cause — **Fixed**
- **Severity:** medium (diagnosability; found during live debugging of an
  actual cluster where every dashboard NL query silently fell back to
  rules).
- **Repro:** with a real API failure (in this incident: "Your credit
  balance is too low"), the [ai-llm] log line was only
  `kind=plan outcome=error duration_ms=...` — the provider's error text was
  dropped, making billing/auth/rate-limit failures indistinguishable from
  contract failures in the log.
- **Fix:** finish() now carries a detail: provider/transport error text for
  API failures (truncated to 200 bytes), static failure-class labels for
  contract failures ("model reply failed strict JSON contract", "model plan
  rejected by whitelist/size validation") so model output never reaches the
  log. Pinned by `TestAnthropicBackendErrorLogIncludesCause`, which also
  asserts the user prompt and model content never leak. Live replay against
  the real API now logs:
  `detail=ai: anthropic api error: Your credit balance is too low ...`.
- **Operational note from the same incident:** the running 3-node cluster
  was healthy code-wise; its NL fallbacks were caused by an Anthropic
  account with no credits (auth ok, default model claude-sonnet-4-6
  accepted, billing check rejects). Fix is account billing, not code.

### O1. Real-network fault injection (Part 3 scope)
The fault-injection suite is in-process (sim transport). Real TCP-level partial reads, RST handling, and DNS failures are not covered. Status: not attempted this pass.

### O2. Pre-vote backoff and `electionDeadline` interaction under clock skew
Pre-vote uses wall-clock `time.Now()` via `preVoteBackoffUntil`. In a process with skewed timers this is fine (single clock source per process), but the dissertation's check-quorum- before-vote refinement (voter-side quorum check on probes) is not implemented — a voter grants a probe based on leader liveness only, not quorum health. Consequence: a minority-side node can still grant probes to another minority node; the pre-vote quorum check itself prevents the disruptive election, so this is an efficiency nit, not a safety gap. Status: documented, not fixed.
