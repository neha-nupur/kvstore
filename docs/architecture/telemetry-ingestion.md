# KVStore Enterprise — Telemetry Ingestion Protocol & Delivery Guarantees

## Versioned Envelope (`telemetry.v1`)

Implemented in [`internal/telemetry/protocol.go`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/internal/telemetry/protocol.go):

- `schema_version`: `"telemetry.v1"`
- `batch_id`: Unique random identifier used for idempotent deduplication (`telemetry_batches`).
- `org_id`, `cluster_id`, `sender_id`, `sender_role` (`kvnode` | `kvgateway`), optional `node_id` and `shard_id`.
- `sequence`, `sent_at_unix_ns`, `collected_at_unix_ns`.
- `samples[]`: Bounded to `MaxBatchSamples = 500` and `MaxBatchBytes = 512 KiB` (API body cap `2 MiB`).

## Security & Validation Rules

1. **Authentication:** Bearer token verified by `dpauth.Verifier` requiring `telemetry:write` scope (`kvcontrol` AdminSecret and end-user JWTs are never accepted).
2. **Revocation & Binding:** If a DB record exists in `dataplane_credentials` for the token's `jti` with `revoked_at != NULL`, ingestion immediately returns `401 credential_revoked`. Credential `org` and `cid` claims must match the envelope's `org_id` and `cluster_id`.
3. **Registered Sender Verification:** Envelopes are rejected (`403 forbidden`) unless `sender_id` (or `node_id`) corresponds to a non-removed node or configured gateway in the cluster.
4. **Clock Skew & Labels:** Timestamps exceeding `MaxClockSkew` (5 minutes future) or `MaxPastSkew` (24 hours past) fail validation with `400`. Labels containing keys such as `key`, `value`, `token`, `secret`, `password`, or `user_id`, or keys outside `AllowedOperationalLabels`, are rejected before database insertion.

## Bounded Asynchronous Delivery (`telemetry.Shipper`)

```mermaid
sequenceDiagram
    participant Collector as CollectNodeSamples / CollectGatewaySamples
    participant Queue as Bounded Memory Channel (64)
    participant Spool as Bounded Disk Spool (4 MiB FIFO)
    participant CP as POST /api/v2/telemetry/ingest

    Collector->>Queue: Non-blocking enqueue
    alt Queue Full
        Queue-->>Spool: Spool dropped batch to disk (evict oldest beyond 4 MiB)
    end
    Queue->>CP: HTTP POST Envelope + Bearer dpauth token
    alt Transient 5xx / Network Error
        CP-->>Queue: Backoff + jitter retry (up to RetryLimit)
        Queue-->>Spool: Persist unacknowledged batch for recovery
    else HTTP 202 Accepted
        Spool->>CP: Drain pending spool files asynchronously
    end
```
