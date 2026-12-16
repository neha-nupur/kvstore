# Data Explorer Operations Guide

## Query Caps & Rate Limits

- **Max Key Length:** `256` bytes (`maxKeyBytes`). Supports arbitrary UTF-8, slash characters, and binary keys via `key_b64` base64 encoding.
- **Page Size (`limit`):** Default `50`, capped at `200` (`MaxPageSize`).
- **Per-Shard Scan Guard (`MaxScanKeys`):** `10,000` keys scanned per request (`TruncatedByScanCap: true` + explicit warning if exceeded).
- **Preview & Full Payload Bounds:** Default value preview `4 KiB` (`DefaultPreviewBytes`, max preview `16 KiB`), bounded full retrieval capped at `64 KiB` (`MaxFullValueBytes`).
- **Rate Limiting:** `240` requests/min per client IP on Data Plane `/api/v1/data/*` (returns `429 Too Many Requests` and increments `explorer_rate_limit_rejections_total`), layered underneath Control Plane per-IP/key rate limits.

## Observability Metrics (`internal/metrics`)

- `explorer_requests_total`, `explorer_latency_ms`
- `explorer_history_latency_ms`
- `explorer_keys_scanned_total`, `explorer_keys_returned_total`
- `explorer_cursor_errors_total`, `explorer_shard_errors_total`
- `explorer_large_value_reads_total`, `explorer_rate_limit_rejections_total`

## Partial Multi-Shard Behavior

When one or more shards in a topology are unreachable or time out:
- Reachable shards are merge-sorted and returned with `"partial": true`.
- Unreachable shards are listed explicitly in `unavailable_shards` and `shard_statuses` with their exact error.
