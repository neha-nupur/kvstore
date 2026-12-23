# Operations Guide — Telemetry & Alerting Troubleshooting

## Common Ingestion Rejections

| HTTP Status | Code | Cause & Remediation |
|---|---|---|
| `401` | `unauthorized` | Bearer token missing, expired, wrong scope (must include `telemetry:write`), or signed with another key (`AdminSecret` is rejected). Issue a new credential via `/monitoring`. |
| `401` | `credential_revoked` | Token JTI was revoked in `dataplane_credentials`. Mint and deploy a replacement token. |
| `403` | `forbidden` | Token `org` or `cid` claim does not match envelope, or `sender_id` / `node_id` is not registered as an active node or gateway on that cluster. |
| `400` | `validation_error` | Envelope clock skew (> 5m future / > 24h past), batch > 500 samples, or forbidden/unallowlisted label (`key`, `value`, `token`, `secret`, `password`, `user_id`). |
| `429` | `cardinality_exceeded` | Active metric series exceeded `MaxSeriesPerCluster` (2000). Review unexpected label churn or consolidate unused series. |

## Gaps or Stale Senders in `/monitoring`

1. Inspect `telemetry_shipper_*` counters locally on `kvnode`/`kvgateway` via `/api/v1/metrics.json`.
2. Check `/monitoring` → **Ingestion Senders & Liveness** for `last_sequence` and `last_received_at`.
3. Verify disk spool directory (`-telemetry-spool-dir`) permissions and confirm network reachability from Data Plane to `kvcontrol`.

## Webhook Delivery Failures

Check the alert card's `last_notify_error` or webhook record:
- Private, loopback, link-local, or cloud metadata IPs (`169.254.169.254`) are blocked by default SSRF policy (`dataplane.ValidateHostIPPolicy`).
- Targets returning HTTP `3xx` redirects fail immediately because redirects are disabled.
- Delivery secrets are stored encrypted and never written into logs or `last_notify_error`.
