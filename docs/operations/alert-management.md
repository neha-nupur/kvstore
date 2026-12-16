# Operations Guide — Alert Rules, Silencing & Webhooks

## Creating Alert Rules

Operators (`alerts:manage` permission) can manage rules via `/alerts` or `POST /api/v2/alerts/rules` / `PATCH /api/v2/alerts/rules/{ruleId}`:

- Supported operators: `gt`, `gte`, `lt`, `lte`, `eq`.
- Supported severities: `info`, `warning`, `critical`.
- `for_duration_sec`: Sustained breach window before transitioning from `pending` to `firing` (use `0` for immediate firing).
- Optional `webhook_id`: References an org-scoped notification webhook.

## Silencing Alerts

Operators (`alerts:silence`) can silence active `pending` or `firing` alerts for 1 second up to 7 days with a mandatory audit reason (`POST /api/v2/alerts/{alertId}/silence`). Silenced transitions are appended to immutable `alert_history`.

## Verifying Webhook Signatures

Every webhook HTTP POST includes `X-KV-Delivery-ID` and, when a secret was configured, `X-KV-Alert-Signature` equal to the lowercase hex HMAC-SHA256 digest of the raw JSON request body. Receivers should verify the HMAC signature before processing payloads.

HTTP `3xx` redirects from webhook endpoints are intentionally blocked to prevent SSRF bypasses.
