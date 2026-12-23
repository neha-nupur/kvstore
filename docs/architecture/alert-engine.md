# KVStore Enterprise — Persistent Alert Engine & Webhook Delivery

## Lifecycle State Machine

Implemented in [`internal/controlplane/telemetry/alerts.go`](file:///d:/Neha/IIITV/Sem%203/SE/kvstore/internal/controlplane/telemetry/alerts.go), alert state transitions are persisted atomically alongside immutable `alert_history` audit records (`SaveAlertWithTransition`).

```mermaid
stateDiagram-v2
    [*] --> pending : Threshold breached and for_duration_sec > 0
    [*] --> firing : Threshold breached and for_duration_sec == 0
    pending --> firing : Sustained breach >= for_duration_sec
    pending --> resolved : Condition clears before firing
    firing --> resolved : Condition clears (triggers resolution webhook)
    pending --> silenced : Operator silences alert
    firing --> silenced : Operator silences alert
    silenced --> resolved : Silence window expires and condition cleared
    silenced --> firing : Silence window expires and breach persists
    resolved --> pending : Subsequent breach re-triggers rule
```

## Security & Notification Boundaries

- **Implemented Notification Channel:** Signed outbound HTTP webhooks (`notification_webhooks`) with secret material encrypted via AES-GCM `SecretBox` at rest (`secret_hint` only returned in APIs) and signed via `X-KV-Alert-Signature` (HMAC-SHA256 hex digest of JSON body).
- **SSRF Protection:** Webhook URLs are validated via `dataplane.ValidateEndpointURL` and `dataplane.ValidateHostIPPolicy` on registration and again on delivery using `dataplane.SafeDialContext`, rejecting loopback (unless explicitly permitted by test/dev policy), cloud metadata (`169.254.169.254`, `100.100.100.200`, `fd00:ec2::/32`), private CIDRs, and HTTP `3xx` redirects (`http.ErrUseLastResponse`).
- **Scope Boundary:** Direct SMTP email, SMS, and native Slack API OAuth clients are **not** built into Phase 10; external chat/paging workflows should consume signed webhooks through a relay.
