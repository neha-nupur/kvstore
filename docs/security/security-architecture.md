# KVStore Enterprise Security Architecture

## 1. Control Plane Authentication & Authorization

- **Password Security:** Argon2id password hashing with unique per-user salts.
- **Sessions & Cookies:** Short-lived JWT access tokens (`Authorization: Bearer ...` or HTTP-only `kv_access` cookie) paired with rotating server-stored refresh tokens with reuse/replay detection.
- **CSRF Protection:** Double-submit cookie / `X-CSRF-Token` validation on cookie-authenticated state-changing endpoints.
- **Multi-Factor Authentication:** Time-based One-Time Passwords (TOTP) encrypted at rest using AES-256-GCM (`KVCONTROL_MFA_ENC_KEY`) plus hashed single-use recovery codes.
- **RBAC & Scoped API Keys:** Organization-scoped roles (`org_owner`, `org_admin`, `cluster_admin`, `operator`, `developer`, `analyst`, `billing_admin`, `readonly`) and prefixed API keys (`kva_...`) that intersect token scopes with the creator's live organization role.
- **Fail-Closed Production Startup:** When `KVCONTROL_DEV_MODE=false`, `kvcontrol` refuses startup if required cryptographic keys or database settings are absent.

## 2. Data Plane Transport & Administrative Security

- **TCP Mutual TLS (`internal/tlsutil`):** Optional TLS and client-certificate mTLS between Raft peers, KV clients, and `kvgateway`.
- **Node HTTP TLS & HMAC Admin Auth (`internal/httpapi`):** Mutating cluster administration (`/api/v1/cluster/*`) and leadership-transfer endpoints require HMAC-SHA256 canonical request signatures (`X-KV-Timestamp`, `X-KV-Nonce`, `X-KV-Signature`), timestamp-skew bounds, and single-use nonce replay rejection. Non-loopback plaintext HTTP is rejected when admin auth is enforced.

## 3. SSRF, Secret Redaction & Intelligence Guardrails

- **SSRF Defense:** Outbound Control Plane polls to Data Plane nodes, webhook alerting sinks, OIDC discovery/JWKS URLs, and SIEM destinations validate target hosts/IPs against loopback, link-local (`169.254.0.0/16`), cloud metadata, and unpermitted private ranges unless explicitly configured for controlled local dev.
- **Secret Redaction:** Credential patterns (`password`, `secret`, `token`, `authorization`, `api_key`, `private_key`) are redacted before persisting audit records, telemetry error strings, or intelligence query history, and secrets are never echoed in API responses.
- **Read-Only NL Assistant:** Natural-language operational queries strictly reject SQL statements and mutation phrases and never invoke Data Plane mutation endpoints.
