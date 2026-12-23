# Encryption at Rest, KMS, Email, SIEM & Compliance

## Envelope Encryption & KMS

- **Algorithm:** Authenticated AES-256-GCM envelope encryption separating per-secret/blob Data Encryption Keys (DEKs) from Key Encryption Keys (KEKs).
- **Providers:** `local_dev`, `env` (`KVCONTROL_KMS_MASTER_KEY`), plus configuration/status adapters for `aws_kms`, `azure_key_vault`, and `gcp_kms` (external cloud providers explicitly report `unavailable` when credentials or network KMS transport are absent).
- **Storage Encryption (`-storage-enc-key` / `KVNODE_STORAGE_ENC_KEY`):** Raft WAL records and snapshots support optional `KVE1` envelope encryption while reading legacy plaintext WAL/snapshot records transparently across upgrades.
- **Key Rotation (`/api/v2/orgs/{orgId}/kms/rotate`):** Creates new key versions, re-encrypts stored SSO/SMTP/SIEM secrets, retains historical keys in `retained` state (preventing deletion while protected/retained), and tracks progress in `encryption_rotation_jobs`.

## SMTP & Transactional Notifications (`/api/v2/orgs/{orgId}/email/*`)

- Supports `STARTTLS`, implicit TLS (`465`), and plaintext dev SMTP with bounded async retries.
- Sends verification, password-reset (single-use tokens, never logged), invitation, membership, SSO change, security alert, and API key expiration emails without exposing user existence.
- Reports `unconfigured` honestly when SMTP is disabled or unconfigured.

## SIEM & Audit Integrity (`/api/v2/orgs/{orgId}/siem/*`, `/compliance/*`)

- **SIEM Export:** Bounded asynchronous pipeline (`1024` buffer) with deduplication, retries, backpressure drop tracking, secret redaction, SSRF endpoint validation, JSON/ArcSight CEF formatters, and HTTPS webhook / Syslog transports.
- **Tamper-Evident Audit Chain:** Audit writes link chronologically via SHA-256 hashes (`audit_chain_hashes`), verifiable via `POST /compliance/audit/verify`, alongside JSON/CSV/CEF audit exports and retention policies.
- **Compliance Scope:** Technical controls support enterprise governance workflows; they do not by themselves constitute formal SOC 2, ISO 27001, HIPAA, or GDPR certification.
