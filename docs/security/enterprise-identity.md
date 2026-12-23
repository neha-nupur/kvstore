# Enterprise Identity Architecture (SSO & SCIM 2.0)

## Single Sign-On (OIDC & SAML 2.0)

KVStore Enterprise integrates organization-scoped OIDC and SAML 2.0 providers alongside local password + TOTP MFA authentication.

### OpenID Connect (`/api/v2/sso/oidc/{providerId}/*`)
- **Protocols & Flows:** OIDC Discovery (`/.well-known/openid-configuration`), Authorization Code Flow, mandatory `S256` PKCE, single-use `state` and `nonce` bindings (`sso_auth_states`), encrypted client secret & refresh token storage.
- **Verification:** Fetches provider `jwks_uri` over SSRF-validated transport and verifies `RS256`, `ES256`, and `EdDSA` ID token signatures, `iss`, `aud`, `exp`, `nbf` (with 60s skew), and `nonce`.
- **Supported Providers:** Microsoft Entra ID, Google Workspace, Okta, Keycloak, and standards-compliant OIDC providers.

### SAML 2.0 (`/api/v2/sso/saml/{providerId}/*`)
- **Service Provider Endpoints:** `/metadata`, `/login`, `/acs`, `/slo`.
- **Verification:** Validates IdP XML metadata (`EntityDescriptor` / `X509Certificate`), verifies XML-DSig `SignedInfo` + assertion SHA-256 digest against primary or previous-rotation IdP X.509 certificates, checks `Issuer`, `Audience`, `Recipient`, `NotBefore`/`NotOnOrAfter`, and enforces single-use Assertion ID replay prevention (`saml_assertion_replays`).

### Safety Guarantees
- Local password/MFA administrator recovery always remains available if an IdP becomes unreachable.
- Unlinked local accounts require explicit `allow_account_linking=true` and verified IdP email claims.
- Role mapping defaults to `read_only` and refuses automatic escalation to `org_owner` or `security_admin`.

## SCIM 2.0 Provisioning (`/api/v2/scim/v2/*`)

- Authenticated via per-organization Bearer tokens (`scim_tokens` stored as SHA-256 hashes with prefix, expiration, and zero-downtime rotation).
- Supports `/Users` and `/Groups` (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`) plus `filter` (`userName eq`, `externalId eq`) and pagination (`startIndex`, `count`).
- Deactivation sets organization membership to `suspended` and revokes active sessions without erasing audit trails.
