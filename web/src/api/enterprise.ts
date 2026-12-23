import { apiFetch } from './auth'

export interface SSOProvider {
  id: string
  org_id: string
  name: string
  protocol: 'oidc' | 'saml' | string
  provider_type: string
  enabled: boolean
  allow_insecure_local: boolean
  issuer_url: string
  client_id: string
  has_client_secret: boolean
  discovery_url: string
  authorization_endpoint: string
  token_endpoint: string
  userinfo_endpoint: string
  jwks_uri: string
  scopes: string
  saml_idp_entity_id: string
  saml_sso_url: string
  saml_slo_url: string
  saml_idp_cert_pem?: string
  default_role: string
  auto_provision: boolean
  allow_account_linking: boolean
  health_status: string
  last_error?: string
  last_checked_at?: string
}

export interface SCIMToken {
  id: string
  org_id: string
  name: string
  token_prefix: string
  default_role: string
  role_mapping_json: string
  expires_at?: string
  revoked_at?: string
  last_used_at?: string
  created_at: string
}

export interface SCIMIdentity {
  id: string
  user_id: string
  external_id: string
  user_name: string
  display_name: string
  active: boolean
  updated_at: string
}

export interface EmailConfiguration {
  org_id: string
  enabled: boolean
  host: string
  port: number
  tls_mode: string
  username: string
  has_password: boolean
  from_address: string
  from_name: string
  status: string
  last_error?: string
  last_tested_at?: string
}

export interface EmailDelivery {
  id: string
  recipient: string
  template: string
  subject: string
  status: string
  attempts: number
  last_error?: string
  created_at: string
}

export interface KMSProviderInfo {
  kind: string
  available: boolean
  reason: string
}

export interface KMSConfiguration {
  org_id: string
  provider_kind: string
  enabled: boolean
  active_key_id: string
  key_version: number
  region: string
  endpoint: string
  key_arn_or_id: string
  status: string
  last_error?: string
  last_rotated_at?: string
}

export interface EncryptionKey {
  id: string
  key_id: string
  version: number
  provider_kind: string
  algorithm: string
  state: string
  protected: boolean
  created_at: string
  rotated_at?: string
}

export interface EncryptionRotationJob {
  id: string
  from_key_id: string
  to_key_id: string
  target_scope: string
  status: string
  total_items: number
  processed_items: number
  last_error?: string
  started_at: string
  completed_at?: string
}

export interface SIEMDestination {
  id: string
  name: string
  kind: string
  format: string
  endpoint: string
  has_auth_header: boolean
  syslog_network: string
  enabled: boolean
  allow_insecure_local: boolean
  status: string
  last_error?: string
  delivered_count: number
  failed_count: number
  dropped_count: number
}

export interface AuditExportJob {
  id: string
  format: string
  status: string
  record_count: number
  digest_sha256: string
  payload_text?: string
  created_at: string
}

export interface ComplianceStatus {
  org_id: string
  technical_controls: Record<string, boolean>
  certifications_claimed: string
  chain_integrity: {
    verified: boolean
    total_checked: number
    broken_at_seq?: number
    reason?: string
  }
  retention_days: number
  siem_forward_enabled: boolean
  siem_destination_count: number
  kms_status: string
  active_key_id?: string
  notes: string[]
}

export const listSSOProviders = (orgId: string) =>
  apiFetch<{ items: SSOProvider[] }>(`/orgs/${orgId}/sso/providers`)

export const createSSOProvider = (orgId: string, body: Record<string, unknown>) =>
  apiFetch<SSOProvider>(`/orgs/${orgId}/sso/providers`, { method: 'POST', body: JSON.stringify(body) })

export const testSSOProvider = (orgId: string, providerId: string) =>
  apiFetch<{ healthy: boolean; status: string; error?: string }>(`/orgs/${orgId}/sso/providers/${providerId}/test`, { method: 'POST', body: '{}' })

export const deleteSSOProvider = (orgId: string, providerId: string) =>
  apiFetch<{ deleted: boolean }>(`/orgs/${orgId}/sso/providers/${providerId}`, { method: 'DELETE' })

export const parseSAMLMetadata = (orgId: string, metadataXml: string) =>
  apiFetch<{ entity_id: string; sso_url: string; slo_url?: string; cert_pem: string }>(`/orgs/${orgId}/sso/saml/parse-metadata`, {
    method: 'POST',
    body: JSON.stringify({ metadata_xml: metadataXml }),
  })

export const listSCIMTokens = (orgId: string) =>
  apiFetch<{ items: SCIMToken[] }>(`/orgs/${orgId}/scim/tokens`)

export const createSCIMToken = (orgId: string, name: string, defaultRole: string) =>
  apiFetch<{ token: SCIMToken; secret_token: string }>(`/orgs/${orgId}/scim/tokens`, {
    method: 'POST',
    body: JSON.stringify({ name, default_role: defaultRole }),
  })

export const rotateSCIMToken = (orgId: string, tokenId: string) =>
  apiFetch<{ token: SCIMToken; secret_token: string }>(`/orgs/${orgId}/scim/tokens/${tokenId}/rotate`, { method: 'POST', body: '{}' })

export const revokeSCIMToken = (orgId: string, tokenId: string) =>
  apiFetch<{ revoked: boolean }>(`/orgs/${orgId}/scim/tokens/${tokenId}`, { method: 'DELETE' })

export const listOrgSCIMIdentities = (orgId: string) =>
  apiFetch<{ items: SCIMIdentity[]; total: number }>(`/orgs/${orgId}/scim/identities`)

export const getEmailConfig = (orgId: string) =>
  apiFetch<EmailConfiguration>(`/orgs/${orgId}/email/config`)

export const saveEmailConfig = (orgId: string, body: Record<string, unknown>) =>
  apiFetch<EmailConfiguration>(`/orgs/${orgId}/email/config`, { method: 'PUT', body: JSON.stringify(body) })

export const testEmailConfig = (orgId: string, recipient: string) =>
  apiFetch<{ healthy: boolean; status: string; error?: string }>(`/orgs/${orgId}/email/test`, {
    method: 'POST',
    body: JSON.stringify({ recipient }),
  })

export const listEmailDeliveries = (orgId: string) =>
  apiFetch<{ items: EmailDelivery[] }>(`/orgs/${orgId}/email/deliveries`)

export const listKMSProviders = (orgId: string) =>
  apiFetch<{ providers: KMSProviderInfo[] }>(`/orgs/${orgId}/kms/providers`)

export const getKMSConfig = (orgId: string) =>
  apiFetch<KMSConfiguration>(`/orgs/${orgId}/kms/config`)

export const saveKMSConfig = (orgId: string, body: Record<string, unknown>) =>
  apiFetch<{ config: KMSConfiguration; available: boolean; error?: string }>(`/orgs/${orgId}/kms/config`, {
    method: 'PUT',
    body: JSON.stringify(body),
  })

export const listEncryptionKeys = (orgId: string) =>
  apiFetch<{ items: EncryptionKey[] }>(`/orgs/${orgId}/kms/keys`)

export const rotateKMSKey = (orgId: string) =>
  apiFetch<EncryptionRotationJob>(`/orgs/${orgId}/kms/rotate`, { method: 'POST', body: '{}' })

export const listRotationJobs = (orgId: string) =>
  apiFetch<{ items: EncryptionRotationJob[] }>(`/orgs/${orgId}/kms/rotation-jobs`)

export const listSIEMDestinations = (orgId: string) =>
  apiFetch<{ items: SIEMDestination[] }>(`/orgs/${orgId}/siem/destinations`)

export const createSIEMDestination = (orgId: string, body: Record<string, unknown>) =>
  apiFetch<SIEMDestination>(`/orgs/${orgId}/siem/destinations`, { method: 'POST', body: JSON.stringify(body) })

export const deleteSIEMDestination = (orgId: string, destId: string) =>
  apiFetch<{ deleted: boolean }>(`/orgs/${orgId}/siem/destinations/${destId}`, { method: 'DELETE' })

export const getComplianceStatus = (orgId: string) =>
  apiFetch<ComplianceStatus>(`/orgs/${orgId}/compliance/status`)

export const verifyAuditChain = (orgId: string) =>
  apiFetch<ComplianceStatus['chain_integrity']>(`/orgs/${orgId}/compliance/audit/verify`, { method: 'POST', body: '{}' })

export const updateAuditRetention = (orgId: string, retentionDays: number, siemForwardEnabled: boolean) =>
  apiFetch(`/orgs/${orgId}/compliance/retention`, {
    method: 'PUT',
    body: JSON.stringify({ retention_days: retentionDays, siem_forward_enabled: siemForwardEnabled }),
  })

export const createAuditExport = (orgId: string, format: 'json' | 'csv' | 'cef') =>
  apiFetch<AuditExportJob>(`/orgs/${orgId}/compliance/exports`, {
    method: 'POST',
    body: JSON.stringify({ format }),
  })

export const listAuditExports = (orgId: string) =>
  apiFetch<{ items: AuditExportJob[] }>(`/orgs/${orgId}/compliance/exports`)
