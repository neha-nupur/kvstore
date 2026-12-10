import { APIErrorResponse } from './client'
import { Page } from './tenancy'

export interface AuthUser {
  id: string
  email: string
  name: string
  status: string
  email_verified: boolean
  mfa_enabled: boolean
  last_login_at?: string
  created_at: string
  updated_at: string
}

export interface SessionItem {
  id: string
  user_id: string
  user_agent: string
  ip_addr: string
  expires_at: string
  revoked_at?: string
  last_used_at: string
  created_at: string
}

export interface OrgMembership {
  id: string
  org_id: string
  user_id: string
  email: string
  name: string
  role_name: string
  status: string
  created_at: string
}

export interface OrgInvitation {
  id: string
  org_id: string
  email: string
  role_name: string
  invited_by: string
  expires_at: string
  accepted_at?: string
  revoked_at?: string
  created_at: string
}

export interface APIKeyItem {
  id: string
  org_id: string
  name: string
  key_prefix: string
  scopes: string[]
  created_by: string
  expires_at?: string
  revoked_at?: string
  last_used_at?: string
  created_at: string
}

export interface AuditEvent {
  id: string
  org_id?: string
  actor_user_id?: string
  actor_api_key_id?: string
  event_type: string
  resource_type?: string
  resource_id?: string
  outcome: string
  request_id?: string
  ip_addr?: string
  metadata_json: string
  created_at: string
}

export interface RoleDefinition {
  name: string
  permissions: string[]
}

function getCSRFCookie(): string {
  const m = document.cookie.match(/(?:^|;\s*)kv_csrf=([^;]+)/)
  return m ? decodeURIComponent(m[1]) : ''
}

export async function apiFetch<T>(url: string, init?: RequestInit): Promise<T> {
  const method = (init?.method || 'GET').toUpperCase()
  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
    ...((init?.headers as Record<string, string>) || {}),
  }
  if (method !== 'GET' && method !== 'HEAD') {
    const csrf = getCSRFCookie()
    if (csrf) headers['X-CSRF-Token'] = csrf
  }

  let res = await fetch(url, { ...init, credentials: 'include', headers })
  if (res.status === 401 && !url.includes('/auth/refresh') && !url.includes('/auth/login')) {
    const refRes = await fetch('/api/v2/auth/refresh', {
      method: 'POST',
      credentials: 'include',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': getCSRFCookie() },
    })
    if (refRes.ok) {
      const retryHeaders = { ...headers }
      const newCsrf = getCSRFCookie()
      if (newCsrf && method !== 'GET') retryHeaders['X-CSRF-Token'] = newCsrf
      res = await fetch(url, { ...init, credentials: 'include', headers: retryHeaders })
    }
  }

  const data = await res.json().catch(() => null)
  if (!res.ok) {
    const msg =
      (data as APIErrorResponse | null)?.error?.message ||
      `Request failed with status ${res.status}`
    throw new Error(msg)
  }
  return data as T
}

export const registerUser = (body: { email: string; name: string; password: string }) =>
  apiFetch<{ user: AuthUser; dev_email_verification_token?: string }>('/api/v2/auth/register', {
    method: 'POST',
    body: JSON.stringify(body),
  })

export const loginUser = (body: { email: string; password: string }) =>
  apiFetch<{ user?: AuthUser; mfa_required?: boolean; mfa_token?: string }>('/api/v2/auth/login', {
    method: 'POST',
    body: JSON.stringify(body),
  })

export const verifyMFALogin = (body: { mfa_token: string; code?: string; recovery_code?: string }) =>
  apiFetch<{ user: AuthUser }>('/api/v2/auth/mfa/verify', {
    method: 'POST',
    body: JSON.stringify(body),
  })

export const logoutUser = () => apiFetch<{ ok: boolean }>('/api/v2/auth/logout', { method: 'POST' })
export const logoutAllSessions = () => apiFetch<{ ok: boolean }>('/api/v2/auth/logout-all', { method: 'POST' })
export const getMe = () => apiFetch<AuthUser>('/api/v2/auth/me')
export const updateMe = (name: string) =>
  apiFetch<AuthUser>('/api/v2/auth/me', { method: 'PATCH', body: JSON.stringify({ name }) })
export const changePassword = (current_password: string, new_password: string) =>
  apiFetch<{ ok: boolean }>('/api/v2/auth/change-password', {
    method: 'POST',
    body: JSON.stringify({ current_password, new_password }),
  })
export const requestPasswordReset = (email: string) =>
  apiFetch<{ ok: boolean; message: string; dev_reset_token?: string }>('/api/v2/auth/password-reset/request', {
    method: 'POST',
    body: JSON.stringify({ email }),
  })
export const confirmPasswordReset = (token: string, new_password: string) =>
  apiFetch<{ ok: boolean }>('/api/v2/auth/password-reset/confirm', {
    method: 'POST',
    body: JSON.stringify({ token, new_password }),
  })

export const listSessions = () => apiFetch<{ items: SessionItem[] }>('/api/v2/auth/sessions')
export const revokeSession = (sessionId: string) =>
  apiFetch<{ revoked: boolean }>(`/api/v2/auth/sessions/${encodeURIComponent(sessionId)}`, { method: 'DELETE' })

export const enrollMFA = () =>
  apiFetch<{ secret: string; otpauth_uri: string }>('/api/v2/auth/mfa/enroll', { method: 'POST' })
export const activateMFA = (code: string) =>
  apiFetch<{ mfa_enabled: boolean; recovery_codes: string[] }>('/api/v2/auth/mfa/activate', {
    method: 'POST',
    body: JSON.stringify({ code }),
  })
export const disableMFA = (password: string) =>
  apiFetch<{ mfa_enabled: boolean }>('/api/v2/auth/mfa/disable', {
    method: 'POST',
    body: JSON.stringify({ password }),
  })
export const rotateRecoveryCodes = () =>
  apiFetch<{ recovery_codes: string[] }>('/api/v2/auth/mfa/recovery-codes/rotate', { method: 'POST' })

export const listRoles = () => apiFetch<{ roles: RoleDefinition[] }>('/api/v2/roles')
export const listOrgMembers = (orgId: string) =>
  apiFetch<Page<OrgMembership>>(`/api/v2/orgs/${encodeURIComponent(orgId)}/members?limit=100`)
export const updateMemberRole = (orgId: string, userId: string, role_name: string) =>
  apiFetch<OrgMembership>(`/api/v2/orgs/${encodeURIComponent(orgId)}/members/${encodeURIComponent(userId)}`, {
    method: 'PATCH',
    body: JSON.stringify({ role_name }),
  })
export const removeOrgMember = (orgId: string, userId: string) =>
  apiFetch<{ deleted: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/members/${encodeURIComponent(userId)}`, {
    method: 'DELETE',
  })
export const transferOwnership = (orgId: string, new_owner_user_id: string) =>
  apiFetch<{ transferred: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/transfer-ownership`, {
    method: 'POST',
    body: JSON.stringify({ new_owner_user_id }),
  })

export const listInvitations = (orgId: string) =>
  apiFetch<Page<OrgInvitation>>(`/api/v2/orgs/${encodeURIComponent(orgId)}/invitations?limit=100`)
export const createInvitation = (orgId: string, email: string, role_name: string) =>
  apiFetch<{ invitation: OrgInvitation; token: string }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/invitations`, {
    method: 'POST',
    body: JSON.stringify({ email, role_name }),
  })
export const revokeInvitation = (orgId: string, invId: string) =>
  apiFetch<{ revoked: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/invitations/${encodeURIComponent(invId)}`, {
    method: 'DELETE',
  })
export const acceptInvitation = (token: string) =>
  apiFetch<OrgMembership>('/api/v2/invitations/accept', { method: 'POST', body: JSON.stringify({ token }) })

export const listAPIKeys = (orgId: string) =>
  apiFetch<Page<APIKeyItem>>(`/api/v2/orgs/${encodeURIComponent(orgId)}/api-keys?limit=100`)
export const createAPIKey = (orgId: string, body: { name: string; scopes: string[]; expires_in_days?: number }) =>
  apiFetch<{ api_key: APIKeyItem; secret: string }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/api-keys`, {
    method: 'POST',
    body: JSON.stringify(body),
  })
export const rotateAPIKey = (orgId: string, keyId: string) =>
  apiFetch<{ api_key: APIKeyItem; secret: string }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/api-keys/${encodeURIComponent(keyId)}/rotate`, {
    method: 'POST',
  })
export const revokeAPIKey = (orgId: string, keyId: string) =>
  apiFetch<{ revoked: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/api-keys/${encodeURIComponent(keyId)}`, {
    method: 'DELETE',
  })

export const listAuditLogs = (orgId: string) =>
  apiFetch<Page<AuditEvent>>(`/api/v2/orgs/${encodeURIComponent(orgId)}/audit-logs?limit=50`)
