import { apiFetch } from './auth'

export interface Page<T> {
  items: T[]
  total: number
  limit: number
  offset: number
}

export interface Organization {
  id: string
  name: string
  slug: string
  description: string
  logo_url: string
  plan: string
  status: 'active' | 'archived' | 'deactivated'
  retention_days: number
  created_at: string
  updated_at: string
}

export interface Project {
  id: string
  org_id: string
  name: string
  slug: string
  description: string
  status: 'active' | 'archived'
  created_at: string
  updated_at: string
}

export interface Environment {
  id: string
  project_id: string
  name: string
  kind: 'development' | 'staging' | 'production'
  created_at: string
  updated_at: string
}

export interface Team {
  id: string
  org_id: string
  name: string
  description: string
  status: 'active' | 'archived'
  created_at: string
  updated_at: string
}

export interface TeamMember {
  team_id: string
  user_id: string
  email: string
  name: string
  added_at: string
}

export interface OrgQuotas {
  org_id: string
  max_projects: number
  max_clusters: number
  max_nodes: number
  max_storage_bytes: number
  max_api_requests_per_min: number
  max_team_members: number
  updated_at: string
}

export interface OrgUsage {
  projects_count: number
  environments_count: number
  teams_count: number
  team_members_count: number
  clusters_count: number | null
  nodes_count: number | null
  storage_bytes: number | null
  api_requests_per_min: number | null
}

export interface QuotaReport {
  quotas: OrgQuotas
  usage: OrgUsage
}

async function reqJSON<T>(url: string, init?: RequestInit): Promise<T> {
  return apiFetch<T>(url, init)
}

export const listOrgs = (limit = 50, offset = 0) =>
  reqJSON<Page<Organization>>(`/api/v2/orgs?limit=${limit}&offset=${offset}`)

export const createOrg = (body: {
  name: string
  slug: string
  description?: string
  logo_url?: string
  plan?: string
  retention_days?: number
}) => reqJSON<Organization>('/api/v2/orgs', { method: 'POST', body: JSON.stringify(body) })

export const getOrg = (orgId: string) =>
  reqJSON<Organization>(`/api/v2/orgs/${encodeURIComponent(orgId)}`)

export const updateOrg = (
  orgId: string,
  body: Partial<Pick<Organization, 'name' | 'description' | 'logo_url' | 'plan' | 'status' | 'retention_days'>>,
) => reqJSON<Organization>(`/api/v2/orgs/${encodeURIComponent(orgId)}`, { method: 'PATCH', body: JSON.stringify(body) })

export const deleteOrg = (orgId: string, force = false) =>
  reqJSON<{ deleted: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}?force=${force}`, { method: 'DELETE' })

export const listProjects = (orgId: string, limit = 50, offset = 0) =>
  reqJSON<Page<Project>>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects?limit=${limit}&offset=${offset}`)

export const createProject = (orgId: string, body: { name: string; slug: string; description?: string }) =>
  reqJSON<Project>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects`, { method: 'POST', body: JSON.stringify(body) })

export const getProject = (orgId: string, projectId: string) =>
  reqJSON<Project>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects/${encodeURIComponent(projectId)}`)

export const updateProject = (
  orgId: string,
  projectId: string,
  body: Partial<Pick<Project, 'name' | 'description' | 'status'>>,
) => reqJSON<Project>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects/${encodeURIComponent(projectId)}`, { method: 'PATCH', body: JSON.stringify(body) })

export const deleteProject = (orgId: string, projectId: string) =>
  reqJSON<{ deleted: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects/${encodeURIComponent(projectId)}`, { method: 'DELETE' })

export const listEnvironments = (orgId: string, projectId: string, limit = 50, offset = 0) =>
  reqJSON<Page<Environment>>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects/${encodeURIComponent(projectId)}/environments?limit=${limit}&offset=${offset}`)

export const createEnvironment = (
  orgId: string,
  projectId: string,
  body: { name: string; kind: Environment['kind'] },
) => reqJSON<Environment>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects/${encodeURIComponent(projectId)}/environments`, { method: 'POST', body: JSON.stringify(body) })

export const updateEnvironment = (
  orgId: string,
  projectId: string,
  envId: string,
  body: Partial<Pick<Environment, 'name' | 'kind'>>,
) => reqJSON<Environment>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects/${encodeURIComponent(projectId)}/environments/${encodeURIComponent(envId)}`, { method: 'PATCH', body: JSON.stringify(body) })

export const deleteEnvironment = (orgId: string, projectId: string, envId: string) =>
  reqJSON<{ deleted: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/projects/${encodeURIComponent(projectId)}/environments/${encodeURIComponent(envId)}`, { method: 'DELETE' })

export const listTeams = (orgId: string, limit = 50, offset = 0) =>
  reqJSON<Page<Team>>(`/api/v2/orgs/${encodeURIComponent(orgId)}/teams?limit=${limit}&offset=${offset}`)

export const createTeam = (orgId: string, body: { name: string; description?: string }) =>
  reqJSON<Team>(`/api/v2/orgs/${encodeURIComponent(orgId)}/teams`, { method: 'POST', body: JSON.stringify(body) })

export const updateTeam = (orgId: string, teamId: string, body: Partial<Pick<Team, 'name' | 'description' | 'status'>>) =>
  reqJSON<Team>(`/api/v2/orgs/${encodeURIComponent(orgId)}/teams/${encodeURIComponent(teamId)}`, { method: 'PATCH', body: JSON.stringify(body) })

export const deleteTeam = (orgId: string, teamId: string) =>
  reqJSON<{ deleted: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/teams/${encodeURIComponent(teamId)}`, { method: 'DELETE' })

export const listTeamMembers = (orgId: string, teamId: string, limit = 50, offset = 0) =>
  reqJSON<Page<TeamMember>>(`/api/v2/orgs/${encodeURIComponent(orgId)}/teams/${encodeURIComponent(teamId)}/members?limit=${limit}&offset=${offset}`)

export const addTeamMember = (orgId: string, teamId: string, body: { email: string; name?: string }) =>
  reqJSON<TeamMember>(`/api/v2/orgs/${encodeURIComponent(orgId)}/teams/${encodeURIComponent(teamId)}/members`, { method: 'POST', body: JSON.stringify(body) })

export const removeTeamMember = (orgId: string, teamId: string, userId: string) =>
  reqJSON<{ deleted: boolean }>(`/api/v2/orgs/${encodeURIComponent(orgId)}/teams/${encodeURIComponent(teamId)}/members/${encodeURIComponent(userId)}`, { method: 'DELETE' })

export const getQuotas = (orgId: string) =>
  reqJSON<QuotaReport>(`/api/v2/orgs/${encodeURIComponent(orgId)}/quotas`)

export const updateQuotas = (orgId: string, body: Partial<Omit<OrgQuotas, 'org_id' | 'updated_at'>>) =>
  reqJSON<OrgQuotas>(`/api/v2/orgs/${encodeURIComponent(orgId)}/quotas`, { method: 'PATCH', body: JSON.stringify(body) })
