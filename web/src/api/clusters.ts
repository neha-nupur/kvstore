import { apiFetch } from './auth'
import { Page } from './tenancy'

export type ClusterHealthState = 'healthy' | 'degraded' | 'unavailable' | 'unknown'
export type LifecycleOperation = 'stop' | 'restart' | 'pause' | 'delete' | 'scale_down'

export interface Cluster {
  id: string
  org_id: string
  project_id: string
  environment_id: string
  name: string
  slug: string
  description: string
  region: string
  gateway_url?: string
  replication_factor: number
  status: string
  desired_state: string
  observed_state: string
  config_json: string
  last_health_at?: string
  last_error?: string
  archived_at?: string
  created_at: string
  updated_at: string
}

export interface CreateClusterPayload {
  project_id: string
  environment_id: string
  name: string
  slug: string
  description?: string
  region?: string
  gateway_url?: string
  replication_factor?: number
  desired_state?: string
  config_json?: string
}

export interface UpdateClusterPayload {
  name?: string
  description?: string
  region?: string
  gateway_url?: string
  replication_factor?: number
  desired_state?: string
  config_json?: string
}

export interface ClusterNode {
  id: string
  cluster_id: string
  raft_node_id: number
  name: string
  tcp_addr: string
  http_addr?: string
  role: string
  status: string
  last_seen_at?: string
  last_error?: string
  created_at: string
  updated_at: string
}

export interface CreateNodePayload {
  raft_node_id: number
  name: string
  tcp_addr: string
  http_addr?: string
  role?: string
}

export interface UpdateNodePayload {
  name?: string
  tcp_addr?: string
  http_addr?: string
  role?: string
}

export interface NodeHealth {
  node_id: string
  raft_node_id: number
  reachable: boolean
  role: string
  is_voter: boolean
  term?: number
  leader?: number
  has_leader?: boolean
  commit_index?: number
  applied_index?: number
  last_log_index?: number
  snapshot_index?: number
  log_lag?: number
  key_count?: number
  version_count?: number
  latency_ewma_ms?: number
  error_rate?: number
  queue_depth?: number
  ops_total?: number
  ops_errors_total?: number
  observed_at: string
  last_success_at?: string
  error?: string
}

export interface GatewayHealth {
  reachable: boolean
  shard_count?: number
  shards?: { id: string; members?: string[] }[]
  cross_shard_txn_enabled?: boolean
  observed_at: string
  last_success_at?: string
  error?: string
}

export interface QuorumDecision {
  allowed: boolean
  required_quorum: number
  healthy_voters: number
  total_voters: number
  leader_node_id?: number
  reasons?: string[]
}

export interface ClusterHealthResponse {
  cluster_id: string
  health: ClusterHealthState
  stale: boolean
  observed_at?: string
  last_success_at?: string
  registered_nodes: number
  reachable_nodes: number
  healthy_voters: number
  leader_node_id?: number
  term?: number
  commit_index?: number
  applied_index?: number
  max_log_lag?: number
  quorum: QuorumDecision
  nodes: NodeHealth[]
  gateway?: GatewayHealth
  reasons?: string[]
  polling_error?: string
}

export interface QuorumValidationResponse {
  cluster_id: string
  operation: LifecycleOperation
  observation_available: boolean
  stale: boolean
  observed_at?: string
  decision: QuorumDecision
}

function withOrgParam(path: string, orgId: string, extra?: Record<string, string | number | boolean | undefined>): string {
  const params = new URLSearchParams()
  if (orgId) params.set('org_id', orgId)
  if (extra) {
    for (const [k, v] of Object.entries(extra)) {
      if (v !== undefined && v !== '') {
        params.set(k, String(v))
      }
    }
  }
  const qs = params.toString()
  return qs ? `${path}?${qs}` : path
}

export function listClusters(
  orgId: string,
  opts?: { project_id?: string; environment_id?: string; status?: string; include_archived?: boolean; limit?: number; offset?: number },
  signal?: AbortSignal,
): Promise<Page<Cluster>> {
  return apiFetch<Page<Cluster>>(withOrgParam('/api/v2/clusters', orgId, opts), { signal })
}

export function registerCluster(orgId: string, payload: CreateClusterPayload): Promise<Cluster> {
  return apiFetch<Cluster>(withOrgParam('/api/v2/clusters', orgId), {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export function getCluster(orgId: string, clusterId: string, signal?: AbortSignal): Promise<Cluster> {
  return apiFetch<Cluster>(withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}`, orgId), { signal })
}

export function updateCluster(orgId: string, clusterId: string, payload: UpdateClusterPayload): Promise<Cluster> {
  return apiFetch<Cluster>(withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}`, orgId), {
    method: 'PATCH',
    body: JSON.stringify(payload),
  })
}

export function archiveCluster(orgId: string, clusterId: string): Promise<{ archived: boolean; cluster: Cluster }> {
  return apiFetch<{ archived: boolean; cluster: Cluster }>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}`, orgId),
    { method: 'DELETE' },
  )
}

export function getClusterHealth(orgId: string, clusterId: string, signal?: AbortSignal): Promise<ClusterHealthResponse> {
  return apiFetch<ClusterHealthResponse>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/health`, orgId),
    { signal },
  )
}

export function refreshClusterHealth(orgId: string, clusterId: string, signal?: AbortSignal): Promise<ClusterHealthResponse> {
  return apiFetch<ClusterHealthResponse>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/health/refresh`, orgId),
    { method: 'POST', signal },
  )
}

export function listClusterNodes(
  orgId: string,
  clusterId: string,
  limit = 100,
  offset = 0,
  signal?: AbortSignal,
): Promise<Page<ClusterNode>> {
  return apiFetch<Page<ClusterNode>>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/nodes`, orgId, { limit, offset }),
    { signal },
  )
}

export function registerClusterNode(orgId: string, clusterId: string, payload: CreateNodePayload): Promise<ClusterNode> {
  return apiFetch<ClusterNode>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/nodes`, orgId),
    { method: 'POST', body: JSON.stringify(payload) },
  )
}

export function getClusterNode(orgId: string, clusterId: string, nodeId: string, signal?: AbortSignal): Promise<ClusterNode> {
  return apiFetch<ClusterNode>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/nodes/${encodeURIComponent(nodeId)}`, orgId),
    { signal },
  )
}

export function updateClusterNode(
  orgId: string,
  clusterId: string,
  nodeId: string,
  payload: UpdateNodePayload,
): Promise<ClusterNode> {
  return apiFetch<ClusterNode>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/nodes/${encodeURIComponent(nodeId)}`, orgId),
    { method: 'PATCH', body: JSON.stringify(payload) },
  )
}

export function validateClusterQuorum(
  orgId: string,
  clusterId: string,
  operation: LifecycleOperation,
): Promise<QuorumValidationResponse> {
  return apiFetch<QuorumValidationResponse>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/quorum/validate`, orgId),
    { method: 'POST', body: JSON.stringify({ operation }) },
  )
}
