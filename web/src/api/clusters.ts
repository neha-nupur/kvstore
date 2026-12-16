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
  is_learner?: boolean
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
  membership?: MembershipInfo
  replication_progress?: ReplicationProgressEntry[]
  observed_at: string
  last_success_at?: string
  error?: string
}

export interface GatewayMemberDetail {
  node_id: number
  addr: string
  role: string
  raft_role: string
  is_leader?: boolean
}

export interface GatewayShardInfo {
  id: string
  members?: string[]
  details?: GatewayMemberDetail[]
  leader_id?: number
  term?: number
  joint?: boolean
  available?: boolean
  stale?: boolean
  observed_at?: string
  error?: string
}

export interface MembershipMember {
  node_id: number
  addr: string
  role: string
}

export interface MembershipInfo {
  voters: MembershipMember[]
  old_voters?: MembershipMember[]
  learners: MembershipMember[]
  joint: boolean
}

export interface ReplicationProgressEntry {
  node_id: number
  addr: string
  role: string
  match_index: number
  next_index: number
  lag: number
}

export type ClusterOpType =
  | 'add_learner'
  | 'promote_learner'
  | 'remove_member'
  | 'transfer_leadership'
  | 'drain_member'

export type OperationState =
  | 'accepted'
  | 'running'
  | 'waiting_for_catchup'
  | 'transferring_leadership'
  | 'applying_membership_change'
  | 'verifying'
  | 'completed'
  | 'failed'
  | 'pending_reconciliation'
  | 'cancelled'

export function isTerminalOperationState(state: OperationState): boolean {
  return state === 'completed' || state === 'failed' || state === 'cancelled'
}

export function isCancellableOperationState(state: OperationState): boolean {
  return state === 'accepted' || state === 'running' || state === 'waiting_for_catchup'
}

export interface ClusterOperation {
  id: string
  org_id: string
  project_id: string
  environment_id: string
  cluster_id: string
  target_node_id?: string
  target_raft_node_id: number
  op_type: ClusterOpType
  requested_json: string
  idempotency_key: string
  idempotency_expires_at: string
  state: OperationState
  attempt: number
  fence_token: number
  worker_id?: string
  deadline_at: string
  result_json: string
  failure_code?: string
  failure_message?: string
  reconcile_reason?: string
  reconciled_at?: string
  raft_term: number
  observed_config_json: string
  initiated_by_user_id?: string
  initiated_by_key_id?: string
  started_at?: string
  completed_at?: string
  created_at: string
  updated_at: string
}

export interface SubmitOperationPayload {
  op_type: ClusterOpType
  target_node_id?: string
  target_raft_node_id?: number
  target_addr?: string
  transfer_to?: number
  idempotency_key: string
  timeout_seconds?: number
}

export interface NodeConsoleItem {
  cluster_id: string
  cluster_name: string
  cluster_slug: string
  cluster_health?: ClusterHealthState
  node: ClusterNode
  observation_available: boolean
  stale: boolean
  observed_at?: string
  last_success_at?: string
  reachable: boolean
  observed_role?: string
  observed_member_role?: string
  is_voter?: boolean
  is_learner?: boolean
  leader?: number
  has_leader?: boolean
  term?: number
  commit_index?: number
  applied_index?: number
  last_log_index?: number
  log_lag?: number
  match_index?: number
  next_index?: number
  peer_lag?: number
  replication_progress?: ReplicationProgressEntry[]
  error?: string
}

export type DriftStatus = 'in_sync' | 'drifted' | 'transitioning' | 'stale_telemetry' | 'unreachable' | 'unknown'

export interface DriftDiscrepancy {
  code: string
  severity: 'info' | 'warning' | 'critical'
  raft_node_id?: number
  node_id?: string
  metadata_value?: string
  observed_value?: string
  summary: string
  guidance: string
}

export interface ClusterDriftReport {
  cluster_id: string
  status: DriftStatus
  in_sync: boolean
  read_only: boolean
  has_active_operation: boolean
  active_operation_id?: string
  active_operation_state?: string
  stale: boolean
  observed_at?: string
  last_success_at?: string
  leader_node_id?: number
  term?: number
  configured_rf: number
  configured_nodes_count: number
  observed_membership?: MembershipInfo
  discrepancies: DriftDiscrepancy[]
  summary: string
  guidance?: string[]
}

export interface DataPlaneCredential {
  id: string
  org_id: string
  cluster_id: string
  name: string
  key_prefix: string
  jti: string
  kid: string
  scopes: string[]
  expires_at: string
  revoked_at?: string
  revoked_reason?: string
  created_by_user_id?: string
  created_by_key_id?: string
  created_at: string
}

export interface GatewayHealth {
  reachable: boolean
  shard_count?: number
  shards?: GatewayShardInfo[]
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
  observed_membership?: MembershipInfo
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

export function listOrgNodes(
  orgId: string,
  opts?: { cluster_id?: string; refresh?: boolean; limit?: number; offset?: number },
  signal?: AbortSignal,
): Promise<Page<NodeConsoleItem>> {
  return apiFetch<Page<NodeConsoleItem>>(withOrgParam('/api/v2/nodes', orgId, opts), { signal })
}

export function getClusterDrift(
  orgId: string,
  clusterId: string,
  refresh = false,
  signal?: AbortSignal,
): Promise<ClusterDriftReport> {
  return apiFetch<ClusterDriftReport>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/drift`, orgId, refresh ? { refresh: true } : undefined),
    { signal },
  )
}

export function listOrgOperations(
  orgId: string,
  opts?: { cluster_id?: string; state?: OperationState; limit?: number; offset?: number },
  signal?: AbortSignal,
): Promise<Page<ClusterOperation>> {
  return apiFetch<Page<ClusterOperation>>(withOrgParam('/api/v2/operations', orgId, opts), { signal })
}

export function listClusterOperations(
  orgId: string,
  clusterId: string,
  opts?: { state?: OperationState; limit?: number; offset?: number },
  signal?: AbortSignal,
): Promise<Page<ClusterOperation>> {
  return apiFetch<Page<ClusterOperation>>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/operations`, orgId, opts),
    { signal },
  )
}

export function getClusterOperation(
  orgId: string,
  clusterId: string,
  operationId: string,
  signal?: AbortSignal,
): Promise<ClusterOperation> {
  return apiFetch<ClusterOperation>(
    withOrgParam(
      `/api/v2/clusters/${encodeURIComponent(clusterId)}/operations/${encodeURIComponent(operationId)}`,
      orgId,
    ),
    { signal },
  )
}

export function submitClusterOperation(
  orgId: string,
  clusterId: string,
  payload: SubmitOperationPayload,
): Promise<ClusterOperation> {
  return apiFetch<ClusterOperation>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/operations`, orgId),
    {
      method: 'POST',
      headers: { 'Idempotency-Key': payload.idempotency_key },
      body: JSON.stringify(payload),
    },
  )
}

export function reconcileClusterOperation(
  orgId: string,
  clusterId: string,
  operationId: string,
): Promise<ClusterOperation> {
  return apiFetch<ClusterOperation>(
    withOrgParam(
      `/api/v2/clusters/${encodeURIComponent(clusterId)}/operations/${encodeURIComponent(operationId)}/reconcile`,
      orgId,
    ),
    { method: 'POST' },
  )
}

export function cancelClusterOperation(
  orgId: string,
  clusterId: string,
  operationId: string,
): Promise<ClusterOperation> {
  return apiFetch<ClusterOperation>(
    withOrgParam(
      `/api/v2/clusters/${encodeURIComponent(clusterId)}/operations/${encodeURIComponent(operationId)}/cancel`,
      orgId,
    ),
    { method: 'POST' },
  )
}

export function listDPClientCredentials(
  orgId: string,
  clusterId: string,
  signal?: AbortSignal,
): Promise<Page<DataPlaneCredential>> {
  return apiFetch<Page<DataPlaneCredential>>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/client-credentials`, orgId),
    { signal },
  )
}

export function createDPClientCredential(
  orgId: string,
  clusterId: string,
  payload: { name: string; scopes: string[]; ttl_seconds?: number },
): Promise<{ credential: DataPlaneCredential; token: string }> {
  return apiFetch<{ credential: DataPlaneCredential; token: string }>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/client-credentials`, orgId),
    { method: 'POST', body: JSON.stringify(payload) },
  )
}

export function rotateDPClientCredential(
  orgId: string,
  clusterId: string,
  credId: string,
  ttlSeconds?: number,
): Promise<{ credential: DataPlaneCredential; token: string; propagated_endpoints: number; pending_endpoints?: string[] }> {
  return apiFetch<{ credential: DataPlaneCredential; token: string; propagated_endpoints: number; pending_endpoints?: string[] }>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/client-credentials/${encodeURIComponent(credId)}/rotate`, orgId),
    { method: 'POST', body: JSON.stringify(ttlSeconds ? { ttl_seconds: ttlSeconds } : {}) },
  )
}

export function revokeDPClientCredential(
  orgId: string,
  clusterId: string,
  credId: string,
): Promise<{ revoked: boolean; credential: DataPlaneCredential; propagated_endpoints: number; pending_endpoints?: string[] }> {
  return apiFetch<{ revoked: boolean; credential: DataPlaneCredential; propagated_endpoints: number; pending_endpoints?: string[] }>(
    withOrgParam(`/api/v2/clusters/${encodeURIComponent(clusterId)}/client-credentials/${encodeURIComponent(credId)}`, orgId),
    { method: 'DELETE' },
  )
}
