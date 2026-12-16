import { apiFetch } from './auth'

export interface ShardRecord {
  id: string
  org_id: string
  cluster_id: string
  shard_id: string
  raft_group?: string
  key_range_start: string
  key_range_end: string
  state: string
  owner_epoch: number
  topology_version: number
  tcp_addrs: string[]
  http_addrs?: string[]
  observed_keys?: number
  observed_bytes?: number
  leader_node_id?: number
  last_verified_at?: string
  updated_at: string
}

export interface ShardPlacement {
  id: string
  org_id: string
  cluster_id: string
  shard_id: string
  node_id?: string
  raft_node_id: number
  desired_role: string
  failure_domain?: string
  cpu_capacity?: number
  mem_capacity_mb?: number
  disk_capacity_mb?: number
  status: string
}

export interface ShardDescriptor {
  id: string
  cluster_id?: string
  raft_group?: string
  state: string
  owner_epoch: number
  key_range: { start_key: string; end_key: string }
  tcp_addrs: string[]
  http_addrs?: string[]
  leader_node_id?: number
  replica_count?: number
}

export interface TopologySnapshot {
  cluster_id: string
  version: number
  strategy: 'hrw' | 'range' | string
  shards: ShardDescriptor[]
  updated_at?: string
  digest?: string
}

export interface TopologyVersionRecord {
  id: string
  version: number
  strategy: string
  digest: string
  published_by?: string
  created_at: string
}

export interface ShardOwnershipEvent {
  id: string
  shard_id: string
  key_range_start: string
  key_range_end: string
  owner_epoch: number
  topology_version: number
  migration_id?: string
  event_kind: string
  details_json: string
  recorded_at: string
}

export interface NodeEvaluation {
  node_id: string
  raft_node_id: number
  node_name: string
  failure_domain: string
  selected: boolean
  score: number
  telemetry_status: 'measured' | 'partial' | 'unknown' | string
  existing_replicas: number
  reserved_slots: number
  cpu_capacity?: number
  mem_capacity_mb?: number
  disk_capacity_mb?: number
  reason: string
}

export interface PlacementPlan {
  cluster_id: string
  shard_id: string
  feasible: boolean
  selected_nodes: NodeEvaluation[]
  all_evaluations: NodeEvaluation[]
  rejection_reason?: string
  planned_at: string
}

export interface DryRunRebalanceResult {
  cluster_id: string
  feasible: boolean
  source_shard: string
  target_shard: string
  strategy: string
  topology_version: number
  source_live_keys: number
  source_pending_2pc: number
  gateway_pending_2pc: number
  blocked_reason?: string
  warnings?: string[]
  planned_steps: string[]
}

export interface ShardMigration {
  id: string
  org_id: string
  cluster_id: string
  source_shard_id: string
  target_shard_id: string
  strategy: string
  key_range_start: string
  key_range_end: string
  state: string
  current_step: string
  cutover_started: boolean
  paused: boolean
  cancel_requested: boolean
  progress_pct: number
  snapshot_index: number
  wal_index: number
  verify_digest?: string
  records_transferred: number
  bytes_transferred: number
  topology_version_from: number
  topology_version_to: number
  blocked_reason?: string
  failure_code?: string
  failure_message?: string
  started_at: string
  cutover_at?: string
  completed_at?: string
}

export interface ShardMigrationStep {
  id: string
  step_name: string
  status: string
  detail?: string
  started_at: string
  completed_at?: string
}

export interface ImbalanceReport {
  cluster_id: string
  topology_version: number
  strategy: string
  balanced: boolean
  imbalance_ratio?: number
  telemetry_complete: boolean
  recommendations?: { source_shard_id: string; target_shard_id: string; reason: string }[]
  explanation: string
}

export interface ShardingObservability {
  cluster_id: string
  topology_version: number
  strategy: string
  total_shards: number
  active_shards: number
  migrating_shards: number
  degraded_shards: number
  active_migrations: number
  blocked_migrations: number
  completed_migrations: number
  failed_migrations: number
  active_reservations: number
  bytes_transferred: number
  records_transferred: number
  imbalance: ImbalanceReport
  alerts?: string[]
}

function withOrg(path: string, orgId: string): string {
  if (!orgId) return path
  const sep = path.includes('?') ? '&' : '?'
  return `${path}${sep}org_id=${encodeURIComponent(orgId)}`
}

export async function listShards(orgId: string, clusterId: string): Promise<{ items: ShardRecord[]; total: number }> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/shards`, orgId))
}

export async function upsertShard(
  orgId: string,
  clusterId: string,
  shardId: string,
  payload: {
    raft_group?: string
    key_range_start?: string
    key_range_end?: string
    state: string
    owner_epoch?: number
    topology_version?: number
    tcp_addrs: string[]
    http_addrs?: string[]
  },
): Promise<ShardRecord> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/shards/${encodeURIComponent(shardId)}`, orgId), {
    method: 'PUT',
    body: JSON.stringify(payload),
  })
}

export async function getClusterTopology(
  orgId: string,
  clusterId: string,
): Promise<{
  configured: boolean
  topology?: TopologySnapshot
  history: TopologyVersionRecord[]
  ownership: ShardOwnershipEvent[]
}> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/topology`, orgId))
}

export async function publishClusterTopology(
  orgId: string,
  clusterId: string,
  topo: TopologySnapshot,
): Promise<{ topology: TopologySnapshot; gateway_reload_warning?: string }> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/topology`, orgId), {
    method: 'PUT',
    body: JSON.stringify(topo),
  })
}

export async function listShardPlacements(
  orgId: string,
  clusterId: string,
  shardId?: string,
): Promise<{ items: ShardPlacement[]; total: number }> {
  const base = shardId
    ? `/api/v2/clusters/${clusterId}/placements?shard_id=${encodeURIComponent(shardId)}`
    : `/api/v2/clusters/${clusterId}/placements`
  return apiFetch(withOrg(base, orgId))
}

export async function planShardPlacement(
  orgId: string,
  clusterId: string,
  payload: {
    shard_id: string
    replication_factor: number
    require_failure_domain_diversity?: boolean
    min_cpu_cores?: number
    min_mem_mb?: number
  },
): Promise<PlacementPlan> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/placement/plan`, orgId), {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export async function dryRunRebalance(
  orgId: string,
  clusterId: string,
  payload: {
    source_shard_id: string
    target_shard_id: string
    strategy: string
    key_range_start?: string
    key_range_end?: string
  },
): Promise<DryRunRebalanceResult> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/rebalance/dry-run`, orgId), {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export async function listMigrations(orgId: string, clusterId: string): Promise<{ items: ShardMigration[]; total: number }> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/migrations`, orgId))
}

export async function getMigrationDetail(
  orgId: string,
  clusterId: string,
  migrationId: string,
): Promise<{ migration: ShardMigration; steps: ShardMigrationStep[] }> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/migrations/${migrationId}`, orgId))
}

export async function startMigration(
  orgId: string,
  clusterId: string,
  payload: {
    source_shard_id: string
    target_shard_id: string
    strategy: string
    key_range_start?: string
    key_range_end?: string
    cleanup_source?: boolean
    operator_confirmed: boolean
    idempotency_key?: string
  },
): Promise<ShardMigration> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/migrations`, orgId), {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export async function pauseMigration(orgId: string, clusterId: string, migrationId: string): Promise<ShardMigration> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/migrations/${migrationId}/pause`, orgId), {
    method: 'POST',
    body: JSON.stringify({}),
  })
}

export async function resumeMigration(
  orgId: string,
  clusterId: string,
  migrationId: string,
  cleanupSource = false,
): Promise<ShardMigration> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/migrations/${migrationId}/resume`, orgId), {
    method: 'POST',
    body: JSON.stringify({ cleanup_source: cleanupSource }),
  })
}

export async function cancelMigration(orgId: string, clusterId: string, migrationId: string): Promise<ShardMigration> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/migrations/${migrationId}/cancel`, orgId), {
    method: 'POST',
    body: JSON.stringify({}),
  })
}

export async function getShardingObservability(orgId: string, clusterId: string): Promise<ShardingObservability> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/sharding/observability`, orgId))
}
