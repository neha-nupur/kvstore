import { apiFetch } from './auth'

export type ConsistencyMode = 'linearizable' | 'snapshot' | 'historical' | 'local'
export type KeyStatus = 'present' | 'tombstone' | 'expired' | 'missing'
export type TTLState = 'none' | 'active' | 'expired_pending_cleanup' | 'tombstone'
export type ValueEncoding = 'empty' | 'utf-8' | 'json' | 'binary'

export interface RenderedValue {
  encoding: ValueEncoding
  byte_length: number
  checksum_sha256?: string
  preview?: string
  text?: string
  base64?: string
  hex_preview?: string
  truncated: boolean
}

export interface TTLMetadata {
  has_ttl: boolean
  state: TTLState
  expires_at_ns?: number
  expires_at?: string
  remaining_ms?: number
  expired: boolean
  expired_pending_cleanup: boolean
  visible_to_normal_reads: boolean
}

export interface VersionSummary {
  version_id: string
  commit_ts?: { Physical: number; Logical: number; NodeID: number }
  commit_ts_text: string
  txn_id: number
  deleted: boolean
  current_visible: boolean
  value: RenderedValue
  ttl: TTLMetadata
}

export interface KeyInspection {
  key: string
  key_base64: string
  exists: boolean
  status: KeyStatus
  shard_id?: string
  topology_version?: number
  consistency: ConsistencyMode
  read_index?: number
  applied_index?: number
  term?: number
  as_of_text?: string
  current_version_id?: string
  commit_ts_text?: string
  txn_id?: number
  byte_length: number
  checksum_sha256?: string
  encoding: ValueEncoding
  ttl: TTLMetadata
  retained_version_count: number
  gc_collected_total: number
  history_may_be_compacted: boolean
  has_pending_intent: boolean
  fenced_by_migration?: string
  value?: RenderedValue
  versions?: VersionSummary[]
  note?: string
}

export interface KeyListItem {
  key: string
  key_base64: string
  shard_id?: string
  status: KeyStatus
  version_id?: string
  commit_ts_text?: string
  txn_id?: number
  value: RenderedValue
  ttl: TTLMetadata
  version_count: number
}

export interface ShardQueryStatus {
  shard_id: string
  available: boolean
  scanned: number
  returned: number
  error?: string
}

export interface KeyListResult {
  items: KeyListItem[]
  prefix?: string
  start_key?: string
  end_key?: string
  include_start: boolean
  include_end: boolean
  limit: number
  returned: number
  keys_scanned: number
  has_more: boolean
  next_cursor?: string
  cursor_model: string
  consistency: ConsistencyMode
  topology_version?: number
  as_of_text?: string
  partial: boolean
  truncated_by_scan_cap?: boolean
  unavailable_shards?: string[]
  shard_statuses?: ShardQueryStatus[]
  warnings?: string[]
}

export interface KeyHistoryResponse {
  key: string
  key_base64: string
  shard_id?: string
  topology_version?: number
  status: KeyStatus
  consistency: ConsistencyMode
  current_version_id?: string
  retained_version_count: number
  gc_collected_total: number
  history_may_be_compacted: boolean
  has_pending_intent: boolean
  versions?: VersionSummary[]
  note?: string
}

export interface VersionComparison {
  key: string
  left: VersionSummary
  right: VersionSummary
  identical_bytes: boolean
  same_deletion_flag: boolean
  same_ttl: boolean
  byte_delta: number
}

export interface ShardStatistics {
  shard_id?: string
  node_id: number
  role: string
  term: number
  commit_index: number
  last_applied: number
  key_count: number
  live_key_count: number
  tombstone_key_count: number
  expired_pending_count: number
  version_count: number
  total_value_bytes: number
  pending_intents: number
  applied_txns_count: number
  gc_collected_total: number
  max_committed_ts_text?: string
}

export interface TransactionInspection {
  txn_id: number
  state: string
  decision?: string
  source: string
  coordinator_available: boolean
  participating_shards?: string[]
  intent_key_count?: number
  begin_ts_text?: string
  commit_ts_text?: string
  recovery_status?: string
  updated_at?: string
  note?: string
}

export interface TransactionListResponse {
  items: TransactionInspection[]
  total: number
  coordinator_available: boolean
  source: string
  note?: string
}

function qs(params: Record<string, string | number | boolean | undefined>): string {
  const sp = new URLSearchParams()
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== '') {
      sp.set(k, String(v))
    }
  }
  const s = sp.toString()
  return s ? `?${s}` : ''
}

export function listExplorerKeys(
  orgId: string,
  clusterId: string,
  params: {
    prefix?: string
    start_key?: string
    end_key?: string
    include_start?: boolean
    include_end?: boolean
    include_tombstones?: boolean
    include_expired?: boolean
    shard_id?: string
    consistency?: ConsistencyMode
    limit?: number
    cursor?: string
    topology_version?: number
  },
  signal?: AbortSignal
): Promise<KeyListResult> {
  return apiFetch<KeyListResult>(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/keys${qs(params)}`,
    { headers: { 'X-Org-ID': orgId }, signal }
  )
}

export function inspectExplorerKey(
  orgId: string,
  clusterId: string,
  params: {
    key: string
    consistency?: ConsistencyMode
    include_history?: boolean
    full?: boolean
    shard_id?: string
  },
  signal?: AbortSignal
): Promise<KeyInspection> {
  return apiFetch<KeyInspection>(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/key${qs(params)}`,
    { headers: { 'X-Org-ID': orgId }, signal }
  )
}

export function getExplorerHistory(
  orgId: string,
  clusterId: string,
  params: { key: string; consistency?: ConsistencyMode; limit?: number; shard_id?: string },
  signal?: AbortSignal
): Promise<KeyHistoryResponse> {
  return apiFetch<KeyHistoryResponse>(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/versions${qs(params)}`,
    { headers: { 'X-Org-ID': orgId }, signal }
  )
}

export function getExplorerVersion(
  orgId: string,
  clusterId: string,
  params: { key: string; version_id: string; full?: boolean; shard_id?: string },
  signal?: AbortSignal
): Promise<{ key: string; consistency: string; version: VersionSummary }> {
  return apiFetch<{ key: string; consistency: string; version: VersionSummary }>(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/version${qs(params)}`,
    { headers: { 'X-Org-ID': orgId }, signal }
  )
}

export function compareExplorerVersions(
  orgId: string,
  clusterId: string,
  params: { key: string; left: string; right: string; shard_id?: string },
  signal?: AbortSignal
): Promise<VersionComparison> {
  return apiFetch<VersionComparison>(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/compare${qs(params)}`,
    { headers: { 'X-Org-ID': orgId }, signal }
  )
}

export function listExplorerTransactions(
  orgId: string,
  clusterId: string,
  limit = 50,
  signal?: AbortSignal
): Promise<TransactionListResponse> {
  return apiFetch<TransactionListResponse>(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/transactions?limit=${limit}`,
    { headers: { 'X-Org-ID': orgId }, signal }
  )
}

export function inspectExplorerTransaction(
  orgId: string,
  clusterId: string,
  txnId: string,
  signal?: AbortSignal
): Promise<TransactionInspection> {
  return apiFetch<TransactionInspection>(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/transactions/${encodeURIComponent(txnId)}`,
    { headers: { 'X-Org-ID': orgId }, signal }
  )
}

export function getExplorerShardStats(
  orgId: string,
  clusterId: string,
  shardId: string,
  signal?: AbortSignal
): Promise<ShardStatistics> {
  return apiFetch<ShardStatistics>(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/shards/${encodeURIComponent(shardId)}/statistics`,
    { headers: { 'X-Org-ID': orgId }, signal }
  )
}

export async function downloadExplorerExport(
  orgId: string,
  clusterId: string,
  params: {
    prefix?: string
    start_key?: string
    end_key?: string
    shard_id?: string
    consistency?: ConsistencyMode
    max_items?: number
  },
  signal?: AbortSignal
): Promise<Blob> {
  const res = await fetch(
    `/api/v2/clusters/${encodeURIComponent(clusterId)}/data/export${qs(params)}`,
    { credentials: 'include', headers: { 'X-Org-ID': orgId }, signal }
  )
  if (!res.ok) {
    const body = await res.json().catch(() => null)
    throw new Error(body?.error?.message || `Export failed with status ${res.status}`)
  }
  return res.blob()
}
