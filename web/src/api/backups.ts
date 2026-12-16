import { apiFetch } from './auth'

export interface BackupRecord {
  id: string
  org_id: string
  cluster_id: string
  shard_id?: string
  backup_type: 'full' | 'incremental' | 'wal_archive' | 'sharded_cluster' | string
  status: 'pending' | 'running' | 'verifying' | 'verified' | 'failed' | 'expired' | 'deleted' | string
  base_backup_id?: string
  parent_backup_id?: string
  sequence_num: number
  format_version: number
  engine_version: string
  snapshot_index: number
  snapshot_term: number
  wal_start_index: number
  wal_end_index: number
  max_committed_hlc?: string
  storage_backend: string
  manifest_key?: string
  size_bytes: number
  plain_sha256?: string
  encryption_key_id?: string
  compression_algo: string
  consistency_model?: string
  pitr_min_index: number
  pitr_max_index: number
  failure_reason?: string
  verified_at?: string
  retained_until?: string
  started_at: string
  completed_at?: string
  created_at: string
  updated_at: string
}

export interface BackupPolicy {
  id: string
  org_id: string
  cluster_id: string
  name: string
  enabled: boolean
  full_interval_minutes: number
  incremental_interval_minutes: number
  verify_interval_minutes: number
  retention_days: number
  keep_last_full: number
  rpo_target_seconds: number
  rto_target_seconds: number
  storage_backend: string
  last_full_backup_at?: string
  last_incremental_at?: string
  last_verified_at?: string
  next_full_due_at?: string
  next_incremental_due_at?: string
  last_run_error?: string
  updated_at: string
}

export interface RestoreOperation {
  id: string
  org_id: string
  cluster_id: string
  backup_id: string
  mode: string
  status: string
  target_dir?: string
  target_node_id?: number
  target_index?: number
  target_hlc?: string
  plan_json?: string
  report_json?: string
  failure_reason?: string
  started_at: string
  completed_at?: string
  created_at: string
}

export interface RetentionCandidate {
  backup_id: string
  backup_type: string
  action: 'keep' | 'prune' | 'protected' | string
  reason: string
}

export interface RetentionResult {
  cluster_id: string
  dry_run: boolean
  pruned_ids: string[]
  kept_count: number
  candidates: RetentionCandidate[]
  evaluated_at: string
}

export interface BackupObservability {
  cluster_id: string
  total_backups: number
  verified_backups: number
  failed_backups: number
  latest_verified_id?: string
  latest_verified_at?: string
  latest_full_at?: string
  latest_snapshot_index?: number
  latest_wal_end_index?: number
  total_stored_bytes: number
  measured_rpo_lag_seconds?: number
  rpo_target_seconds?: number
  rpo_breached: boolean
  last_restore_rto_seconds?: number
  rto_target_seconds?: number
  active_policy_enabled: boolean
  storage_healthy: boolean
  storage_status: string
  alerts?: string[]
}

function withOrg(path: string, orgId: string): string {
  if (!orgId) return path
  const sep = path.includes('?') ? '&' : '?'
  return `${path}${sep}org_id=${encodeURIComponent(orgId)}`
}

export async function listBackups(orgId: string, clusterId: string): Promise<{ items: BackupRecord[]; total: number }> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/backups`, orgId))
}

export async function triggerBackup(
  orgId: string,
  clusterId: string,
  payload: {
    backup_type: 'full' | 'incremental' | 'sharded_cluster'
    shard_id?: string
    base_backup_id?: string
    parent_backup_id?: string
    idempotency_key?: string
  },
): Promise<BackupRecord> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/backups`, orgId), {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export async function verifyBackup(orgId: string, clusterId: string, backupId: string): Promise<BackupRecord> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/backups/${backupId}/verify`, orgId), {
    method: 'POST',
    body: JSON.stringify({}),
  })
}

export async function getBackupObservability(orgId: string, clusterId: string): Promise<BackupObservability> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/backups/observability`, orgId))
}

export async function getBackupPolicy(
  orgId: string,
  clusterId: string,
): Promise<{ configured: boolean; policy?: BackupPolicy }> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/backup-policy`, orgId))
}

export async function upsertBackupPolicy(
  orgId: string,
  clusterId: string,
  payload: {
    name: string
    enabled: boolean
    full_interval_minutes: number
    incremental_interval_minutes: number
    verify_interval_minutes: number
    retention_days: number
    keep_last_full: number
    rpo_target_seconds: number
    rto_target_seconds: number
    storage_backend: string
  },
): Promise<BackupPolicy> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/backup-policy`, orgId), {
    method: 'PUT',
    body: JSON.stringify(payload),
  })
}

export async function enforceBackupRetention(orgId: string, clusterId: string, dryRun: boolean): Promise<RetentionResult> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/backups/retention`, orgId), {
    method: 'POST',
    body: JSON.stringify({ dry_run: dryRun }),
  })
}

export async function listRestores(orgId: string, clusterId: string): Promise<{ items: RestoreOperation[]; total: number }> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/restores`, orgId))
}

export async function executeRestore(
  orgId: string,
  clusterId: string,
  payload: {
    backup_id: string
    mode: string
    target_dir?: string
    target_node_id?: number
    target_index?: number
    operator_confirmed: boolean
    validate_only?: boolean
    idempotency_key?: string
  },
): Promise<RestoreOperation> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/restores`, orgId), {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export async function cancelRestore(orgId: string, clusterId: string, restoreId: string): Promise<RestoreOperation> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/restores/${restoreId}/cancel`, orgId), {
    method: 'POST',
    body: JSON.stringify({}),
  })
}
