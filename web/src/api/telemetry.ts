import { apiFetch } from './auth'

function withOrg(path: string, orgId?: string | null, extra?: Record<string, string | number | boolean | undefined | null>): string {
  const params = new URLSearchParams()
  if (orgId) params.set('org_id', orgId)
  if (extra) {
    for (const [k, v] of Object.entries(extra)) {
      if (v !== undefined && v !== null && String(v) !== '') {
        params.set(k, String(v))
      }
    }
  }
  const qs = params.toString()
  return qs ? `${path}?${qs}` : path
}

export interface TelemetrySeriesRecord {
  id: string
  org_id: string
  cluster_id: string
  sender_id: string
  shard_id?: string
  metric_name: string
  metric_kind: string
  unit: string
  labels_json: string
  last_seen_at: string
  created_at: string
}

export interface TelemetryIngestionState {
  sender_key: string
  org_id: string
  cluster_id: string
  sender_id: string
  sender_role: string
  last_sequence: number
  last_batch_id: string
  last_seen_at: string
  batches_accepted: number
  duplicate_batches: number
  samples_accepted: number
  samples_rejected: number
  last_error?: string
}

export interface MissingInterval {
  start_ms: number
  end_ms: number
  gap_ms: number
}

export interface QueryPoint {
  ts_ms: number
  value: number
  avg?: number
  min?: number
  max?: number
  delta?: number
  rate_per_sec?: number
  count?: number
}

export interface QuerySeries {
  series_id: string
  cluster_id: string
  sender_id: string
  shard_id?: string
  metric_name: string
  metric_kind: string
  unit: string
  points: QueryPoint[]
}

export interface WindowComparison {
  previous_mean: number
  current_mean: number
  delta_pct: number
}

export interface TelemetryQueryResponse {
  org_id: string
  cluster_id?: string
  metric_name: string
  requested_resolution: string
  actual_resolution: string
  downsampled: boolean
  start_ms: number
  end_ms: number
  total_points: number
  truncated_series?: boolean
  partial?: boolean
  status: string
  missing_intervals?: MissingInterval[]
  comparison?: WindowComparison
  series: QuerySeries[]
}

export interface TelemetryOverviewResponse {
  cluster: { id: string; name: string; slug: string; status: string }
  series_count: number
  ingestion_states: TelemetryIngestionState[]
  active_alerts: number
  critical_alerts: number
  latest_metrics: Record<string, number>
}

export interface TelemetryRetentionPolicy {
  id?: string
  org_id?: string
  raw_retention_hours: number
  agg_1m_retention_days: number
  agg_1h_retention_days: number
  alert_history_retention_days: number
  updated_by?: string
  updated_at?: string
}

export interface AlertRule {
  id: string
  org_id: string
  cluster_id?: string
  name: string
  description?: string
  metric_name: string
  operator: 'gt' | 'gte' | 'lt' | 'lte' | 'eq' | string
  threshold: number
  for_duration_sec: number
  eval_interval_sec: number
  cooldown_sec: number
  severity: 'info' | 'warning' | 'critical' | string
  enabled: boolean
  webhook_id?: string
  created_at: string
  updated_at: string
}

export interface AlertRecord {
  id: string
  org_id: string
  cluster_id: string
  rule_id: string
  rule_name: string
  resource_key: string
  state: 'pending' | 'firing' | 'resolved' | 'silenced' | string
  severity: string
  metric_name: string
  observed_val: number
  threshold: number
  summary: string
  first_seen_at: string
  pending_since?: string
  fired_at?: string
  resolved_at?: string
  silenced_until?: string
  silence_reason?: string
  last_evaluated_at: string
  last_notified_at?: string
  notify_status?: string
  notify_attempts?: number
  last_notify_error?: string
}

export interface AlertTransitionRecord {
  id: string
  alert_id: string
  org_id: string
  cluster_id: string
  rule_id: string
  from_state: string
  to_state: string
  observed_val: number
  threshold: number
  message: string
  actor_id?: string
  created_at: string
}

export interface NotificationWebhook {
  id: string
  org_id: string
  name: string
  target_url: string
  secret_hint?: string
  enabled: boolean
  last_delivery_at?: string
  last_status?: string
  last_error?: string
  created_at: string
}

export async function listTelemetryMetrics(orgId: string, clusterId?: string): Promise<{ items: TelemetrySeriesRecord[]; total: number }> {
  return apiFetch(withOrg('/api/v2/telemetry/metrics', orgId, { cluster_id: clusterId }))
}

export async function queryTelemetry(
  orgId: string,
  params: {
    cluster_id?: string
    metric: string
    sender_id?: string
    shard_id?: string
    resolution?: string
    from?: number
    to?: number
    max_points?: number
    compare_previous?: boolean
  },
): Promise<TelemetryQueryResponse> {
  return apiFetch(withOrg('/api/v2/telemetry/query', orgId, params))
}

export async function getClusterTelemetryOverview(orgId: string, clusterId: string): Promise<TelemetryOverviewResponse> {
  return apiFetch(withOrg(`/api/v2/telemetry/clusters/${clusterId}/overview`, orgId))
}

export async function getTelemetryIngestionStatus(orgId: string, clusterId?: string): Promise<{ items: TelemetryIngestionState[]; total: number }> {
  return apiFetch(withOrg('/api/v2/telemetry/ingestion/status', orgId, { cluster_id: clusterId }))
}

export async function getTelemetryRetention(orgId: string): Promise<TelemetryRetentionPolicy> {
  return apiFetch(withOrg('/api/v2/telemetry/retention', orgId))
}

export async function updateTelemetryRetention(orgId: string, pol: TelemetryRetentionPolicy): Promise<TelemetryRetentionPolicy> {
  return apiFetch(withOrg('/api/v2/telemetry/retention', orgId), {
    method: 'PUT',
    body: JSON.stringify(pol),
  })
}

export async function issueTelemetryCredential(
  orgId: string,
  clusterId: string,
  senderId: string,
  ttlSeconds = 86400,
): Promise<{ token: string; scopes: string[]; expires_at: string }> {
  return apiFetch(withOrg(`/api/v2/clusters/${clusterId}/telemetry/credentials`, orgId), {
    method: 'POST',
    body: JSON.stringify({ sender_id: senderId, ttl_seconds: ttlSeconds }),
  })
}

export async function listAlerts(orgId: string, clusterId?: string, state?: string): Promise<{ items: AlertRecord[]; total: number }> {
  return apiFetch(withOrg('/api/v2/alerts', orgId, { cluster_id: clusterId, state }))
}

export async function listAlertRules(orgId: string, clusterId?: string): Promise<{ items: AlertRule[]; total: number }> {
  return apiFetch(withOrg('/api/v2/alerts/rules', orgId, { cluster_id: clusterId }))
}

export async function createAlertRule(orgId: string, rule: Partial<AlertRule>): Promise<AlertRule> {
  return apiFetch(withOrg('/api/v2/alerts/rules', orgId), {
    method: 'POST',
    body: JSON.stringify(rule),
  })
}

export async function updateAlertRule(orgId: string, ruleId: string, patch: Partial<AlertRule>): Promise<AlertRule> {
  return apiFetch(withOrg(`/api/v2/alerts/rules/${ruleId}`, orgId), {
    method: 'PATCH',
    body: JSON.stringify(patch),
  })
}

export async function silenceAlert(orgId: string, alertId: string, durationSeconds: number, reason: string): Promise<AlertRecord> {
  return apiFetch(withOrg(`/api/v2/alerts/${alertId}/silence`, orgId), {
    method: 'POST',
    body: JSON.stringify({ duration_seconds: durationSeconds, reason }),
  })
}

export async function listAlertHistory(orgId: string, clusterId?: string, alertId?: string): Promise<{ items: AlertTransitionRecord[]; total: number }> {
  return apiFetch(withOrg('/api/v2/alerts/history', orgId, { cluster_id: clusterId, alert_id: alertId }))
}

export async function listAlertWebhooks(orgId: string): Promise<{ items: NotificationWebhook[]; total: number }> {
  return apiFetch(withOrg('/api/v2/alerts/webhooks', orgId))
}

export async function createAlertWebhook(
  orgId: string,
  payload: { name: string; target_url: string; secret?: string },
): Promise<NotificationWebhook> {
  return apiFetch(withOrg('/api/v2/alerts/webhooks', orgId), {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export async function deleteAlertWebhook(orgId: string, webhookId: string): Promise<void> {
  return apiFetch(withOrg(`/api/v2/alerts/webhooks/${webhookId}`, orgId), {
    method: 'DELETE',
  })
}
