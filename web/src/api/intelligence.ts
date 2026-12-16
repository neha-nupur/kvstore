import { apiFetch } from './auth'

export interface UnavailableSignal {
  signal: string
  reason: string
  work_hint: string
}

export interface DataQuality {
  expected_sources: number
  reporting_sources: number
  stale_sources?: string[]
  missing_sources?: string[]
  coverage_ratio: number
  freshness_sec: number
  incomplete: boolean
  telemetry_gaps_count: number
  unavailable_signals?: UnavailableSignal[]
}

export interface IntelligenceFinding {
  id: string
  org_id: string
  cluster_id: string
  finding_key: string
  finding_type: string
  metric_name: string
  node_id?: string
  shard_id?: string
  detector: string
  severity: 'info' | 'warning' | 'critical' | string
  epistemic_state: string
  observed_val: number
  baseline_val: number
  deviation_score: number
  sustained: boolean
  suppressed_reason?: string
  title: string
  summary: string
  evidence_json: string
  window_start: string
  window_end: string
  algo_version: string
  updated_at: string
}

export interface IntelligenceForecast {
  id: string
  org_id: string
  cluster_id: string
  target_metric: string
  scope_type: string
  scope_id?: string
  horizon_hours: number
  current_val: number
  projected_val: number
  lower_bound: number
  upper_bound: number
  slope_per_hour: number
  r_squared: number
  sample_count: number
  insufficient_data: boolean
  unit: string
  assumptions_json: string
  recommendation: string
  algo_version: string
  computed_at: string
}

export interface ClusterOverviewItem {
  cluster_id: string
  cluster_name: string
  observed_health: string
  health_score: number
  active_anomalies: number
  critical_findings: number
  forecast_risks: number
  latest_root_cause?: string
  data_quality: DataQuality
}

export interface FleetOverviewResponse {
  org_id: string
  generated_at: string
  algo_version: string
  cluster_count: number
  healthy_clusters: number
  degraded_clusters: number
  active_anomalies: number
  critical_findings_count: number
  forecast_risks_count: number
  clusters: ClusterOverviewItem[]
  top_findings: IntelligenceFinding[]
  top_forecast_risks: IntelligenceForecast[]
}

export interface NodeSignalSummary {
  sender_id: string
  role: string
  shard_id?: string
  last_seen_at?: string
  stale: boolean
  missing: boolean
  is_leader: boolean
  has_leader: boolean
  term: number
  replication_max_lag: number
  commit_apply_lag: number
  wal_bytes: number
  wal_failures_delta: number
  elections_delta: number
  leader_changes_delta: number
  storage_keys: number
  storage_value_bytes: number
  pending_intents: number
  op_latency_ewma_ms: number
  ops_errors_delta: number
}

export interface ShardImbalanceSummary {
  shard_count: number
  keys_by_shard?: Record<string, number>
  bytes_by_shard?: Record<string, number>
  max_to_mean_key_ratio: number
  hottest_shard_id?: string
  imbalanced: boolean
}

export interface GatewaySignals {
  present: boolean
  shards_total: number
  shards_available: number
  shards_stale: number
  kv_latency_ms: number
  xtxn_latency_ms: number
  routing_errors_delta: number
  stale_topology_rejects_delta: number
  fenced_writes_delta: number
  pending_xtxns: number
  topology_version?: number
}

export interface ClusterIntelligenceSnapshot {
  org_id: string
  cluster_id: string
  cluster_name: string
  observed_health: string
  health_score: number
  window_start: string
  window_end: string
  data_quality: DataQuality
  nodes: NodeSignalSummary[]
  gateway: GatewaySignals
  shard_imbalance: ShardImbalanceSummary
  active_alerts_count: number
  critical_alerts_count: number
  active_maintenance?: string
  algo_version: string
}

export interface IntelligenceCorrelation {
  id: string
  org_id: string
  cluster_id: string
  correlation_key: string
  rule_name: string
  cause_type: string
  effect_type: string
  node_id?: string
  shard_id?: string
  epistemic_state: string
  confidence: number
  skew_tolerance_ms: number
  summary: string
  evidence_json: string
  window_start: string
  window_end: string
  algo_version: string
  updated_at: string
}

export interface DistributedEvent {
  timestamp: string
  category: string
  source_id: string
  shard_id?: string
  metric_name?: string
  value?: number
  summary: string
}

export interface IntelligenceInvestigation {
  id: string
  org_id: string
  cluster_id: string
  node_id?: string
  shard_id?: string
  trigger_source: string
  actor_id?: string
  status: 'completed' | 'undetermined' | string
  window_start: string
  window_end: string
  primary_finding: string
  suspected_root_cause: string
  confidence: number
  data_coverage_ratio: number
  freshness_sec: number
  algo_version: string
  created_at: string
}

export interface IntelligenceEvidence {
  id: string
  investigation_id: string
  source_type: string
  source_id?: string
  observed_at: string
  metric_name?: string
  observed_val: number
  weight: number
  summary: string
}

export interface AlternativeHypothesis {
  hypothesis: string
  confidence: number
  rationale: string
}

export interface InvestigationDetail {
  investigation: IntelligenceInvestigation
  evidence: IntelligenceEvidence[]
  affected_components: string[]
  alternative_hypotheses: AlternativeHypothesis[]
  recommendations: string[]
  data_quality: DataQuality
}

export interface EvidenceRef {
  source_type: string
  source_id?: string
  metric_name?: string
  observed_at?: string
  summary: string
}

export interface IntelligenceQueryResponse {
  query_id: string
  org_id: string
  cluster_id?: string
  question: string
  intent: string
  status: 'answered' | 'insufficient_data' | 'rejected' | string
  answer: string
  confidence: number
  freshness_sec: number
  coverage_ratio: number
  evidence: EvidenceRef[]
  missing_info?: string[]
  algo_version: string
  answered_at: string
}

export interface IntelligenceQueryRecord {
  id: string
  org_id: string
  cluster_id?: string
  actor_id?: string
  question: string
  intent: string
  status: string
  confidence: number
  freshness_sec: number
  coverage_ratio: number
  answer_summary: string
  created_at: string
}

function orgQuery(orgId: string, extra?: Record<string, string | number | boolean | undefined>) {
  const qs = new URLSearchParams({ org_id: orgId })
  if (extra) {
    for (const [k, v] of Object.entries(extra)) {
      if (v !== undefined && v !== '') {
        qs.set(k, String(v))
      }
    }
  }
  return qs.toString()
}

export async function getIntelligenceOverview(orgId: string, refresh = false): Promise<FleetOverviewResponse> {
  return apiFetch<FleetOverviewResponse>(`/api/v2/intelligence/overview?${orgQuery(orgId, { refresh })}`)
}

export async function getClusterIntelligenceHealth(orgId: string, clusterId: string, windowHours = 1): Promise<ClusterIntelligenceSnapshot> {
  return apiFetch<ClusterIntelligenceSnapshot>(`/api/v2/intelligence/clusters/${clusterId}/health?${orgQuery(orgId, { window_hours: windowHours })}`)
}

export async function listClusterAnomalies(orgId: string, clusterId: string, refresh = false, severity = ''): Promise<{ items: IntelligenceFinding[]; data_quality?: DataQuality }> {
  return apiFetch(`/api/v2/intelligence/clusters/${clusterId}/anomalies?${orgQuery(orgId, { refresh, severity })}`)
}

export async function listClusterCorrelations(orgId: string, clusterId: string, refresh = false): Promise<{ items: IntelligenceCorrelation[]; events?: DistributedEvent[] }> {
  return apiFetch(`/api/v2/intelligence/clusters/${clusterId}/correlations?${orgQuery(orgId, { refresh })}`)
}

export async function listClusterInvestigations(orgId: string, clusterId: string): Promise<{ items: IntelligenceInvestigation[] }> {
  return apiFetch(`/api/v2/intelligence/clusters/${clusterId}/investigations?${orgQuery(orgId)}`)
}

export async function triggerClusterInvestigation(orgId: string, clusterId: string, payload?: { node_id?: string; shard_id?: string }): Promise<InvestigationDetail> {
  return apiFetch<InvestigationDetail>(`/api/v2/intelligence/clusters/${clusterId}/investigations?${orgQuery(orgId)}`, {
    method: 'POST',
    body: JSON.stringify(payload || {}),
  })
}

export async function getInvestigationDetail(orgId: string, id: string): Promise<InvestigationDetail> {
  return apiFetch<InvestigationDetail>(`/api/v2/intelligence/investigations/${id}?${orgQuery(orgId)}`)
}

export async function listClusterForecasts(orgId: string, clusterId: string, horizonHours = 24, refresh = false): Promise<{ items: IntelligenceForecast[] }> {
  return apiFetch(`/api/v2/intelligence/clusters/${clusterId}/forecasts?${orgQuery(orgId, { horizon_hours: horizonHours, refresh })}`)
}

export async function askIntelligence(orgId: string, payload: { cluster_id?: string; question: string }): Promise<IntelligenceQueryResponse> {
  return apiFetch<IntelligenceQueryResponse>(`/api/v2/intelligence/query?${orgQuery(orgId)}`, {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export async function listIntelligenceHistory(orgId: string, clusterId = ''): Promise<{ items: IntelligenceQueryRecord[] }> {
  return apiFetch(`/api/v2/intelligence/history?${orgQuery(orgId, { cluster_id: clusterId })}`)
}
