import { apiFetch } from './auth'

export interface InfraProvider {
  id: string
  org_id: string
  name: string
  kind: 'docker' | 'docker_compose' | 'kubernetes' | 'systemd' | string
  endpoint: string
  namespace: string
  status: string
  last_error?: string
  last_checked_at?: string
}

export interface InfraDeployment {
  id: string
  cluster_id: string
  provider_id: string
  provider_kind: string
  target_version: string
  desired_nodes: number
  desired_replicas: number
  desired_state: string
  observed_state: string
  manifest_hash: string
  last_error?: string
  verified_at?: string
}

export interface InfraOperation {
  id: string
  cluster_id?: string
  deployment_id?: string
  operation_type: string
  status: string
  steps_json: string
  last_error?: string
  started_at: string
  completed_at?: string
}

export interface ClusterUpgradePlan {
  id: string
  cluster_id: string
  current_version: string
  target_version: string
  pre_backup_id?: string
  steps_json: string
  status: string
  current_step_idx: number
  last_error?: string
  created_at: string
}

export interface AutoscalingPolicy {
  id: string
  cluster_id: string
  component: string
  mode: string
  min_nodes: number
  max_nodes: number
  cooldown_sec: number
  enabled: boolean
}

export interface AutoscalingEvent {
  id: string
  action: string
  confidence: number
  status: string
  reason: string
  evidence_json: string
  created_at: string
}

export interface RegionInfo {
  id: string
  code: string
  name: string
  availability_zones_json: string
  health_status: string
  replication_mode: string
}

export interface PlacementPlan {
  id: string
  cluster_id: string
  recommendations_json: string
  checks_json: string
  status: string
  explanation: string
  created_at: string
}

export interface DRPlan {
  id: string
  source_cluster_id: string
  target_region: string
  target_rpo_sec: number
  target_rto_sec: number
  last_rpo_sec: number
  last_rto_sec: number
  readiness_status: string
  last_verified_restore_id?: string
  runbook_markdown?: string
}

export const listInfraProviders = (orgId: string) =>
  apiFetch<{ items: InfraProvider[] }>(`/orgs/${orgId}/infra/providers`)

export const createInfraProvider = (orgId: string, body: Record<string, unknown>) =>
  apiFetch<InfraProvider>(`/orgs/${orgId}/infra/providers`, { method: 'POST', body: JSON.stringify(body) })

export const checkInfraProvider = (orgId: string, providerId: string) =>
  apiFetch<InfraProvider>(`/orgs/${orgId}/infra/providers/${providerId}/check`, { method: 'POST', body: '{}' })

export const listInfraDeployments = (orgId: string) =>
  apiFetch<{ items: InfraDeployment[] }>(`/orgs/${orgId}/infra/deployments`)

export const createInfraDeployment = (orgId: string, body: Record<string, unknown>) =>
  apiFetch<InfraDeployment>(`/orgs/${orgId}/infra/deployments`, { method: 'POST', body: JSON.stringify(body) })

export const listInfraOperations = (orgId: string) =>
  apiFetch<{ items: InfraOperation[] }>(`/orgs/${orgId}/infra/operations`)

export const executeInfraOp = (orgId: string, deploymentId: string, operationType: string, confirm = false) =>
  apiFetch<InfraOperation>(`/orgs/${orgId}/infra/deployments/${deploymentId}/operations`, {
    method: 'POST',
    body: JSON.stringify({ operation_type: operationType, confirm }),
  })

export const listUpgradePlans = (orgId: string, clusterId: string) =>
  apiFetch<{ items: ClusterUpgradePlan[] }>(`/orgs/${orgId}/clusters/${clusterId}/upgrades`)

export const createUpgradePlan = (orgId: string, clusterId: string, currentVersion: string, targetVersion: string) =>
  apiFetch<ClusterUpgradePlan>(`/orgs/${orgId}/clusters/${clusterId}/upgrades`, {
    method: 'POST',
    body: JSON.stringify({ current_version: currentVersion, target_version: targetVersion }),
  })

export const advanceUpgradePlan = (orgId: string, planId: string, action: string, confirm = false) =>
  apiFetch<ClusterUpgradePlan>(`/orgs/${orgId}/upgrades/${planId}/action`, {
    method: 'POST',
    body: JSON.stringify({ action, confirm }),
  })

export const getAutoscalingState = (orgId: string, clusterId: string) =>
  apiFetch<{ policies: AutoscalingPolicy[]; events: AutoscalingEvent[] }>(`/orgs/${orgId}/clusters/${clusterId}/autoscaling`)

export const saveAutoscalingPolicy = (orgId: string, clusterId: string, body: Record<string, unknown>) =>
  apiFetch<AutoscalingPolicy>(`/orgs/${orgId}/clusters/${clusterId}/autoscaling/policy`, { method: 'PUT', body: JSON.stringify(body) })

export const evaluateAutoscaling = (orgId: string, clusterId: string) =>
  apiFetch<AutoscalingEvent>(`/orgs/${orgId}/clusters/${clusterId}/autoscaling/evaluate`, { method: 'POST', body: '{}' })

export const listRegions = (orgId: string) =>
  apiFetch<{ items: RegionInfo[] }>(`/orgs/${orgId}/infra/regions`)

export const upsertRegion = (orgId: string, body: Record<string, unknown>) =>
  apiFetch<RegionInfo>(`/orgs/${orgId}/infra/regions`, { method: 'PUT', body: JSON.stringify(body) })

export const getPlacementState = (orgId: string, clusterId: string) =>
  apiFetch<{ policy: Record<string, unknown>; plans: PlacementPlan[] }>(`/orgs/${orgId}/clusters/${clusterId}/placement`)

export const createPlacementPlan = (orgId: string, clusterId: string) =>
  apiFetch<PlacementPlan>(`/orgs/${orgId}/clusters/${clusterId}/placement/plan`, { method: 'POST', body: '{}' })

export const listDRPlans = (orgId: string) =>
  apiFetch<{ items: DRPlan[] }>(`/orgs/${orgId}/infra/dr-plans`)

export const upsertDRPlan = (orgId: string, body: Record<string, unknown>) =>
  apiFetch<DRPlan>(`/orgs/${orgId}/infra/dr-plans`, { method: 'PUT', body: JSON.stringify(body) })

export const verifyDRPlan = (orgId: string, planId: string) =>
  apiFetch<DRPlan>(`/orgs/${orgId}/infra/dr-plans/${planId}/verify`, { method: 'POST', body: '{}' })
