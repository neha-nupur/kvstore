import { FormEvent, useCallback, useEffect, useState } from 'react'
import { Globe, Play, Plus, RefreshCw, Server, ShieldAlert } from 'lucide-react'
import { listClusters, Cluster } from '../api/clusters'
import {
  advanceUpgradePlan,
  AutoscalingEvent,
  AutoscalingPolicy,
  checkInfraProvider,
  ClusterUpgradePlan,
  createInfraDeployment,
  createInfraProvider,
  createPlacementPlan,
  createUpgradePlan,
  DRPlan,
  evaluateAutoscaling,
  executeInfraOp,
  getAutoscalingState,
  getPlacementState,
  InfraDeployment,
  InfraOperation,
  InfraProvider,
  listDRPlans,
  listInfraDeployments,
  listInfraOperations,
  listInfraProviders,
  listRegions,
  listUpgradePlans,
  PlacementPlan,
  RegionInfo,
  saveAutoscalingPolicy,
  upsertDRPlan,
  upsertRegion,
  verifyDRPlan,
} from '../api/infra'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

export function InfrastructurePage() {
  const { activeOrgId } = useWorkspace()
  const [tab, setTab] = useState<'providers' | 'upgrades' | 'autoscale' | 'global'>('providers')
  const [loading, setLoading] = useState(false)
  const [err, setErr] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)

  const [clusters, setClusters] = useState<Cluster[]>([])
  const [clusterId, setClusterId] = useState('')

  const [providers, setProviders] = useState<InfraProvider[]>([])
  const [deployments, setDeployments] = useState<InfraDeployment[]>([])
  const [ops, setOps] = useState<InfraOperation[]>([])
  const [provName, setProvName] = useState('')
  const [provKind, setProvKind] = useState('docker_compose')
  const [provEndpoint, setProvEndpoint] = useState('')

  const [upgrades, setUpgrades] = useState<ClusterUpgradePlan[]>([])
  const [targetVersion, setTargetVersion] = useState('1.1.0')

  const [policies, setPolicies] = useState<AutoscalingPolicy[]>([])
  const [scaleEvents, setScaleEvents] = useState<AutoscalingEvent[]>([])

  const [regions, setRegions] = useState<RegionInfo[]>([])
  const [placementPlans, setPlacementPlans] = useState<PlacementPlan[]>([])
  const [drPlans, setDrPlans] = useState<DRPlan[]>([])
  const [regCode, setRegCode] = useState('')
  const [regName, setRegName] = useState('')
  const [drRegion, setDrRegion] = useState('us-west-2')

  const refreshAll = useCallback(async () => {
    if (!activeOrgId) return
    setLoading(true)
    setErr(null)
    try {
      const [cRes, pRes, dRes, oRes, rRes, drRes] = await Promise.all([
        listClusters(activeOrgId, { limit: 100 }),
        listInfraProviders(activeOrgId),
        listInfraDeployments(activeOrgId),
        listInfraOperations(activeOrgId),
        listRegions(activeOrgId),
        listDRPlans(activeOrgId),
      ])
      const clus = cRes.items ?? []
      setClusters(clus)
      const selected = clusterId || (clus[0]?.id ?? '')
      if (!clusterId && selected) setClusterId(selected)
      setProviders(pRes.items ?? [])
      setDeployments(dRes.items ?? [])
      setOps(oRes.items ?? [])
      setRegions(rRes.items ?? [])
      setDrPlans(drRes.items ?? [])

      if (selected) {
        const [uRes, aRes, plRes] = await Promise.all([
          listUpgradePlans(activeOrgId, selected),
          getAutoscalingState(activeOrgId, selected),
          getPlacementState(activeOrgId, selected),
        ])
        setUpgrades(uRes.items ?? [])
        setPolicies(aRes.policies ?? [])
        setScaleEvents(aRes.events ?? [])
        setPlacementPlans(plRes.plans ?? [])
      }
    } catch (e: any) {
      setErr(e?.message || 'Failed to load infrastructure state')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, clusterId])

  useEffect(() => {
    void refreshAll()
  }, [refreshAll])

  if (!activeOrgId) {
    return <EmptyState title="No Organization Selected" description="Select an organization to manage provisioning, upgrades, autoscaling, regions, and DR." />
  }

  async function onCreateProvider(e: FormEvent) {
    e.preventDefault()
    if (!activeOrgId) return
    setErr(null)
    try {
      await createInfraProvider(activeOrgId, { name: provName, kind: provKind, endpoint: provEndpoint })
      setProvName('')
      setProvEndpoint('')
      setNotice('Infrastructure provider registered.')
      await refreshAll()
    } catch (ex: any) {
      setErr(ex?.message || 'Failed to add provider')
    }
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold text-slate-900 dark:text-slate-100">Infrastructure & Global Scale</h1>
          <p className="text-xs text-slate-500 dark:text-slate-400">
            Docker/Kubernetes/systemd provisioning, zero-downtime rolling upgrades, Raft-aware autoscaling, multi-region placement, and DR verification.
          </p>
        </div>
        <div className="flex items-center gap-2">
          {clusters.length > 0 && (
            <select
              value={clusterId}
              onChange={(e) => setClusterId(e.target.value)}
              className="rounded-lg border border-slate-200 bg-transparent px-3 py-1.5 text-xs dark:border-slate-700"
            >
              {clusters.map((c) => (
                <option key={c.id} value={c.id}>{c.name} ({c.region})</option>
              ))}
            </select>
          )}
          <button
            onClick={() => void refreshAll()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
          >
            <RefreshCw className="h-3.5 w-3.5" /> Refresh
          </button>
        </div>
      </div>

      {err && <ErrorBanner message={err} />}
      {notice && (
        <div className="rounded-lg border border-emerald-200 bg-emerald-50 px-4 py-2.5 text-xs text-emerald-800 dark:border-emerald-900/50 dark:bg-emerald-950/30 dark:text-emerald-300">
          {notice}
        </div>
      )}

      <div className="flex gap-2 border-b border-slate-200 dark:border-slate-800">
        {([
          ['providers', 'Providers & Deployments', Server],
          ['upgrades', 'Rolling Upgrades', Play],
          ['autoscale', 'Raft-Aware Autoscaling', ShieldAlert],
          ['global', 'Regions, Placement & DR', Globe],
        ] as const).map(([k, label, Icon]) => (
          <button
            key={k}
            onClick={() => setTab(k)}
            className={`inline-flex items-center gap-1.5 border-b-2 px-3 py-2 text-xs font-medium ${
              tab === k
                ? 'border-blue-600 text-blue-600 dark:border-cyan-400 dark:text-cyan-400'
                : 'border-transparent text-slate-500 hover:text-slate-700 dark:text-slate-400'
            }`}
          >
            <Icon className="h-3.5 w-3.5" />
            {label}
          </button>
        ))}
      </div>

      {loading && providers.length === 0 && clusters.length === 0 ? (
        <LoadingSkeleton rows={4} />
      ) : tab === 'providers' ? (
        <div className="grid gap-6 lg:grid-cols-2">
          <Card title="Infrastructure Providers" subtitle="Real endpoint verification; reports unavailable honestly if daemon or API server is absent.">
            <form onSubmit={onCreateProvider} className="mb-4 grid grid-cols-3 gap-2 text-xs">
              <input required value={provName} onChange={(e) => setProvName(e.target.value)} placeholder="Name" className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700" />
              <select value={provKind} onChange={(e) => setProvKind(e.target.value)} className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700">
                <option value="docker_compose">Docker Compose</option>
                <option value="docker">Docker Engine</option>
                <option value="kubernetes">Kubernetes</option>
                <option value="systemd">Linux systemd</option>
              </select>
              <div className="flex gap-1.5">
                <input value={provEndpoint} onChange={(e) => setProvEndpoint(e.target.value)} placeholder="https://kube:6443" className="w-full rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700" />
                <button type="submit" className="rounded-lg bg-blue-600 px-2.5 py-1.5 text-white hover:bg-blue-700"><Plus className="h-3.5 w-3.5" /></button>
              </div>
            </form>
            <div className="space-y-2 text-xs">
              {providers.map((p) => (
                <div key={p.id} className="flex items-center justify-between rounded-lg border border-slate-200 p-2.5 dark:border-slate-800">
                  <div>
                    <div className="font-medium">{p.name} ({p.kind})</div>
                    <div className="text-slate-500">{p.endpoint || 'No runtime API endpoint configured'}</div>
                    {p.last_error && <div className="text-amber-600 dark:text-amber-400">{p.last_error}</div>}
                  </div>
                  <div className="flex items-center gap-2">
                    <Badge tone={p.status === 'reachable' ? 'success' : p.status === 'unavailable' ? 'warning' : 'neutral'}>{p.status}</Badge>
                    <button onClick={async () => { await checkInfraProvider(activeOrgId, p.id); await refreshAll() }} className="rounded border border-slate-300 px-2 py-1 dark:border-slate-700">Check</button>
                    {clusterId && (
                      <button
                        onClick={async () => {
                          await createInfraDeployment(activeOrgId, { cluster_id: clusterId, provider_id: p.id, target_version: '1.0.0', desired_nodes: 3 })
                          setNotice('Deployment binding created.')
                          await refreshAll()
                        }}
                        className="rounded border border-blue-200 px-2 py-1 text-blue-600 dark:border-blue-900 dark:text-cyan-400"
                      >
                        Bind Cluster
                      </button>
                    )}
                  </div>
                </div>
              ))}
            </div>
          </Card>

          <Card title="Deployments & Provisioning Operations" subtitle="Idempotent lifecycle operations verified against live provider state.">
            <div className="space-y-2 text-xs">
              {deployments.map((d) => (
                <div key={d.id} className="rounded-lg border border-slate-200 p-2.5 dark:border-slate-800">
                  <div className="flex items-center justify-between">
                    <span className="font-medium">{d.provider_kind} · v{d.target_version} ({d.desired_nodes} nodes)</span>
                    <Badge tone={d.observed_state.startsWith('verified') ? 'success' : 'warning'}>{d.observed_state}</Badge>
                  </div>
                  {d.last_error && <p className="mt-1 text-amber-600 dark:text-amber-400">{d.last_error}</p>}
                  <div className="mt-2 flex gap-2">
                    {['inspect', 'provision', 'restart'].map((opName) => (
                      <button
                        key={opName}
                        onClick={async () => {
                          const r = await executeInfraOp(activeOrgId, d.id, opName, true)
                          setNotice(`Operation ${r.operation_type} finished: ${r.status}${r.last_error ? ` (${r.last_error})` : ''}`)
                          await refreshAll()
                        }}
                        className="rounded border border-slate-300 px-2 py-1 capitalize hover:bg-slate-50 dark:border-slate-700"
                      >
                        {opName}
                      </button>
                    ))}
                  </div>
                </div>
              ))}
              {ops.slice(0, 5).map((op) => (
                <div key={op.id} className="flex items-center justify-between border-t border-slate-100 pt-1.5 dark:border-slate-800">
                  <span>{op.operation_type} · {op.id}</span>
                  <Badge tone={op.status === 'succeeded' ? 'success' : 'error'}>{op.status}</Badge>
                </div>
              ))}
            </div>
          </Card>
        </div>
      ) : tab === 'upgrades' ? (
        <Card title="Zero-Downtime Rolling Upgrades" subtitle="Requires verified backup & healthy quorum; upgrades learners, then follower voters serially, transfers leadership, then leader last.">
          {!clusterId ? (
            <EmptyState title="No Cluster Found" description="Register or select a cluster first." />
          ) : (
            <div className="space-y-4 text-xs">
              <div className="flex gap-2">
                <input value={targetVersion} onChange={(e) => setTargetVersion(e.target.value)} placeholder="Target version (e.g. 1.1.0)" className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700" />
                <button
                  onClick={async () => {
                    try {
                      await createUpgradePlan(activeOrgId, clusterId, '1.0.0', targetVersion)
                      setNotice('Quorum-safe upgrade plan created.')
                      await refreshAll()
                    } catch (ex: any) {
                      setErr(ex?.message || 'Failed to plan upgrade')
                    }
                  }}
                  className="rounded-lg bg-blue-600 px-3.5 py-2 font-medium text-white hover:bg-blue-700"
                >
                  Generate Upgrade Plan
                </button>
              </div>
              {upgrades.map((u) => (
                <div key={u.id} className="rounded-lg border border-slate-200 p-3 dark:border-slate-800">
                  <div className="flex items-center justify-between">
                    <span className="font-medium">v{u.current_version || '1.0.0'} → v{u.target_version} (step {u.current_step_idx})</span>
                    <Badge tone={u.status === 'completed' ? 'success' : u.status === 'paused' ? 'warning' : 'info'}>{u.status}</Badge>
                  </div>
                  {u.last_error && <p className="mt-1 text-amber-600 dark:text-amber-400">{u.last_error}</p>}
                  <div className="mt-2 flex gap-2">
                    <button onClick={async () => { await advanceUpgradePlan(activeOrgId, u.id, 'step'); await refreshAll() }} className="rounded border border-slate-300 px-2.5 py-1 dark:border-slate-700">Step</button>
                    <button onClick={async () => { await advanceUpgradePlan(activeOrgId, u.id, 'pause'); await refreshAll() }} className="rounded border border-slate-300 px-2.5 py-1 dark:border-slate-700">Pause</button>
                    <button onClick={async () => { await advanceUpgradePlan(activeOrgId, u.id, 'rollback', true); await refreshAll() }} className="rounded border border-red-300 px-2.5 py-1 text-red-600 dark:border-red-900">Rollback</button>
                  </div>
                </div>
              ))}
            </div>
          )}
        </Card>
      ) : tab === 'autoscale' ? (
        <div className="grid gap-6 lg:grid-cols-2 text-xs">
          <Card title="Autoscaling Policy" subtitle="Enforces hysteresis, cooldown, and Raft learner->promote / drain->remove rules.">
            {clusterId && (
              <div className="space-y-3">
                <button
                  onClick={async () => {
                    await saveAutoscalingPolicy(activeOrgId, clusterId, { component: 'dataplane_node', mode: 'manual', min_nodes: 3, max_nodes: 7, cooldown_sec: 300, latency_high_ms: 50, enabled: true })
                    const ev = await evaluateAutoscaling(activeOrgId, clusterId)
                    setNotice(`Autoscaling evaluation (${ev.action}): ${ev.reason}`)
                    await refreshAll()
                  }}
                  className="rounded-lg bg-blue-600 px-3.5 py-2 font-medium text-white hover:bg-blue-700"
                >
                  Save Default Policy & Evaluate Now
                </button>
                {policies.map((p) => (
                  <div key={p.id} className="rounded border border-slate-200 p-2.5 dark:border-slate-800">
                    {p.component} · mode={p.mode} · bounds=[{p.min_nodes}, {p.max_nodes}] · cooldown={p.cooldown_sec}s
                  </div>
                ))}
              </div>
            )}
          </Card>
          <Card title="Scaling Recommendations & Evidence">
            <div className="space-y-2">
              {scaleEvents.map((ev) => (
                <div key={ev.id} className="rounded-lg border border-slate-200 p-2.5 dark:border-slate-800">
                  <div className="flex items-center justify-between">
                    <span className="font-medium">{ev.action}</span>
                    <Badge tone={ev.status === 'blocked' ? 'error' : ev.action === 'unavailable' ? 'warning' : 'info'}>
                      {ev.status} (conf {ev.confidence.toFixed(2)})
                    </Badge>
                  </div>
                  <p className="mt-1 text-slate-500">{ev.reason}</p>
                </div>
              ))}
            </div>
          </Card>
        </div>
      ) : (
        <div className="grid gap-6 lg:grid-cols-2 text-xs">
          <Card title="Regions & Global Placement Plans" subtitle="Maintains consensus group locality while scheduling cross-region DR.">
            <div className="mb-3 flex gap-2">
              <input value={regCode} onChange={(e) => setRegCode(e.target.value)} placeholder="Region code (us-east-1)" className="rounded border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700" />
              <input value={regName} onChange={(e) => setRegName(e.target.value)} placeholder="Display name" className="rounded border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700" />
              <button
                onClick={async () => {
                  await upsertRegion(activeOrgId, { code: regCode, name: regName || regCode, availability_zones_json: '["az-1a","az-1b","az-1c"]' })
                  setRegCode('')
                  setRegName('')
                  await refreshAll()
                }}
                className="rounded bg-blue-600 px-3 py-1.5 text-white"
              >
                Add Region
              </button>
              {clusterId && (
                <button onClick={async () => { await createPlacementPlan(activeOrgId, clusterId); await refreshAll() }} className="rounded border border-slate-300 px-2.5 py-1.5 dark:border-slate-700">
                  Plan Placement
                </button>
              )}
            </div>
            <div className="space-y-2">
              {regions.map((r) => (
                <div key={r.id} className="flex items-center justify-between rounded border border-slate-200 px-2.5 py-1.5 dark:border-slate-800">
                  <span>{r.code} ({r.name}) · {r.replication_mode}</span>
                  <Badge tone="success">{r.health_status}</Badge>
                </div>
              ))}
              {placementPlans.slice(0, 3).map((pl) => (
                <div key={pl.id} className="rounded border border-slate-200 p-2 dark:border-slate-800">
                  <div className="font-medium">{pl.explanation}</div>
                </div>
              ))}
            </div>
          </Card>

          <Card title="Disaster Recovery & RPO/RTO Readiness" subtitle="Integrates Phase 7 backups & restores without altering source backups.">
            {clusterId && (
              <div className="mb-3 flex gap-2">
                <input value={drRegion} onChange={(e) => setDrRegion(e.target.value)} placeholder="Target DR region" className="rounded border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700" />
                <button
                  onClick={async () => {
                    await upsertDRPlan(activeOrgId, { source_cluster_id: clusterId, target_region: drRegion, target_rpo_sec: 3600, target_rto_sec: 1800 })
                    await refreshAll()
                  }}
                  className="rounded bg-blue-600 px-3 py-1.5 text-white"
                >
                  Save DR Plan
                </button>
              </div>
            )}
            <div className="space-y-2">
              {drPlans.map((d) => (
                <div key={d.id} className="rounded border border-slate-200 p-2.5 dark:border-slate-800">
                  <div className="flex items-center justify-between">
                    <span className="font-medium">{d.source_cluster_id} → {d.target_region}</span>
                    <Badge tone={d.readiness_status === 'ready' ? 'success' : 'warning'}>{d.readiness_status}</Badge>
                  </div>
                  <div className="mt-1 text-slate-500">Target RPO {d.target_rpo_sec}s / Last {d.last_rpo_sec}s · Target RTO {d.target_rto_sec}s / Last {d.last_rto_sec}s</div>
                  <button onClick={async () => { await verifyDRPlan(activeOrgId, d.id); await refreshAll() }} className="mt-2 rounded border border-slate-300 px-2.5 py-1 dark:border-slate-700">
                    Verify Readiness
                  </button>
                </div>
              ))}
            </div>
          </Card>
        </div>
      )}
    </div>
  )
}
