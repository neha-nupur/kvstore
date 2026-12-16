import { FormEvent, useCallback, useEffect, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import {
  Activity,
  ArrowRight,
  GitBranch,
  HardDrive,
  Pause,
  Play,
  Plus,
  RefreshCw,
  ShieldAlert,
  SlidersHorizontal,
  XCircle,
} from 'lucide-react'
import { Cluster, ClusterHealthResponse, getClusterHealth, listClusters } from '../api/clusters'
import {
  cancelMigration,
  dryRunRebalance,
  DryRunRebalanceResult,
  getClusterTopology,
  getMigrationDetail,
  getShardingObservability,
  listMigrations,
  listShardPlacements,
  listShards,
  pauseMigration,
  PlacementPlan,
  planShardPlacement,
  publishClusterTopology,
  resumeMigration,
  ShardMigration,
  ShardMigrationStep,
  ShardOwnershipEvent,
  ShardPlacement,
  ShardRecord,
  ShardingObservability,
  startMigration,
  TopologySnapshot,
  TopologyVersionRecord,
  upsertShard,
} from '../api/sharding'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

function shardTone(state: string): 'success' | 'warning' | 'error' | 'violet' | 'neutral' {
  switch (state) {
    case 'active':
    case 'completed':
      return 'success'
    case 'migrating':
    case 'cutting_over':
    case 'running':
      return 'violet'
    case 'degraded':
    case 'recovering':
    case 'paused':
    case 'blocked':
      return 'warning'
    case 'failed':
    case 'offline':
      return 'error'
    default:
      return 'neutral'
  }
}

export function ShardsPage() {
  const { activeOrgId } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)
  const [searchParams, setSearchParams] = useSearchParams()

  const [clusters, setClusters] = useState<Cluster[]>([])
  const [selectedClusterId, setSelectedClusterId] = useState<string>(searchParams.get('clusterId') ?? '')
  const [shards, setShards] = useState<ShardRecord[]>([])
  const [placements, setPlacements] = useState<ShardPlacement[]>([])
  const [topology, setTopology] = useState<TopologySnapshot | null>(null)
  const [history, setHistory] = useState<TopologyVersionRecord[]>([])
  const [ownership, setOwnership] = useState<ShardOwnershipEvent[]>([])
  const [migrations, setMigrations] = useState<ShardMigration[]>([])
  const [obs, setObs] = useState<ShardingObservability | null>(null)
  const [clusterHealth, setClusterHealth] = useState<ClusterHealthResponse | null>(null)

  const [selectedMig, setSelectedMig] = useState<ShardMigration | null>(null)
  const [selectedSteps, setSelectedSteps] = useState<ShardMigrationStep[]>([])
  const [planResult, setPlanResult] = useState<PlacementPlan | null>(null)
  const [dryRunResult, setDryRunResult] = useState<DryRunRebalanceResult | null>(null)

  const [loading, setLoading] = useState(false)
  const [busy, setBusy] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  // Add/Register Shard form
  const [showAddShard, setShowAddShard] = useState(false)
  const [newShardId, setNewShardId] = useState('')
  const [newShardStart, setNewShardStart] = useState('')
  const [newShardEnd, setNewShardEnd] = useState('')
  const [newShardTCP, setNewShardTCP] = useState('')
  const [newShardHTTP, setNewShardHTTP] = useState('')

  // Placement planner form
  const [planShardId, setPlanShardId] = useState('shard-c')
  const [planRF, setPlanRF] = useState(3)
  const [planDiv, setPlanDiv] = useState(true)

  // Rebalance form
  const [rebSource, setRebSource] = useState('')
  const [rebTarget, setRebTarget] = useState('')
  const [rebStrategy, setRebStrategy] = useState<'hrw' | 'range'>('hrw')
  const [rebStart, setRebStart] = useState('')
  const [rebEnd, setRebEnd] = useState('')
  const [rebCleanup, setRebCleanup] = useState(false)
  const [rebConfirmed, setRebConfirmed] = useState(false)

  useEffect(() => {
    if (!activeOrgId) return
    listClusters(activeOrgId, { limit: 100 })
      .then((page) => {
        setClusters(page.items)
        if (!selectedClusterId && page.items.length > 0) {
          setSelectedClusterId(page.items[0].id)
        }
      })
      .catch(() => {})
  }, [activeOrgId, selectedClusterId])

  const loadAll = useCallback(async () => {
    if (!activeOrgId || !selectedClusterId) return
    setLoading(true)
    setError(null)
    try {
      const [sRes, pRes, tRes, mRes, oRes, hRes] = await Promise.all([
        listShards(activeOrgId, selectedClusterId),
        listShardPlacements(activeOrgId, selectedClusterId),
        getClusterTopology(activeOrgId, selectedClusterId),
        listMigrations(activeOrgId, selectedClusterId),
        getShardingObservability(activeOrgId, selectedClusterId),
        getClusterHealth(activeOrgId, selectedClusterId).catch(() => null),
      ])
      setShards(sRes.items)
      setPlacements(pRes.items)
      setTopology(tRes.configured && tRes.topology ? tRes.topology : null)
      setHistory(tRes.history ?? [])
      setOwnership(tRes.ownership ?? [])
      setMigrations(mRes.items)
      setObs(oRes)
      setClusterHealth(hRes)
      if (!rebSource && sRes.items.length > 0) setRebSource(sRes.items[0].shard_id)
      if (!rebTarget && sRes.items.length > 1) setRebTarget(sRes.items[1].shard_id)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load multi-shard topology')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, selectedClusterId, rebSource, rebTarget])

  useEffect(() => {
    void loadAll()
  }, [loadAll])

  // Auto-poll while an active migration is running.
  useEffect(() => {
    const hasActive = migrations.some((m) => m.state === 'running' || m.state === 'cutting_over' || m.state === 'planned')
    if (!hasActive) return
    const timer = setInterval(() => void loadAll(), 3000)
    return () => clearInterval(timer)
  }, [migrations, loadAll])

  const handleClusterSelect = (id: string) => {
    setSelectedClusterId(id)
    setPlanResult(null)
    setDryRunResult(null)
    setSelectedMig(null)
    setSearchParams(id ? { clusterId: id } : {})
  }

  const handleAddShard = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !selectedClusterId) return
    setBusy('add-shard')
    setError(null)
    try {
      await upsertShard(activeOrgId, selectedClusterId, newShardId.trim(), {
        raft_group: newShardId.trim(),
        key_range_start: newShardStart.trim(),
        key_range_end: newShardEnd.trim(),
        state: 'active',
        tcp_addrs: newShardTCP.split(',').map((s) => s.trim()).filter(Boolean),
        http_addrs: newShardHTTP.split(',').map((s) => s.trim()).filter(Boolean),
      })
      setShowAddShard(false)
      setNewShardId('')
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to register shard')
    } finally {
      setBusy(null)
    }
  }

  const handlePublishCurrentShards = async () => {
    if (!activeOrgId || !selectedClusterId || shards.length === 0) return
    setBusy('pub-topo')
    setError(null)
    try {
      const nextVer = (topology?.version ?? 0) + 1
      await publishClusterTopology(activeOrgId, selectedClusterId, {
        cluster_id: selectedClusterId,
        version: nextVer,
        strategy: rebStrategy,
        shards: shards.map((s) => ({
          id: s.shard_id,
          cluster_id: selectedClusterId,
          raft_group: s.raft_group || s.shard_id,
          state: s.state,
          owner_epoch: s.owner_epoch || 1,
          key_range: { start_key: s.key_range_start, end_key: s.key_range_end },
          tcp_addrs: s.tcp_addrs,
          http_addrs: s.http_addrs,
        })),
      })
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Topology publish failed')
    } finally {
      setBusy(null)
    }
  }

  const handlePlan = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !selectedClusterId) return
    setBusy('plan')
    setError(null)
    try {
      const res = await planShardPlacement(activeOrgId, selectedClusterId, {
        shard_id: planShardId.trim(),
        replication_factor: Number(planRF) || 3,
        require_failure_domain_diversity: planDiv,
      })
      setPlanResult(res)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Placement planning failed')
    } finally {
      setBusy(null)
    }
  }

  const handleDryRun = async () => {
    if (!activeOrgId || !selectedClusterId || !rebSource || !rebTarget) return
    setBusy('dry-run')
    setError(null)
    try {
      const res = await dryRunRebalance(activeOrgId, selectedClusterId, {
        source_shard_id: rebSource,
        target_shard_id: rebTarget,
        strategy: rebStrategy,
        key_range_start: rebStart.trim(),
        key_range_end: rebEnd.trim(),
      })
      setDryRunResult(res)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Dry-run rebalance check failed')
    } finally {
      setBusy(null)
    }
  }

  const handleStartMigration = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !selectedClusterId) return
    setBusy('migrate')
    setError(null)
    try {
      const m = await startMigration(activeOrgId, selectedClusterId, {
        source_shard_id: rebSource,
        target_shard_id: rebTarget,
        strategy: rebStrategy,
        key_range_start: rebStart.trim(),
        key_range_end: rebEnd.trim(),
        cleanup_source: rebCleanup,
        operator_confirmed: rebConfirmed,
        idempotency_key: `ui-mig-${Date.now()}`,
      })
      setRebConfirmed(false)
      setSelectedMig(m)
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed starting shard migration')
    } finally {
      setBusy(null)
    }
  }

  const handleInspectMig = async (id: string) => {
    if (!activeOrgId || !selectedClusterId) return
    try {
      const d = await getMigrationDetail(activeOrgId, selectedClusterId, id)
      setSelectedMig(d.migration)
      setSelectedSteps(d.steps)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed loading migration detail')
    }
  }

  const handleMigAction = async (id: string, kind: 'pause' | 'resume' | 'cancel') => {
    if (!activeOrgId || !selectedClusterId) return
    setBusy(`${kind}-${id}`)
    setError(null)
    try {
      if (kind === 'pause') await pauseMigration(activeOrgId, selectedClusterId, id)
      if (kind === 'resume') await resumeMigration(activeOrgId, selectedClusterId, id, rebCleanup)
      if (kind === 'cancel') await cancelMigration(activeOrgId, selectedClusterId, id)
      await loadAll()
      if (selectedMig?.id === id) {
        await handleInspectMig(id)
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : `Failed ${kind} operation`)
    } finally {
      setBusy(null)
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="No organization selected" description="Select an organization to inspect multi-shard topology and rebalance state." />
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="flex items-center gap-2 text-xl font-semibold tracking-tight text-slate-900 dark:text-slate-100">
            <HardDrive className="h-5 w-5 text-[#3978F6]" />
            Multi-Shard Topology &amp; Live Rebalancing
          </h1>
          <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
            Versioned shard topology, capacity-aware replica placement, fenced Raft partition movement &amp; 2PC barriers
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <select
            aria-label="Select Cluster"
            value={selectedClusterId}
            onChange={(e) => handleClusterSelect(e.target.value)}
            className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-[#101828]"
          >
            {clusters.length === 0 && <option value="">No registered clusters</option>}
            {clusters.map((c) => (
              <option key={c.id} value={c.id}>
                {c.name} ({c.region})
              </option>
            ))}
          </select>
          <button
            type="button"
            onClick={() => void loadAll()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
          >
            <RefreshCw className="h-3.5 w-3.5" /> Refresh
          </button>
          {selectedClusterId && (
            <Link
              to={`/clusters/${selectedClusterId}`}
              className="rounded-lg border border-slate-300 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
            >
              Cluster Detail
            </Link>
          )}
        </div>
      </div>

      {error && <ErrorBanner title="Sharding Subsystem Error" message={error} />}

      {!selectedClusterId ? (
        <EmptyState title="No cluster selected" description="Select a cluster to manage shard topology and migrations." />
      ) : loading && !obs ? (
        <LoadingSkeleton rows={4} />
      ) : (
        <>
          {obs && (
            <div className="grid gap-4 md:grid-cols-4">
              <Card title="Topology Version">
                <div className="flex items-center gap-2 text-2xl font-bold text-slate-900 dark:text-slate-100">
                  v{obs.topology_version}
                  <Badge tone="info">{obs.strategy || 'unconfigured'}</Badge>
                </div>
                <div className="mt-1 font-mono text-[11px] text-slate-500 truncate">
                  {topology?.digest ? `sha256:${topology.digest.slice(0, 14)}…` : 'Not published to gateway'}
                </div>
              </Card>

              <Card title="Shards &amp; State">
                <div className="text-2xl font-bold text-slate-900 dark:text-slate-100">
                  {obs.active_shards} <span className="text-xs font-normal text-slate-500">/ {obs.total_shards} active</span>
                </div>
                <div className="mt-1 text-xs text-slate-500">
                  Migrating: {obs.migrating_shards} · Degraded/Offline: {obs.degraded_shards}
                </div>
              </Card>

              <Card title="Key Imbalance">
                <div className="flex items-center gap-2 text-2xl font-bold text-slate-900 dark:text-slate-100">
                  {obs.imbalance.imbalance_ratio !== undefined ? `${obs.imbalance.imbalance_ratio.toFixed(2)}x` : 'Unknown'}
                  <Badge tone={obs.imbalance.balanced ? 'success' : 'warning'}>
                    {obs.imbalance.balanced ? 'Balanced' : 'Imbalanced'}
                  </Badge>
                </div>
                <div className="mt-1 text-[11px] text-slate-500">{obs.imbalance.explanation}</div>
              </Card>

              <Card title="Migrations &amp; Reservations">
                <div className="text-2xl font-bold text-slate-900 dark:text-slate-100">
                  {obs.active_migrations} active
                </div>
                <div className="mt-1 text-xs text-slate-500">
                  Completed: {obs.completed_migrations} · Blocked: {obs.blocked_migrations} · Reserved: {obs.active_reservations}
                </div>
              </Card>
            </div>
          )}

          {obs?.alerts && obs.alerts.length > 0 && (
            <div className="rounded-xl border border-amber-300 bg-amber-50 p-3 text-xs text-amber-900 dark:border-amber-500/40 dark:bg-amber-500/10 dark:text-amber-200">
              <div className="flex items-center gap-1.5 font-semibold">
                <ShieldAlert className="h-4 w-4" /> Sharding Alerts
              </div>
              <ul className="mt-1 list-disc pl-5">
                {obs.alerts.map((a, i) => (
                  <li key={i}>{a}</li>
                ))}
              </ul>
            </div>
          )}

          {/* Shards & Live Topology Overview */}
          <Card
            title="Registered Shards &amp; Authoritative Raft Distinction"
            subtitle="Desired shard placement metadata stays separate from Data Plane Raft quorum membership"
            action={
              <div className="flex flex-wrap gap-2">
                {can('shard:write') && (
                  <button
                    type="button"
                    onClick={() => setShowAddShard((v) => !v)}
                    className="inline-flex items-center gap-1 rounded-lg border border-slate-300 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
                  >
                    <Plus className="h-3.5 w-3.5" /> Register Shard
                  </button>
                )}
                {can('topology:manage') && shards.length > 0 && (
                  <button
                    type="button"
                    disabled={busy !== null}
                    onClick={() => void handlePublishCurrentShards()}
                    className="inline-flex items-center gap-1 rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-semibold text-white hover:bg-[#2d66db] disabled:opacity-50"
                  >
                    <GitBranch className="h-3.5 w-3.5" /> {busy === 'pub-topo' ? 'Publishing…' : 'Publish & Reload Gateway'}
                  </button>
                )}
              </div>
            }
          >
            {showAddShard && (
              <form onSubmit={handleAddShard} className="mb-4 grid gap-3 rounded-lg border border-slate-200 p-3 text-xs md:grid-cols-5 dark:border-slate-800">
                <input required placeholder="shard_id (e.g. shard-c)" value={newShardId} onChange={(e) => setNewShardId(e.target.value)} className="rounded border border-slate-300 px-2 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]" />
                <input placeholder="range start (empty=-inf)" value={newShardStart} onChange={(e) => setNewShardStart(e.target.value)} className="rounded border border-slate-300 px-2 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]" />
                <input placeholder="range end (empty=+inf)" value={newShardEnd} onChange={(e) => setNewShardEnd(e.target.value)} className="rounded border border-slate-300 px-2 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]" />
                <input required placeholder="tcp_addrs (csv host:port)" value={newShardTCP} onChange={(e) => setNewShardTCP(e.target.value)} className="rounded border border-slate-300 px-2 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]" />
                <div className="flex gap-2">
                  <input placeholder="http_addrs (csv url)" value={newShardHTTP} onChange={(e) => setNewShardHTTP(e.target.value)} className="w-full rounded border border-slate-300 px-2 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]" />
                  <button type="submit" disabled={busy === 'add-shard'} className="rounded bg-[#14B8A6] px-3 py-1.5 font-semibold text-slate-950">Save</button>
                </div>
              </form>
            )}

            {shards.length === 0 ? (
              <EmptyState title="No shards registered" description="Register shards or publish an initial multi-shard topology for this cluster." />
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead>
                    <tr className="border-b border-slate-200 text-slate-500 dark:border-slate-800 dark:text-slate-400">
                      <th className="py-2 pr-3">Shard</th>
                      <th className="py-2 pr-3">Key Range / Slice</th>
                      <th className="py-2 pr-3">State</th>
                      <th className="py-2 pr-3">Epoch / Ver</th>
                      <th className="py-2 pr-3">Placements vs Observed</th>
                      <th className="py-2 pr-3">Measured Keys</th>
                      <th className="py-2">Endpoints</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100 dark:divide-slate-800/80">
                    {shards.map((s) => {
                      const shPl = placements.filter((p) => p.shard_id === s.shard_id)
                      return (
                        <tr key={s.id}>
                          <td className="py-2.5 pr-3 font-mono font-semibold">{s.shard_id}</td>
                          <td className="py-2.5 pr-3 font-mono text-[11px]">
                            [{s.key_range_start || '-∞'}, {s.key_range_end || '+∞'})
                          </td>
                          <td className="py-2.5 pr-3">
                            <Badge tone={shardTone(s.state)}>{s.state}</Badge>
                          </td>
                          <td className="py-2.5 pr-3 font-mono text-[11px]">
                            ep {s.owner_epoch} · v{s.topology_version}
                          </td>
                          <td className="py-2.5 pr-3 text-[11px]">
                            {shPl.length > 0 ? `${shPl.length} placed` : 'Unplaced metadata'}
                            {s.leader_node_id ? ` · Raft Leader #${s.leader_node_id}` : ''}
                          </td>
                          <td className="py-2.5 pr-3 text-[11px]">
                            {s.observed_keys !== undefined ? `${s.observed_keys} keys` : 'Unknown'}
                          </td>
                          <td className="py-2.5 font-mono text-[11px] text-slate-500">
                            {s.tcp_addrs.join(', ')}
                          </td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            )}

            {clusterHealth && (
              <div className="mt-4 rounded-lg border border-slate-200 p-3 text-xs dark:border-slate-800">
                <div className="flex items-center justify-between font-semibold">
                  <span>Authoritative Data Plane Observation ({clusterHealth.health})</span>
                  {clusterHealth.stale && <Badge tone="warning">Telemetry Stale</Badge>}
                </div>
                <div className="mt-1 text-[11px] text-slate-500">
                  Live Raft voters: {clusterHealth.observed_membership?.voters?.length ?? 0} · Learners:{' '}
                  {clusterHealth.observed_membership?.learners?.length ?? 0} · Commit Index: {clusterHealth.commit_index ?? 'Unavailable'}
                </div>
              </div>
            )}
          </Card>

          {/* Placement Scheduler & Live Rebalancing Console */}
          <div className="grid gap-6 lg:grid-cols-2">
            <Card title="Capacity-Aware Placement Scheduler">
              <form onSubmit={handlePlan} className="space-y-3 text-xs">
                <div className="grid grid-cols-2 gap-3">
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Target Shard ID</span>
                    <input value={planShardId} onChange={(e) => setPlanShardId(e.target.value)} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Replication Factor</span>
                    <input type="number" min={1} max={7} value={planRF} onChange={(e) => setPlanRF(Number(e.target.value))} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                </div>
                <label className="flex items-center gap-2">
                  <input type="checkbox" checked={planDiv} onChange={(e) => setPlanDiv(e.target.checked)} />
                  Require failure-domain diversity across selected replicas
                </label>
                {can('shard:plan') && (
                  <button type="submit" disabled={busy === 'plan'} className="inline-flex items-center gap-1.5 rounded-lg bg-slate-900 px-3 py-1.5 text-xs font-semibold text-white dark:bg-slate-100 dark:text-slate-900">
                    <SlidersHorizontal className="h-3.5 w-3.5" /> Compute Deterministic Placement Plan
                  </button>
                )}
              </form>

              {planResult && (
                <div className="mt-4 space-y-2 rounded-lg border border-slate-200 p-3 text-[11px] dark:border-slate-800">
                  <div className="flex items-center justify-between font-semibold">
                    <span>Placement Plan for {planResult.shard_id}</span>
                    <Badge tone={planResult.feasible ? 'success' : 'error'}>
                      {planResult.feasible ? 'Feasible' : 'Infeasible'}
                    </Badge>
                  </div>
                  {planResult.rejection_reason && <div className="text-[#EF4444]">{planResult.rejection_reason}</div>}
                  <div className="max-h-40 space-y-1 overflow-y-auto">
                    {planResult.all_evaluations.map((ev) => (
                      <div key={ev.node_id} className="flex items-center justify-between gap-2 rounded bg-slate-50 px-2 py-1 dark:bg-[#0B1220]">
                        <span className="font-mono">
                          {ev.selected ? '✓ ' : '· '}
                          {ev.node_name} (raft #{ev.raft_node_id}, domain={ev.failure_domain})
                        </span>
                        <span className="truncate text-slate-500" title={ev.reason}>
                          {ev.telemetry_status} · {ev.reason}
                        </span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </Card>

            <Card title="Live Rebalancing &amp; Cutover Console">
              <form onSubmit={handleStartMigration} className="space-y-3 text-xs">
                <div className="grid grid-cols-3 gap-2">
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Source Shard</span>
                    <select value={rebSource} onChange={(e) => setRebSource(e.target.value)} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]">
                      <option value="">Select…</option>
                      {shards.map((s) => (
                        <option key={s.shard_id} value={s.shard_id}>{s.shard_id}</option>
                      ))}
                    </select>
                  </label>
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Target Shard</span>
                    <select value={rebTarget} onChange={(e) => setRebTarget(e.target.value)} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]">
                      <option value="">Select…</option>
                      {shards.map((s) => (
                        <option key={s.shard_id} value={s.shard_id}>{s.shard_id}</option>
                      ))}
                    </select>
                  </label>
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Strategy</span>
                    <select value={rebStrategy} onChange={(e) => setRebStrategy(e.target.value as 'hrw' | 'range')} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]">
                      <option value="hrw">hrw</option>
                      <option value="range">range</option>
                    </select>
                  </label>
                </div>
                {rebStrategy === 'range' && (
                  <div className="grid grid-cols-2 gap-2">
                    <input placeholder="Key range start [inclusive" value={rebStart} onChange={(e) => setRebStart(e.target.value)} className="rounded border border-slate-300 px-2 py-1 font-mono dark:border-slate-700 dark:bg-[#0B1220]" />
                    <input placeholder="Key range end exclusive)" value={rebEnd} onChange={(e) => setRebEnd(e.target.value)} className="rounded border border-slate-300 px-2 py-1 font-mono dark:border-slate-700 dark:bg-[#0B1220]" />
                  </div>
                )}
                <div className="flex flex-wrap gap-4">
                  <label className="inline-flex items-center gap-1.5">
                    <input type="checkbox" checked={rebCleanup} onChange={(e) => setRebCleanup(e.target.checked)} />
                    Purge obsolete source keys after verified cutover
                  </label>
                </div>
                <label className="flex items-start gap-2 rounded border border-amber-300 bg-amber-50 p-2 text-[11px] text-amber-900 dark:border-amber-500/40 dark:bg-amber-500/10 dark:text-amber-200">
                  <input type="checkbox" checked={rebConfirmed} onChange={(e) => setRebConfirmed(e.target.checked)} />
                  <span>
                    I confirm running a guarded live partition migration (snapshot export, WAL delta sync, 2PC check, SHA-256 verify, source Raft write-fence, and gateway cutover).
                  </span>
                </label>
                <div className="flex flex-wrap gap-2">
                  {can('shard:plan') && (
                    <button type="button" disabled={busy !== null || !rebSource || !rebTarget} onClick={() => void handleDryRun()} className="rounded border border-slate-300 px-3 py-1.5 font-medium hover:bg-slate-100 disabled:opacity-50 dark:border-slate-700">
                      Dry-Run Preview
                    </button>
                  )}
                  {can('shard:rebalance') && (
                    <button type="submit" disabled={busy !== null || !rebConfirmed || !rebSource || !rebTarget} className="inline-flex items-center gap-1.5 rounded bg-[#14B8A6] px-3 py-1.5 font-semibold text-slate-950 disabled:opacity-50">
                      <Play className="h-3.5 w-3.5" /> Execute Rebalance
                    </button>
                  )}
                </div>
              </form>

              {dryRunResult && (
                <div className="mt-4 rounded-lg border border-slate-200 p-3 text-[11px] dark:border-slate-800">
                  <div className="flex items-center justify-between font-semibold">
                    <span>Dry-Run: {dryRunResult.source_shard} → {dryRunResult.target_shard}</span>
                    <Badge tone={dryRunResult.feasible ? 'success' : 'error'}>
                      {dryRunResult.feasible ? 'Safe to Proceed' : 'Blocked'}
                    </Badge>
                  </div>
                  <div className="mt-1 text-slate-500">
                    Measured Keys: {dryRunResult.source_live_keys} · Shard Intents: {dryRunResult.source_pending_2pc} · Coordinator Pending 2PC: {dryRunResult.gateway_pending_2pc}
                  </div>
                  {dryRunResult.blocked_reason && <div className="mt-1 text-[#EF4444]">{dryRunResult.blocked_reason}</div>}
                </div>
              )}
            </Card>
          </div>

          {/* Active & Historical Migrations */}
          <Card title="Migration Operations &amp; Step Progress">
            {migrations.length === 0 ? (
              <EmptyState title="No shard migrations recorded" description="Use Dry-Run Preview or Execute Rebalance above to migrate partitions cleanly." />
            ) : (
              <div className="space-y-3 text-xs">
                {migrations.map((m) => (
                  <div key={m.id} className="rounded-lg border border-slate-200 p-3 dark:border-slate-800">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="font-mono font-semibold">{m.id}</span>
                        <span>
                          {m.source_shard_id} <ArrowRight className="inline h-3 w-3" /> {m.target_shard_id}
                        </span>
                        <Badge tone={shardTone(m.state)}>{m.state}</Badge>
                        <span className="font-mono text-[11px] text-slate-500">
                          step={m.current_step} ({m.progress_pct}%)
                        </span>
                      </div>
                      <div className="flex gap-1.5">
                        <button type="button" onClick={() => void handleInspectMig(m.id)} className="rounded border border-slate-300 px-2 py-1 text-[11px] dark:border-slate-700">
                          <Activity className="inline h-3 w-3 mr-1" /> Steps
                        </button>
                        {can('shard:rebalance') && (m.state === 'running' || m.state === 'planned') && !m.cutover_started && (
                          <button type="button" onClick={() => void handleMigAction(m.id, 'pause')} className="rounded border border-slate-300 px-2 py-1 text-[11px] dark:border-slate-700">
                            <Pause className="inline h-3 w-3 mr-1" /> Pause
                          </button>
                        )}
                        {can('shard:rebalance') && (m.state === 'paused' || m.state === 'blocked') && (
                          <button type="button" onClick={() => void handleMigAction(m.id, 'resume')} className="rounded border border-[#14B8A6]/40 px-2 py-1 text-[11px] text-[#0F766E] dark:text-[#2DD4BF]">
                            <Play className="inline h-3 w-3 mr-1" /> Resume
                          </button>
                        )}
                        {can('shard:rebalance') && !m.cutover_started && m.state !== 'completed' && m.state !== 'cancelled' && m.state !== 'failed' && (
                          <button type="button" onClick={() => void handleMigAction(m.id, 'cancel')} className="rounded border border-[#EF4444]/40 px-2 py-1 text-[11px] text-[#EF4444]">
                            <XCircle className="inline h-3 w-3 mr-1" /> Cancel
                          </button>
                        )}
                      </div>
                    </div>
                    {m.blocked_reason && <div className="mt-1 text-[11px] text-amber-500">{m.blocked_reason}</div>}
                    {m.failure_message && <div className="mt-1 text-[11px] text-[#EF4444]">{m.failure_code}: {m.failure_message}</div>}
                    {selectedMig?.id === m.id && selectedSteps.length > 0 && (
                      <div className="mt-2 grid gap-1 border-t border-slate-100 pt-2 text-[11px] dark:border-slate-800">
                        {selectedSteps.map((st) => (
                          <div key={st.id} className="flex justify-between font-mono">
                            <span>{st.step_name}: {st.status}</span>
                            <span className="text-slate-500">{st.detail}</span>
                          </div>
                        ))}
                      </div>
                    )}
                  </div>
                ))}
              </div>
            )}
          </Card>

          {(history.length > 0 || ownership.length > 0) && (
            <Card title="Topology Version &amp; Ownership Audit History">
              <div className="grid gap-4 md:grid-cols-2 text-[11px]">
                <div>
                  <div className="mb-1.5 font-semibold text-slate-600 dark:text-slate-300">Published Topology Versions</div>
                  {history.slice(0, 6).map((h) => (
                    <div key={h.id} className="flex justify-between border-b border-slate-100 py-1 font-mono dark:border-slate-800">
                      <span>v{h.version} ({h.strategy})</span>
                      <span className="text-slate-500">{h.digest.slice(0, 12)}…</span>
                    </div>
                  ))}
                </div>
                <div>
                  <div className="mb-1.5 font-semibold text-slate-600 dark:text-slate-300">Shard Ownership Events</div>
                  {ownership.slice(0, 6).map((o) => (
                    <div key={o.id} className="flex justify-between border-b border-slate-100 py-1 font-mono dark:border-slate-800">
                      <span>{o.shard_id}: {o.event_kind} (ep {o.owner_epoch})</span>
                      <span className="text-slate-500">v{o.topology_version}</span>
                    </div>
                  ))}
                </div>
              </div>
            </Card>
          )}
        </>
      )}
    </div>
  )
}
