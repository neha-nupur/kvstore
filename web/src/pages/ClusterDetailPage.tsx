import React, { useCallback, useEffect, useMemo, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'
import {
  Activity,
  AlertTriangle,
  ArrowLeft,
  CheckCircle2,
  Edit3,
  ExternalLink,
  Plus,
  RefreshCw,
  RotateCcw,
  Server,
  ShieldCheck,
  XCircle,
} from 'lucide-react'
import {
  archiveCluster,
  cancelClusterOperation,
  Cluster,
  ClusterDriftReport,
  ClusterHealthResponse,
  ClusterHealthState,
  ClusterNode,
  ClusterOperation,
  DriftStatus,
  getCluster,
  getClusterDrift,
  getClusterHealth,
  getClusterNode,
  isCancellableOperationState,
  isTerminalOperationState,
  LifecycleOperation,
  listClusterNodes,
  listClusterOperations,
  NodeHealth,
  QuorumValidationResponse,
  reconcileClusterOperation,
  refreshClusterHealth,
  registerClusterNode,
  updateCluster,
  updateClusterNode,
  validateClusterQuorum,
} from '../api/clusters'
import { ConfirmDialog } from '../components/ConfirmDialog'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

function healthTone(state: ClusterHealthState): 'success' | 'warning' | 'error' | 'neutral' {
  switch (state) {
    case 'healthy':
      return 'success'
    case 'degraded':
      return 'warning'
    case 'unavailable':
      return 'error'
    default:
      return 'neutral'
  }
}

function fmtNum(v: number | undefined | null, suffix = ''): string {
  if (v === undefined || v === null) return 'Unavailable'
  return `${v}${suffix}`
}

function driftTone(status: DriftStatus): 'success' | 'warning' | 'error' | 'violet' | 'neutral' {
  switch (status) {
    case 'in_sync':
      return 'success'
    case 'drifted':
    case 'unreachable':
      return 'error'
    case 'transitioning':
      return 'violet'
    case 'stale_telemetry':
      return 'warning'
    default:
      return 'neutral'
  }
}

export function ClusterDetailPage() {
  const { clusterId = '' } = useParams()
  const navigate = useNavigate()
  const { activeOrgId, projects, environments } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)

  const [cluster, setCluster] = useState<Cluster | null>(null)
  const [health, setHealth] = useState<ClusterHealthResponse | null>(null)
  const [drift, setDrift] = useState<ClusterDriftReport | null>(null)
  const [operations, setOperations] = useState<ClusterOperation[]>([])
  const [nodes, setNodes] = useState<ClusterNode[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)
  const [opActionBusyId, setOpActionBusyId] = useState<string | null>(null)
  const [opActionError, setOpActionError] = useState<string | null>(null)

  const [refreshBusy, setRefreshBusy] = useState(false)
  const [refreshError, setRefreshError] = useState<string | null>(null)

  // Edit cluster metadata modal
  const [showEditCluster, setShowEditCluster] = useState(false)
  const [ecName, setEcName] = useState('')
  const [ecDesc, setEcDesc] = useState('')
  const [ecRegion, setEcRegion] = useState('')
  const [ecGateway, setEcGateway] = useState('')
  const [ecRF, setEcRF] = useState(3)
  const [ecDesired, setEcDesired] = useState('running')
  const [ecBusy, setEcBusy] = useState(false)
  const [ecError, setEcError] = useState<string | null>(null)

  // Register node modal
  const [showAddNode, setShowAddNode] = useState(false)
  const [rnRaftId, setRnRaftId] = useState(1)
  const [rnName, setRnName] = useState('')
  const [rnTCP, setRnTCP] = useState('')
  const [rnHTTP, setRnHTTP] = useState('')
  const [rnRole, setRnRole] = useState('voter')
  const [rnBusy, setRnBusy] = useState(false)
  const [rnError, setRnError] = useState<string | null>(null)

  // Node detail & edit
  const [selectedNode, setSelectedNode] = useState<ClusterNode | null>(null)
  const [editNodeTarget, setEditNodeTarget] = useState<ClusterNode | null>(null)
  const [enName, setEnName] = useState('')
  const [enTCP, setEnTCP] = useState('')
  const [enHTTP, setEnHTTP] = useState('')
  const [enRole, setEnRole] = useState('voter')
  const [enBusy, setEnBusy] = useState(false)
  const [enError, setEnError] = useState<string | null>(null)

  // Quorum validation
  const [qOp, setQOp] = useState<LifecycleOperation>('restart')
  const [qBusy, setQBusy] = useState(false)
  const [qResult, setQResult] = useState<QuorumValidationResponse | null>(null)
  const [qError, setQError] = useState<string | null>(null)

  // Archive confirm
  const [showArchive, setShowArchive] = useState(false)
  const [archiveBusy, setArchiveBusy] = useState(false)

  const loadAll = useCallback(
    async (signal?: AbortSignal, silent = false) => {
      if (!activeOrgId || !clusterId) return
      if (!silent) {
        setLoading(true)
      }
      setError(null)
      try {
        const [cl, nodesPage] = await Promise.all([
          getCluster(activeOrgId, clusterId, signal),
          listClusterNodes(activeOrgId, clusterId, 100, 0, signal),
        ])
        if (signal?.aborted) return
        setCluster(cl)
        setNodes(nodesPage.items)

        const [hRes, dRes, opRes] = await Promise.allSettled([
          getClusterHealth(activeOrgId, clusterId, signal),
          getClusterDrift(activeOrgId, clusterId, false, signal),
          listClusterOperations(activeOrgId, clusterId, { limit: 25 }, signal),
        ])
        if (signal?.aborted) return
        setHealth(hRes.status === 'fulfilled' ? hRes.value : null)
        setDrift(dRes.status === 'fulfilled' ? dRes.value : null)
        setOperations(opRes.status === 'fulfilled' ? opRes.value.items : [])
      } catch (err) {
        if (signal?.aborted) return
        setError(err instanceof Error ? err.message : 'Failed to load cluster details')
      } finally {
        if (!signal?.aborted && !silent) setLoading(false)
      }
    },
    [activeOrgId, clusterId],
  )

  useEffect(() => {
    const controller = new AbortController()
    void loadAll(controller.signal)
    return () => controller.abort()
  }, [loadAll])

  const hasActiveOps = useMemo(
    () => operations.some((op) => !isTerminalOperationState(op.state)),
    [operations],
  )

  useEffect(() => {
    if (!activeOrgId || !clusterId || !hasActiveOps) return
    let active = true
    const timer = window.setInterval(() => {
      if (!active) return
      void loadAll(undefined, true)
    }, 2500)
    return () => {
      active = false
      window.clearInterval(timer)
    }
  }, [activeOrgId, clusterId, hasActiveOps, loadAll])

  const projectName = useMemo(
    () => projects.find((p) => p.id === cluster?.project_id)?.name ?? cluster?.project_id ?? '—',
    [projects, cluster],
  )
  const envName = useMemo(
    () => environments.find((e) => e.id === cluster?.environment_id)?.name ?? cluster?.environment_id ?? '—',
    [environments, cluster],
  )

  const liveNodeByRaftID = useMemo(() => {
    const m = new Map<number, NodeHealth>()
    for (const nh of health?.nodes ?? []) {
      m.set(nh.raft_node_id, nh)
    }
    return m
  }, [health])

  const handleRefreshHealth = async () => {
    if (!activeOrgId || !clusterId || refreshBusy) return
    setRefreshBusy(true)
    setRefreshError(null)
    try {
      const h = await refreshClusterHealth(activeOrgId, clusterId)
      setHealth(h)
      try {
        const dr = await getClusterDrift(activeOrgId, clusterId, false)
        setDrift(dr)
      } catch {
        // leave previous drift state untouched if unavailable
      }
      setNotice(`Health observation refreshed (${h.health}).`)
    } catch (err) {
      setRefreshError(err instanceof Error ? err.message : 'Health refresh failed')
    } finally {
      setRefreshBusy(false)
    }
  }

  const handleReconcileOp = async (op: ClusterOperation) => {
    if (!activeOrgId || opActionBusyId) return
    setOpActionBusyId(op.id)
    setOpActionError(null)
    try {
      const updated = await reconcileClusterOperation(activeOrgId, op.cluster_id, op.id)
      setNotice(`Reconciled ${updated.id}: state is "${updated.state}".`)
      await loadAll(undefined, true)
    } catch (err) {
      setOpActionError(err instanceof Error ? err.message : 'Reconciliation failed')
    } finally {
      setOpActionBusyId(null)
    }
  }

  const handleCancelOp = async (op: ClusterOperation) => {
    if (!activeOrgId || opActionBusyId) return
    setOpActionBusyId(op.id)
    setOpActionError(null)
    try {
      const updated = await cancelClusterOperation(activeOrgId, op.cluster_id, op.id)
      setNotice(`Operation ${updated.id} transitioned to "${updated.state}".`)
      await loadAll(undefined, true)
    } catch (err) {
      setOpActionError(err instanceof Error ? err.message : 'Cancellation rejected')
    } finally {
      setOpActionBusyId(null)
    }
  }

  const openEditCluster = () => {
    if (!cluster) return
    setEcName(cluster.name)
    setEcDesc(cluster.description)
    setEcRegion(cluster.region)
    setEcGateway(cluster.gateway_url ?? '')
    setEcRF(cluster.replication_factor)
    setEcDesired(cluster.desired_state)
    setEcError(null)
    setShowEditCluster(true)
  }

  const handleSaveClusterMetadata = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!cluster) return
    setEcBusy(true)
    setEcError(null)
    try {
      const updated = await updateCluster(activeOrgId, cluster.id, {
        name: ecName.trim(),
        description: ecDesc.trim(),
        region: ecRegion.trim(),
        gateway_url: ecGateway.trim(),
        replication_factor: ecRF,
        desired_state: ecDesired,
      })
      setCluster(updated)
      setShowEditCluster(false)
      setNotice('Cluster metadata updated.')
    } catch (err) {
      setEcError(err instanceof Error ? err.message : 'Update failed')
    } finally {
      setEcBusy(false)
    }
  }

  const handleRegisterNode = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!cluster) return
    setRnBusy(true)
    setRnError(null)
    try {
      await registerClusterNode(activeOrgId, cluster.id, {
        raft_node_id: rnRaftId,
        name: rnName.trim(),
        tcp_addr: rnTCP.trim(),
        http_addr: rnHTTP.trim() || undefined,
        role: rnRole,
      })
      setShowAddNode(false)
      setRnName('')
      setRnTCP('')
      setRnHTTP('')
      setNotice('Node metadata registered.')
      await loadAll()
    } catch (err) {
      setRnError(err instanceof Error ? err.message : 'Failed to register node')
    } finally {
      setRnBusy(false)
    }
  }

  const handleInspectNode = async (nodeId: string) => {
    if (!cluster) return
    try {
      const full = await getClusterNode(activeOrgId, cluster.id, nodeId)
      setSelectedNode(full)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load node details')
    }
  }

  const openEditNode = (n: ClusterNode) => {
    setEditNodeTarget(n)
    setEnName(n.name)
    setEnTCP(n.tcp_addr)
    setEnHTTP(n.http_addr ?? '')
    setEnRole(n.role)
    setEnError(null)
  }

  const handleSaveNode = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!cluster || !editNodeTarget) return
    setEnBusy(true)
    setEnError(null)
    try {
      const upd = await updateClusterNode(activeOrgId, cluster.id, editNodeTarget.id, {
        name: enName.trim(),
        tcp_addr: enTCP.trim(),
        http_addr: enHTTP.trim(),
        role: enRole,
      })
      setEditNodeTarget(null)
      if (selectedNode?.id === upd.id) setSelectedNode(upd)
      setNotice(`Node "${upd.name}" metadata updated.`)
      await loadAll()
    } catch (err) {
      setEnError(err instanceof Error ? err.message : 'Failed to update node')
    } finally {
      setEnBusy(false)
    }
  }

  const handleValidateQuorum = async () => {
    if (!cluster || qBusy) return
    setQBusy(true)
    setQError(null)
    try {
      const res = await validateClusterQuorum(activeOrgId, cluster.id, qOp)
      setQResult(res)
    } catch (err) {
      setQError(err instanceof Error ? err.message : 'Quorum validation failed')
    } finally {
      setQBusy(false)
    }
  }

  const handleArchive = async () => {
    if (!cluster) return
    setArchiveBusy(true)
    try {
      await archiveCluster(activeOrgId, cluster.id)
      navigate('/clusters')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to archive cluster')
      setShowArchive(false)
    } finally {
      setArchiveBusy(false)
    }
  }

  if (loading) {
    return (
      <Card title="Cluster Overview">
        <LoadingSkeleton rows={6} />
      </Card>
    )
  }

  if (error || !cluster) {
    return (
      <div className="space-y-4">
        <Link to="/clusters" className="inline-flex items-center gap-1.5 text-xs text-[#3978F6] hover:underline">
          <ArrowLeft className="h-3.5 w-3.5" />
          Back to Clusters
        </Link>
        <ErrorBanner message={error ?? 'Cluster not found'} onRetry={() => void loadAll()} />
      </div>
    )
  }

  const hState: ClusterHealthState = health?.health ?? 'unknown'

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <Link to="/clusters" className="inline-flex items-center gap-1 text-xs text-[#3978F6] hover:underline">
            <ArrowLeft className="h-3.5 w-3.5" />
            Clusters
          </Link>
          <div className="mt-1 flex flex-wrap items-center gap-2.5">
            <h1 className="text-xl font-semibold tracking-tight text-slate-900 dark:text-slate-100">{cluster.name}</h1>
            <Badge tone={healthTone(hState)}>
              {hState}
              {health?.stale ? ' (stale)' : ''}
            </Badge>
            <Badge tone="neutral">Desired: {cluster.desired_state}</Badge>
            <Badge tone="neutral">RF {cluster.replication_factor}</Badge>
          </div>
          <p className="mt-1 font-mono text-[11px] text-slate-500 dark:text-slate-400">
            {cluster.id} · slug: {cluster.slug} · {projectName} / {envName} · region: {cluster.region}
          </p>
          {cluster.description && <p className="mt-1 text-xs text-slate-600 dark:text-slate-300">{cluster.description}</p>}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <Link
            to={`/shards?clusterId=${encodeURIComponent(cluster.id)}`}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50 dark:border-slate-700 dark:bg-[#101828] dark:text-slate-200 dark:hover:bg-slate-800"
          >
            <ExternalLink className="h-3.5 w-3.5" />
            Shards &amp; Topology
          </Link>
          <Link
            to={`/backups?clusterId=${encodeURIComponent(cluster.id)}`}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50 dark:border-slate-700 dark:bg-[#101828] dark:text-slate-200 dark:hover:bg-slate-800"
          >
            <ExternalLink className="h-3.5 w-3.5" />
            Backups &amp; DR
          </Link>
          {can('cluster:health:refresh') && (
            <button
              type="button"
              disabled={refreshBusy}
              onClick={() => void handleRefreshHealth()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${refreshBusy ? 'animate-spin' : ''}`} />
              {refreshBusy ? 'Refreshing...' : 'Refresh Health'}
            </button>
          )}
          {can('cluster:write') && !cluster.archived_at && (
            <button
              type="button"
              onClick={openEditCluster}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50 dark:border-slate-700 dark:bg-[#101828] dark:text-slate-200 dark:hover:bg-slate-800"
            >
              <Edit3 className="h-3.5 w-3.5" />
              Edit Metadata
            </button>
          )}
          {can('cluster:archive') && !cluster.archived_at && (
            <button
              type="button"
              onClick={() => setShowArchive(true)}
              className="rounded-lg border border-red-200 px-3 py-1.5 text-xs font-medium text-[#EF4444] hover:bg-red-50 dark:border-red-900/50 dark:hover:bg-[#EF4444]/10"
            >
              Archive
            </button>
          )}
        </div>
      </div>

      {notice && (
        <div className="rounded-lg border border-emerald-200 bg-emerald-50 px-3 py-2 text-xs text-emerald-800 dark:border-emerald-800/60 dark:bg-[#16A34A]/15 dark:text-emerald-300">
          {notice}
        </div>
      )}
      {refreshError && <ErrorBanner title="Health refresh failed" message={refreshError} />}

      {health?.stale && (
        <div className="rounded-lg border border-amber-300 bg-amber-50 px-3 py-2 text-xs text-amber-900 dark:border-amber-700/60 dark:bg-[#F59E0B]/15 dark:text-amber-300">
          Cached observation is stale (observed at {health.observed_at ? new Date(health.observed_at).toLocaleString() : 'unknown'}). Refresh health before relying on quorum decisions.
        </div>
      )}

      {/* Live Health & Snapshot Metrics */}
      <div className="grid grid-cols-1 gap-5 lg:grid-cols-2">
        <Card
          title="Live Health Overview"
          subtitle="Read-only observations from GET /api/v2/clusters/{id}/health"
        >
          <dl className="grid grid-cols-2 gap-3 text-xs">
            <div>
              <dt className="text-slate-500">Reachable / Registered Nodes</dt>
              <dd className="mt-0.5 font-mono font-medium text-slate-900 dark:text-slate-100">
                {health ? `${health.reachable_nodes} / ${health.registered_nodes}` : `0 / ${nodes.length}`}
              </dd>
            </div>
            <div>
              <dt className="text-slate-500">Healthy Voters / Required Quorum</dt>
              <dd className="mt-0.5 font-mono font-medium text-slate-900 dark:text-slate-100">
                {health ? `${health.healthy_voters} / ${health.quorum.required_quorum}` : 'Unavailable'}
              </dd>
            </div>
            <div>
              <dt className="text-slate-500">Observed Leader</dt>
              <dd className="mt-0.5 font-mono text-slate-900 dark:text-slate-100">
                {health?.leader_node_id ? `Node ${health.leader_node_id}` : 'Unavailable'}
              </dd>
            </div>
            <div>
              <dt className="text-slate-500">Current Raft Term</dt>
              <dd className="mt-0.5 font-mono text-slate-900 dark:text-slate-100">{fmtNum(health?.term)}</dd>
            </div>
            <div>
              <dt className="text-slate-500">Last Observation</dt>
              <dd className="mt-0.5 text-slate-700 dark:text-slate-300">
                {health?.observed_at ? new Date(health.observed_at).toLocaleString() : 'Never observed'}
              </dd>
            </div>
            <div>
              <dt className="text-slate-500">Last Successful Observation</dt>
              <dd className="mt-0.5 text-slate-700 dark:text-slate-300">
                {health?.last_success_at ? new Date(health.last_success_at).toLocaleString() : 'Never'}
              </dd>
            </div>
          </dl>

          {health?.gateway && (
            <div className="mt-4 rounded-lg border border-slate-200 p-3 text-xs dark:border-slate-800">
              <div className="flex items-center justify-between">
                <span className="font-medium text-slate-700 dark:text-slate-200">Gateway Health (separate from Raft)</span>
                <Badge tone={health.gateway.reachable ? 'success' : 'error'}>
                  {health.gateway.reachable ? 'reachable' : 'unreachable'}
                </Badge>
              </div>
              <div className="mt-1 text-[11px] text-slate-500">
                Shards: {fmtNum(health.gateway.shard_count)} · Cross-shard 2PC:{' '}
                {health.gateway.cross_shard_txn_enabled === undefined
                  ? 'Unavailable'
                  : health.gateway.cross_shard_txn_enabled
                    ? 'enabled'
                    : 'disabled'}
                {health.gateway.error ? ` · Error: ${health.gateway.error}` : ''}
              </div>
              {health.gateway.shards && health.gateway.shards.length > 0 && (
                <div className="mt-2 space-y-1 text-[11px] text-slate-600 dark:text-slate-300">
                  {health.gateway.shards.map((sh) => (
                    <div key={sh.id} className="font-mono">
                      <span className="font-semibold">{sh.id}:</span>{' '}
                      {sh.members && sh.members.length > 0
                        ? sh.members.join(', ')
                        : sh.error
                          ? `Unavailable (${sh.error})`
                          : 'No live shard members observed'}
                      {sh.stale ? ' [stale]' : ''}
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}

          {(health?.polling_error || (health?.reasons && health.reasons.length > 0)) && (
            <div className="mt-3 rounded-lg bg-slate-100 p-2.5 text-[11px] text-slate-700 dark:bg-slate-800/70 dark:text-slate-300">
              {health.polling_error && <p className="font-medium text-[#EF4444]">{health.polling_error}</p>}
              {health.reasons?.map((r, i) => (
                <p key={i}>• {r}</p>
              ))}
            </div>
          )}
        </Card>

        <Card
          title="Live Point-in-Time Snapshot Metrics"
          subtitle="Current snapshot values from Data Plane nodes (no fabricated history)"
        >
          <dl className="grid grid-cols-2 gap-3 text-xs sm:grid-cols-3">
            <div>
              <dt className="text-slate-500">Commit Index</dt>
              <dd className="mt-0.5 font-mono font-medium text-slate-900 dark:text-slate-100">
                {fmtNum(health?.commit_index)}
              </dd>
            </div>
            <div>
              <dt className="text-slate-500">Applied Index</dt>
              <dd className="mt-0.5 font-mono font-medium text-slate-900 dark:text-slate-100">
                {fmtNum(health?.applied_index)}
              </dd>
            </div>
            <div>
              <dt className="text-slate-500">Max Log Lag</dt>
              <dd className="mt-0.5 font-mono font-medium text-slate-900 dark:text-slate-100">
                {fmtNum(health?.max_log_lag)}
              </dd>
            </div>
            {(() => {
              const leader = health?.nodes.find((n) => n.reachable && n.role === 'leader') ?? health?.nodes.find((n) => n.reachable)
              return (
                <>
                  <div>
                    <dt className="text-slate-500">Latency EWMA</dt>
                    <dd className="mt-0.5 font-mono text-slate-900 dark:text-slate-100">
                      {leader?.latency_ewma_ms !== undefined ? `${leader.latency_ewma_ms.toFixed(2)} ms` : 'Unavailable'}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-slate-500">Error Rate</dt>
                    <dd className="mt-0.5 font-mono text-slate-900 dark:text-slate-100">
                      {leader?.error_rate !== undefined ? `${(leader.error_rate * 100).toFixed(2)}%` : 'Unavailable'}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-slate-500">Queue Depth</dt>
                    <dd className="mt-0.5 font-mono text-slate-900 dark:text-slate-100">{fmtNum(leader?.queue_depth)}</dd>
                  </div>
                  <div>
                    <dt className="text-slate-500">Key Count</dt>
                    <dd className="mt-0.5 font-mono text-slate-900 dark:text-slate-100">{fmtNum(leader?.key_count)}</dd>
                  </div>
                  <div>
                    <dt className="text-slate-500">Version Count</dt>
                    <dd className="mt-0.5 font-mono text-slate-900 dark:text-slate-100">{fmtNum(leader?.version_count)}</dd>
                  </div>
                  <div>
                    <dt className="text-slate-500">Ops Total</dt>
                    <dd className="mt-0.5 font-mono text-slate-900 dark:text-slate-100">{fmtNum(leader?.ops_total)}</dd>
                  </div>
                </>
              )
            })()}
          </dl>
        </Card>
      </div>

      {/* Authoritative Raft Membership & Drift Detection (Read-Only) */}
      <Card
        title="Metadata-vs-Raft Drift Detection (Read-Only)"
        subtitle="Compares registered Control Plane metadata against live Data Plane Raft membership without mutating either side."
        action={
          drift ? (
            <Badge tone={driftTone(drift.status)}>
              {drift.status}
              {drift.stale ? ' (stale)' : ''}
            </Badge>
          ) : undefined
        }
      >
        {!drift ? (
          <p className="text-xs text-slate-500">Drift observation unavailable. Refresh cluster health to inspect live Raft membership.</p>
        ) : (
          <div className="space-y-3 text-xs">
            <p className="text-slate-700 dark:text-slate-300">{drift.summary}</p>
            <div className="grid grid-cols-2 gap-2 font-mono text-[11px] text-slate-600 dark:text-slate-300 sm:grid-cols-4">
              <div>Configured RF: {drift.configured_rf}</div>
              <div>Registered Nodes: {drift.configured_nodes_count}</div>
              <div>Observed Voters: {drift.observed_membership?.voters?.length ?? 0}</div>
              <div>Observed Learners: {drift.observed_membership?.learners?.length ?? 0}</div>
            </div>
            {drift.discrepancies.length > 0 && (
              <div className="space-y-2">
                {drift.discrepancies.map((d, idx) => (
                  <div
                    key={`${d.code}-${d.raft_node_id ?? idx}`}
                    className="rounded-lg border border-amber-300 bg-amber-50 p-2.5 text-[11px] text-amber-900 dark:border-amber-700/60 dark:bg-[#F59E0B]/10 dark:text-amber-200"
                  >
                    <div className="flex items-center gap-2 font-semibold">
                      <AlertTriangle className="h-3.5 w-3.5 shrink-0" />
                      <span>[{d.severity.toUpperCase()}] {d.summary}</span>
                    </div>
                    <div className="mt-1 opacity-90">Guidance: {d.guidance}</div>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
      </Card>

      {/* Nodes Management */}
      <Card
        title="Nodes (Registered Metadata vs. Live Observations)"
        subtitle="Registered role/status metadata is kept strictly separate from authoritative live Raft observations."
        action={
          can('node:write') && !cluster.archived_at ? (
            <button
              type="button"
              onClick={() => {
                setRnRaftId(nodes.length + 1)
                setRnError(null)
                setShowAddNode(true)
              }}
              className="inline-flex items-center gap-1 rounded-lg bg-[#3978F6] px-2.5 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db]"
            >
              <Plus className="h-3.5 w-3.5" />
              Register Node
            </button>
          ) : undefined
        }
      >
        {nodes.length === 0 ? (
          <EmptyState
            title="No nodes registered"
            description="Register KVStore Raft nodes to enable live health polling and quorum validation."
          />
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-[11px] uppercase tracking-wider text-slate-500 dark:border-slate-800 dark:text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Raft ID / Node</th>
                  <th className="py-2 px-3">Endpoints</th>
                  <th className="py-2 px-3">Registered Role</th>
                  <th className="py-2 px-3">Live Reachability / Role</th>
                  <th className="py-2 px-3">Live Voter</th>
                  <th className="py-2 px-3">Term / Commit / Applied</th>
                  <th className="py-2 pl-3 text-right">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {nodes.map((n) => {
                  const live = liveNodeByRaftID.get(n.raft_node_id)
                  return (
                    <tr key={n.id} className="hover:bg-slate-50 dark:hover:bg-slate-800/40">
                      <td className="py-2.5 pr-3">
                        <div className="font-medium text-slate-900 dark:text-slate-100">
                          #{n.raft_node_id} · {n.name}
                        </div>
                        <div className="font-mono text-[11px] text-slate-500">{n.id}</div>
                      </td>
                      <td className="py-2.5 px-3 font-mono text-[11px] text-slate-600 dark:text-slate-300">
                        <div>TCP: {n.tcp_addr}</div>
                        <div>HTTP: {n.http_addr || '—'}</div>
                      </td>
                      <td className="py-2.5 px-3">
                        <Badge tone="neutral">{n.role} (metadata)</Badge>
                      </td>
                      <td className="py-2.5 px-3">
                        {live ? (
                          <div className="space-y-0.5">
                            <Badge tone={live.reachable ? 'success' : 'error'}>
                              {live.reachable ? `reachable · ${live.role}` : 'unreachable'}
                            </Badge>
                            {live.error && <div className="text-[11px] text-[#EF4444]">{live.error}</div>}
                          </div>
                        ) : (
                          <Badge tone="neutral">Not polled</Badge>
                        )}
                      </td>
                      <td className="py-2.5 px-3">
                        {live ? (
                          <Badge tone={live.is_voter ? 'info' : 'neutral'}>{live.is_voter ? 'Yes' : 'No'}</Badge>
                        ) : (
                          'Unknown'
                        )}
                      </td>
                      <td className="py-2.5 px-3 font-mono text-[11px] text-slate-700 dark:text-slate-300">
                        {live && live.reachable
                          ? `T${fmtNum(live.term)} · C${fmtNum(live.commit_index)} · A${fmtNum(live.applied_index)}`
                          : 'Unavailable'}
                      </td>
                      <td className="py-2.5 pl-3 text-right">
                        <div className="inline-flex gap-1.5">
                          <button
                            type="button"
                            onClick={() => void handleInspectNode(n.id)}
                            className="rounded border border-slate-300 px-2 py-1 text-[11px] dark:border-slate-700"
                          >
                            Details
                          </button>
                          {can('node:write') && !cluster.archived_at && (
                            <button
                              type="button"
                              onClick={() => openEditNode(n)}
                              className="rounded border border-slate-300 px-2 py-1 text-[11px] dark:border-slate-700"
                            >
                              Edit
                            </button>
                          )}
                        </div>
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        )}

        {selectedNode && (
          <div className="mt-4 rounded-lg border border-slate-200 bg-slate-50 p-3 text-xs dark:border-slate-800 dark:bg-[#0B1220]">
            <div className="flex items-center justify-between">
              <span className="font-semibold text-slate-900 dark:text-slate-100">
                Node Details: {selectedNode.name} ({selectedNode.id})
              </span>
              <button type="button" onClick={() => setSelectedNode(null)} className="text-[11px] text-slate-500 hover:underline">
                Close
              </button>
            </div>
            <div className="mt-2 grid grid-cols-2 gap-2 font-mono text-[11px] text-slate-600 dark:text-slate-300 sm:grid-cols-4">
              <div>Raft ID: {selectedNode.raft_node_id}</div>
              <div>Metadata Status: {selectedNode.status}</div>
              <div>TCP: {selectedNode.tcp_addr}</div>
              <div>HTTP: {selectedNode.http_addr || '—'}</div>
            </div>
          </div>
        )}
      </Card>

      {/* Cluster Membership Operations & History */}
      <Card
        title="Cluster Operations & Reconciliation History"
        subtitle="Durable, lease-locked Raft membership operations reconciled against live Data Plane state."
        action={
          <Link
            to={`/nodes?cluster_id=${encodeURIComponent(cluster.id)}`}
            className="inline-flex items-center gap-1 rounded-lg border border-slate-300 px-2.5 py-1 text-xs font-medium text-[#3978F6] hover:bg-slate-50 dark:border-slate-700 dark:hover:bg-slate-800"
          >
            Open Nodes &amp; Operations Console <ExternalLink className="h-3 w-3" />
          </Link>
        }
      >
        {opActionError && <ErrorBanner title="Operation action failed" message={opActionError} />}
        {operations.length === 0 ? (
          <EmptyState
            title="No membership operations recorded for this cluster"
            description="Submit add_learner, promote_learner, remove_member, transfer_leadership, or drain_member from the Nodes & Operations Console."
          />
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-[11px] uppercase tracking-wider text-slate-500 dark:border-slate-800 dark:text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Operation ID</th>
                  <th className="py-2 px-3">Type / Target</th>
                  <th className="py-2 px-3">State &amp; Reconciliation</th>
                  <th className="py-2 px-3">Attempt / Updated</th>
                  <th className="py-2 pl-3 text-right">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {operations.map((op) => (
                  <tr key={op.id}>
                    <td className="py-2 pr-3 font-mono text-[11px]">{op.id}</td>
                    <td className="py-2 px-3 font-mono text-[11px]">
                      {op.op_type} · Raft #{op.target_raft_node_id}
                    </td>
                    <td className="py-2 px-3">
                      <Badge tone={op.state === 'completed' ? 'success' : op.state === 'failed' || op.state === 'cancelled' ? 'error' : op.state === 'pending_reconciliation' ? 'warning' : 'info'}>
                        {op.state}
                      </Badge>
                      {(op.reconcile_reason || op.failure_message) && (
                        <div className="mt-0.5 text-[11px] text-slate-500">
                          {op.reconcile_reason || op.failure_message}
                        </div>
                      )}
                    </td>
                    <td className="py-2 px-3 font-mono text-[11px] text-slate-500">
                      Attempt {op.attempt} · {new Date(op.updated_at).toLocaleTimeString()}
                    </td>
                    <td className="py-2 pl-3 text-right">
                      <div className="inline-flex gap-1.5">
                        {can('cluster:operation:manage') && !isTerminalOperationState(op.state) && (
                          <button
                            type="button"
                            disabled={opActionBusyId === op.id}
                            onClick={() => void handleReconcileOp(op)}
                            className="inline-flex items-center gap-1 rounded border border-slate-300 px-2 py-1 text-[11px] dark:border-slate-700"
                          >
                            <RotateCcw className="h-3 w-3" /> Reconcile
                          </button>
                        )}
                        {can('cluster:operation:manage') && isCancellableOperationState(op.state) && (
                          <button
                            type="button"
                            disabled={opActionBusyId === op.id}
                            onClick={() => void handleCancelOp(op)}
                            className="inline-flex items-center gap-1 rounded border border-red-200 px-2 py-1 text-[11px] text-[#EF4444] dark:border-red-900/60"
                          >
                            <XCircle className="h-3 w-3" /> Cancel
                          </button>
                        )}
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>

      {/* Read-Only Quorum Validation */}
      <Card
        title="Quorum Safety Validation (Read-Only)"
        subtitle="Evaluates whether live Raft quorum preconditions are satisfied. Does not execute lifecycle operations or modify Raft membership."
      >
        <div className="flex flex-wrap items-center gap-3">
          <select
            aria-label="Lifecycle operation to validate"
            value={qOp}
            onChange={(e) => setQOp(e.target.value as LifecycleOperation)}
            className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
          >
            <option value="restart">restart</option>
            <option value="stop">stop</option>
            <option value="pause">pause</option>
            <option value="scale_down">scale_down</option>
            <option value="delete">delete</option>
          </select>
          {can('cluster:quorum:validate') && (
            <button
              type="button"
              disabled={qBusy}
              onClick={() => void handleValidateQuorum()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-[#8B5CF6] px-3 py-1.5 text-xs font-medium text-white hover:bg-violet-600 disabled:opacity-50"
            >
              <ShieldCheck className="h-3.5 w-3.5" />
              {qBusy ? 'Validating...' : 'Validate Quorum Preconditions'}
            </button>
          )}
        </div>

        {qError && <div className="mt-3 text-xs text-[#EF4444]">{qError}</div>}
        {qResult && (
          <div className="mt-4 rounded-lg border border-slate-200 p-3 text-xs dark:border-slate-800">
            <div className="flex flex-wrap items-center gap-2">
              {qResult.decision.allowed ? (
                <CheckCircle2 className="h-4 w-4 text-[#16A34A]" />
              ) : (
                <XCircle className="h-4 w-4 text-[#EF4444]" />
              )}
              <span className="font-semibold text-slate-900 dark:text-slate-100">
                Operation "{qResult.operation}": {qResult.decision.allowed ? 'Quorum Safe' : 'Rejected (Precondition Failed)'}
              </span>
              {qResult.stale && <Badge tone="warning">Stale observation</Badge>}
              {!qResult.observation_available && <Badge tone="neutral">No observation</Badge>}
            </div>
            <div className="mt-2 font-mono text-[11px] text-slate-600 dark:text-slate-300">
              Healthy Voters: {qResult.decision.healthy_voters} / {qResult.decision.total_voters} · Required Quorum:{' '}
              {qResult.decision.required_quorum}
              {qResult.decision.leader_node_id ? ` · Leader: Node ${qResult.decision.leader_node_id}` : ''}
            </div>
            {qResult.decision.reasons && qResult.decision.reasons.length > 0 && (
              <ul className="mt-2 list-disc pl-4 text-[11px] text-[#EF4444]">
                {qResult.decision.reasons.map((r, i) => (
                  <li key={i}>{r}</li>
                ))}
              </ul>
            )}
          </div>
        )}
      </Card>

      {/* Edit Cluster Metadata Modal */}
      {showEditCluster && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4" role="dialog" aria-modal="true">
          <form
            onSubmit={handleSaveClusterMetadata}
            className="w-full max-w-md rounded-xl border border-slate-200 bg-white p-5 shadow-xl dark:border-slate-700 dark:bg-[#101828]"
          >
            <h2 className="text-sm font-semibold text-slate-900 dark:text-slate-100">Edit Cluster Metadata</h2>
            {ecError && <p className="mt-2 text-xs text-[#EF4444]">{ecError}</p>}
            <div className="mt-3 space-y-3 text-xs">
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Name</label>
                <input
                  required
                  value={ecName}
                  onChange={(e) => setEcName(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Description</label>
                <input
                  value={ecDesc}
                  onChange={(e) => setEcDesc(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block font-medium text-slate-600 dark:text-slate-300">Region</label>
                  <input
                    value={ecRegion}
                    onChange={(e) => setEcRegion(e.target.value)}
                    className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                  />
                </div>
                <div>
                  <label className="block font-medium text-slate-600 dark:text-slate-300">Replication Factor</label>
                  <input
                    type="number"
                    min={1}
                    max={15}
                    value={ecRF}
                    onChange={(e) => setEcRF(Number(e.target.value))}
                    className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                  />
                </div>
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Desired State</label>
                <select
                  value={ecDesired}
                  onChange={(e) => setEcDesired(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                >
                  <option value="running">running</option>
                  <option value="paused">paused</option>
                  <option value="stopped">stopped</option>
                </select>
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Gateway URL</label>
                <input
                  value={ecGateway}
                  onChange={(e) => setEcGateway(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
            </div>
            <div className="mt-5 flex justify-end gap-2">
              <button type="button" onClick={() => setShowEditCluster(false)} className="rounded-lg border px-3 py-1.5 text-xs dark:border-slate-700">
                Cancel
              </button>
              <button type="submit" disabled={ecBusy} className="rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white">
                {ecBusy ? 'Saving...' : 'Save Changes'}
              </button>
            </div>
          </form>
        </div>
      )}

      {/* Register Node Modal */}
      {showAddNode && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4" role="dialog" aria-modal="true">
          <form
            onSubmit={handleRegisterNode}
            className="w-full max-w-md rounded-xl border border-slate-200 bg-white p-5 shadow-xl dark:border-slate-700 dark:bg-[#101828]"
          >
            <div className="flex items-center gap-2">
              <Activity className="h-4 w-4 text-[#3978F6]" />
              <h2 className="text-sm font-semibold text-slate-900 dark:text-slate-100">Register Node Metadata</h2>
            </div>
            <p className="mt-1 text-[11px] text-slate-500">
              Records node endpoints in Control Plane metadata; does not provision or join a Raft process.
            </p>
            {rnError && <p className="mt-2 text-xs text-[#EF4444]">{rnError}</p>}
            <div className="mt-3 space-y-3 text-xs">
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block font-medium text-slate-600 dark:text-slate-300">Raft Node ID *</label>
                  <input
                    type="number"
                    min={1}
                    required
                    value={rnRaftId}
                    onChange={(e) => setRnRaftId(Number(e.target.value))}
                    className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                  />
                </div>
                <div>
                  <label className="block font-medium text-slate-600 dark:text-slate-300">Role</label>
                  <select
                    value={rnRole}
                    onChange={(e) => setRnRole(e.target.value)}
                    className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                  >
                    <option value="voter">voter</option>
                    <option value="learner">learner</option>
                  </select>
                </div>
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Node Name *</label>
                <input
                  required
                  value={rnName}
                  onChange={(e) => setRnName(e.target.value)}
                  placeholder="node-1"
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Raft TCP Address *</label>
                <input
                  required
                  value={rnTCP}
                  onChange={(e) => setRnTCP(e.target.value)}
                  placeholder="127.0.0.1:9001"
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">HTTP Address (optional)</label>
                <input
                  value={rnHTTP}
                  onChange={(e) => setRnHTTP(e.target.value)}
                  placeholder="http://127.0.0.1:8081"
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
            </div>
            <div className="mt-5 flex justify-end gap-2">
              <button type="button" onClick={() => setShowAddNode(false)} className="rounded-lg border px-3 py-1.5 text-xs dark:border-slate-700">
                Cancel
              </button>
              <button type="submit" disabled={rnBusy} className="rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white">
                {rnBusy ? 'Registering...' : 'Register Node'}
              </button>
            </div>
          </form>
        </div>
      )}

      {/* Edit Node Modal */}
      {editNodeTarget && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4" role="dialog" aria-modal="true">
          <form
            onSubmit={handleSaveNode}
            className="w-full max-w-md rounded-xl border border-slate-200 bg-white p-5 shadow-xl dark:border-slate-700 dark:bg-[#101828]"
          >
            <div className="flex items-center gap-2">
              <Server className="h-4 w-4 text-[#3978F6]" />
              <h2 className="text-sm font-semibold text-slate-900 dark:text-slate-100">Edit Node Metadata</h2>
            </div>
            {enError && <p className="mt-2 text-xs text-[#EF4444]">{enError}</p>}
            <div className="mt-3 space-y-3 text-xs">
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Name</label>
                <input
                  required
                  value={enName}
                  onChange={(e) => setEnName(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">TCP Address</label>
                <input
                  required
                  value={enTCP}
                  onChange={(e) => setEnTCP(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">HTTP Address</label>
                <input
                  value={enHTTP}
                  onChange={(e) => setEnHTTP(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Metadata Role</label>
                <select
                  value={enRole}
                  onChange={(e) => setEnRole(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                >
                  <option value="voter">voter</option>
                  <option value="learner">learner</option>
                </select>
              </div>
            </div>
            <div className="mt-5 flex justify-end gap-2">
              <button type="button" onClick={() => setEditNodeTarget(null)} className="rounded-lg border px-3 py-1.5 text-xs dark:border-slate-700">
                Cancel
              </button>
              <button type="submit" disabled={enBusy} className="rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white">
                {enBusy ? 'Saving...' : 'Save Node'}
              </button>
            </div>
          </form>
        </div>
      )}

      <ConfirmDialog
        open={showArchive}
        title="Archive cluster metadata?"
        message={`Archiving "${cluster.name}" marks its Control Plane record archived without stopping Data Plane processes.`}
        confirmLabel="Archive Cluster"
        busy={archiveBusy}
        onConfirm={() => void handleArchive()}
        onCancel={() => setShowArchive(false)}
      />
    </div>
  )
}
