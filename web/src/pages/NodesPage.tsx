import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import {
  Activity,
  AlertTriangle,
  Cpu,
  Play,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  XCircle,
} from 'lucide-react'
import {
  cancelClusterOperation,
  Cluster,
  ClusterOperation,
  ClusterOpType,
  isCancellableOperationState,
  isTerminalOperationState,
  listClusters,
  listOrgNodes,
  listOrgOperations,
  NodeConsoleItem,
  OperationState,
  reconcileClusterOperation,
  refreshClusterHealth,
  submitClusterOperation,
} from '../api/clusters'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

function opStateTone(state: OperationState): 'success' | 'warning' | 'error' | 'info' | 'violet' | 'neutral' {
  switch (state) {
    case 'completed':
      return 'success'
    case 'failed':
    case 'cancelled':
      return 'error'
    case 'pending_reconciliation':
      return 'warning'
    case 'waiting_for_catchup':
    case 'transferring_leadership':
    case 'applying_membership_change':
      return 'violet'
    case 'running':
    case 'verifying':
      return 'info'
    default:
      return 'neutral'
  }
}

function makeIdempotencyKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return `ui-${crypto.randomUUID()}`
  }
  return `ui-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`
}

export function NodesPage() {
  const { activeOrgId } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)
  const [searchParams, setSearchParams] = useSearchParams()
  const initialClusterFilter = searchParams.get('cluster_id') ?? ''

  const [clusters, setClusters] = useState<Cluster[]>([])
  const [nodes, setNodes] = useState<NodeConsoleItem[]>([])
  const [operations, setOperations] = useState<ClusterOperation[]>([])
  const [clusterFilter, setClusterFilter] = useState(initialClusterFilter)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)

  const [selectedNode, setSelectedNode] = useState<NodeConsoleItem | null>(null)
  const [selectedOp, setSelectedOp] = useState<ClusterOperation | null>(null)
  const [refreshingHealth, setRefreshingHealth] = useState(false)

  // Membership operation form state
  const [opClusterId, setOpClusterId] = useState(initialClusterFilter)
  const [opType, setOpType] = useState<ClusterOpType>('add_learner')
  const [opTargetRaftId, setOpTargetRaftId] = useState<number>(4)
  const [opTargetAddr, setOpTargetAddr] = useState('')
  const [opTransferTo, setOpTransferTo] = useState<string>('')
  const [opIdemKey, setOpIdemKey] = useState(() => makeIdempotencyKey())
  const [opBusy, setOpBusy] = useState(false)
  const [opError, setOpError] = useState<string | null>(null)
  const submitGuardRef = useRef(false)

  const [actionBusyId, setActionBusyId] = useState<string | null>(null)
  const [actionError, setActionError] = useState<string | null>(null)

  const loadConsole = useCallback(
    async (signal?: AbortSignal, silent = false) => {
      if (!activeOrgId) {
        setClusters([])
        setNodes([])
        setOperations([])
        setLoading(false)
        return
      }
      if (!silent) {
        setLoading(true)
      }
      setError(null)
      try {
        const [clPage, nodePage, opPage] = await Promise.all([
          listClusters(activeOrgId, { limit: 100 }, signal),
          listOrgNodes(
            activeOrgId,
            { cluster_id: clusterFilter || undefined, limit: 100 },
            signal,
          ),
          listOrgOperations(
            activeOrgId,
            { cluster_id: clusterFilter || undefined, limit: 50 },
            signal,
          ),
        ])
        if (signal?.aborted) return
        setClusters(clPage.items)
        setNodes(nodePage.items)
        setOperations(opPage.items)

        if (!opClusterId && clPage.items.length > 0) {
          setOpClusterId(clusterFilter || clPage.items[0].id)
        }
        if (selectedOp) {
          const freshOp = opPage.items.find((o) => o.id === selectedOp.id)
          if (freshOp) setSelectedOp(freshOp)
        }
        if (selectedNode) {
          const freshNode = nodePage.items.find((n) => n.node.id === selectedNode.node.id)
          if (freshNode) setSelectedNode(freshNode)
        }
      } catch (err) {
        if (signal?.aborted) return
        setError(err instanceof Error ? err.message : 'Failed to load nodes and operations console')
      } finally {
        if (!signal?.aborted && !silent) setLoading(false)
      }
    },
    [activeOrgId, clusterFilter, opClusterId, selectedNode, selectedOp],
  )

  useEffect(() => {
    const controller = new AbortController()
    void loadConsole(controller.signal)
    return () => controller.abort()
  }, [loadConsole])

  const hasActiveOps = useMemo(
    () => operations.some((op) => !isTerminalOperationState(op.state)),
    [operations],
  )

  // Bounded polling while non-terminal operations exist (avoids unbounded loops).
  useEffect(() => {
    if (!activeOrgId || !hasActiveOps) return
    let active = true
    const timer = window.setInterval(() => {
      if (!active) return
      void loadConsole(undefined, true)
    }, 2500)
    return () => {
      active = false
      window.clearInterval(timer)
    }
  }, [activeOrgId, hasActiveOps, loadConsole])

  const handleFilterChange = (val: string) => {
    setClusterFilter(val)
    if (val) {
      setSearchParams({ cluster_id: val })
      setOpClusterId(val)
    } else {
      setSearchParams({})
    }
  }

  const handleRefreshObservations = async () => {
    if (!activeOrgId || refreshingHealth) return
    setRefreshingHealth(true)
    setError(null)
    try {
      const targetIds = clusterFilter
        ? [clusterFilter]
        : clusters.map((c) => c.id)
      await Promise.all(
        targetIds.map((cid) => refreshClusterHealth(activeOrgId, cid).catch(() => null)),
      )
      await loadConsole(undefined, true)
      setNotice('Live Data Plane node observations refreshed.')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to refresh cluster observations')
    } finally {
      setRefreshingHealth(false)
    }
  }

  const handleSubmitOp = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !opClusterId || opBusy || submitGuardRef.current) return
    submitGuardRef.current = true
    setOpBusy(true)
    setOpError(null)
    setNotice(null)
    try {
      const submitted = await submitClusterOperation(activeOrgId, opClusterId, {
        op_type: opType,
        target_raft_node_id: Number(opTargetRaftId),
        target_addr: opType === 'add_learner' ? opTargetAddr.trim() || undefined : undefined,
        transfer_to: opTransferTo.trim() ? Number(opTransferTo.trim()) : undefined,
        idempotency_key: opIdemKey,
      })
      setSelectedOp(submitted)
      setOpIdemKey(makeIdempotencyKey())
      setNotice(
        `Operation ${submitted.id} (${submitted.op_type}) recorded in state "${submitted.state}". Awaiting authoritative Raft verification.`,
      )
      await loadConsole(undefined, true)
    } catch (err) {
      setOpError(err instanceof Error ? err.message : 'Failed to submit membership operation')
    } finally {
      submitGuardRef.current = false
      setOpBusy(false)
    }
  }

  const handleReconcile = async (op: ClusterOperation) => {
    if (!activeOrgId || actionBusyId) return
    setActionBusyId(op.id)
    setActionError(null)
    try {
      const updated = await reconcileClusterOperation(activeOrgId, op.cluster_id, op.id)
      setSelectedOp(updated)
      setNotice(`Operation ${updated.id} reconciled: current state "${updated.state}".`)
      await loadConsole(undefined, true)
    } catch (err) {
      setActionError(err instanceof Error ? err.message : 'Reconciliation request failed')
    } finally {
      setActionBusyId(null)
    }
  }

  const handleCancel = async (op: ClusterOperation) => {
    if (!activeOrgId || actionBusyId) return
    setActionBusyId(op.id)
    setActionError(null)
    try {
      const updated = await cancelClusterOperation(activeOrgId, op.cluster_id, op.id)
      setSelectedOp(updated)
      setNotice(`Operation ${updated.id} transitioned to "${updated.state}".`)
      await loadConsole(undefined, true)
    } catch (err) {
      setActionError(err instanceof Error ? err.message : 'Cancellation rejected by backend')
    } finally {
      setActionBusyId(null)
    }
  }

  if (!activeOrgId) {
    return (
      <EmptyState
        title="No organization selected"
        description="Select an organization from the top bar to inspect Data Plane nodes and cluster operations."
      />
    )
  }

  const clusterNameById = new Map(clusters.map((c) => [c.id, c.name]))
  const canDrain = can('node:drain')
  const canScale = can('cluster:scale')
  const canManageOps = can('cluster:operation:manage')

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-900 dark:text-slate-100">
            Nodes &amp; Cluster Operations Console
          </h1>
          <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
            Registered metadata stays strictly separate from live Raft observations and durable reconciled operation records.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <select
            aria-label="Filter by cluster"
            value={clusterFilter}
            onChange={(e) => handleFilterChange(e.target.value)}
            className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-[#101828]"
          >
            <option value="">All Authorized Clusters</option>
            {clusters.map((c) => (
              <option key={c.id} value={c.id}>
                {c.name} ({c.slug})
              </option>
            ))}
          </select>

          {can('cluster:health:refresh') && (
            <button
              type="button"
              disabled={refreshingHealth}
              onClick={() => void handleRefreshObservations()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
            >
              <RefreshCw className={`h-3.5 w-3.5 ${refreshingHealth ? 'animate-spin' : ''}`} />
              {refreshingHealth ? 'Polling...' : 'Refresh Live Observations'}
            </button>
          )}
        </div>
      </div>

      {notice && (
        <div className="rounded-lg border border-emerald-200 bg-emerald-50 px-3 py-2 text-xs text-emerald-800 dark:border-emerald-800/60 dark:bg-[#16A34A]/15 dark:text-emerald-300">
          {notice}
        </div>
      )}
      {error && <ErrorBanner message={error} onRetry={() => void loadConsole()} />}

      {/* Nodes Table */}
      <Card
        title="Data Plane Nodes Inventory"
        subtitle="Displays registered nodes alongside latest Data Plane Raft membership, replication progress, and observation freshness."
      >
        {loading ? (
          <LoadingSkeleton rows={4} />
        ) : nodes.length === 0 ? (
          <EmptyState
            title="No registered nodes found"
            description="Register nodes on a cluster detail page to inspect live Raft roles and execute membership operations."
          />
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-[11px] uppercase tracking-wider text-slate-500 dark:border-slate-800 dark:text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Node &amp; Cluster</th>
                  <th className="py-2 px-3">Endpoints</th>
                  <th className="py-2 px-3">Observed Raft State</th>
                  <th className="py-2 px-3">Replication &amp; Lag</th>
                  <th className="py-2 px-3">Health / Freshness</th>
                  <th className="py-2 pl-3 text-right">Inspect</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {nodes.map((item) => (
                  <tr key={item.node.id} className="hover:bg-slate-50 dark:hover:bg-slate-800/40">
                    <td className="py-2.5 pr-3">
                      <div className="flex items-center gap-1.5 font-medium text-slate-900 dark:text-slate-100">
                        <Cpu className="h-3.5 w-3.5 text-[#3978F6]" />
                        <span>
                          #{item.node.raft_node_id} · {item.node.name}
                        </span>
                      </div>
                      <div className="mt-0.5 text-[11px] text-slate-500">
                        Cluster:{' '}
                        <Link to={`/clusters/${item.cluster_id}`} className="text-[#3978F6] hover:underline">
                          {item.cluster_name}
                        </Link>{' '}
                        · Meta role: <span className="font-mono">{item.node.role}</span>
                      </div>
                    </td>
                    <td className="py-2.5 px-3 font-mono text-[11px] text-slate-600 dark:text-slate-300">
                      <div>TCP: {item.node.tcp_addr}</div>
                      <div>HTTP: {item.node.http_addr || '—'}</div>
                    </td>
                    <td className="py-2.5 px-3">
                      {!item.observation_available ? (
                        <Badge tone="neutral">No Data Plane observation</Badge>
                      ) : !item.reachable ? (
                        <div className="space-y-0.5">
                          <Badge tone="error">Unreachable</Badge>
                          {item.error && <div className="text-[11px] text-[#EF4444]">{item.error}</div>}
                        </div>
                      ) : (
                        <div className="flex flex-wrap items-center gap-1.5">
                          <Badge tone={item.observed_role === 'leader' ? 'success' : 'info'}>
                            {item.observed_role || 'unknown'}
                          </Badge>
                          <Badge tone={item.is_voter ? 'info' : 'violet'}>
                            {item.observed_member_role || (item.is_voter ? 'voter' : 'learner')}
                          </Badge>
                          {item.leader ? (
                            <span className="font-mono text-[11px] text-slate-500">
                              Leader #{item.leader} · T{item.term ?? 0}
                            </span>
                          ) : null}
                        </div>
                      )}
                    </td>
                    <td className="py-2.5 px-3 font-mono text-[11px] text-slate-700 dark:text-slate-300">
                      {item.observation_available && item.reachable ? (
                        <div className="space-y-0.5">
                          <div>
                            Commit {item.commit_index ?? '—'} · Applied {item.applied_index ?? '—'}
                          </div>
                          <div>
                            LogLag: {item.log_lag ?? '—'}
                            {item.match_index !== undefined
                              ? ` · Match ${item.match_index} / Next ${item.next_index} / PeerLag ${item.peer_lag ?? 0}`
                              : ''}
                          </div>
                        </div>
                      ) : (
                        <span className="text-slate-500">Unavailable</span>
                      )}
                    </td>
                    <td className="py-2.5 px-3 text-[11px]">
                      {!item.observation_available ? (
                        <span className="text-slate-500">Never polled</span>
                      ) : (
                        <div className="space-y-0.5">
                          <div className="flex items-center gap-1.5">
                            <Badge tone={item.stale ? 'warning' : item.reachable ? 'success' : 'error'}>
                              {item.stale ? 'Stale' : item.reachable ? 'Live' : 'Down'}
                            </Badge>
                          </div>
                          <div className="text-slate-500">
                            {item.observed_at ? new Date(item.observed_at).toLocaleTimeString() : '—'}
                          </div>
                        </div>
                      )}
                    </td>
                    <td className="py-2.5 pl-3 text-right">
                      <button
                        type="button"
                        onClick={() => setSelectedNode(item)}
                        className="rounded border border-slate-300 px-2 py-1 text-[11px] hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
                      >
                        Inspect
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {selectedNode && (
          <div className="mt-4 rounded-lg border border-slate-200 bg-slate-50 p-4 text-xs dark:border-slate-800 dark:bg-[#0B1220]">
            <div className="flex items-center justify-between">
              <div className="font-semibold text-slate-900 dark:text-slate-100">
                Node #{selectedNode.node.raft_node_id} ({selectedNode.node.name}) — {selectedNode.cluster_name}
              </div>
              <button type="button" onClick={() => setSelectedNode(null)} className="text-[11px] text-slate-500 hover:underline">
                Close
              </button>
            </div>
            <div className="mt-2 grid grid-cols-2 gap-2 font-mono text-[11px] text-slate-600 dark:text-slate-300 sm:grid-cols-4">
              <div>ID: {selectedNode.node.id}</div>
              <div>Metadata Status: {selectedNode.node.status}</div>
              <div>Metadata Role: {selectedNode.node.role}</div>
              <div>Observed Role: {selectedNode.observation_available ? selectedNode.observed_role || 'unknown' : 'Unavailable'}</div>
            </div>
            {selectedNode.replication_progress && selectedNode.replication_progress.length > 0 && (
              <div className="mt-3">
                <div className="mb-1 text-[11px] font-semibold text-slate-600 dark:text-slate-300">
                  Leader Replication Progress (Authoritative Raft View)
                </div>
                <div className="overflow-x-auto">
                  <table className="w-full text-left font-mono text-[11px]">
                    <thead className="border-b border-slate-200 text-slate-500 dark:border-slate-800">
                      <tr>
                        <th className="py-1 pr-3">Node</th>
                        <th className="py-1 px-2">Role</th>
                        <th className="py-1 px-2">Match Index</th>
                        <th className="py-1 px-2">Next Index</th>
                        <th className="py-1 pl-2">Lag</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-200 dark:divide-slate-800">
                      {selectedNode.replication_progress.map((rp) => (
                        <tr key={rp.node_id}>
                          <td className="py-1 pr-3">#{rp.node_id} ({rp.addr})</td>
                          <td className="py-1 px-2">{rp.role}</td>
                          <td className="py-1 px-2">{rp.match_index}</td>
                          <td className="py-1 px-2">{rp.next_index}</td>
                          <td className="py-1 pl-2">{rp.lag}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </div>
        )}
      </Card>

      {/* Durable Membership Operation Submission + History */}
      <div className="grid grid-cols-1 gap-5 lg:grid-cols-3">
        <Card
          title="Submit Durable Membership Operation"
          subtitle="Creates an idempotent, lease-locked operation reconciled against authoritative Raft state."
        >
          {!canScale ? (
            <EmptyState
              title="Read-Only Access"
              description="Your role does not hold cluster:scale permission to initiate Raft membership changes."
            />
          ) : clusters.length === 0 ? (
            <EmptyState title="No clusters available" description="Register a cluster first." />
          ) : (
            <form onSubmit={handleSubmitOp} className="space-y-3 text-xs">
              {opError && <ErrorBanner title="Operation rejected" message={opError} />}
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Target Cluster</label>
                <select
                  value={opClusterId}
                  onChange={(e) => setOpClusterId(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                >
                  {clusters.map((c) => (
                    <option key={c.id} value={c.id}>
                      {c.name}
                    </option>
                  ))}
                </select>
              </div>
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Operation Type</label>
                <select
                  value={opType}
                  onChange={(e) => setOpType(e.target.value as ClusterOpType)}
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                >
                  <option value="add_learner">add_learner</option>
                  <option value="promote_learner">promote_learner</option>
                  <option value="remove_member">remove_member</option>
                  <option value="transfer_leadership">transfer_leadership</option>
                  {canDrain && <option value="drain_member">drain_member</option>}
                </select>
              </div>
              <div className="grid grid-cols-2 gap-2">
                <div>
                  <label className="block font-medium text-slate-600 dark:text-slate-300">Target Raft Node ID</label>
                  <input
                    type="number"
                    min={1}
                    required
                    value={opTargetRaftId}
                    onChange={(e) => setOpTargetRaftId(Number(e.target.value))}
                    className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                  />
                </div>
                {opType === 'drain_member' && (
                  <div>
                    <label className="block font-medium text-slate-600 dark:text-slate-300">Transfer To (optional)</label>
                    <input
                      type="number"
                      min={1}
                      value={opTransferTo}
                      onChange={(e) => setOpTransferTo(e.target.value)}
                      placeholder="auto"
                      className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                    />
                  </div>
                )}
              </div>
              {opType === 'add_learner' && (
                <div>
                  <label className="block font-medium text-slate-600 dark:text-slate-300">Learner TCP Address</label>
                  <input
                    required
                    value={opTargetAddr}
                    onChange={(e) => setOpTargetAddr(e.target.value)}
                    placeholder="127.0.0.1:9004"
                    className="mt-1 w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                  />
                </div>
              )}
              <div>
                <label className="block font-medium text-slate-600 dark:text-slate-300">Idempotency Key</label>
                <div className="mt-1 flex gap-1.5">
                  <input
                    required
                    value={opIdemKey}
                    onChange={(e) => setOpIdemKey(e.target.value)}
                    className="w-full rounded-lg border border-slate-300 px-2.5 py-1.5 font-mono text-[11px] dark:border-slate-700 dark:bg-[#0B1220]"
                  />
                  <button
                    type="button"
                    onClick={() => setOpIdemKey(makeIdempotencyKey())}
                    className="rounded-lg border border-slate-300 px-2 py-1 text-[11px] dark:border-slate-700"
                    title="Regenerate idempotency key"
                  >
                    New
                  </button>
                </div>
              </div>
              <button
                type="submit"
                disabled={opBusy}
                className="inline-flex w-full items-center justify-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-2 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
              >
                <Play className="h-3.5 w-3.5" />
                {opBusy ? 'Submitting...' : 'Submit Operation'}
              </button>
            </form>
          )}
        </Card>

        <Card
          className="lg:col-span-2"
          title="Cluster Operations &amp; Reconciliation Queue"
          subtitle="Tracks lifecycle state, worker lease attempts, reconciliation status, and safe cancellation boundaries."
          action={
            hasActiveOps ? (
              <Badge tone="info">
                <Activity className="h-3 w-3 animate-pulse" /> Polling active ops (2.5s)
              </Badge>
            ) : undefined
          }
        >
          {actionError && <ErrorBanner title="Operation action failed" message={actionError} />}
          {operations.length === 0 ? (
            <EmptyState
              title="No cluster operations recorded"
              description="Membership operations submitted via the console or API appear here with full audit and reconciliation state."
            />
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead className="border-b border-slate-200 text-[11px] uppercase tracking-wider text-slate-500 dark:border-slate-800 dark:text-slate-400">
                  <tr>
                    <th className="py-2 pr-3">Operation / Cluster</th>
                    <th className="py-2 px-3">Type &amp; Target</th>
                    <th className="py-2 px-3">Lifecycle State</th>
                    <th className="py-2 px-3">Attempt / Term</th>
                    <th className="py-2 pl-3 text-right">Actions</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                  {operations.map((op) => (
                    <tr key={op.id} className="hover:bg-slate-50 dark:hover:bg-slate-800/40">
                      <td className="py-2.5 pr-3">
                        <button
                          type="button"
                          onClick={() => setSelectedOp(op)}
                          className="font-mono font-medium text-[#3978F6] hover:underline"
                        >
                          {op.id}
                        </button>
                        <div className="text-[11px] text-slate-500">
                          {clusterNameById.get(op.cluster_id) ?? op.cluster_id} ·{' '}
                          {new Date(op.created_at).toLocaleString()}
                        </div>
                      </td>
                      <td className="py-2.5 px-3 font-mono text-[11px]">
                        <div>{op.op_type}</div>
                        <div className="text-slate-500">Raft #{op.target_raft_node_id}</div>
                      </td>
                      <td className="py-2.5 px-3">
                        <Badge tone={opStateTone(op.state)}>{op.state}</Badge>
                        {op.reconcile_reason && (
                          <div className="mt-1 max-w-xs text-[11px] text-amber-600 dark:text-amber-400">
                            {op.reconcile_reason}
                          </div>
                        )}
                        {op.failure_message && (
                          <div className="mt-1 max-w-xs text-[11px] text-[#EF4444]">
                            {op.failure_code ? `[${op.failure_code}] ` : ''}
                            {op.failure_message}
                          </div>
                        )}
                      </td>
                      <td className="py-2.5 px-3 font-mono text-[11px] text-slate-600 dark:text-slate-300">
                        <div>Attempt {op.attempt}</div>
                        <div>Term {op.raft_term || '—'}</div>
                      </td>
                      <td className="py-2.5 pl-3 text-right">
                        <div className="inline-flex gap-1.5">
                          {canManageOps && !isTerminalOperationState(op.state) && (
                            <button
                              type="button"
                              disabled={actionBusyId === op.id}
                              onClick={() => void handleReconcile(op)}
                              className="inline-flex items-center gap-1 rounded border border-slate-300 px-2 py-1 text-[11px] hover:bg-slate-100 disabled:opacity-50 dark:border-slate-700 dark:hover:bg-slate-800"
                            >
                              <RotateCcw className="h-3 w-3" /> Reconcile
                            </button>
                          )}
                          {canManageOps && isCancellableOperationState(op.state) && (
                            <button
                              type="button"
                              disabled={actionBusyId === op.id}
                              onClick={() => void handleCancel(op)}
                              className="inline-flex items-center gap-1 rounded border border-red-200 px-2 py-1 text-[11px] text-[#EF4444] hover:bg-red-50 disabled:opacity-50 dark:border-red-900/60"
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

          {selectedOp && (
            <div className="mt-4 rounded-lg border border-slate-200 bg-slate-50 p-4 text-xs dark:border-slate-800 dark:bg-[#0B1220]">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-2 font-semibold">
                  <span>Operation Detail: {selectedOp.id}</span>
                  <Badge tone={opStateTone(selectedOp.state)}>{selectedOp.state}</Badge>
                </div>
                <button type="button" onClick={() => setSelectedOp(null)} className="text-[11px] text-slate-500 hover:underline">
                  Close
                </button>
              </div>
              <dl className="mt-2 grid grid-cols-2 gap-2 font-mono text-[11px] text-slate-600 dark:text-slate-300 sm:grid-cols-3">
                <div>Actor: {selectedOp.initiated_by_user_id || selectedOp.initiated_by_key_id || 'system'}</div>
                <div>Idempotency Key: {selectedOp.idempotency_key}</div>
                <div>Attempt / Fence: {selectedOp.attempt} / {selectedOp.fence_token}</div>
                <div>Deadline: {new Date(selectedOp.deadline_at).toLocaleString()}</div>
                <div>Reconciled At: {selectedOp.reconciled_at ? new Date(selectedOp.reconciled_at).toLocaleString() : '—'}</div>
                <div>Updated: {new Date(selectedOp.updated_at).toLocaleString()}</div>
              </dl>
              {selectedOp.reconcile_reason && (
                <div className="mt-2 flex items-start gap-2 rounded border border-amber-300 bg-amber-50 p-2 text-[11px] text-amber-900 dark:border-amber-700/60 dark:bg-[#F59E0B]/15 dark:text-amber-300">
                  <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                  <span>{selectedOp.reconcile_reason}</span>
                </div>
              )}
              {selectedOp.failure_message && (
                <div className="mt-2 flex items-start gap-2 rounded border border-red-200 bg-red-50 p-2 text-[11px] text-red-800 dark:border-red-900/50 dark:bg-[#EF4444]/10 dark:text-red-300">
                  <ShieldAlert className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                  <span>{selectedOp.failure_code ? `[${selectedOp.failure_code}] ` : ''}{selectedOp.failure_message}</span>
                </div>
              )}
              <div className="mt-2 grid gap-2 sm:grid-cols-2">
                <div>
                  <div className="text-[10px] uppercase tracking-wider text-slate-500">Observed Raft Config</div>
                  <pre className="mt-1 overflow-x-auto rounded bg-slate-100 p-2 font-mono text-[10px] dark:bg-slate-900">
                    {selectedOp.observed_config_json || '{}'}
                  </pre>
                </div>
                <div>
                  <div className="text-[10px] uppercase tracking-wider text-slate-500">Result Metadata</div>
                  <pre className="mt-1 overflow-x-auto rounded bg-slate-100 p-2 font-mono text-[10px] dark:bg-slate-900">
                    {selectedOp.result_json || '{}'}
                  </pre>
                </div>
              </div>
            </div>
          )}
        </Card>
      </div>
    </div>
  )
}
