import React, { useCallback, useEffect, useMemo, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { Plus, RefreshCw, Search, Server, ShieldAlert } from 'lucide-react'
import {
  archiveCluster,
  Cluster,
  ClusterHealthResponse,
  ClusterHealthState,
  getClusterHealth,
  listClusters,
  registerCluster,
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

export function ClustersPage() {
  const navigate = useNavigate()
  const { activeOrgId, activeOrg, activeProjectId, activeEnvId, projects, environments } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)

  const [clusters, setClusters] = useState<Cluster[]>([])
  const [total, setTotal] = useState(0)
  const [limit] = useState(20)
  const [offset, setOffset] = useState(0)
  const [healthByCluster, setHealthByCluster] = useState<Record<string, ClusterHealthResponse>>({})
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)

  const [search, setSearch] = useState('')
  const [healthFilter, setHealthFilter] = useState<string>('all')
  const [scopeFilter, setScopeFilter] = useState<'all' | 'project'>('all')

  // Register modal state
  const [showRegister, setShowRegister] = useState(false)
  const [regName, setRegName] = useState('')
  const [regSlug, setRegSlug] = useState('')
  const [regDesc, setRegDesc] = useState('')
  const [regProjId, setRegProjId] = useState('')
  const [regEnvId, setRegEnvId] = useState('')
  const [regRegion, setRegRegion] = useState('local')
  const [regGateway, setRegGateway] = useState('')
  const [regRF, setRegRF] = useState(3)
  const [regBusy, setRegBusy] = useState(false)
  const [regError, setRegError] = useState<string | null>(null)

  // Archive dialog state
  const [archiveTarget, setArchiveTarget] = useState<Cluster | null>(null)
  const [archiveBusy, setArchiveBusy] = useState(false)

  useEffect(() => {
    if (activeProjectId) setRegProjId(activeProjectId)
    if (activeEnvId) setRegEnvId(activeEnvId)
  }, [activeProjectId, activeEnvId])

  const loadClusters = useCallback(
    async (signal?: AbortSignal) => {
      if (!activeOrgId) {
        setClusters([])
        setTotal(0)
        setLoading(false)
        return
      }
      setLoading(true)
      setError(null)
      try {
        const page = await listClusters(
          activeOrgId,
          {
            project_id: scopeFilter === 'project' && activeProjectId ? activeProjectId : undefined,
            limit,
            offset,
          },
          signal,
        )
        if (signal?.aborted) return
        setClusters(page.items)
        setTotal(page.total)

        // Fetch cached health per cluster (read-only cache; never fabricates).
        const entries = await Promise.all(
          page.items.map(async (c) => {
            try {
              const h = await getClusterHealth(activeOrgId, c.id, signal)
              return [c.id, h] as const
            } catch {
              return null
            }
          }),
        )
        if (signal?.aborted) return
        const nextMap: Record<string, ClusterHealthResponse> = {}
        for (const e of entries) {
          if (e) nextMap[e[0]] = e[1]
        }
        setHealthByCluster(nextMap)
      } catch (err) {
        if (signal?.aborted) return
        setError(err instanceof Error ? err.message : 'Failed to load clusters')
      } finally {
        if (!signal?.aborted) setLoading(false)
      }
    },
    [activeOrgId, activeProjectId, scopeFilter, limit, offset],
  )

  useEffect(() => {
    const controller = new AbortController()
    void loadClusters(controller.signal)
    return () => controller.abort()
  }, [loadClusters])

  const projectNames = useMemo(() => new Map(projects.map((p) => [p.id, p.name])), [projects])
  const envNames = useMemo(() => new Map(environments.map((e) => [e.id, e.name])), [environments])

  const counts = useMemo(() => {
    let healthy = 0
    let degraded = 0
    let unavailable = 0
    let unknown = 0
    for (const c of clusters) {
      const h = healthByCluster[c.id]?.health ?? 'unknown'
      if (h === 'healthy') healthy++
      else if (h === 'degraded') degraded++
      else if (h === 'unavailable') unavailable++
      else unknown++
    }
    return { healthy, degraded, unavailable, unknown }
  }, [clusters, healthByCluster])

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase()
    return clusters.filter((c) => {
      if (q && !c.name.toLowerCase().includes(q) && !c.slug.toLowerCase().includes(q)) return false
      if (healthFilter !== 'all') {
        const h = healthByCluster[c.id]?.health ?? 'unknown'
        if (h !== healthFilter) return false
      }
      return true
    })
  }, [clusters, search, healthFilter, healthByCluster])

  const handleRegister = async (e: React.FormEvent) => {
    e.preventDefault()
    setRegError(null)
    if (!regProjId || !regEnvId) {
      setRegError('Select a project and environment before registering a cluster.')
      return
    }
    if (!regName.trim() || !/^[a-z0-9][a-z0-9-]{1,62}[a-z0-9]$/.test(regSlug.trim().toLowerCase())) {
      setRegError('Cluster name is required and slug must be 3–64 lowercase alphanumeric or hyphen characters.')
      return
    }
    setRegBusy(true)
    try {
      const created = await registerCluster(activeOrgId, {
        project_id: regProjId,
        environment_id: regEnvId,
        name: regName.trim(),
        slug: regSlug.trim().toLowerCase(),
        description: regDesc.trim(),
        region: regRegion.trim() || 'local',
        gateway_url: regGateway.trim() || undefined,
        replication_factor: regRF,
      })
      setShowRegister(false)
      setRegName('')
      setRegSlug('')
      setRegDesc('')
      setRegGateway('')
      setNotice(`Registered cluster metadata "${created.name}".`)
      navigate(`/clusters/${created.id}`)
    } catch (err) {
      setRegError(err instanceof Error ? err.message : 'Failed to register cluster')
    } finally {
      setRegBusy(false)
    }
  }

  const handleArchive = async () => {
    if (!archiveTarget) return
    setArchiveBusy(true)
    try {
      await archiveCluster(activeOrgId, archiveTarget.id)
      setNotice(`Cluster "${archiveTarget.name}" archived.`)
      setArchiveTarget(null)
      await loadClusters()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to archive cluster')
      setArchiveTarget(null)
    } finally {
      setArchiveBusy(false)
    }
  }

  if (!activeOrgId) {
    return (
      <Card title="Clusters">
        <EmptyState
          title="No active organization"
          description="Create or select an organization to manage registered clusters."
        />
        <div className="mt-3 flex justify-center">
          <Link to="/organizations" className="rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white">
            Go to Organizations
          </Link>
        </div>
      </Card>
    )
  }

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-900 dark:text-slate-100">Clusters</h1>
          <p className="mt-1 text-xs text-slate-500 dark:text-slate-400">
            Tenant-scoped cluster registry and live Data Plane health observations for{' '}
            <span className="font-medium text-slate-700 dark:text-slate-200">{activeOrg?.name ?? activeOrgId}</span>.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => void loadClusters()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50 dark:border-slate-700 dark:bg-[#101828] dark:text-slate-200 dark:hover:bg-slate-800"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            Refresh
          </button>
          {can('cluster:write') && (
            <button
              type="button"
              onClick={() => {
                setRegError(null)
                setShowRegister(true)
              }}
              className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db]"
            >
              <Plus className="h-3.5 w-3.5" />
              Register Cluster
            </button>
          )}
        </div>
      </div>

      {notice && (
        <div className="rounded-lg border border-emerald-200 bg-emerald-50 px-3 py-2 text-xs text-emerald-800 dark:border-emerald-800/60 dark:bg-[#16A34A]/15 dark:text-emerald-300">
          {notice}
        </div>
      )}
      {error && <ErrorBanner message={error} onRetry={() => void loadClusters()} />}

      <div className="grid grid-cols-2 gap-4 lg:grid-cols-4">
        <Card>
          <p className="text-xs text-slate-500 dark:text-slate-400">Total Registered</p>
          <p className="mt-1 text-2xl font-semibold text-slate-900 dark:text-slate-100">{total}</p>
        </Card>
        <Card>
          <p className="text-xs text-slate-500 dark:text-slate-400">Healthy</p>
          <p className="mt-1 text-2xl font-semibold text-[#16A34A]">{counts.healthy}</p>
        </Card>
        <Card>
          <p className="text-xs text-slate-500 dark:text-slate-400">Degraded</p>
          <p className="mt-1 text-2xl font-semibold text-[#F59E0B]">{counts.degraded}</p>
        </Card>
        <Card>
          <p className="text-xs text-slate-500 dark:text-slate-400">Unavailable / Unknown</p>
          <p className="mt-1 text-2xl font-semibold text-[#EF4444]">
            {counts.unavailable}{' '}
            <span className="text-sm font-normal text-slate-500 dark:text-slate-400">/ {counts.unknown} unknown</span>
          </p>
        </Card>
      </div>

      <Card>
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <div className="relative min-w-[220px] flex-1 max-w-sm">
            <Search className="pointer-events-none absolute left-2.5 top-2.5 h-3.5 w-3.5 text-slate-400" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Search by cluster name or slug..."
              className="w-full rounded-lg border border-slate-300 bg-white py-1.5 pl-8 pr-3 text-xs text-slate-900 dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
            />
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <select
              aria-label="Scope filter"
              value={scopeFilter}
              onChange={(e) => {
                setOffset(0)
                setScopeFilter(e.target.value as 'all' | 'project')
              }}
              className="rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
            >
              <option value="all">All projects in org</option>
              {activeProjectId && <option value="project">Active project only</option>}
            </select>
            <select
              aria-label="Health filter"
              value={healthFilter}
              onChange={(e) => setHealthFilter(e.target.value)}
              className="rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
            >
              <option value="all">All health states (page)</option>
              <option value="healthy">Healthy</option>
              <option value="degraded">Degraded</option>
              <option value="unavailable">Unavailable</option>
              <option value="unknown">Unknown</option>
            </select>
          </div>
        </div>

        {loading ? (
          <LoadingSkeleton rows={4} />
        ) : filtered.length === 0 ? (
          <div>
            <EmptyState
              title="No clusters found"
              description="Register an existing KVStore cluster to inspect live Raft health, metrics, and quorum readiness."
            />
            {can('cluster:write') && (
              <div className="mt-3 flex justify-center">
                <button
                  type="button"
                  onClick={() => setShowRegister(true)}
                  className="rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white"
                >
                  Register Cluster
                </button>
              </div>
            )}
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-[11px] uppercase tracking-wider text-slate-500 dark:border-slate-800 dark:text-slate-400">
                <tr>
                  <th className="py-2 pr-3">Cluster</th>
                  <th className="py-2 px-3">Project / Env</th>
                  <th className="py-2 px-3">Desired / Observed</th>
                  <th className="py-2 px-3">Health</th>
                  <th className="py-2 px-3">RF / Nodes</th>
                  <th className="py-2 px-3">Last Success</th>
                  <th className="py-2 pl-3 text-right">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 dark:divide-slate-800">
                {filtered.map((c) => {
                  const h = healthByCluster[c.id]
                  const state = h?.health ?? 'unknown'
                  return (
                    <tr key={c.id} className="hover:bg-slate-50 dark:hover:bg-slate-800/40">
                      <td className="py-2.5 pr-3">
                        <Link to={`/clusters/${c.id}`} className="font-medium text-[#3978F6] hover:underline">
                          {c.name}
                        </Link>
                        <div className="font-mono text-[11px] text-slate-500 dark:text-slate-400">
                          {c.slug} · {c.id}
                        </div>
                      </td>
                      <td className="py-2.5 px-3 text-slate-600 dark:text-slate-300">
                        <div>{projectNames.get(c.project_id) ?? c.project_id}</div>
                        <div className="text-[11px] text-slate-500">{envNames.get(c.environment_id) ?? c.environment_id}</div>
                      </td>
                      <td className="py-2.5 px-3">
                        <Badge tone="neutral">{c.desired_state}</Badge>{' '}
                        <span className="text-slate-400">/</span>{' '}
                        <Badge tone="neutral">{h?.health ?? c.observed_state}</Badge>
                      </td>
                      <td className="py-2.5 px-3">
                        <Badge tone={healthTone(state)}>
                          {state}
                          {h?.stale ? ' (stale)' : ''}
                        </Badge>
                      </td>
                      <td className="py-2.5 px-3 font-mono text-slate-700 dark:text-slate-300">
                        RF {c.replication_factor} · {h ? `${h.reachable_nodes}/${h.registered_nodes}` : '—'}
                      </td>
                      <td className="py-2.5 px-3 text-slate-500 dark:text-slate-400">
                        {h?.last_success_at ? new Date(h.last_success_at).toLocaleString() : 'Never'}
                      </td>
                      <td className="py-2.5 pl-3 text-right">
                        <div className="inline-flex items-center gap-2">
                          <Link
                            to={`/clusters/${c.id}`}
                            className="rounded border border-slate-300 px-2 py-1 text-[11px] font-medium text-slate-700 hover:bg-slate-100 dark:border-slate-700 dark:text-slate-200 dark:hover:bg-slate-800"
                          >
                            Inspect
                          </Link>
                          {can('cluster:archive') && (
                            <button
                              type="button"
                              onClick={() => setArchiveTarget(c)}
                              className="rounded border border-red-200 px-2 py-1 text-[11px] font-medium text-[#EF4444] hover:bg-red-50 dark:border-red-900/50 dark:hover:bg-[#EF4444]/10"
                            >
                              Archive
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

        {total > limit && (
          <div className="mt-4 flex items-center justify-between border-t border-slate-200 pt-3 text-xs dark:border-slate-800">
            <span className="text-slate-500">
              Showing {offset + 1}–{Math.min(offset + limit, total)} of {total}
            </span>
            <div className="flex gap-2">
              <button
                type="button"
                disabled={offset === 0}
                onClick={() => setOffset((o) => Math.max(0, o - limit))}
                className="rounded border border-slate-300 px-2.5 py-1 disabled:opacity-40 dark:border-slate-700"
              >
                Previous
              </button>
              <button
                type="button"
                disabled={offset + limit >= total}
                onClick={() => setOffset((o) => o + limit)}
                className="rounded border border-slate-300 px-2.5 py-1 disabled:opacity-40 dark:border-slate-700"
              >
                Next
              </button>
            </div>
          </div>
        )}
      </Card>

      {showRegister && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4" role="dialog" aria-modal="true">
          <form
            onSubmit={handleRegister}
            className="w-full max-w-lg rounded-xl border border-slate-200 bg-white p-5 shadow-xl dark:border-slate-700 dark:bg-[#101828]"
          >
            <div className="flex items-center gap-2">
              <Server className="h-4 w-4 text-[#3978F6]" />
              <h2 className="text-sm font-semibold text-slate-900 dark:text-slate-100">Register Cluster Metadata</h2>
            </div>
            <p className="mt-1 flex items-center gap-1.5 rounded-lg bg-slate-100 px-2.5 py-1.5 text-[11px] text-slate-600 dark:bg-slate-800/70 dark:text-slate-300">
              <ShieldAlert className="h-3.5 w-3.5 shrink-0 text-[#F59E0B]" />
              Registration records Control Plane metadata only; it does not provision or start Data Plane processes.
            </p>

            {regError && (
              <div className="mt-3 rounded-lg border border-red-200 bg-red-50 px-3 py-2 text-xs text-[#EF4444] dark:border-red-900/50 dark:bg-[#EF4444]/10">
                {regError}
              </div>
            )}

            <div className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-2">
              <div>
                <label className="block text-[11px] font-medium text-slate-600 dark:text-slate-300">Name *</label>
                <input
                  required
                  value={regName}
                  onChange={(e) => {
                    setRegName(e.target.value)
                    if (!regSlug) {
                      setRegSlug(e.target.value.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, ''))
                    }
                  }}
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
                />
              </div>
              <div>
                <label className="block text-[11px] font-medium text-slate-600 dark:text-slate-300">Slug *</label>
                <input
                  required
                  value={regSlug}
                  onChange={(e) => setRegSlug(e.target.value)}
                  placeholder="primary-local"
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 font-mono text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
                />
              </div>
              <div>
                <label className="block text-[11px] font-medium text-slate-600 dark:text-slate-300">Project *</label>
                <select
                  required
                  value={regProjId}
                  onChange={(e) => setRegProjId(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
                >
                  <option value="">Select project</option>
                  {projects.map((p) => (
                    <option key={p.id} value={p.id}>
                      {p.name}
                    </option>
                  ))}
                </select>
              </div>
              <div>
                <label className="block text-[11px] font-medium text-slate-600 dark:text-slate-300">Environment *</label>
                <select
                  required
                  value={regEnvId}
                  onChange={(e) => setRegEnvId(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
                >
                  <option value="">Select environment</option>
                  {environments.map((env) => (
                    <option key={env.id} value={env.id}>
                      {env.name} ({env.kind})
                    </option>
                  ))}
                </select>
              </div>
              <div>
                <label className="block text-[11px] font-medium text-slate-600 dark:text-slate-300">Region</label>
                <input
                  value={regRegion}
                  onChange={(e) => setRegRegion(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
                />
              </div>
              <div>
                <label className="block text-[11px] font-medium text-slate-600 dark:text-slate-300">Replication Factor</label>
                <input
                  type="number"
                  min={1}
                  max={15}
                  value={regRF}
                  onChange={(e) => setRegRF(Number(e.target.value))}
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
                />
              </div>
              <div className="sm:col-span-2">
                <label className="block text-[11px] font-medium text-slate-600 dark:text-slate-300">
                  Gateway URL (optional)
                </label>
                <input
                  value={regGateway}
                  onChange={(e) => setRegGateway(e.target.value)}
                  placeholder="http://127.0.0.1:8090"
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 font-mono text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
                />
              </div>
              <div className="sm:col-span-2">
                <label className="block text-[11px] font-medium text-slate-600 dark:text-slate-300">Description</label>
                <input
                  value={regDesc}
                  onChange={(e) => setRegDesc(e.target.value)}
                  className="mt-1 w-full rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-[#0B1220] dark:text-slate-100"
                />
              </div>
            </div>

            <div className="mt-5 flex justify-end gap-2">
              <button
                type="button"
                disabled={regBusy}
                onClick={() => setShowRegister(false)}
                className="rounded-lg border border-slate-300 px-3 py-1.5 text-xs font-medium text-slate-700 dark:border-slate-700 dark:text-slate-300"
              >
                Cancel
              </button>
              <button
                type="submit"
                disabled={regBusy}
                className="rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
              >
                {regBusy ? 'Registering...' : 'Register Cluster'}
              </button>
            </div>
          </form>
        </div>
      )}

      <ConfirmDialog
        open={!!archiveTarget}
        title="Archive cluster metadata?"
        message={`Archiving "${archiveTarget?.name ?? ''}" marks its Control Plane record archived without terminating any running Data Plane processes.`}
        confirmLabel="Archive Cluster"
        busy={archiveBusy}
        onConfirm={() => void handleArchive()}
        onCancel={() => setArchiveTarget(null)}
      />
    </div>
  )
}
