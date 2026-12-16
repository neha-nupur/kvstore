import { FormEvent, useCallback, useEffect, useMemo, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import {
  Activity,
  AlertTriangle,
  Clock,
  Cpu,
  Database,
  KeyRound,
  RefreshCw,
  ShieldAlert,
} from 'lucide-react'
import { Cluster, listClusters } from '../api/clusters'
import {
  getClusterTelemetryOverview,
  getTelemetryIngestionStatus,
  getTelemetryRetention,
  issueTelemetryCredential,
  listTelemetryMetrics,
  queryTelemetry,
  TelemetryIngestionState,
  TelemetryOverviewResponse,
  TelemetryRetentionPolicy,
  TelemetrySeriesRecord,
  TelemetryQueryResponse,
  updateTelemetryRetention,
} from '../api/telemetry'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

const RANGE_OPTIONS = [
  { label: '15m', ms: 15 * 60_000 },
  { label: '1h', ms: 60 * 60_000 },
  { label: '6h', ms: 6 * 60 * 60_000 },
  { label: '24h', ms: 24 * 60 * 60_000 },
  { label: '7d', ms: 7 * 24 * 60 * 60_000 },
]

const SERIES_COLORS = ['#8b5cf6', '#10b981', '#0ea5e9', '#f59e0b', '#ec4899', '#14b8a6']

function TelemetryChart({ data }: { data: TelemetryQueryResponse | null }) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null)
  const chart = useMemo(() => {
    if (!data || !data.series.length) return null
    const allPts = data.series.flatMap((s) => s.points)
    if (allPts.length === 0) return null
    const minTs = data.start_ms
    const maxTs = Math.max(data.end_ms, minTs + 1)
    let minVal = Math.min(...allPts.map((p) => p.value))
    let maxVal = Math.max(...allPts.map((p) => p.value))
    if (minVal === maxVal) {
      minVal = Math.min(0, minVal - 1)
      maxVal = maxVal + 1
    }
    const pad = (maxVal - minVal) * 0.1
    const lo = minVal - pad
    const hi = maxVal + pad
    const w = 760
    const h = 230
    const px = 48
    const py = 16
    const plotW = w - px - 16
    const plotH = h - py - 28

    const toX = (ts: number) => px + ((ts - minTs) / (maxTs - minTs)) * plotW
    const toY = (v: number) => py + plotH - ((v - lo) / (hi - lo)) * plotH

    const paths = data.series.map((s, idx) => {
      const sorted = [...s.points].sort((a, b) => a.ts_ms - b.ts_ms)
      const d = sorted
        .map((pt, i) => `${i === 0 ? 'M' : 'L'} ${toX(pt.ts_ms).toFixed(1)} ${toY(pt.value).toFixed(1)}`)
        .join(' ')
      return {
        key: s.series_id,
        label: s.sender_id + (s.shard_id ? ` (${s.shard_id})` : ''),
        color: SERIES_COLORS[idx % SERIES_COLORS.length],
        pts: sorted,
        d,
      }
    })
    return { w, h, px, py, plotW, plotH, lo, hi, minTs, maxTs, toX, toY, paths }
  }, [data])

  if (!chart) {
    return (
      <div className="flex h-56 items-center justify-center rounded-xl border border-dashed border-border-default text-sm text-text-secondary">
        No telemetry samples recorded in this window for the selected filter.
      </div>
    )
  }

  const primary = chart.paths[0]
  const hovered = hoverIdx !== null && primary.pts[hoverIdx] ? primary.pts[hoverIdx] : null

  return (
    <div className="space-y-2">
      <div className="overflow-x-auto">
        <svg viewBox={`0 0 ${chart.w} ${chart.h}`} className="h-60 w-full select-none">
          {[0, 0.25, 0.5, 0.75, 1].map((t) => {
            const y = chart.py + chart.plotH * (1 - t)
            const val = chart.lo + (chart.hi - chart.lo) * t
            return (
              <g key={t}>
                <line x1={chart.px} x2={chart.w - 16} y1={y} y2={y} stroke="currentColor" strokeOpacity={0.1} />
                <text x={chart.px - 6} y={y + 4} textAnchor="end" className="fill-text-secondary text-[10px]">
                  {val >= 1000 ? val.toFixed(0) : val.toFixed(2)}
                </text>
              </g>
            )
          })}
          {chart.paths.map((line) => (
            <g key={line.key}>
              <path d={line.d} fill="none" stroke={line.color} strokeWidth={2} strokeLinejoin="round" />
              {line.pts.map((pt, i) => (
                <circle
                  key={`${line.key}-${pt.ts_ms}-${i}`}
                  cx={chart.toX(pt.ts_ms)}
                  cy={chart.toY(pt.value)}
                  r={hoverIdx === i ? 4 : 2.3}
                  fill={line.color}
                  className="cursor-pointer"
                  onMouseEnter={() => setHoverIdx(i)}
                  onMouseLeave={() => setHoverIdx(null)}
                />
              ))}
            </g>
          ))}
          <text x={chart.px} y={chart.h - 6} className="fill-text-secondary text-[10px]">
            {new Date(chart.minTs).toLocaleTimeString()}
          </text>
          <text x={chart.w - 16} y={chart.h - 6} textAnchor="end" className="fill-text-secondary text-[10px]">
            {new Date(chart.maxTs).toLocaleTimeString()}
          </text>
        </svg>
      </div>
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-text-secondary">
        <div className="flex flex-wrap items-center gap-3">
          {chart.paths.map((p) => (
            <span key={p.key} className="inline-flex items-center gap-1.5">
              <span className="h-2.5 w-2.5 rounded-full" style={{ backgroundColor: p.color }} />
              <span className="font-mono">{p.label}</span>
            </span>
          ))}
        </div>
        {hovered && (
          <span className="rounded bg-surface-subtle px-2 py-0.5 font-mono text-text-primary">
            {new Date(hovered.ts_ms).toLocaleTimeString()} · val={hovered.value.toFixed(3)}
            {hovered.rate_per_sec ? ` · rate=${hovered.rate_per_sec.toFixed(2)}/s` : ''}
          </span>
        )}
      </div>
    </div>
  )
}

export function MonitoringPage() {
  const { activeOrgId } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)
  const [searchParams, setSearchParams] = useSearchParams()

  const [clusters, setClusters] = useState<Cluster[]>([])
  const [clusterId, setClusterId] = useState(searchParams.get('clusterId') ?? '')
  const [rangeMs, setRangeMs] = useState<number>(60 * 60_000)
  const [resolution, setResolution] = useState<string>('auto')
  const [metricName, setMetricName] = useState<string>('kv_raft_commit_apply_lag')
  const [senderFilter, setSenderFilter] = useState<string>('')
  const [shardFilter, setShardFilter] = useState<string>('')
  const [comparePrev, setComparePrev] = useState<boolean>(true)
  const [autoRefresh, setAutoRefresh] = useState<boolean>(false)

  const [overview, setOverview] = useState<TelemetryOverviewResponse | null>(null)
  const [seriesCatalog, setSeriesCatalog] = useState<TelemetrySeriesRecord[]>([])
  const [ingestionStates, setIngestionStates] = useState<TelemetryIngestionState[]>([])
  const [queryResult, setQueryResult] = useState<TelemetryQueryResponse | null>(null)
  const [retention, setRetention] = useState<TelemetryRetentionPolicy | null>(null)

  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [infoMsg, setInfoMsg] = useState<string | null>(null)

  // Retention form
  const [retRawHrs, setRetRawHrs] = useState(24)
  const [ret1mDays, setRet1mDays] = useState(7)
  const [ret1hDays, setRet1hDays] = useState(30)
  const [retAlertDays, setRetAlertDays] = useState(90)

  // Scoped credential issuance
  const [credSender, setCredSender] = useState('node-1')
  const [issuedToken, setIssuedToken] = useState<string | null>(null)

  const loadClustersAndMeta = useCallback(async () => {
    if (!activeOrgId) return
    try {
      const res = await listClusters(activeOrgId)
      const list = res.items ?? []
      setClusters(list)
      if (!clusterId && list.length > 0) {
        setClusterId(list[0].id)
      }
    } catch (e) {
      setError((e as Error).message)
    }
  }, [activeOrgId, clusterId])

  useEffect(() => {
    void loadClustersAndMeta()
  }, [loadClustersAndMeta])

  const refreshData = useCallback(async () => {
    if (!activeOrgId || !clusterId) return
    setLoading(true)
    setError(null)
    try {
      const now = Date.now()
      const [ov, cat, ing, q, ret] = await Promise.all([
        getClusterTelemetryOverview(activeOrgId, clusterId),
        listTelemetryMetrics(activeOrgId, clusterId),
        getTelemetryIngestionStatus(activeOrgId, clusterId),
        queryTelemetry(activeOrgId, {
          cluster_id: clusterId,
          metric: metricName,
          sender_id: senderFilter || undefined,
          shard_id: shardFilter || undefined,
          resolution,
          from: now - rangeMs,
          to: now,
          compare_previous: comparePrev,
        }),
        getTelemetryRetention(activeOrgId).catch(() => null),
      ])
      setOverview(ov)
      const catItems = cat.items ?? []
      setSeriesCatalog(catItems)
      if (catItems.length > 0 && !catItems.some((s) => s.metric_name === metricName)) {
        setMetricName(catItems[0].metric_name)
      }
      setIngestionStates(ing.items ?? [])
      setQueryResult(q)
      if (ret) {
        setRetention(ret)
        setRetRawHrs(ret.raw_retention_hours)
        setRet1mDays(ret.agg_1m_retention_days)
        setRet1hDays(ret.agg_1h_retention_days)
        setRetAlertDays(ret.alert_history_retention_days)
      }
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, clusterId, metricName, senderFilter, shardFilter, resolution, rangeMs, comparePrev])

  useEffect(() => {
    void refreshData()
  }, [refreshData])

  useEffect(() => {
    if (!autoRefresh) return
    const timer = window.setInterval(() => {
      void refreshData()
    }, 15_000)
    return () => window.clearInterval(timer)
  }, [autoRefresh, refreshData])

  const distinctMetrics = useMemo(() => {
    const set = new Set<string>(['kv_raft_commit_apply_lag', 'kv_raft_replication_lag_max', 'process_goroutines'])
    for (const s of seriesCatalog) set.add(s.metric_name)
    return Array.from(set).sort()
  }, [seriesCatalog])

  const distinctSenders = useMemo(() => {
    const set = new Set<string>()
    for (const s of seriesCatalog) if (s.sender_id) set.add(s.sender_id)
    for (const i of ingestionStates) if (i.sender_id) set.add(i.sender_id)
    return Array.from(set).sort()
  }, [seriesCatalog, ingestionStates])

  const distinctShards = useMemo(() => {
    const set = new Set<string>()
    for (const s of seriesCatalog) if (s.shard_id) set.add(s.shard_id)
    return Array.from(set).sort()
  }, [seriesCatalog])

  const onSaveRetention = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId) return
    try {
      const saved = await updateTelemetryRetention(activeOrgId, {
        raw_retention_hours: retRawHrs,
        agg_1m_retention_days: ret1mDays,
        agg_1h_retention_days: ret1hDays,
        alert_history_retention_days: retAlertDays,
      })
      setRetention(saved)
      setInfoMsg('Retention policy saved and audited.')
    } catch (err) {
      setError((err as Error).message)
    }
  }

  const onMintTelemetryCred = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !clusterId) return
    try {
      const res = await issueTelemetryCredential(activeOrgId, clusterId, credSender, 86400)
      setIssuedToken(res.token)
      setInfoMsg(`Issued scoped telemetry:write token for ${credSender} (expires ${new Date(res.expires_at).toLocaleString()}). Shown once below.`)
    } catch (err) {
      setError((err as Error).message)
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="Select an organization" description="Choose a workspace organization from the header to view cluster telemetry and metrics." />
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold text-text-primary">Monitoring & Telemetry</h1>
          <p className="text-sm text-text-secondary">Persistent time-series metrics, auto-downsampled historical charts, node/shard drilldowns, and retention controls.</p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <select
            className="rounded-lg border border-border-default bg-surface-card px-3 py-1.5 text-sm text-text-primary"
            value={clusterId}
            onChange={(e) => {
              setClusterId(e.target.value)
              setSearchParams({ clusterId: e.target.value })
            }}
          >
            {clusters.map((c) => (
              <option key={c.id} value={c.id}>{c.name}</option>
            ))}
          </select>
          <button
            type="button"
            onClick={() => setAutoRefresh((v) => !v)}
            className={`inline-flex items-center gap-1.5 rounded-lg border px-3 py-1.5 text-sm ${autoRefresh ? 'border-emerald-500/40 bg-emerald-500/10 text-emerald-400' : 'border-border-default text-text-secondary'}`}
          >
            <Clock className="h-4 w-4" /> {autoRefresh ? 'Auto 15s On' : 'Auto 15s Off'}
          </button>
          <button
            type="button"
            onClick={() => void refreshData()}
            className="inline-flex items-center gap-1.5 rounded-lg bg-accent-primary px-3 py-1.5 text-sm font-medium text-white hover:opacity-90"
          >
            <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} /> Refresh
          </button>
        </div>
      </div>

      {error && <ErrorBanner message={error} />}
      {infoMsg && (
        <div className="rounded-xl border border-emerald-500/30 bg-emerald-500/10 px-4 py-2.5 text-sm text-emerald-300">
          {infoMsg}
        </div>
      )}

      {clusters.length === 0 ? (
        <EmptyState title="No clusters registered" description="Register a Data Plane cluster first to collect and view persistent telemetry." />
      ) : (
        <>
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <Card>
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium uppercase text-text-secondary">Active Series</span>
                <Database className="h-4 w-4 text-accent-primary" />
              </div>
              <div className="mt-2 text-2xl font-semibold text-text-primary">{overview?.series_count ?? 0}</div>
              <div className="mt-1 text-xs text-text-secondary">Tracked across cluster senders</div>
            </Card>
            <Card>
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium uppercase text-text-secondary">Active Alerts</span>
                <ShieldAlert className="h-4 w-4 text-amber-400" />
              </div>
              <div className="mt-2 text-2xl font-semibold text-text-primary">{overview?.active_alerts ?? 0}</div>
              <div className="mt-1 text-xs text-text-secondary">
                {overview?.critical_alerts ?? 0} critical · <Link to="/alerts" className="text-accent-primary hover:underline">View Alerts</Link>
              </div>
            </Card>
            <Card>
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium uppercase text-text-secondary">Commit Apply Lag</span>
                <Cpu className="h-4 w-4 text-sky-400" />
              </div>
              <div className="mt-2 text-2xl font-semibold text-text-primary">
                {overview?.latest_metrics?.kv_raft_commit_apply_lag !== undefined ? overview.latest_metrics.kv_raft_commit_apply_lag.toFixed(0) : '—'}
              </div>
              <div className="mt-1 text-xs text-text-secondary">Latest reported Raft entry lag</div>
            </Card>
            <Card>
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium uppercase text-text-secondary">Ingestion Senders</span>
                <Activity className="h-4 w-4 text-emerald-400" />
              </div>
              <div className="mt-2 text-2xl font-semibold text-text-primary">{ingestionStates.length}</div>
              <div className="mt-1 text-xs text-text-secondary">Registered nodes & gateways reporting</div>
            </Card>
          </div>

          <Card>
            <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
              <div className="flex flex-wrap items-center gap-2">
                <select className="rounded-lg border border-border-default bg-surface-base px-2.5 py-1.5 text-sm text-text-primary" value={metricName} onChange={(e) => setMetricName(e.target.value)}>
                  {distinctMetrics.map((m) => (
                    <option key={m} value={m}>{m}</option>
                  ))}
                </select>
                <select className="rounded-lg border border-border-default bg-surface-base px-2.5 py-1.5 text-sm text-text-primary" value={senderFilter} onChange={(e) => setSenderFilter(e.target.value)}>
                  <option value="">All nodes / gateways</option>
                  {distinctSenders.map((s) => (
                    <option key={s} value={s}>{s}</option>
                  ))}
                </select>
                <select className="rounded-lg border border-border-default bg-surface-base px-2.5 py-1.5 text-sm text-text-primary" value={shardFilter} onChange={(e) => setShardFilter(e.target.value)}>
                  <option value="">All shards</option>
                  {distinctShards.map((sh) => (
                    <option key={sh} value={sh}>{sh}</option>
                  ))}
                </select>
              </div>
              <div className="flex flex-wrap items-center gap-2">
                <div className="inline-flex rounded-lg border border-border-default p-0.5">
                  {RANGE_OPTIONS.map((r) => (
                    <button
                      key={r.label}
                      type="button"
                      onClick={() => setRangeMs(r.ms)}
                      className={`rounded-md px-2.5 py-1 text-xs font-medium ${rangeMs === r.ms ? 'bg-accent-primary text-white' : 'text-text-secondary hover:text-text-primary'}`}
                    >
                      {r.label}
                    </button>
                  ))}
                </div>
                <select className="rounded-lg border border-border-default bg-surface-base px-2 py-1 text-xs text-text-primary" value={resolution} onChange={(e) => setResolution(e.target.value)}>
                  <option value="auto">Resolution: auto</option>
                  <option value="raw">raw</option>
                  <option value="1m">1m</option>
                  <option value="5m">5m</option>
                  <option value="1h">1h</option>
                  <option value="1d">1d</option>
                </select>
                <label className="inline-flex items-center gap-1 text-xs text-text-secondary">
                  <input type="checkbox" checked={comparePrev} onChange={(e) => setComparePrev(e.target.checked)} /> Compare prev
                </label>
              </div>
            </div>

            {queryResult && (
              <div className="mb-3 flex flex-wrap items-center gap-2 text-xs">
                <Badge tone={queryResult.status === 'complete' ? 'success' : 'warning'}>{queryResult.status}</Badge>
                <span className="text-text-secondary">
                  Resolution: <strong className="text-text-primary">{queryResult.actual_resolution}</strong>
                  {queryResult.downsampled ? ' (downsampled)' : ''} · Points: {queryResult.total_points}
                </span>
                {queryResult.comparison && (
                  <span className="rounded bg-surface-subtle px-2 py-0.5 font-mono text-text-primary">
                    vs prev window: {queryResult.comparison.delta_pct >= 0 ? '+' : ''}{queryResult.comparison.delta_pct.toFixed(1)}% (cur {queryResult.comparison.current_mean.toFixed(2)} vs {queryResult.comparison.previous_mean.toFixed(2)})
                  </span>
                )}
              </div>
            )}

            {queryResult?.missing_intervals && queryResult.missing_intervals.length > 0 && (
              <div className="mb-3 flex items-start gap-2 rounded-lg border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-xs text-amber-300">
                <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                <span>
                  Partial telemetry: {queryResult.missing_intervals.length} missing reporting interval(s) detected in this time range; missing gaps are not interpolated as zeros.
                </span>
              </div>
            )}

            {loading && !queryResult ? <LoadingSkeleton rows={4} /> : <TelemetryChart data={queryResult} />}
          </Card>

          <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
            <Card>
              <h2 className="mb-3 text-base font-semibold text-text-primary">Ingestion Senders & Liveness</h2>
              {ingestionStates.length === 0 ? (
                <p className="text-sm text-text-secondary">No senders have pushed telemetry for this cluster yet.</p>
              ) : (
                <div className="overflow-x-auto">
                  <table className="w-full text-left text-sm">
                    <thead>
                      <tr className="border-b border-border-default text-xs uppercase text-text-secondary">
                        <th className="py-2 pr-3">Sender</th>
                        <th className="py-2 pr-3">Role</th>
                        <th className="py-2 pr-3">Seq</th>
                        <th className="py-2 pr-3">Last Samples</th>
                        <th className="py-2">Last Received</th>
                      </tr>
                    </thead>
                    <tbody>
                      {ingestionStates.map((st) => {
                        const ageMs = Date.now() - new Date(st.last_seen_at).getTime()
                        const stale = ageMs > 120_000
                        return (
                          <tr key={st.sender_id} className="border-b border-border-default/50">
                            <td className="py-2 pr-3 font-mono text-text-primary">
                              <button type="button" className="text-accent-primary hover:underline" onClick={() => setSenderFilter(st.sender_id)}>
                                {st.sender_id}
                              </button>
                            </td>
                            <td className="py-2 pr-3 text-text-secondary">{st.sender_role}</td>
                            <td className="py-2 pr-3 font-mono">{st.last_sequence}</td>
                            <td className="py-2 pr-3 font-mono">{st.samples_accepted}</td>
                            <td className="py-2">
                              <Badge tone={stale ? 'warning' : 'success'}>
                                {stale ? 'Stale' : 'Active'}
                              </Badge>{' '}
                              <span className="text-xs text-text-secondary">{new Date(st.last_seen_at).toLocaleTimeString()}</span>
                            </td>
                          </tr>
                        )
                      })}
                    </tbody>
                  </table>
                </div>
              )}
            </Card>

            <Card>
              <h2 className="mb-3 text-base font-semibold text-text-primary">Retention & Collector Credentials</h2>
              <form onSubmit={onSaveRetention} className="grid grid-cols-2 gap-3 text-xs sm:grid-cols-3">
                <label className="space-y-1">
                  <span className="text-text-secondary">Raw (hours)</span>
                  <input type="number" min={1} value={retRawHrs} onChange={(e) => setRetRawHrs(Number(e.target.value))} className="w-full rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
                </label>
                <label className="space-y-1">
                  <span className="text-text-secondary">1m/5m Rollups (days)</span>
                  <input type="number" min={1} value={ret1mDays} onChange={(e) => setRet1mDays(Number(e.target.value))} className="w-full rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
                </label>
                <label className="space-y-1">
                  <span className="text-text-secondary">1h/1d Rollups (days)</span>
                  <input type="number" min={1} value={ret1hDays} onChange={(e) => setRet1hDays(Number(e.target.value))} className="w-full rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
                </label>
                <label className="space-y-1">
                  <span className="text-text-secondary">Alert History (days)</span>
                  <input type="number" min={1} value={retAlertDays} onChange={(e) => setRetAlertDays(Number(e.target.value))} className="w-full rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
                </label>
                {can('telemetry:manage') && (
                  <div className="col-span-full flex items-center justify-between pt-1">
                    <span className="text-text-secondary">{retention?.updated_at ? `Updated ${new Date(retention.updated_at).toLocaleString()}` : 'Default policy active'}</span>
                    <button type="submit" className="rounded-lg bg-accent-primary px-3 py-1.5 text-xs font-medium text-white hover:opacity-90">
                      Save Retention
                    </button>
                  </div>
                )}
              </form>

              {can('telemetry:manage') && (
                <div className="mt-5 border-t border-border-default pt-4">
                  <form onSubmit={onMintTelemetryCred} className="flex flex-wrap items-center gap-2">
                    <KeyRound className="h-4 w-4 text-accent-primary" />
                    <input
                      type="text"
                      value={credSender}
                      onChange={(e) => setCredSender(e.target.value)}
                      placeholder="node-1 or gateway-1"
                      className="flex-1 rounded border border-border-default bg-surface-base px-2.5 py-1 text-sm text-text-primary"
                    />
                    <button type="submit" className="rounded-lg border border-border-default px-3 py-1 text-xs font-medium text-text-primary hover:bg-surface-subtle">
                      Issue telemetry:write Token
                    </button>
                  </form>
                  {issuedToken && (
                    <pre className="mt-2 overflow-x-auto rounded bg-surface-subtle p-2 text-xs text-emerald-300">{issuedToken}</pre>
                  )}
                </div>
              )}
            </Card>
          </div>
        </>
      )}
    </div>
  )
}
