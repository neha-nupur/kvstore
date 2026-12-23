import { useCallback, useEffect, useState } from 'react'
import { AlertTriangle, BrainCircuit, GitBranch, RefreshCw, Search, TrendingUp } from 'lucide-react'
import { listClusters, Cluster } from '../api/clusters'
import {
  ClusterIntelligenceSnapshot,
  DistributedEvent,
  FleetOverviewResponse,
  IntelligenceCorrelation,
  IntelligenceFinding,
  IntelligenceForecast,
  IntelligenceInvestigation,
  InvestigationDetail,
  getClusterIntelligenceHealth,
  getIntelligenceOverview,
  getInvestigationDetail,
  listClusterAnomalies,
  listClusterCorrelations,
  listClusterForecasts,
  listClusterInvestigations,
  triggerClusterInvestigation,
} from '../api/intelligence'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

type TabKey = 'overview' | 'cluster' | 'rca' | 'forecasts'

function sevTone(sev: string): 'error' | 'warning' | 'info' | 'neutral' {
  if (sev === 'critical') return 'error'
  if (sev === 'warning') return 'warning'
  if (sev === 'info') return 'info'
  return 'neutral'
}

function epistemicTone(state: string): 'success' | 'violet' | 'warning' | 'info' | 'neutral' {
  if (state === 'confirmed') return 'success'
  if (state === 'strongly_correlated') return 'violet'
  if (state === 'hypothesized') return 'warning'
  if (state === 'observed') return 'info'
  return 'neutral'
}

export function IntelligenceCenterPage() {
  const { activeOrgId } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)
  const canInvestigate = can('intelligence:investigate')

  const [tab, setTab] = useState<TabKey>('overview')
  const [clusters, setClusters] = useState<Cluster[]>([])
  const [clusterId, setClusterId] = useState('')
  const [overview, setOverview] = useState<FleetOverviewResponse | null>(null)
  const [snapshot, setSnapshot] = useState<ClusterIntelligenceSnapshot | null>(null)
  const [findings, setFindings] = useState<IntelligenceFinding[]>([])
  const [correlations, setCorrelations] = useState<IntelligenceCorrelation[]>([])
  const [timelineEvents, setTimelineEvents] = useState<DistributedEvent[]>([])
  const [investigations, setInvestigations] = useState<IntelligenceInvestigation[]>([])
  const [selectedInv, setSelectedInv] = useState<InvestigationDetail | null>(null)
  const [forecasts, setForecasts] = useState<IntelligenceForecast[]>([])
  const [horizonHours, setHorizonHours] = useState(24)

  const [loading, setLoading] = useState(false)
  const [runningRCA, setRunningRCA] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const loadOverviewAndClusters = useCallback(async (refresh = false) => {
    if (!activeOrgId) return
    setLoading(true)
    setError(null)
    try {
      const [clsPage, ov] = await Promise.all([
        listClusters(activeOrgId),
        getIntelligenceOverview(activeOrgId, refresh),
      ])
      setClusters(clsPage.items)
      setOverview(ov)
      if (!clusterId && clsPage.items.length > 0) {
        setClusterId(clsPage.items[0].id)
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load fleet intelligence')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, clusterId])

  const loadClusterDetails = useCallback(async (refresh = false) => {
    if (!activeOrgId || !clusterId) return
    setLoading(true)
    setError(null)
    try {
      const [snap, anom, corr, invs, fcs] = await Promise.all([
        getClusterIntelligenceHealth(activeOrgId, clusterId, 1),
        listClusterAnomalies(activeOrgId, clusterId, refresh),
        listClusterCorrelations(activeOrgId, clusterId, refresh),
        listClusterInvestigations(activeOrgId, clusterId),
        listClusterForecasts(activeOrgId, clusterId, horizonHours, refresh),
      ])
      setSnapshot(snap)
      setFindings(anom.items || [])
      setCorrelations(corr.items || [])
      setTimelineEvents(corr.events || [])
      setInvestigations(invs.items || [])
      setForecasts(fcs.items || [])
      if ((invs.items || []).length > 0 && !selectedInv) {
        const detail = await getInvestigationDetail(activeOrgId, invs.items[0].id)
        setSelectedInv(detail)
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load cluster intelligence')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, clusterId, horizonHours, selectedInv])

  useEffect(() => {
    void loadOverviewAndClusters(false)
  }, [loadOverviewAndClusters])

  useEffect(() => {
    if (clusterId) {
      void loadClusterDetails(false)
    }
  }, [clusterId, loadClusterDetails])

  async function handleRunRCA() {
    if (!activeOrgId || !clusterId || !canInvestigate) return
    setRunningRCA(true)
    setError(null)
    try {
      const detail = await triggerClusterInvestigation(activeOrgId, clusterId)
      setSelectedInv(detail)
      setTab('rca')
      const invs = await listClusterInvestigations(activeOrgId, clusterId)
      setInvestigations(invs.items || [])
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to run RCA investigation')
    } finally {
      setRunningRCA(false)
    }
  }

  async function handleSelectInvestigation(id: string) {
    if (!activeOrgId) return
    setError(null)
    try {
      const detail = await getInvestigationDetail(activeOrgId, id)
      setSelectedInv(detail)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to inspect investigation')
    }
  }

  if (!activeOrgId) {
    return (
      <Card>
        <EmptyState title="No organization selected" description="Select an organization in the workspace switcher to inspect federated intelligence." />
      </Card>
    )
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="flex items-center gap-2 text-2xl font-semibold text-slate-900 dark:text-slate-100">
            <BrainCircuit className="h-6 w-6 text-[#3978F6]" /> Federated Intelligence Center
          </h1>
          <p className="mt-1 text-sm text-slate-600 dark:text-slate-400">
            Cross-node telemetry aggregation, statistical anomaly detection, event correlation, reproducible RCA, and bounded forecasting.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <select
            aria-label="Target cluster"
            value={clusterId}
            onChange={(e) => {
              setClusterId(e.target.value)
              setSelectedInv(null)
            }}
            className="rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-sm text-slate-900 dark:border-[#1E293B] dark:bg-[#101828] dark:text-slate-100"
          >
            {clusters.length === 0 && <option value="">No clusters</option>}
            {clusters.map((c) => (
              <option key={c.id} value={c.id}>{c.name}</option>
            ))}
          </select>

          <button
            type="button"
            onClick={() => {
              void loadOverviewAndClusters(true)
              if (clusterId) void loadClusterDetails(true)
            }}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-sm font-medium text-slate-700 hover:bg-slate-50 dark:border-[#1E293B] dark:bg-[#101828] dark:text-slate-200 dark:hover:bg-slate-800/60"
          >
            <RefreshCw className="h-4 w-4" /> Refresh Evaluation
          </button>

          {canInvestigate && clusterId && (
            <button
              type="button"
              disabled={runningRCA}
              onClick={() => void handleRunRCA()}
              className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-1.5 text-sm font-medium text-white hover:bg-blue-600 disabled:opacity-50"
            >
              <Search className="h-4 w-4" /> {runningRCA ? 'Investigating…' : 'Run RCA Investigation'}
            </button>
          )}
        </div>
      </div>

      {error && <ErrorBanner message={error} />}

      <div className="flex flex-wrap gap-2 border-b border-slate-200 pb-2 dark:border-[#1E293B]" role="tablist">
        {(
          [
            ['overview', 'Fleet Overview'],
            ['cluster', 'Cluster Intelligence'],
            ['rca', 'RCA Investigations'],
            ['forecasts', 'Predictive Analytics'],
          ] as [TabKey, string][]
        ).map(([key, label]) => (
          <button
            key={key}
            role="tab"
            aria-selected={tab === key}
            onClick={() => setTab(key)}
            className={`rounded-lg px-3 py-1.5 text-sm font-medium transition-colors ${
              tab === key
                ? 'bg-[#3978F6] text-white'
                : 'text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800/60'
            }`}
          >
            {label}
          </button>
        ))}
      </div>

      {loading && !overview && <LoadingSkeleton rows={5} />}

      {tab === 'overview' && overview && (
        <div className="space-y-6">
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <Card title="Fleet Health">
              <div className="text-2xl font-semibold text-slate-900 dark:text-slate-100">
                {overview.healthy_clusters}/{overview.cluster_count} Healthy
              </div>
              <p className="mt-1 text-xs text-slate-500">{overview.degraded_clusters} degraded or partial</p>
            </Card>
            <Card title="Active Anomalies">
              <div className="text-2xl font-semibold text-slate-900 dark:text-slate-100">{overview.active_anomalies}</div>
              <p className="mt-1 text-xs text-slate-500">Persisted statistical & guardrail findings</p>
            </Card>
            <Card title="Critical Findings">
              <div className="text-2xl font-semibold text-rose-600 dark:text-rose-400">{overview.critical_findings_count}</div>
              <p className="mt-1 text-xs text-slate-500">Sustained or safety-critical deviations</p>
            </Card>
            <Card title="Forecast Risks">
              <div className="text-2xl font-semibold text-amber-600 dark:text-amber-400">{overview.forecast_risks_count}</div>
              <p className="mt-1 text-xs text-slate-500">Upward fitted trends (R² &ge; 0.4)</p>
            </Card>
          </div>

          <Card title="Cluster Intelligence Distribution" subtitle={`Algorithm ${overview.algo_version} · generated ${new Date(overview.generated_at).toLocaleString()}`}>
            {overview.clusters.length === 0 ? (
              <EmptyState title="No clusters registered" description="Register a cluster to collect federated intelligence." />
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-sm">
                  <thead className="border-b border-slate-200 text-xs uppercase text-slate-500 dark:border-[#1E293B]">
                    <tr>
                      <th className="py-2 pr-4">Cluster</th>
                      <th className="py-2 pr-4">Health</th>
                      <th className="py-2 pr-4">Score</th>
                      <th className="py-2 pr-4">Coverage</th>
                      <th className="py-2 pr-4">Freshness</th>
                      <th className="py-2 pr-4">Anomalies</th>
                      <th className="py-2">Latest Root Cause</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100 dark:divide-slate-800/70">
                    {overview.clusters.map((c) => (
                      <tr key={c.cluster_id} className="hover:bg-slate-50 dark:hover:bg-slate-800/30">
                        <td className="py-2.5 pr-4 font-medium">
                          <button
                            type="button"
                            className="text-[#3978F6] hover:underline"
                            onClick={() => {
                              setClusterId(c.cluster_id)
                              setTab('cluster')
                            }}
                          >
                            {c.cluster_name}
                          </button>
                        </td>
                        <td className="py-2.5 pr-4">
                          <Badge tone={c.observed_health === 'healthy' ? 'success' : c.observed_health === 'degraded' ? 'warning' : 'neutral'}>
                            {c.observed_health || 'unknown'}
                          </Badge>
                        </td>
                        <td className="py-2.5 pr-4">{c.health_score.toFixed(1)}/100</td>
                        <td className="py-2.5 pr-4">
                          {c.data_quality.reporting_sources}/{c.data_quality.expected_sources} ({Math.round(c.data_quality.coverage_ratio * 100)}%)
                          {c.data_quality.incomplete && <span className="ml-1.5 text-xs text-amber-500">incomplete</span>}
                        </td>
                        <td className="py-2.5 pr-4">{c.data_quality.freshness_sec}s</td>
                        <td className="py-2.5 pr-4">{c.active_anomalies} ({c.critical_findings} critical)</td>
                        <td className="py-2.5 text-xs text-slate-600 dark:text-slate-400">{c.latest_root_cause || '—'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </Card>

          <Card title="Top Fleet Findings">
            {(overview.top_findings || []).length === 0 ? (
              <EmptyState title="No active anomaly findings" description="Telemetry baselines are within thresholds or awaiting samples." />
            ) : (
              <div className="space-y-3">
                {overview.top_findings.map((f) => (
                  <div key={f.id} className="rounded-lg border border-slate-200 p-3 dark:border-[#1E293B]">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex items-center gap-2">
                        <Badge tone={sevTone(f.severity)}>{f.severity}</Badge>
                        <Badge tone={epistemicTone(f.epistemic_state)}>{f.epistemic_state}</Badge>
                        <span className="font-medium text-slate-900 dark:text-slate-100">{f.title}</span>
                      </div>
                      <span className="text-xs text-slate-500">{f.detector} · score {f.deviation_score}</span>
                    </div>
                    <p className="mt-1 text-sm text-slate-600 dark:text-slate-300">{f.summary}</p>
                  </div>
                ))}
              </div>
            )}
          </Card>
        </div>
      )}

      {tab === 'cluster' && (
        <div className="space-y-6">
          {!snapshot ? (
            <EmptyState title="Select a cluster" description="Choose a cluster above to view node, shard, anomaly, and correlation telemetry." />
          ) : (
            <>
              {snapshot.data_quality.incomplete && (
                <div className="flex items-start gap-3 rounded-xl border border-amber-500/30 bg-amber-500/10 px-4 py-3 text-sm text-amber-700 dark:text-amber-300">
                  <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                  <div>
                    <div className="font-medium">Incomplete or stale telemetry coverage ({snapshot.data_quality.reporting_sources}/{snapshot.data_quality.expected_sources} sources, freshness {snapshot.data_quality.freshness_sec}s)</div>
                    <div className="text-xs opacity-90">
                      Missing: {(snapshot.data_quality.missing_sources || []).join(', ') || 'none'} · Stale: {(snapshot.data_quality.stale_sources || []).join(', ') || 'none'}
                    </div>
                  </div>
                </div>
              )}

              <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
                <Card title="Cluster Health Score">
                  <div className="text-2xl font-semibold text-slate-900 dark:text-slate-100">{snapshot.health_score.toFixed(1)} / 100</div>
                  <p className="mt-1 text-xs text-slate-500">Observed state: {snapshot.observed_health} · Active alerts: {snapshot.active_alerts_count}</p>
                </Card>
                <Card title="Shard Balance">
                  <div className="text-2xl font-semibold text-slate-900 dark:text-slate-100">
                    {snapshot.shard_imbalance.shard_count > 0 ? `${snapshot.shard_imbalance.max_to_mean_key_ratio.toFixed(2)}x` : 'N/A'}
                  </div>
                  <p className="mt-1 text-xs text-slate-500">
                    {snapshot.shard_imbalance.shard_count} shard(s){snapshot.shard_imbalance.hottest_shard_id ? ` · hottest ${snapshot.shard_imbalance.hottest_shard_id}` : ''}
                  </p>
                </Card>
                <Card title="Gateway Routing">
                  <div className="text-2xl font-semibold text-slate-900 dark:text-slate-100">
                    {snapshot.gateway.present ? `${snapshot.gateway.shards_available}/${snapshot.gateway.shards_total} Available` : 'Not Reported'}
                  </div>
                  <p className="mt-1 text-xs text-slate-500">
                    {snapshot.gateway.present ? `KV latency ${snapshot.gateway.kv_latency_ms.toFixed(2)}ms · routing err Δ=${snapshot.gateway.routing_errors_delta}` : 'No kvgateway telemetry batch observed'}
                  </p>
                </Card>
              </div>

              <Card title="Federated Node Signals" subtitle="Distinguishes stale or disconnected senders from zero measurements">
                {snapshot.nodes.length === 0 ? (
                  <EmptyState title="No node signals" description="No nodes or telemetry senders recorded for this cluster." />
                ) : (
                  <div className="overflow-x-auto">
                    <table className="w-full text-left text-sm">
                      <thead className="border-b border-slate-200 text-xs uppercase text-slate-500 dark:border-[#1E293B]">
                        <tr>
                          <th className="py-2 pr-4">Sender</th>
                          <th className="py-2 pr-4">Status</th>
                          <th className="py-2 pr-4">Raft</th>
                          <th className="py-2 pr-4">Repl Lag</th>
                          <th className="py-2 pr-4">WAL Bytes</th>
                          <th className="py-2 pr-4">Op Latency</th>
                          <th className="py-2">Keys</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-100 dark:divide-slate-800/70">
                        {snapshot.nodes.map((n) => (
                          <tr key={n.sender_id}>
                            <td className="py-2 pr-4 font-medium">{n.sender_id} {n.shard_id && <span className="text-xs text-slate-500">({n.shard_id})</span>}</td>
                            <td className="py-2 pr-4">
                              {n.missing ? <Badge tone="error">missing</Badge> : n.stale ? <Badge tone="warning">stale</Badge> : <Badge tone="success">live</Badge>}
                            </td>
                            <td className="py-2 pr-4 text-xs">term {n.term} {n.is_leader ? '(leader)' : ''}</td>
                            <td className="py-2 pr-4">{n.missing ? '—' : n.replication_max_lag.toFixed(1)}</td>
                            <td className="py-2 pr-4">{n.missing ? '—' : n.wal_bytes.toLocaleString()}</td>
                            <td className="py-2 pr-4">{n.missing ? '—' : `${n.op_latency_ewma_ms.toFixed(2)} ms`}</td>
                            <td className="py-2">{n.missing ? '—' : n.storage_keys.toLocaleString()}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </Card>

              <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
                <Card title="Distributed Anomalies" subtitle={`${findings.length} persisted finding(s)`}>
                  {findings.length === 0 ? (
                    <EmptyState title="No anomalies" description="All monitored signals are within statistical bounds." />
                  ) : (
                    <div className="space-y-2.5">
                      {findings.map((f) => (
                        <div key={f.id} className="rounded-lg border border-slate-200 p-3 dark:border-[#1E293B]">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <div className="flex items-center gap-1.5">
                              <Badge tone={sevTone(f.severity)}>{f.severity}</Badge>
                              <Badge tone={epistemicTone(f.epistemic_state)}>{f.epistemic_state}</Badge>
                              {f.sustained && <Badge tone="violet">sustained</Badge>}
                            </div>
                            <span className="text-xs text-slate-500">{f.detector}</span>
                          </div>
                          <div className="mt-1 font-medium text-slate-900 dark:text-slate-100">{f.title}</div>
                          <p className="mt-0.5 text-xs text-slate-600 dark:text-slate-300">{f.summary}</p>
                        </div>
                      ))}
                    </div>
                  )}
                </Card>

                <Card title="Event Correlations" subtitle="Association within bounded clock-skew tolerance (not assumed causation)">
                  {correlations.length === 0 ? (
                    <EmptyState title="No active correlations" description="No cross-component event pairs matched correlation windows." />
                  ) : (
                    <div className="space-y-2.5">
                      {correlations.map((c) => (
                        <div key={c.id} className="rounded-lg border border-slate-200 p-3 dark:border-[#1E293B]">
                          <div className="flex items-center justify-between gap-2">
                            <div className="flex items-center gap-1.5">
                              <GitBranch className="h-3.5 w-3.5 text-[#8B5CF6]" />
                              <Badge tone={epistemicTone(c.epistemic_state)}>{c.epistemic_state}</Badge>
                            </div>
                            <span className="text-xs text-slate-500">conf {(c.confidence * 100).toFixed(0)}%</span>
                          </div>
                          <div className="mt-1 text-xs font-medium text-slate-700 dark:text-slate-200">{c.cause_type} &rarr; {c.effect_type}</div>
                          <p className="mt-0.5 text-xs text-slate-600 dark:text-slate-400">{c.summary}</p>
                        </div>
                      ))}
                    </div>
                  )}
                </Card>
              </div>

              {snapshot.data_quality.unavailable_signals && snapshot.data_quality.unavailable_signals.length > 0 && (
                <Card title="Unavailable Telemetry Signals (Honest Coverage)">
                  <ul className="space-y-1.5 text-xs text-slate-600 dark:text-slate-400">
                    {snapshot.data_quality.unavailable_signals.map((u) => (
                      <li key={u.signal}>
                        <span className="font-mono font-medium text-slate-800 dark:text-slate-200">{u.signal}</span>: {u.reason}
                      </li>
                    ))}
                  </ul>
                </Card>
              )}
            </>
          )}
        </div>
      )}

      {tab === 'rca' && (
        <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
          <Card title="Investigations" subtitle={`${investigations.length} persisted run(s)`}>
            {investigations.length === 0 ? (
              <EmptyState title="No RCA runs yet" description="Trigger an RCA investigation to analyze current evidence." />
            ) : (
              <div className="space-y-2">
                {investigations.map((inv) => (
                  <button
                    key={inv.id}
                    type="button"
                    onClick={() => void handleSelectInvestigation(inv.id)}
                    className={`w-full rounded-lg border p-3 text-left transition-colors ${
                      selectedInv?.investigation.id === inv.id
                        ? 'border-[#3978F6] bg-blue-50/50 dark:bg-blue-950/20'
                        : 'border-slate-200 hover:bg-slate-50 dark:border-[#1E293B] dark:hover:bg-slate-800/40'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <Badge tone={inv.status === 'undetermined' ? 'warning' : 'success'}>{inv.status}</Badge>
                      <span className="text-xs text-slate-500">conf {(inv.confidence * 100).toFixed(0)}%</span>
                    </div>
                    <div className="mt-1 text-sm font-medium text-slate-900 dark:text-slate-100">{inv.primary_finding}</div>
                    <div className="mt-0.5 text-xs text-slate-500">{new Date(inv.created_at).toLocaleString()}</div>
                  </button>
                ))}
              </div>
            )}
          </Card>

          <div className="lg:col-span-2 space-y-6">
            {!selectedInv ? (
              <Card>
                <EmptyState title="Select an investigation" description="Pick an investigation on the left or run a new RCA investigation." />
              </Card>
            ) : (
              <>
                <Card
                  title={selectedInv.investigation.primary_finding}
                  subtitle={`ID ${selectedInv.investigation.id} · ${selectedInv.investigation.algo_version} · Coverage ${(selectedInv.investigation.data_coverage_ratio * 100).toFixed(0)}% · Freshness ${selectedInv.investigation.freshness_sec}s`}
                >
                  <div className="space-y-4">
                    <div>
                      <div className="text-xs font-semibold uppercase tracking-wide text-slate-500">Suspected Root Cause</div>
                      <p className="mt-1 text-sm text-slate-900 dark:text-slate-100">{selectedInv.investigation.suspected_root_cause}</p>
                    </div>
                    <div className="flex flex-wrap gap-2">
                      <Badge tone={selectedInv.investigation.status === 'undetermined' ? 'warning' : 'success'}>
                        Status: {selectedInv.investigation.status}
                      </Badge>
                      <Badge tone="info">Confidence: {(selectedInv.investigation.confidence * 100).toFixed(0)}%</Badge>
                      {(selectedInv.affected_components || []).map((c) => (
                        <Badge key={c} tone="neutral">{c}</Badge>
                      ))}
                    </div>
                  </div>
                </Card>

                <Card title={`Supporting Evidence (${selectedInv.evidence.length})`}>
                  {selectedInv.evidence.length === 0 ? (
                    <p className="text-sm text-slate-500">No positive fault evidence recorded.</p>
                  ) : (
                    <div className="space-y-2">
                      {selectedInv.evidence.map((ev) => (
                        <div key={ev.id} className="rounded-lg border border-slate-200 p-2.5 text-xs dark:border-[#1E293B]">
                          <div className="flex items-center justify-between text-slate-500">
                            <span className="font-mono">{ev.source_type}:{ev.source_id || 'cluster'}</span>
                            <span>weight {ev.weight.toFixed(2)} · {new Date(ev.observed_at).toLocaleTimeString()}</span>
                          </div>
                          <div className="mt-1 text-sm text-slate-800 dark:text-slate-200">{ev.summary}</div>
                        </div>
                      ))}
                    </div>
                  )}
                </Card>

                <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
                  <Card title="Alternative Explanations">
                    {(selectedInv.alternative_hypotheses || []).length === 0 ? (
                      <p className="text-sm text-slate-500">No alternative hypotheses generated.</p>
                    ) : (
                      <ul className="space-y-2 text-xs">
                        {selectedInv.alternative_hypotheses.map((alt, idx) => (
                          <li key={idx} className="rounded border border-slate-200 p-2.5 dark:border-[#1E293B]">
                            <div className="font-medium text-slate-900 dark:text-slate-100">{alt.hypothesis} ({(alt.confidence * 100).toFixed(0)}%)</div>
                            <div className="mt-0.5 text-slate-600 dark:text-slate-400">{alt.rationale}</div>
                          </li>
                        ))}
                      </ul>
                    )}
                  </Card>
                  <Card title="Advisory Next Steps">
                    <ul className="list-disc space-y-1.5 pl-4 text-xs text-slate-700 dark:text-slate-300">
                      {(selectedInv.recommendations || []).map((rec, idx) => (
                        <li key={idx}>{rec}</li>
                      ))}
                    </ul>
                  </Card>
                </div>

                {timelineEvents.length > 0 && (
                  <Card title="Recent Incident Timeline">
                    <div className="space-y-1.5 text-xs">
                      {timelineEvents.slice(-12).map((ev, idx) => (
                        <div key={idx} className="flex items-center justify-between border-b border-slate-100 py-1 dark:border-slate-800/60">
                          <span><strong className="font-mono">{ev.category}</strong> ({ev.source_id}): {ev.summary}</span>
                          <span className="text-slate-500">{new Date(ev.timestamp).toLocaleTimeString()}</span>
                        </div>
                      ))}
                    </div>
                  </Card>
                )}
              </>
            )}
          </div>
        </div>
      )}

      {tab === 'forecasts' && (
        <div className="space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2 text-sm text-slate-600 dark:text-slate-400">
              <TrendingUp className="h-4 w-4 text-[#22D3EE]" /> OLS trend projections distinguish projected values &amp; 95% confidence bounds from observed measurements.
            </div>
            <select
              aria-label="Forecast horizon"
              value={horizonHours}
              onChange={(e) => setHorizonHours(Number(e.target.value))}
              className="rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-sm dark:border-[#1E293B] dark:bg-[#101828]"
            >
              <option value={6}>6h horizon</option>
              <option value={24}>24h horizon</option>
              <option value={72}>72h horizon</option>
              <option value={168}>7d horizon</option>
            </select>
          </div>

          {forecasts.length === 0 ? (
            <Card><EmptyState title="No forecasts computed" description="Select a cluster and click Refresh Evaluation to generate forecasts." /></Card>
          ) : (
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
              {forecasts.map((fc) => (
                <Card
                  key={fc.id}
                  title={`${fc.target_metric} (${fc.scope_type}:${fc.scope_id || fc.cluster_id})`}
                  subtitle={`${fc.horizon_hours}h horizon · ${fc.sample_count} samples · ${fc.algo_version}`}
                  action={fc.insufficient_data ? <Badge tone="warning">insufficient data</Badge> : <Badge tone="info">R² {fc.r_squared.toFixed(2)}</Badge>}
                >
                  {fc.insufficient_data ? (
                    <p className="text-xs text-slate-600 dark:text-slate-400">
                      Observed latest: {fc.current_val.toLocaleString()} {fc.unit}. {fc.recommendation}
                    </p>
                  ) : (
                    <div className="space-y-2 text-xs">
                      <div className="grid grid-cols-3 gap-2">
                        <div>
                          <div className="text-slate-500">Observed</div>
                          <div className="font-semibold text-slate-900 dark:text-slate-100">{fc.current_val.toLocaleString()} {fc.unit}</div>
                        </div>
                        <div>
                          <div className="text-slate-500">Projected ({fc.horizon_hours}h)</div>
                          <div className="font-semibold text-[#3978F6]">{fc.projected_val.toLocaleString()} {fc.unit}</div>
                        </div>
                        <div>
                          <div className="text-slate-500">95% Interval</div>
                          <div className="font-medium text-slate-700 dark:text-slate-300">[{fc.lower_bound.toLocaleString()} .. {fc.upper_bound.toLocaleString()}]</div>
                        </div>
                      </div>
                      <p className="text-slate-600 dark:text-slate-400">{fc.recommendation}</p>
                    </div>
                  )}
                </Card>
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  )
}
