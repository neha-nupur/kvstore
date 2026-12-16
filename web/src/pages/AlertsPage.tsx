import { FormEvent, useCallback, useEffect, useState } from 'react'
import { BellOff, Plus, RefreshCw, Trash2, Webhook } from 'lucide-react'
import { Cluster, listClusters } from '../api/clusters'
import {
  AlertRecord,
  AlertRule,
  AlertTransitionRecord,
  createAlertRule,
  createAlertWebhook,
  deleteAlertWebhook,
  listAlertHistory,
  listAlertRules,
  listAlerts,
  listAlertWebhooks,
  NotificationWebhook,
  silenceAlert,
  updateAlertRule,
} from '../api/telemetry'
import { Badge, Card, EmptyState, ErrorBanner } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

function stateTone(state: string): 'error' | 'warning' | 'success' | 'neutral' {
  switch (state) {
    case 'firing':
      return 'error'
    case 'pending':
      return 'warning'
    case 'resolved':
      return 'success'
    default:
      return 'neutral'
  }
}

export function AlertsPage() {
  const { activeOrgId } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)

  const [clusters, setClusters] = useState<Cluster[]>([])
  const [clusterFilter, setClusterFilter] = useState('')
  const [stateFilter, setStateFilter] = useState('')

  const [alerts, setAlerts] = useState<AlertRecord[]>([])
  const [rules, setRules] = useState<AlertRule[]>([])
  const [history, setHistory] = useState<AlertTransitionRecord[]>([])
  const [webhooks, setWebhooks] = useState<NotificationWebhook[]>([])

  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)

  // New rule state
  const [ruleName, setRuleName] = useState('')
  const [ruleClusterId, setRuleClusterId] = useState('')
  const [ruleMetric, setRuleMetric] = useState('kv_raft_commit_apply_lag')
  const [ruleOp, setRuleOp] = useState<'gt' | 'gte' | 'lt' | 'lte' | 'eq'>('gt')
  const [ruleThresh, setRuleThresh] = useState(10)
  const [ruleForSec, setRuleForSec] = useState(60)
  const [ruleSev, setRuleSev] = useState<'info' | 'warning' | 'critical'>('warning')
  const [ruleWebhookId, setRuleWebhookId] = useState('')

  // New webhook state
  const [whName, setWhName] = useState('')
  const [whURL, setWhURL] = useState('')
  const [whSecret, setWhSecret] = useState('')

  // Silence modal
  const [silenceTarget, setSilenceTarget] = useState<AlertRecord | null>(null)
  const [silenceMin, setSilenceMin] = useState(60)
  const [silenceReason, setSilenceReason] = useState('')

  const loadAll = useCallback(async () => {
    if (!activeOrgId) return
    setLoading(true)
    setError(null)
    try {
      const [cls, al, rl, hist, wh] = await Promise.all([
        listClusters(activeOrgId),
        listAlerts(activeOrgId, clusterFilter || undefined, stateFilter || undefined),
        listAlertRules(activeOrgId, clusterFilter || undefined),
        listAlertHistory(activeOrgId, clusterFilter || undefined),
        can('notifications:manage') ? listAlertWebhooks(activeOrgId) : Promise.resolve({ items: [], total: 0 }),
      ])
      const clList = cls.items ?? []
      setClusters(clList)
      if (!ruleClusterId && clList.length > 0) setRuleClusterId(clList[0].id)
      setAlerts(al.items ?? [])
      setRules(rl.items ?? [])
      setHistory(hist.items ?? [])
      setWebhooks(wh.items ?? [])
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, clusterFilter, stateFilter, ruleClusterId, can])

  useEffect(() => {
    void loadAll()
  }, [loadAll])

  const onCreateRule = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !ruleName.trim()) return
    try {
      await createAlertRule(activeOrgId, {
        cluster_id: ruleClusterId || undefined,
        name: ruleName.trim(),
        metric_name: ruleMetric.trim(),
        operator: ruleOp,
        threshold: ruleThresh,
        for_duration_sec: ruleForSec,
        severity: ruleSev,
        webhook_id: ruleWebhookId || undefined,
        enabled: true,
      })
      setRuleName('')
      setNotice('Alert rule created and enabled.')
      await loadAll()
    } catch (err) {
      setError((err as Error).message)
    }
  }

  const onToggleRule = async (r: AlertRule) => {
    if (!activeOrgId) return
    try {
      await updateAlertRule(activeOrgId, r.id, { enabled: !r.enabled, threshold: r.threshold })
      await loadAll()
    } catch (err) {
      setError((err as Error).message)
    }
  }

  const onCreateWebhook = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId) return
    try {
      await createAlertWebhook(activeOrgId, { name: whName, target_url: whURL, secret: whSecret || undefined })
      setWhName('')
      setWhURL('')
      setWhSecret('')
      setNotice('SSRF-validated notification webhook created.')
      await loadAll()
    } catch (err) {
      setError((err as Error).message)
    }
  }

  const onSilenceSubmit = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !silenceTarget) return
    try {
      await silenceAlert(activeOrgId, silenceTarget.id, silenceMin * 60, silenceReason)
      setSilenceTarget(null)
      setSilenceReason('')
      setNotice('Alert silenced and logged to immutable alert history.')
      await loadAll()
    } catch (err) {
      setError((err as Error).message)
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="Select an organization" description="Choose an organization to view active alerts, threshold policies, and signed webhooks." />
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold text-text-primary">Alerts & Incident Lifecycle</h1>
          <p className="text-sm text-text-secondary">Persistent threshold evaluation (pending → firing → resolved / silenced), immutable audit timeline, and SSRF-hardened signed webhooks.</p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <select className="rounded-lg border border-border-default bg-surface-card px-2.5 py-1.5 text-sm text-text-primary" value={clusterFilter} onChange={(e) => setClusterFilter(e.target.value)}>
            <option value="">All Clusters</option>
            {clusters.map((c) => (
              <option key={c.id} value={c.id}>{c.name}</option>
            ))}
          </select>
          <select className="rounded-lg border border-border-default bg-surface-card px-2.5 py-1.5 text-sm text-text-primary" value={stateFilter} onChange={(e) => setStateFilter(e.target.value)}>
            <option value="">All States</option>
            <option value="firing">Firing</option>
            <option value="pending">Pending</option>
            <option value="silenced">Silenced</option>
            <option value="resolved">Resolved</option>
          </select>
          <button type="button" onClick={() => void loadAll()} className="inline-flex items-center gap-1.5 rounded-lg bg-accent-primary px-3 py-1.5 text-sm font-medium text-white">
            <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} /> Refresh
          </button>
        </div>
      </div>

      {error && <ErrorBanner message={error} />}
      {notice && <div className="rounded-xl border border-emerald-500/30 bg-emerald-500/10 px-4 py-2 text-sm text-emerald-300">{notice}</div>}

      <Card>
        <h2 className="mb-3 text-base font-semibold text-text-primary">Alerts ({alerts.length})</h2>
        {alerts.length === 0 ? (
          <p className="text-sm text-text-secondary">No alerts matching current filters.</p>
        ) : (
          <div className="space-y-3">
            {alerts.map((al) => (
              <div key={al.id} className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-border-default p-3">
                <div className="space-y-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <Badge tone={stateTone(al.state)}>{al.state}</Badge>
                    <Badge tone={al.severity === 'critical' ? 'error' : al.severity === 'warning' ? 'warning' : 'neutral'}>{al.severity}</Badge>
                    <span className="font-medium text-text-primary">{al.rule_name}</span>
                    <span className="font-mono text-xs text-text-secondary">{al.metric_name}</span>
                  </div>
                  <p className="text-xs text-text-secondary">
                    Observed <strong className="text-text-primary">{al.observed_val.toFixed(2)}</strong> vs threshold {al.threshold} · Evaluated {new Date(al.last_evaluated_at).toLocaleString()}
                    {al.notify_status ? ` · Webhook: ${al.notify_status}` : ''}
                    {al.last_notify_error ? ` (${al.last_notify_error})` : ''}
                  </p>
                </div>
                {can('alerts:silence') && (al.state === 'firing' || al.state === 'pending') && (
                  <button
                    type="button"
                    onClick={() => setSilenceTarget(al)}
                    className="inline-flex items-center gap-1 rounded-lg border border-border-default px-2.5 py-1 text-xs font-medium text-text-primary hover:bg-surface-subtle"
                  >
                    <BellOff className="h-3.5 w-3.5" /> Silence
                  </button>
                )}
              </div>
            ))}
          </div>
        )}
      </Card>

      {silenceTarget && (
        <Card>
          <form onSubmit={onSilenceSubmit} className="space-y-3">
            <h3 className="text-sm font-semibold text-text-primary">Silence Alert: {silenceTarget.rule_name}</h3>
            <div className="flex flex-wrap gap-3">
              <label className="text-xs text-text-secondary">
                Duration (minutes)
                <input type="number" min={1} max={10080} value={silenceMin} onChange={(e) => setSilenceMin(Number(e.target.value))} className="mt-1 block rounded border border-border-default bg-surface-base px-2.5 py-1 text-sm text-text-primary" />
              </label>
              <label className="flex-1 text-xs text-text-secondary">
                Reason
                <input type="text" required value={silenceReason} onChange={(e) => setSilenceReason(e.target.value)} placeholder="Scheduled maintenance" className="mt-1 block w-full rounded border border-border-default bg-surface-base px-2.5 py-1 text-sm text-text-primary" />
              </label>
            </div>
            <div className="flex gap-2">
              <button type="submit" className="rounded-lg bg-accent-primary px-3 py-1.5 text-xs font-medium text-white">Confirm Silence</button>
              <button type="button" onClick={() => setSilenceTarget(null)} className="rounded-lg border border-border-default px-3 py-1.5 text-xs text-text-secondary">Cancel</button>
            </div>
          </form>
        </Card>
      )}

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <Card>
          <h2 className="mb-3 text-base font-semibold text-text-primary">Alert Rules ({rules.length})</h2>
          {can('alerts:manage') && (
            <form onSubmit={onCreateRule} className="mb-4 grid grid-cols-2 gap-2 rounded-xl border border-border-default p-3 text-xs sm:grid-cols-3">
              <input required placeholder="Rule name" value={ruleName} onChange={(e) => setRuleName(e.target.value)} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
              <select value={ruleClusterId} onChange={(e) => setRuleClusterId(e.target.value)} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary">
                <option value="">Org-wide</option>
                {clusters.map((c) => <option key={c.id} value={c.id}>{c.name}</option>)}
              </select>
              <input required placeholder="Metric name" value={ruleMetric} onChange={(e) => setRuleMetric(e.target.value)} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
              <select value={ruleOp} onChange={(e) => setRuleOp(e.target.value as 'gt')} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary">
                <option value="gt">&gt; (gt)</option>
                <option value="gte">&gt;= (gte)</option>
                <option value="lt">&lt; (lt)</option>
                <option value="lte">&lt;= (lte)</option>
                <option value="eq">== (eq)</option>
              </select>
              <input type="number" step="any" value={ruleThresh} onChange={(e) => setRuleThresh(Number(e.target.value))} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
              <input type="number" min={0} placeholder="For sec" value={ruleForSec} onChange={(e) => setRuleForSec(Number(e.target.value))} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
              <select value={ruleSev} onChange={(e) => setRuleSev(e.target.value as 'warning')} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary">
                <option value="info">info</option>
                <option value="warning">warning</option>
                <option value="critical">critical</option>
              </select>
              <select value={ruleWebhookId} onChange={(e) => setRuleWebhookId(e.target.value)} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary">
                <option value="">No webhook</option>
                {webhooks.map((w) => <option key={w.id} value={w.id}>{w.name}</option>)}
              </select>
              <button type="submit" className="inline-flex items-center justify-center gap-1 rounded-lg bg-accent-primary px-3 py-1 font-medium text-white">
                <Plus className="h-3.5 w-3.5" /> Add Rule
              </button>
            </form>
          )}
          <div className="space-y-2">
            {rules.map((r) => (
              <div key={r.id} className="flex items-center justify-between rounded-lg border border-border-default/60 px-3 py-2 text-sm">
                <div>
                  <span className="font-medium text-text-primary">{r.name}</span>{' '}
                  <span className="font-mono text-xs text-text-secondary">{r.metric_name} {r.operator} {r.threshold} (for {r.for_duration_sec}s)</span>
                </div>
                {can('alerts:manage') && (
                  <button type="button" onClick={() => void onToggleRule(r)} className="rounded border border-border-default px-2 py-0.5 text-xs">
                    {r.enabled ? 'Enabled' : 'Disabled'}
                  </button>
                )}
              </div>
            ))}
          </div>
        </Card>

        <Card>
          <div className="mb-3 flex items-center justify-between">
            <h2 className="text-base font-semibold text-text-primary">Signed Notification Webhooks</h2>
            <Webhook className="h-4 w-4 text-accent-primary" />
          </div>
          <p className="mb-3 text-xs text-text-secondary">
            Deliveries are signed with HMAC-SHA256 (`X-KV-Alert-Signature`) and protected against SSRF &amp; HTTP redirects. Email/Slack integrations require an external webhook bridge endpoint.
          </p>
          {can('notifications:manage') && (
            <form onSubmit={onCreateWebhook} className="mb-4 grid grid-cols-1 gap-2 sm:grid-cols-3">
              <input required placeholder="Webhook name" value={whName} onChange={(e) => setWhName(e.target.value)} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
              <input required type="url" placeholder="https://hooks.example.com/..." value={whURL} onChange={(e) => setWhURL(e.target.value)} className="rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
              <div className="flex gap-2">
                <input type="password" placeholder="HMAC secret (optional)" value={whSecret} onChange={(e) => setWhSecret(e.target.value)} className="flex-1 rounded border border-border-default bg-surface-base px-2 py-1 text-sm text-text-primary" />
                <button type="submit" className="rounded-lg bg-accent-primary px-3 py-1 text-xs font-medium text-white">Add</button>
              </div>
            </form>
          )}
          <div className="space-y-2">
            {webhooks.map((wh) => (
              <div key={wh.id} className="flex items-center justify-between rounded-lg border border-border-default/60 px-3 py-2 text-xs">
                <div>
                  <div className="font-medium text-text-primary">{wh.name} {wh.secret_hint ? <span className="text-text-secondary">({wh.secret_hint})</span> : null}</div>
                  <div className="font-mono text-text-secondary">{wh.target_url}</div>
                </div>
                {can('notifications:manage') && (
                  <button type="button" onClick={() => void deleteAlertWebhook(activeOrgId, wh.id).then(loadAll)} className="text-rose-400 hover:text-rose-300">
                    <Trash2 className="h-4 w-4" />
                  </button>
                )}
              </div>
            ))}
          </div>
        </Card>
      </div>

      <Card>
        <h2 className="mb-3 text-base font-semibold text-text-primary">Immutable Alert Transition History</h2>
        {history.length === 0 ? (
          <p className="text-sm text-text-secondary">No state transitions recorded yet.</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-border-default uppercase text-text-secondary">
                  <th className="py-2 pr-3">Time</th>
                  <th className="py-2 pr-3">Transition</th>
                  <th className="py-2 pr-3">Observed / Threshold</th>
                  <th className="py-2">Message</th>
                </tr>
              </thead>
              <tbody>
                {history.map((h) => (
                  <tr key={h.id} className="border-b border-border-default/40">
                    <td className="py-2 pr-3 font-mono text-text-secondary">{new Date(h.created_at).toLocaleString()}</td>
                    <td className="py-2 pr-3 font-mono text-text-primary">{h.from_state || 'new'} → {h.to_state}</td>
                    <td className="py-2 pr-3 font-mono">{h.observed_val.toFixed(2)} / {h.threshold}</td>
                    <td className="py-2 text-text-secondary">{h.message}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>
    </div>
  )
}
