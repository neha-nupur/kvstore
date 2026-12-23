import { useCallback, useEffect, useState } from 'react'
import { CheckCircle2, Database, RefreshCw, Server, ShieldAlert } from 'lucide-react'
import { getHealth, getVersion, HealthResponse, VersionResponse } from '../api/client'
import { Badge, Card, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useAuth } from '../context/AuthContext'

function greeting() {
  const h = new Date().getHours()
  if (h < 12) return 'Good morning'
  if (h < 18) return 'Good afternoon'
  return 'Good evening'
}

export function OverviewPage() {
  const { user } = useAuth()
  const [health, setHealth] = useState<HealthResponse | null>(null)
  const [version, setVersion] = useState<VersionResponse | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  const load = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      const [h, v] = await Promise.all([getHealth(), getVersion()])
      setHealth(h)
      setVersion(v)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unknown error')
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void load()
  }, [load])

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">
            {user ? `${greeting()}, ${user.name}` : 'Control Plane Overview'}
          </h1>
          <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
            Live Control Plane &amp; Data Plane telemetry from <code className="font-mono">/api/v2/health</code> and <code className="font-mono">/api/v2/version</code>
          </p>
        </div>
        <button
          type="button"
          onClick={() => void load()}
          className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db]"
        >
          <RefreshCw className="h-3.5 w-3.5" />
          Refresh
        </button>
      </div>

      {error && <ErrorBanner message={error} onRetry={() => void load()} />}

      <div className="grid gap-4 md:grid-cols-3">
        <Card title="Control Plane Status" subtitle="kvcontrol HTTP API">
          {loading ? (
            <LoadingSkeleton rows={2} />
          ) : health ? (
            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <span className="text-xs text-slate-500 dark:text-slate-400">State</span>
                <Badge tone={health.status === 'ok' ? 'success' : 'error'}>
                  <CheckCircle2 className="h-3 w-3" />
                  {health.status.toUpperCase()}
                </Badge>
              </div>
              <div className="flex items-center justify-between text-xs">
                <span className="text-slate-500 dark:text-slate-400">Uptime</span>
                <span className="font-mono">{health.uptime_seconds.toFixed(1)}s</span>
              </div>
              <div className="flex items-center justify-between text-xs">
                <span className="text-slate-500 dark:text-slate-400">API Version</span>
                <span className="font-mono">{health.api_version}</span>
              </div>
            </div>
          ) : (
            <p className="text-xs text-slate-500">Not available</p>
          )}
        </Card>

        <Card title="Metadata Database" subtitle="PostgreSQL / SQLite abstraction">
          {loading ? (
            <LoadingSkeleton rows={2} />
          ) : health ? (
            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <span className="text-xs text-slate-500 dark:text-slate-400">Driver</span>
                <Badge tone="info">
                  <Database className="h-3 w-3" />
                  {health.database.driver}
                </Badge>
              </div>
              <div className="flex items-center justify-between text-xs">
                <span className="text-slate-500 dark:text-slate-400">Connectivity</span>
                <span className="font-mono">
                  {health.database.connected ? 'connected' : 'disconnected'} ({health.database.latency_ms.toFixed(2)} ms)
                </span>
              </div>
              <div className="flex items-center justify-between text-xs">
                <span className="text-slate-500 dark:text-slate-400">Migrations Applied</span>
                <span className="font-mono">{health.database.migrations_applied}</span>
              </div>
            </div>
          ) : (
            <p className="text-xs text-slate-500">Not available</p>
          )}
        </Card>

        <Card title="Build & Runtime" subtitle="kvcontrol binary metadata">
          {loading ? (
            <LoadingSkeleton rows={2} />
          ) : version ? (
            <div className="space-y-2">
              <div className="flex items-center justify-between text-xs">
                <span className="text-slate-500 dark:text-slate-400">Service</span>
                <span className="font-mono">{version.service}</span>
              </div>
              <div className="flex items-center justify-between text-xs">
                <span className="text-slate-500 dark:text-slate-400">Version</span>
                <span className="font-mono">{version.version}</span>
              </div>
              <div className="flex items-center justify-between text-xs">
                <span className="text-slate-500 dark:text-slate-400">Go Runtime</span>
                <span className="font-mono">{version.go_version}</span>
              </div>
            </div>
          ) : (
            <p className="text-xs text-slate-500">Not available</p>
          )}
        </Card>
      </div>

      <div className="grid gap-4 md:grid-cols-2">
        <Card
          title="Multi-Tenancy, IAM & Client Auth"
          subtitle="Organizations, Projects, RBAC, MFA & Scoped Credentials"
          action={<Badge tone="success">Active</Badge>}
        >
          <div className="flex items-start gap-3 text-xs text-slate-500 dark:text-slate-400">
            <ShieldAlert className="mt-0.5 h-4 w-4 shrink-0 text-[#8B5CF6]" />
            <p>
              Tenant isolation, 9-role RBAC, TOTP MFA, session rotation, audit logging, and scoped Control Plane API keys are active. Scoped Data Plane client credentials can be issued and revoked per cluster while preserving offline node validation.
            </p>
          </div>
        </Card>

        <Card
          title="Data Plane Orchestration & Safety"
          subtitle="Cluster Health, Drift Detection & Reconciled Membership Ops"
          action={<Badge tone="info">Authoritative Raft</Badge>}
        >
          <div className="flex items-start gap-3 text-xs text-slate-500 dark:text-slate-400">
            <Server className="mt-0.5 h-4 w-4 shrink-0 text-[#22D3EE]" />
            <p>
              Cluster health polling, read-only metadata-vs-Raft drift detection, durable membership operations (<code className="font-mono">add_learner</code>, <code className="font-mono">promote_learner</code>, <code className="font-mono">remove_member</code>, <code className="font-mono">transfer_leadership</code>, <code className="font-mono">drain_member</code>), and background reconciliation are wired to <code className="font-mono">kvcontrol</code>. Backup/restore (Phase 7) and analytics/alerting (Phases 8+) remain upcoming.
            </p>
          </div>
        </Card>
      </div>
    </div>
  )
}
