import { FormEvent, useCallback, useEffect, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import {
  Archive,
  CheckCircle2,
  HardDriveDownload,
  Play,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  ShieldCheck,
  Trash2,
} from 'lucide-react'
import {
  BackupObservability,
  BackupPolicy,
  BackupRecord,
  cancelRestore,
  enforceBackupRetention,
  executeRestore,
  getBackupObservability,
  getBackupPolicy,
  listBackups,
  listRestores,
  RestoreOperation,
  RetentionResult,
  triggerBackup,
  upsertBackupPolicy,
  verifyBackup,
} from '../api/backups'
import { Cluster, listClusters } from '../api/clusters'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

function backupTone(status: string): 'success' | 'warning' | 'error' | 'violet' | 'neutral' {
  switch (status) {
    case 'verified':
    case 'completed':
      return 'success'
    case 'running':
    case 'verifying':
    case 'validating':
    case 'restoring':
    case 'validated':
      return 'violet'
    case 'pending':
    case 'requested':
    case 'expired':
      return 'warning'
    case 'failed':
      return 'error'
    default:
      return 'neutral'
  }
}

function fmtBytes(n: number): string {
  if (!n || n <= 0) return '0 B'
  if (n < 1024) return `${n} B`
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`
  return `${(n / (1024 * 1024)).toFixed(2)} MiB`
}

export function BackupsPage() {
  const { activeOrgId } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)
  const [searchParams, setSearchParams] = useSearchParams()

  const [clusters, setClusters] = useState<Cluster[]>([])
  const [selectedClusterId, setSelectedClusterId] = useState<string>(searchParams.get('clusterId') ?? '')
  const [backups, setBackups] = useState<BackupRecord[]>([])
  const [restores, setRestores] = useState<RestoreOperation[]>([])
  const [obs, setObs] = useState<BackupObservability | null>(null)
  const [, setPolicy] = useState<BackupPolicy | null>(null)
  const [policyConfigured, setPolicyConfigured] = useState(false)
  const [retentionPreview, setRetentionPreview] = useState<RetentionResult | null>(null)

  const [loading, setLoading] = useState(false)
  const [actionBusy, setActionBusy] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  // Policy form state
  const [polEnabled, setPolEnabled] = useState(true)
  const [polFullMin, setPolFullMin] = useState(1440)
  const [polIncMin, setPolIncMin] = useState(60)
  const [polVerifyMin, setPolVerifyMin] = useState(360)
  const [polRetDays, setPolRetDays] = useState(30)
  const [polKeepFull, setPolKeepFull] = useState(3)
  const [polRPO, setPolRPO] = useState(3600)
  const [polRTO, setPolRTO] = useState(900)

  // Restore modal state
  const [restoreTarget, setRestoreTarget] = useState<BackupRecord | null>(null)
  const [restoreMode, setRestoreMode] = useState<'validation_only' | 'single_node' | 'node_replacement'>('validation_only')
  const [restoreDir, setRestoreDir] = useState('')
  const [restoreIndex, setRestoreIndex] = useState('')
  const [restoreNodeId, setRestoreNodeId] = useState('1')
  const [restoreConfirm, setRestoreConfirm] = useState(false)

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
      const [bRes, rRes, oRes, pRes] = await Promise.all([
        listBackups(activeOrgId, selectedClusterId),
        listRestores(activeOrgId, selectedClusterId),
        getBackupObservability(activeOrgId, selectedClusterId),
        getBackupPolicy(activeOrgId, selectedClusterId),
      ])
      setBackups(bRes.items)
      setRestores(rRes.items)
      setObs(oRes)
      setPolicyConfigured(pRes.configured)
      if (pRes.configured && pRes.policy) {
        const p = pRes.policy
        setPolicy(p)
        setPolEnabled(p.enabled)
        setPolFullMin(p.full_interval_minutes)
        setPolIncMin(p.incremental_interval_minutes)
        setPolVerifyMin(p.verify_interval_minutes)
        setPolRetDays(p.retention_days)
        setPolKeepFull(p.keep_last_full)
        setPolRPO(p.rpo_target_seconds)
        setPolRTO(p.rto_target_seconds)
      } else {
        setPolicy(null)
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load backup telemetry')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, selectedClusterId])

  useEffect(() => {
    void loadAll()
  }, [loadAll])

  const handleClusterSelect = (id: string) => {
    setSelectedClusterId(id)
    setRetentionPreview(null)
    setSearchParams(id ? { clusterId: id } : {})
  }

  const handleTriggerBackup = async (kind: 'full' | 'incremental' | 'sharded_cluster') => {
    if (!activeOrgId || !selectedClusterId) return
    setActionBusy(kind)
    setError(null)
    try {
      await triggerBackup(activeOrgId, selectedClusterId, {
        backup_type: kind,
        idempotency_key: `ui-${kind}-${Date.now()}`,
      })
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : `Failed to run ${kind} backup`)
    } finally {
      setActionBusy(null)
    }
  }

  const handleVerify = async (backupId: string) => {
    if (!activeOrgId || !selectedClusterId) return
    setActionBusy(`verify-${backupId}`)
    setError(null)
    try {
      await verifyBackup(activeOrgId, selectedClusterId, backupId)
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Verification failed')
    } finally {
      setActionBusy(null)
    }
  }

  const handleSavePolicy = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !selectedClusterId) return
    setActionBusy('policy')
    setError(null)
    try {
      await upsertBackupPolicy(activeOrgId, selectedClusterId, {
        name: 'default',
        enabled: polEnabled,
        full_interval_minutes: Number(polFullMin),
        incremental_interval_minutes: Number(polIncMin),
        verify_interval_minutes: Number(polVerifyMin),
        retention_days: Number(polRetDays),
        keep_last_full: Number(polKeepFull),
        rpo_target_seconds: Number(polRPO),
        rto_target_seconds: Number(polRTO),
        storage_backend: 'local',
      })
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to save backup policy')
    } finally {
      setActionBusy(null)
    }
  }

  const handleRetention = async (dryRun: boolean) => {
    if (!activeOrgId || !selectedClusterId) return
    setActionBusy(dryRun ? 'ret-dry' : 'ret-run')
    setError(null)
    try {
      const res = await enforceBackupRetention(activeOrgId, selectedClusterId, dryRun)
      setRetentionPreview(res)
      if (!dryRun) {
        await loadAll()
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Retention evaluation failed')
    } finally {
      setActionBusy(null)
    }
  }

  const handleSubmitRestore = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !selectedClusterId || !restoreTarget) return
    setActionBusy('restore')
    setError(null)
    try {
      await executeRestore(activeOrgId, selectedClusterId, {
        backup_id: restoreTarget.id,
        mode: restoreMode,
        target_dir: restoreMode === 'validation_only' ? undefined : restoreDir.trim(),
        target_node_id: Number(restoreNodeId) || 1,
        target_index: restoreIndex.trim() ? Number(restoreIndex) : undefined,
        operator_confirmed: restoreMode === 'validation_only' ? true : restoreConfirm,
        validate_only: restoreMode === 'validation_only',
        idempotency_key: `ui-rst-${Date.now()}`,
      })
      setRestoreTarget(null)
      setRestoreConfirm(false)
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Restore workflow failed')
    } finally {
      setActionBusy(null)
    }
  }

  const handleCancelRestore = async (restoreId: string) => {
    if (!activeOrgId || !selectedClusterId) return
    setActionBusy(`cancel-${restoreId}`)
    try {
      await cancelRestore(activeOrgId, selectedClusterId, restoreId)
      await loadAll()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Cancel failed')
    } finally {
      setActionBusy(null)
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="No organization selected" description="Select an organization to manage cluster backups and disaster recovery." />
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="flex items-center gap-2 text-xl font-semibold tracking-tight text-slate-900 dark:text-slate-100">
            <Archive className="h-5 w-5 text-[#14B8A6]" />
            Backups &amp; Disaster Recovery
          </h1>
          <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
            AES-256-GCM encrypted Raft snapshots, contiguous WAL chains, verified isolated PITR &amp; cluster restore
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
              View Cluster
            </Link>
          )}
        </div>
      </div>

      {error && <ErrorBanner title="Backup Subsystem Error" message={error} />}

      {!selectedClusterId ? (
        <EmptyState
          title="No cluster selected"
          description="Register a cluster first, or pick a cluster from the selector above to inspect backups and policies."
        />
      ) : loading && !obs ? (
        <LoadingSkeleton rows={4} />
      ) : (
        <>
          {/* RPO / RTO Observability Banner */}
          {obs && (
            <div className="grid gap-4 md:grid-cols-4">
              <Card title="Verified Backups">
                <div className="text-2xl font-bold text-slate-900 dark:text-slate-100">
                  {obs.verified_backups} <span className="text-xs font-normal text-slate-500">/ {obs.total_backups} total</span>
                </div>
                <div className="mt-1 text-xs text-slate-500 dark:text-slate-400">
                  Stored: {fmtBytes(obs.total_stored_bytes)} · Failed: {obs.failed_backups}
                </div>
              </Card>

              <Card title="Measured RPO Lag">
                <div className="flex items-center gap-2">
                  <span className="text-2xl font-bold text-slate-900 dark:text-slate-100">
                    {obs.measured_rpo_lag_seconds !== undefined ? `${obs.measured_rpo_lag_seconds}s` : 'No verified backup'}
                  </span>
                  {obs.rpo_breached && <Badge tone="error">RPO Alert</Badge>}
                </div>
                <div className="mt-1 text-xs text-slate-500 dark:text-slate-400">
                  {obs.rpo_target_seconds ? `Target <= ${obs.rpo_target_seconds}s` : 'No policy target set'}
                </div>
              </Card>

              <Card title="Last Verified Boundary">
                <div className="text-sm font-semibold text-slate-900 dark:text-slate-100">
                  {obs.latest_verified_id ? `Snap #${obs.latest_snapshot_index ?? 0} · WAL #${obs.latest_wal_end_index ?? 0}` : 'None'}
                </div>
                <div className="mt-1 truncate font-mono text-[11px] text-slate-500 dark:text-slate-400">
                  {obs.latest_verified_id || 'Trigger a full backup to establish baseline'}
                </div>
              </Card>

              <Card title="Storage &amp; Measured RTO">
                <div className="flex items-center gap-2">
                  <Badge tone={obs.storage_healthy ? 'success' : 'error'}>
                    {obs.storage_healthy ? 'Storage OK' : 'Storage Issue'}
                  </Badge>
                </div>
                <div className="mt-1.5 text-xs text-slate-500 dark:text-slate-400">
                  {obs.storage_status}
                  {obs.last_restore_rto_seconds !== undefined ? ` · Last RTO ${obs.last_restore_rto_seconds.toFixed(2)}s` : ''}
                </div>
              </Card>
            </div>
          )}

          {obs?.alerts && obs.alerts.length > 0 && (
            <div className="rounded-xl border border-amber-300 bg-amber-50 p-3 text-xs text-amber-900 dark:border-amber-500/40 dark:bg-amber-500/10 dark:text-amber-200">
              <div className="flex items-center gap-1.5 font-semibold">
                <ShieldAlert className="h-4 w-4" /> Backup &amp; RPO Alerts
              </div>
              <ul className="mt-1 list-disc pl-5">
                {obs.alerts.map((a, i) => (
                  <li key={i}>{a}</li>
                ))}
              </ul>
            </div>
          )}

          {/* Actions & Catalog */}
          <Card
            title="Backup Catalog &amp; Snapshots"
            action={
              can('backup:create') && (
                <div className="flex flex-wrap gap-2">
                  <button
                    type="button"
                    disabled={actionBusy !== null}
                    onClick={() => void handleTriggerBackup('full')}
                    className="inline-flex items-center gap-1.5 rounded-lg bg-[#14B8A6] px-3 py-1.5 text-xs font-semibold text-slate-950 hover:bg-[#0D9488] disabled:opacity-50"
                  >
                    <Play className="h-3.5 w-3.5" /> {actionBusy === 'full' ? 'Backing up…' : 'Full Backup'}
                  </button>
                  <button
                    type="button"
                    disabled={actionBusy !== null}
                    onClick={() => void handleTriggerBackup('incremental')}
                    className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 disabled:opacity-50 dark:border-slate-700 dark:hover:bg-slate-800"
                  >
                    Incremental WAL
                  </button>
                  <button
                    type="button"
                    disabled={actionBusy !== null}
                    onClick={() => void handleTriggerBackup('sharded_cluster')}
                    className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 disabled:opacity-50 dark:border-slate-700 dark:hover:bg-slate-800"
                  >
                    Sharded Cluster
                  </button>
                </div>
              )
            }
          >
            {backups.length === 0 ? (
              <EmptyState
                title="No backups recorded yet"
                description="Create a verified Full Backup to anchor incremental WAL chains and enable PITR validation."
              />
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead>
                    <tr className="border-b border-slate-200 text-slate-500 dark:border-slate-800 dark:text-slate-400">
                      <th className="py-2 pr-3">ID</th>
                      <th className="py-2 pr-3">Type</th>
                      <th className="py-2 pr-3">Status</th>
                      <th className="py-2 pr-3">Raft Boundary</th>
                      <th className="py-2 pr-3">Key / Enc</th>
                      <th className="py-2 pr-3">Size</th>
                      <th className="py-2 pr-3">Completed</th>
                      <th className="py-2 text-right">Actions</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100 dark:divide-slate-800/80">
                    {backups.map((b) => (
                      <tr key={b.id}>
                        <td className="py-2.5 pr-3 font-mono text-[11px]">{b.id}</td>
                        <td className="py-2.5 pr-3">
                          <Badge tone="neutral">{b.backup_type}</Badge>
                        </td>
                        <td className="py-2.5 pr-3">
                          <Badge tone={backupTone(b.status)}>{b.status}</Badge>
                          {b.failure_reason && (
                            <div className="mt-0.5 max-w-xs truncate text-[10px] text-[#EF4444]" title={b.failure_reason}>
                              {b.failure_reason}
                            </div>
                          )}
                        </td>
                        <td className="py-2.5 pr-3 font-mono text-[11px]">
                          snap #{b.snapshot_index} · wal {b.wal_start_index}..{b.wal_end_index}
                        </td>
                        <td className="py-2.5 pr-3 text-[11px]">
                          {b.encryption_key_id || '—'} · {b.compression_algo}
                        </td>
                        <td className="py-2.5 pr-3">{fmtBytes(b.size_bytes)}</td>
                        <td className="py-2.5 pr-3 text-[11px] text-slate-500">
                          {b.completed_at ? new Date(b.completed_at).toLocaleString() : '—'}
                        </td>
                        <td className="py-2.5 text-right">
                          <div className="inline-flex gap-1.5">
                            {can('backup:verify') && (
                              <button
                                type="button"
                                disabled={actionBusy !== null}
                                onClick={() => void handleVerify(b.id)}
                                className="inline-flex items-center gap-1 rounded border border-slate-300 px-2 py-1 text-[11px] hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
                              >
                                <ShieldCheck className="h-3 w-3" /> Verify
                              </button>
                            )}
                            {b.status === 'verified' && can('restore:validate') && (
                              <button
                                type="button"
                                onClick={() => {
                                  setRestoreTarget(b)
                                  setRestoreMode('validation_only')
                                  setRestoreConfirm(false)
                                }}
                                className="inline-flex items-center gap-1 rounded border border-[#14B8A6]/40 px-2 py-1 text-[11px] text-[#0F766E] hover:bg-[#14B8A6]/10 dark:text-[#2DD4BF]"
                              >
                                <HardDriveDownload className="h-3 w-3" /> Restore / Validate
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

          <div className="grid gap-6 lg:grid-cols-2">
            {/* Automated Policy & Retention */}
            <Card
              title="Automated Policy &amp; Retention"
              action={
                can('backup:retention:manage') && (
                  <div className="flex gap-2">
                    <button
                      type="button"
                      disabled={actionBusy !== null}
                      onClick={() => void handleRetention(true)}
                      className="rounded border border-slate-300 px-2.5 py-1 text-[11px] font-medium hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
                    >
                      Retention Dry-Run
                    </button>
                    <button
                      type="button"
                      disabled={actionBusy !== null}
                      onClick={() => void handleRetention(false)}
                      className="inline-flex items-center gap-1 rounded border border-[#EF4444]/40 px-2.5 py-1 text-[11px] font-medium text-[#EF4444] hover:bg-[#EF4444]/10"
                    >
                      <Trash2 className="h-3 w-3" /> Prune Expired
                    </button>
                  </div>
                )
              }
            >
              <form onSubmit={handleSavePolicy} className="space-y-3 text-xs">
                <div className="flex items-center justify-between">
                  <span className="text-slate-500 dark:text-slate-400">
                    {policyConfigured ? 'Scheduled policy active' : 'No saved policy yet (showing defaults)'}
                  </span>
                  <label className="inline-flex items-center gap-2 font-medium">
                    <input type="checkbox" checked={polEnabled} onChange={(e) => setPolEnabled(e.target.checked)} />
                    Enable Automated Schedule
                  </label>
                </div>
                <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Full (min)</span>
                    <input type="number" min={5} value={polFullMin} onChange={(e) => setPolFullMin(Number(e.target.value))} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Incremental (min)</span>
                    <input type="number" min={1} value={polIncMin} onChange={(e) => setPolIncMin(Number(e.target.value))} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Verify (min)</span>
                    <input type="number" min={5} value={polVerifyMin} onChange={(e) => setPolVerifyMin(Number(e.target.value))} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Retention (days)</span>
                    <input type="number" min={1} value={polRetDays} onChange={(e) => setPolRetDays(Number(e.target.value))} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                </div>
                <div className="grid grid-cols-3 gap-3">
                  <label className="block">
                    <span className="text-[11px] text-slate-500">Keep Last Full</span>
                    <input type="number" min={1} value={polKeepFull} onChange={(e) => setPolKeepFull(Number(e.target.value))} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                  <label className="block">
                    <span className="text-[11px] text-slate-500">RPO Target (s)</span>
                    <input type="number" min={60} value={polRPO} onChange={(e) => setPolRPO(Number(e.target.value))} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                  <label className="block">
                    <span className="text-[11px] text-slate-500">RTO Target (s)</span>
                    <input type="number" min={60} value={polRTO} onChange={(e) => setPolRTO(Number(e.target.value))} className="mt-1 w-full rounded border border-slate-300 px-2 py-1 dark:border-slate-700 dark:bg-[#0B1220]" />
                  </label>
                </div>
                {can('backup:policy:manage') && (
                  <button
                    type="submit"
                    disabled={actionBusy === 'policy'}
                    className="rounded-lg bg-slate-900 px-3 py-1.5 text-xs font-semibold text-white hover:bg-slate-800 dark:bg-slate-100 dark:text-slate-900"
                  >
                    Save Policy
                  </button>
                )}
              </form>

              {retentionPreview && (
                <div className="mt-4 rounded-lg border border-slate-200 p-3 text-[11px] dark:border-slate-800">
                  <div className="font-semibold">
                    {retentionPreview.dry_run ? 'Dry-Run Evaluation' : 'Retention Enforced'} · Kept {retentionPreview.kept_count} ·{' '}
                    {retentionPreview.dry_run ? 'Eligible' : 'Pruned'} {retentionPreview.pruned_ids.length}
                  </div>
                  <div className="mt-1.5 max-h-36 space-y-1 overflow-y-auto">
                    {retentionPreview.candidates?.map((c) => (
                      <div key={c.backup_id} className="flex items-center justify-between gap-2">
                        <span className="font-mono">{c.backup_id}</span>
                        <span className="text-slate-500">
                          <strong>{c.action}</strong> — {c.reason}
                        </span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </Card>

            {/* Restore History */}
            <Card title="Restore &amp; Validation History">
              {restores.length === 0 ? (
                <EmptyState
                  title="No restore runs yet"
                  description="Run validation-only checks or isolated restores from any verified backup row."
                />
              ) : (
                <div className="space-y-2 text-xs">
                  {restores.map((r) => (
                    <div
                      key={r.id}
                      className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-200 p-2.5 dark:border-slate-800"
                    >
                      <div>
                        <div className="flex items-center gap-2">
                          <span className="font-mono text-[11px] font-semibold">{r.id}</span>
                          <Badge tone="neutral">{r.mode}</Badge>
                          <Badge tone={backupTone(r.status)}>{r.status}</Badge>
                        </div>
                        <div className="mt-1 text-[11px] text-slate-500">
                          Backup: <span className="font-mono">{r.backup_id}</span>
                          {r.target_index ? ` · PITR Index #${r.target_index}` : ''}
                          {r.target_dir ? ` · Target: ${r.target_dir}` : ''}
                        </div>
                        {r.failure_reason && <div className="mt-1 text-[11px] text-[#EF4444]">{r.failure_reason}</div>}
                      </div>
                      {(r.status === 'requested' || r.status === 'validating' || r.status === 'validated') && can('restore:validate') && (
                        <button
                          type="button"
                          onClick={() => void handleCancelRestore(r.id)}
                          className="inline-flex items-center gap-1 rounded border border-slate-300 px-2 py-1 text-[11px] hover:bg-slate-100 dark:border-slate-700"
                        >
                          <RotateCcw className="h-3 w-3" /> Cancel
                        </button>
                      )}
                      {r.status === 'completed' && (
                        <span className="inline-flex items-center gap-1 text-[11px] text-[#10B981]">
                          <CheckCircle2 className="h-3.5 w-3.5" /> Offline Verified
                        </span>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </Card>
          </div>
        </>
      )}

      {/* Restore / Dry-Run Modal */}
      {restoreTarget && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4" role="dialog" aria-modal="true">
          <form
            onSubmit={handleSubmitRestore}
            className="w-full max-w-md rounded-xl border border-slate-200 bg-white p-5 shadow-xl dark:border-slate-700 dark:bg-[#101828]"
          >
            <h2 className="text-sm font-semibold text-slate-900 dark:text-slate-100">
              Validate or Execute Restore
            </h2>
            <p className="mt-1 text-xs text-slate-500 dark:text-slate-400">
              Source backup: <span className="font-mono">{restoreTarget.id}</span> (snapshot #{restoreTarget.snapshot_index} .. wal #{restoreTarget.wal_end_index})
            </p>
            <div className="mt-3 space-y-3 text-xs">
              <label className="block">
                <span className="font-medium">Workflow Mode</span>
                <select
                  value={restoreMode}
                  onChange={(e) => setRestoreMode(e.target.value as 'validation_only' | 'single_node' | 'node_replacement')}
                  className="mt-1 w-full rounded border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                >
                  <option value="validation_only">validation_only (ephemeral offline verify, no target dir)</option>
                  {can('restore:execute') && <option value="single_node">single_node (isolated fresh target directory)</option>}
                  {can('restore:execute') && <option value="node_replacement">node_replacement (fresh replacement directory)</option>}
                </select>
              </label>

              {restoreMode !== 'validation_only' && (
                <>
                  <label className="block">
                    <span className="font-medium">Empty / New Target Directory</span>
                    <input
                      required
                      value={restoreDir}
                      onChange={(e) => setRestoreDir(e.target.value)}
                      placeholder="/tmp/kvstore-restore-1"
                      className="mt-1 w-full rounded border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                    />
                  </label>
                  <label className="block">
                    <span className="font-medium">Target Raft Node ID</span>
                    <input
                      type="number"
                      min={1}
                      value={restoreNodeId}
                      onChange={(e) => setRestoreNodeId(e.target.value)}
                      className="mt-1 w-full rounded border border-slate-300 px-2.5 py-1.5 dark:border-slate-700 dark:bg-[#0B1220]"
                    />
                  </label>
                </>
              )}

              <label className="block">
                <span className="font-medium">Optional PITR Raft Index Cutoff</span>
                <input
                  type="number"
                  min={restoreTarget.pitr_min_index || 0}
                  max={restoreTarget.pitr_max_index || undefined}
                  value={restoreIndex}
                  onChange={(e) => setRestoreIndex(e.target.value)}
                  placeholder={`${restoreTarget.pitr_min_index}..${restoreTarget.pitr_max_index}`}
                  className="mt-1 w-full rounded border border-slate-300 px-2.5 py-1.5 font-mono dark:border-slate-700 dark:bg-[#0B1220]"
                />
              </label>

              {restoreMode !== 'validation_only' && (
                <label className="flex items-start gap-2 rounded border border-amber-300 bg-amber-50 p-2 text-[11px] text-amber-900 dark:border-amber-500/40 dark:bg-amber-500/10 dark:text-amber-200">
                  <input type="checkbox" checked={restoreConfirm} onChange={(e) => setRestoreConfirm(e.target.checked)} />
                  <span>
                    I confirm this restores into an isolated empty directory and never overwrites a live production data directory.
                  </span>
                </label>
              )}
            </div>
            <div className="mt-4 flex justify-end gap-2">
              <button
                type="button"
                onClick={() => setRestoreTarget(null)}
                className="rounded border border-slate-300 px-3 py-1.5 text-xs dark:border-slate-700"
              >
                Cancel
              </button>
              <button
                type="submit"
                disabled={actionBusy === 'restore' || (restoreMode !== 'validation_only' && !restoreConfirm)}
                className="rounded bg-[#14B8A6] px-3 py-1.5 text-xs font-semibold text-slate-950 disabled:opacity-50"
              >
                {actionBusy === 'restore' ? 'Running…' : restoreMode === 'validation_only' ? 'Run Dry-Run Validation' : 'Execute Isolated Restore'}
              </button>
            </div>
          </form>
        </div>
      )}
    </div>
  )
}
