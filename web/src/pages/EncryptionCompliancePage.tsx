import { FormEvent, useCallback, useEffect, useState } from 'react'
import { Download, Key, Lock, RefreshCw, ShieldCheck, Trash2, Webhook } from 'lucide-react'
import {
  AuditExportJob,
  ComplianceStatus,
  createAuditExport,
  createSIEMDestination,
  deleteSIEMDestination,
  EncryptionKey,
  EncryptionRotationJob,
  getComplianceStatus,
  getKMSConfig,
  KMSConfiguration,
  KMSProviderInfo,
  listAuditExports,
  listEncryptionKeys,
  listKMSProviders,
  listRotationJobs,
  listSIEMDestinations,
  rotateKMSKey,
  saveKMSConfig,
  SIEMDestination,
  updateAuditRetention,
  verifyAuditChain,
} from '../api/enterprise'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

export function EncryptionCompliancePage() {
  const { activeOrgId } = useWorkspace()
  const [loading, setLoading] = useState(false)
  const [err, setErr] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)

  const [providers, setProviders] = useState<KMSProviderInfo[]>([])
  const [kmsCfg, setKmsCfg] = useState<KMSConfiguration | null>(null)
  const [kmsKind, setKmsKind] = useState('local_dev')
  const [keys, setKeys] = useState<EncryptionKey[]>([])
  const [rotJobs, setRotJobs] = useState<EncryptionRotationJob[]>([])

  const [siemDests, setSiemDests] = useState<SIEMDestination[]>([])
  const [siemName, setSiemName] = useState('')
  const [siemKind, setSiemKind] = useState('https_webhook')
  const [siemFormat, setSiemFormat] = useState('json')
  const [siemEndpoint, setSiemEndpoint] = useState('')

  const [compliance, setCompliance] = useState<ComplianceStatus | null>(null)
  const [exports, setExports] = useState<AuditExportJob[]>([])
  const [retDays, setRetDays] = useState(365)

  const refresh = useCallback(async () => {
    if (!activeOrgId) return
    setLoading(true)
    setErr(null)
    try {
      const [pRes, cRes, kRes, rRes, sRes, compRes, exRes] = await Promise.all([
        listKMSProviders(activeOrgId),
        getKMSConfig(activeOrgId),
        listEncryptionKeys(activeOrgId),
        listRotationJobs(activeOrgId),
        listSIEMDestinations(activeOrgId),
        getComplianceStatus(activeOrgId),
        listAuditExports(activeOrgId),
      ])
      setProviders(pRes.providers ?? [])
      setKmsCfg(cRes)
      setKmsKind(cRes.provider_kind || 'local_dev')
      setKeys(kRes.items ?? [])
      setRotJobs(rRes.items ?? [])
      setSiemDests(sRes.items ?? [])
      setCompliance(compRes)
      setRetDays(compRes.retention_days || 365)
      setExports(exRes.items ?? [])
    } catch (e: any) {
      setErr(e?.message || 'Failed to load encryption & compliance state')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId])

  useEffect(() => {
    void refresh()
  }, [refresh])

  async function onSaveKMS(e: FormEvent) {
    e.preventDefault()
    if (!activeOrgId) return
    setErr(null)
    setNotice(null)
    try {
      const res = await saveKMSConfig(activeOrgId, { provider_kind: kmsKind, enabled: true })
      setNotice(res.available ? `KMS provider ${kmsKind} active.` : `KMS unavailable: ${res.error}`)
      await refresh()
    } catch (ex: any) {
      setErr(ex?.message || 'Failed to configure KMS')
    }
  }

  async function onCreateSIEM(e: FormEvent) {
    e.preventDefault()
    if (!activeOrgId) return
    setErr(null)
    try {
      await createSIEMDestination(activeOrgId, { name: siemName, kind: siemKind, format: siemFormat, endpoint: siemEndpoint })
      setSiemName('')
      setSiemEndpoint('')
      setNotice('SIEM destination created.')
      await refresh()
    } catch (ex: any) {
      setErr(ex?.message || 'Failed to create SIEM destination')
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="No Organization Selected" description="Select an organization to manage KMS, encryption rotation, SIEM, and compliance." />
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold text-slate-900 dark:text-slate-100">Encryption, KMS & Compliance</h1>
          <p className="text-xs text-slate-500 dark:text-slate-400">
            Envelope encryption key lifecycle, SIEM security event forwarding, tamper-evident audit verification, and retention exports.
          </p>
        </div>
        <button
          onClick={() => void refresh()}
          className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 px-3 py-1.5 text-xs font-medium text-slate-700 hover:bg-slate-50 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
        >
          <RefreshCw className="h-3.5 w-3.5" /> Refresh
        </button>
      </div>

      {err && <ErrorBanner message={err} />}
      {notice && (
        <div className="rounded-lg border border-emerald-200 bg-emerald-50 px-4 py-2.5 text-xs text-emerald-800 dark:border-emerald-900/50 dark:bg-emerald-950/30 dark:text-emerald-300">
          {notice}
        </div>
      )}

      {loading && !compliance ? (
        <LoadingSkeleton rows={4} />
      ) : (
        <>
          {compliance && (
            <Card
              title="Compliance Controls & Integrity Overview"
              subtitle={compliance.certifications_claimed}
              action={
                <button
                  onClick={async () => {
                    const res = await verifyAuditChain(activeOrgId)
                    setNotice(res.verified ? `Audit hash chain verified (${res.total_checked} linked records).` : `Chain broken at seq ${res.broken_at_seq}: ${res.reason}`)
                    await refresh()
                  }}
                  className="inline-flex items-center gap-1 rounded-lg bg-blue-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-blue-700"
                >
                  <ShieldCheck className="h-3.5 w-3.5" /> Verify Audit Chain
                </button>
              }
            >
              <div className="grid gap-3 sm:grid-cols-3 lg:grid-cols-6">
                {Object.entries(compliance.technical_controls).map(([k, v]) => (
                  <div key={k} className="rounded-lg border border-slate-200 p-2.5 text-xs dark:border-slate-800">
                    <div className="truncate font-medium text-slate-700 dark:text-slate-300">{k.replace(/_/g, ' ')}</div>
                    <div className="mt-1"><Badge tone={v ? 'success' : 'warning'}>{v ? 'active' : 'not configured'}</Badge></div>
                  </div>
                ))}
              </div>
              <div className="mt-3 flex flex-wrap items-center justify-between gap-3 border-t border-slate-100 pt-3 text-xs dark:border-slate-800">
                <div className="flex items-center gap-2">
                  <span>Retention (days):</span>
                  <input type="number" min={1} max={3650} value={retDays} onChange={(e) => setRetDays(Number(e.target.value))} className="w-20 rounded border border-slate-300 bg-transparent px-2 py-1 dark:border-slate-700" />
                  <button
                    onClick={async () => {
                      await updateAuditRetention(activeOrgId, retDays, true)
                      setNotice('Audit retention policy saved.')
                      await refresh()
                    }}
                    className="rounded border border-slate-300 px-2.5 py-1 hover:bg-slate-50 dark:border-slate-700"
                  >
                    Save Policy
                  </button>
                </div>
                <div className="flex gap-2">
                  {(['json', 'csv', 'cef'] as const).map((fmt) => (
                    <button
                      key={fmt}
                      onClick={async () => {
                        await createAuditExport(activeOrgId, fmt)
                        setNotice(`Audit ${fmt.toUpperCase()} export created.`)
                        await refresh()
                      }}
                      className="inline-flex items-center gap-1 rounded border border-slate-300 px-2.5 py-1 hover:bg-slate-50 dark:border-slate-700"
                    >
                      <Download className="h-3 w-3" /> Export {fmt.toUpperCase()}
                    </button>
                  ))}
                </div>
              </div>
            </Card>
          )}

          <div className="grid gap-6 lg:grid-cols-2">
            <Card
              title="Key Management Service (KMS) & Key Rotation"
              subtitle="Historical DEKs stay retained across rotations so older WALs, snapshots, and backups remain readable."
              action={
                <button
                  onClick={async () => {
                    const j = await rotateKMSKey(activeOrgId)
                    setNotice(`Key rotation ${j.status}: ${j.from_key_id} -> ${j.to_key_id} (${j.processed_items} records).`)
                    await refresh()
                  }}
                  className="inline-flex items-center gap-1 rounded-lg bg-slate-900 px-3 py-1.5 text-xs font-medium text-white hover:bg-slate-800 dark:bg-blue-600"
                >
                  <Key className="h-3.5 w-3.5" /> Rotate Key
                </button>
              }
            >
              <form onSubmit={onSaveKMS} className="mb-4 flex gap-2 text-xs">
                <select value={kmsKind} onChange={(e) => setKmsKind(e.target.value)} className="flex-1 rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700">
                  {providers.map((p) => (
                    <option key={p.kind} value={p.kind}>
                      {p.kind} ({p.available ? 'available' : 'unavailable'})
                    </option>
                  ))}
                </select>
                <button type="submit" className="rounded-lg bg-blue-600 px-3 py-2 font-medium text-white hover:bg-blue-700">Apply Provider</button>
              </form>
              {kmsCfg && (
                <div className="mb-3 flex items-center gap-2 text-xs">
                  <Lock className="h-3.5 w-3.5 text-slate-500" />
                  <span>Active: <strong>{kmsCfg.provider_kind}</strong></span>
                  <Badge tone={kmsCfg.status === 'configured' ? 'success' : 'warning'}>{kmsCfg.status}</Badge>
                  {kmsCfg.active_key_id && <code className="text-slate-500">{kmsCfg.active_key_id} (v{kmsCfg.key_version})</code>}
                </div>
              )}
              <div className="space-y-1.5 text-xs">
                {keys.map((k) => (
                  <div key={k.id} className="flex items-center justify-between rounded border border-slate-200 px-2.5 py-1.5 dark:border-slate-800">
                    <span className="font-mono">{k.key_id} (v{k.version} · {k.algorithm})</span>
                    <Badge tone={k.state === 'active' ? 'success' : k.state === 'retained' ? 'info' : 'neutral'}>{k.state}</Badge>
                  </div>
                ))}
                {rotJobs.slice(0, 3).map((j) => (
                  <div key={j.id} className="text-[11px] text-slate-500">
                    Rotation {j.from_key_id} → {j.to_key_id}: {j.status} ({j.processed_items}/{j.total_items})
                  </div>
                ))}
              </div>
            </Card>

            <Card title="SIEM Destinations & Audit Exports" subtitle="Bounded async forwarding over SSRF-validated HTTPS or Syslog (JSON / CEF).">
              <form onSubmit={onCreateSIEM} className="mb-4 space-y-2 text-xs">
                <div className="grid grid-cols-3 gap-2">
                  <input required value={siemName} onChange={(e) => setSiemName(e.target.value)} placeholder="Destination name" className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700" />
                  <select value={siemKind} onChange={(e) => setSiemKind(e.target.value)} className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700">
                    <option value="https_webhook">HTTPS Webhook</option>
                    <option value="syslog">Syslog (TCP/TLS/UDP)</option>
                  </select>
                  <select value={siemFormat} onChange={(e) => setSiemFormat(e.target.value)} className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700">
                    <option value="json">JSON</option>
                    <option value="cef">ArcSight CEF</option>
                  </select>
                </div>
                <div className="flex gap-2">
                  <input required value={siemEndpoint} onChange={(e) => setSiemEndpoint(e.target.value)} placeholder="https://siem.corp/ingest or siem.corp:6514" className="flex-1 rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700" />
                  <button type="submit" className="inline-flex items-center gap-1 rounded-lg bg-blue-600 px-3 py-1.5 font-medium text-white hover:bg-blue-700">
                    <Webhook className="h-3.5 w-3.5" /> Add
                  </button>
                </div>
              </form>
              <div className="space-y-2 text-xs">
                {siemDests.map((d) => (
                  <div key={d.id} className="flex items-center justify-between rounded-lg border border-slate-200 px-3 py-2 dark:border-slate-800">
                    <div>
                      <div className="font-medium">{d.name} ({d.kind} · {d.format})</div>
                      <div className="text-slate-500">{d.endpoint} · sent: {d.delivered_count} / failed: {d.failed_count}</div>
                    </div>
                    <button onClick={async () => { await deleteSIEMDestination(activeOrgId, d.id); await refresh() }} className="text-red-500 hover:text-red-700">
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                ))}
                {exports.slice(0, 4).map((ex) => (
                  <div key={ex.id} className="flex items-center justify-between rounded border border-slate-200 px-2.5 py-1.5 dark:border-slate-800">
                    <span>Export {ex.format.toUpperCase()} · {ex.record_count} records · sha256:{ex.digest_sha256.slice(0, 12)}...</span>
                    <Badge tone="success">{ex.status}</Badge>
                  </div>
                ))}
              </div>
            </Card>
          </div>
        </>
      )}
    </div>
  )
}
