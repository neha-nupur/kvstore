import { FormEvent, useCallback, useEffect, useState } from 'react'
import { useNavigate, useParams } from 'react-router-dom'
import {
  deleteOrg,
  getOrg,
  getQuotas,
  Organization,
  QuotaReport,
  updateOrg,
  updateQuotas,
} from '../api/tenancy'
import { ConfirmDialog } from '../components/ConfirmDialog'
import { Badge, Card, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

export function OrganizationDetailPage() {
  const { orgId = '' } = useParams()
  const navigate = useNavigate()
  const { refreshWorkspace } = useWorkspace()

  const [org, setOrg] = useState<Organization | null>(null)
  const [quotaRep, setQuotaRep] = useState<QuotaReport | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)

  const [name, setName] = useState('')
  const [description, setDescription] = useState('')
  const [logoUrl, setLogoUrl] = useState('')
  const [plan, setPlan] = useState('free')
  const [status, setStatus] = useState<Organization['status']>('active')
  const [retentionDays, setRetentionDays] = useState(30)

  const [maxProjects, setMaxProjects] = useState(10)
  const [maxTeamMembers, setMaxTeamMembers] = useState(50)
  const [confirmDelete, setConfirmDelete] = useState(false)
  const [busy, setBusy] = useState(false)

  const load = useCallback(async () => {
    if (!orgId) return
    setLoading(true)
    setError(null)
    try {
      const [o, q] = await Promise.all([getOrg(orgId), getQuotas(orgId)])
      setOrg(o)
      setName(o.name)
      setDescription(o.description)
      setLogoUrl(o.logo_url)
      setPlan(o.plan)
      setStatus(o.status)
      setRetentionDays(o.retention_days)
      setQuotaRep(q)
      setMaxProjects(q.quotas.max_projects)
      setMaxTeamMembers(q.quotas.max_team_members)
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load organization')
    } finally {
      setLoading(false)
    }
  }, [orgId])

  useEffect(() => {
    void load()
  }, [load])

  const handleSaveSettings = async (e: FormEvent) => {
    e.preventDefault()
    setBusy(true)
    setNotice(null)
    setError(null)
    try {
      const updated = await updateOrg(orgId, {
        name: name.trim(),
        description: description.trim(),
        logo_url: logoUrl.trim(),
        plan,
        status,
        retention_days: Number(retentionDays),
      })
      setOrg(updated)
      setNotice('Organization settings saved.')
      await refreshWorkspace()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to update organization')
    } finally {
      setBusy(false)
    }
  }

  const handleSaveQuotas = async (e: FormEvent) => {
    e.preventDefault()
    setBusy(true)
    setNotice(null)
    setError(null)
    try {
      await updateQuotas(orgId, {
        max_projects: Number(maxProjects),
        max_team_members: Number(maxTeamMembers),
      })
      setNotice('Organization quotas updated.')
      await load()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to update quotas')
    } finally {
      setBusy(false)
    }
  }

  const handleDelete = async () => {
    setBusy(true)
    setError(null)
    try {
      await deleteOrg(orgId, false)
      setConfirmDelete(false)
      await refreshWorkspace()
      navigate('/organizations')
    } catch (err) {
      setConfirmDelete(false)
      setError(err instanceof Error ? err.message : 'Failed to delete organization')
    } finally {
      setBusy(false)
    }
  }

  if (loading) return <Card><LoadingSkeleton rows={5} /></Card>
  if (error && !org) return <ErrorBanner message={error} onRetry={() => void load()} />
  if (!org) return null

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <div className="flex items-center gap-2">
            <h1 className="text-xl font-semibold tracking-tight">{org.name}</h1>
            <Badge tone={org.status === 'active' ? 'success' : 'warning'}>{org.status}</Badge>
          </div>
          <p className="mt-0.5 font-mono text-xs text-slate-500">
            {org.id} · slug: {org.slug}
          </p>
        </div>
        <button
          type="button"
          onClick={() => setConfirmDelete(true)}
          className="rounded-lg border border-red-300 px-3 py-1.5 text-xs font-medium text-[#EF4444] hover:bg-red-50 dark:border-red-500/40 dark:hover:bg-red-500/10"
        >
          Delete Organization
        </button>
      </div>

      {error && <ErrorBanner message={error} />}
      {notice && (
        <div className="rounded-xl border border-emerald-300 bg-emerald-50 px-4 py-2.5 text-xs text-emerald-800 dark:border-emerald-500/40 dark:bg-emerald-500/10 dark:text-emerald-300">
          {notice}
        </div>
      )}

      <div className="grid gap-6 lg:grid-cols-2">
        <Card title="Organization Settings" subtitle="Profile, branding, retention, and lifecycle status">
          <form onSubmit={handleSaveSettings} className="space-y-3">
            <div>
              <label className="mb-1 block text-xs font-medium">Name</label>
              <input
                type="text"
                value={name}
                onChange={(e) => setName(e.target.value)}
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <div>
              <label className="mb-1 block text-xs font-medium">Description</label>
              <input
                type="text"
                value={description}
                onChange={(e) => setDescription(e.target.value)}
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div>
                <label className="mb-1 block text-xs font-medium">Plan</label>
                <select
                  value={plan}
                  onChange={(e) => setPlan(e.target.value)}
                  className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
                >
                  <option value="free">Free</option>
                  <option value="startup">Startup</option>
                  <option value="enterprise">Enterprise</option>
                </select>
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium">Status</label>
                <select
                  value={status}
                  onChange={(e) => setStatus(e.target.value as Organization['status'])}
                  className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
                >
                  <option value="active">Active</option>
                  <option value="archived">Archived</option>
                  <option value="deactivated">Deactivated</option>
                </select>
              </div>
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div>
                <label className="mb-1 block text-xs font-medium">Logo URL</label>
                <input
                  type="url"
                  value={logoUrl}
                  onChange={(e) => setLogoUrl(e.target.value)}
                  className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium">Retention (days)</label>
                <input
                  type="number"
                  min={1}
                  max={3650}
                  value={retentionDays}
                  onChange={(e) => setRetentionDays(Number(e.target.value))}
                  className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
                />
              </div>
            </div>
            <div className="pt-2">
              <button
                type="submit"
                disabled={busy}
                className="rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
              >
                Save Settings
              </button>
            </div>
          </form>
        </Card>

        <Card title="Quotas & Measured Usage" subtitle="Configured limits vs real measured counts">
          {quotaRep && (
            <div className="space-y-4">
              <div className="divide-y divide-slate-200 text-xs dark:divide-slate-800">
                <div className="flex justify-between py-2">
                  <span>Projects</span>
                  <span className="font-mono">{quotaRep.usage.projects_count} / {quotaRep.quotas.max_projects}</span>
                </div>
                <div className="flex justify-between py-2">
                  <span>Environments</span>
                  <span className="font-mono">{quotaRep.usage.environments_count}</span>
                </div>
                <div className="flex justify-between py-2">
                  <span>Teams / Members</span>
                  <span className="font-mono">{quotaRep.usage.teams_count} teams · {quotaRep.usage.team_members_count} / {quotaRep.quotas.max_team_members} members</span>
                </div>
                <div className="flex justify-between py-2 text-slate-500">
                  <span>Clusters / Nodes (Phase 4–5)</span>
                  <span className="font-mono">
                    {quotaRep.usage.clusters_count ?? 'Not available'} / {quotaRep.quotas.max_clusters}
                  </span>
                </div>
                <div className="flex justify-between py-2 text-slate-500">
                  <span>Storage Bytes (Phase 8)</span>
                  <span className="font-mono">{quotaRep.usage.storage_bytes ?? 'Not available'}</span>
                </div>
              </div>

              <form onSubmit={handleSaveQuotas} className="grid grid-cols-2 gap-3 border-t border-slate-200 pt-3 dark:border-slate-800">
                <div>
                  <label className="mb-1 block text-xs font-medium">Max Projects</label>
                  <input
                    type="number"
                    min={0}
                    value={maxProjects}
                    onChange={(e) => setMaxProjects(Number(e.target.value))}
                    className="w-full rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
                  />
                </div>
                <div>
                  <label className="mb-1 block text-xs font-medium">Max Team Members</label>
                  <input
                    type="number"
                    min={0}
                    value={maxTeamMembers}
                    onChange={(e) => setMaxTeamMembers(Number(e.target.value))}
                    className="w-full rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
                  />
                </div>
                <div className="col-span-2">
                  <button
                    type="submit"
                    disabled={busy}
                    className="rounded-lg bg-[#3978F6] px-4 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
                  >
                    Update Quotas
                  </button>
                </div>
              </form>
            </div>
          )}
        </Card>
      </div>

      <ConfirmDialog
        open={confirmDelete}
        title="Delete Organization"
        message={`Are you sure you want to delete "${org.name}"? Organizations with active projects cannot be deleted until projects are archived or removed.`}
        confirmLabel="Delete"
        busy={busy}
        onConfirm={() => void handleDelete()}
        onCancel={() => setConfirmDelete(false)}
      />
    </div>
  )
}
