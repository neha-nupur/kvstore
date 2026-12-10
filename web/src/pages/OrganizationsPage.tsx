import { FormEvent, useCallback, useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { Building2, Plus, ArrowRight } from 'lucide-react'
import { createOrg, listOrgs, Organization } from '../api/tenancy'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

function slugify(s: string) {
  return s
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 64)
}

export function OrganizationsPage() {
  const { setActiveOrgId, refreshWorkspace } = useWorkspace()
  const [items, setItems] = useState<Organization[]>([])
  const [total, setTotal] = useState(0)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [showCreate, setShowCreate] = useState(false)

  const [name, setName] = useState('')
  const [slug, setSlug] = useState('')
  const [slugTouched, setSlugTouched] = useState(false)
  const [description, setDescription] = useState('')
  const [logoUrl, setLogoUrl] = useState('')
  const [plan, setPlan] = useState('free')
  const [retentionDays, setRetentionDays] = useState(30)
  const [submitting, setSubmitting] = useState(false)
  const [formErr, setFormErr] = useState<string | null>(null)

  const load = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      const page = await listOrgs(50, 0)
      setItems(page.items)
      setTotal(page.total)
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load organizations')
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void load()
  }, [load])

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault()
    setFormErr(null)
    if (!name.trim()) {
      setFormErr('Organization name is required.')
      return
    }
    if (!/^[a-z0-9][a-z0-9-]{1,62}[a-z0-9]$/.test(slug.trim())) {
      setFormErr('Slug must be 3–64 lowercase alphanumeric or hyphen characters.')
      return
    }
    setSubmitting(true)
    try {
      const created = await createOrg({
        name: name.trim(),
        slug: slug.trim(),
        description: description.trim(),
        logo_url: logoUrl.trim(),
        plan,
        retention_days: Number(retentionDays) || 30,
      })
      setName('')
      setSlug('')
      setSlugTouched(false)
      setDescription('')
      setLogoUrl('')
      setShowCreate(false)
      setActiveOrgId(created.id)
      await refreshWorkspace()
      await load()
    } catch (err) {
      setFormErr(err instanceof Error ? err.message : 'Failed to create organization')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Organizations</h1>
          <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
            Multi-tenant workspaces ({total} total)
          </p>
        </div>
        <button
          type="button"
          onClick={() => setShowCreate((s) => !s)}
          className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db]"
        >
          <Plus className="h-3.5 w-3.5" />
          {showCreate ? 'Cancel' : 'New Organization'}
        </button>
      </div>

      {error && <ErrorBanner message={error} onRetry={() => void load()} />}

      {(showCreate || (!loading && items.length === 0)) && (
        <Card
          title={items.length === 0 ? 'Welcome — Create Your First Organization' : 'Create Organization'}
          subtitle="Organizations isolate projects, environments, teams, and future clusters."
        >
          <form onSubmit={handleSubmit} className="grid gap-4 md:grid-cols-2">
            {formErr && (
              <div className="md:col-span-2 rounded-lg border border-red-300 bg-red-50 px-3 py-2 text-xs text-red-700 dark:border-red-500/40 dark:bg-red-500/10 dark:text-red-300">
                {formErr}
              </div>
            )}
            <div>
              <label className="mb-1 block text-xs font-medium">Organization Name *</label>
              <input
                type="text"
                value={name}
                onChange={(e) => {
                  setName(e.target.value)
                  if (!slugTouched) setSlug(slugify(e.target.value))
                }}
                placeholder="ABC University"
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <div>
              <label className="mb-1 block text-xs font-medium">Unique Slug *</label>
              <input
                type="text"
                value={slug}
                onChange={(e) => {
                  setSlugTouched(true)
                  setSlug(e.target.value.toLowerCase())
                }}
                placeholder="abc-university"
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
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
              <label className="mb-1 block text-xs font-medium">Data Retention (days)</label>
              <input
                type="number"
                min={1}
                max={3650}
                value={retentionDays}
                onChange={(e) => setRetentionDays(Number(e.target.value))}
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <div>
              <label className="mb-1 block text-xs font-medium">Logo URL (optional)</label>
              <input
                type="url"
                value={logoUrl}
                onChange={(e) => setLogoUrl(e.target.value)}
                placeholder="https://example.org/logo.png"
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <div>
              <label className="mb-1 block text-xs font-medium">Description</label>
              <input
                type="text"
                value={description}
                onChange={(e) => setDescription(e.target.value)}
                placeholder="Campus infrastructure workspace"
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <div className="md:col-span-2 flex justify-end">
              <button
                type="submit"
                disabled={submitting}
                className="rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
              >
                {submitting ? 'Creating...' : 'Create Organization'}
              </button>
            </div>
          </form>
        </Card>
      )}

      {loading ? (
        <Card>
          <LoadingSkeleton rows={4} />
        </Card>
      ) : items.length === 0 ? (
        <EmptyState
          title="No organizations yet"
          description="Create your first organization above to unlock projects, environments, teams, and quotas."
        />
      ) : (
        <div className="grid gap-4 md:grid-cols-2 lg:grid-cols-3">
          {items.map((org) => (
            <Card key={org.id}>
              <div className="flex items-start justify-between gap-2">
                <div className="flex items-center gap-2.5">
                  <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-[#3978F6]/15 text-[#3978F6] dark:text-[#22D3EE]">
                    <Building2 className="h-4 w-4" />
                  </div>
                  <div>
                    <h3 className="text-sm font-semibold">{org.name}</h3>
                    <p className="font-mono text-[11px] text-slate-500">{org.slug}</p>
                  </div>
                </div>
                <Badge tone={org.status === 'active' ? 'success' : 'warning'}>{org.status}</Badge>
              </div>
              {org.description && (
                <p className="mt-3 text-xs text-slate-600 dark:text-slate-400">{org.description}</p>
              )}
              <div className="mt-4 flex items-center justify-between border-t border-slate-200 pt-3 text-xs dark:border-slate-800">
                <span className="text-slate-500">Plan: <strong className="font-medium text-slate-700 dark:text-slate-300">{org.plan}</strong></span>
                <Link
                  to={`/organizations/${org.id}`}
                  onClick={() => setActiveOrgId(org.id)}
                  className="inline-flex items-center gap-1 font-medium text-[#3978F6] hover:underline dark:text-[#22D3EE]"
                >
                  Manage <ArrowRight className="h-3.5 w-3.5" />
                </Link>
              </div>
            </Card>
          ))}
        </div>
      )}
    </div>
  )
}
