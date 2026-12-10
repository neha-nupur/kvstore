import { FormEvent, useCallback, useEffect, useState } from 'react'
import { FolderKanban, Layers, Plus, Trash2 } from 'lucide-react'
import {
  createEnvironment,
  createProject,
  deleteEnvironment,
  deleteProject,
  Environment,
  listEnvironments,
  listProjects,
  Project,
  updateProject,
} from '../api/tenancy'
import { ConfirmDialog } from '../components/ConfirmDialog'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

function slugify(s: string) {
  return s.toLowerCase().trim().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 64)
}

export function ProjectsPage() {
  const { activeOrgId, activeOrg, refreshWorkspace } = useWorkspace()
  const [projects, setProjects] = useState<Project[]>([])
  const [selectedProj, setSelectedProj] = useState<Project | null>(null)
  const [envs, setEnvs] = useState<Environment[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const [pName, setPName] = useState('')
  const [pSlug, setPSlug] = useState('')
  const [pDesc, setPDesc] = useState('')
  const [envName, setEnvName] = useState('')
  const [envKind, setEnvKind] = useState<Environment['kind']>('development')
  const [confirmProjDelete, setConfirmProjDelete] = useState<Project | null>(null)
  const [confirmEnvDelete, setConfirmEnvDelete] = useState<Environment | null>(null)

  const loadProjects = useCallback(async () => {
    if (!activeOrgId) return
    setLoading(true)
    setError(null)
    try {
      const page = await listProjects(activeOrgId, 50, 0)
      setProjects(page.items)
      if (page.items.length > 0) {
        const next = selectedProj && page.items.some((p) => p.id === selectedProj.id)
          ? page.items.find((p) => p.id === selectedProj.id)!
          : page.items[0]
        setSelectedProj(next)
      } else {
        setSelectedProj(null)
        setEnvs([])
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load projects')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, selectedProj])

  const loadEnvs = useCallback(async () => {
    if (!activeOrgId || !selectedProj) {
      setEnvs([])
      return
    }
    try {
      const page = await listEnvironments(activeOrgId, selectedProj.id, 50, 0)
      setEnvs(page.items)
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load environments')
    }
  }, [activeOrgId, selectedProj])

  useEffect(() => {
    void loadProjects()
  }, [activeOrgId])

  useEffect(() => {
    void loadEnvs()
  }, [loadEnvs])

  const handleCreateProject = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId) return
    setError(null)
    try {
      const created = await createProject(activeOrgId, {
        name: pName.trim(),
        slug: (pSlug || slugify(pName)).trim(),
        description: pDesc.trim(),
      })
      setPName('')
      setPSlug('')
      setPDesc('')
      setSelectedProj(created)
      await refreshWorkspace()
      await loadProjects()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to create project')
    }
  }

  const handleToggleArchive = async (p: Project) => {
    if (!activeOrgId) return
    setError(null)
    try {
      await updateProject(activeOrgId, p.id, { status: p.status === 'active' ? 'archived' : 'active' })
      await loadProjects()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to update project')
    }
  }

  const handleCreateEnv = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !selectedProj) return
    setError(null)
    try {
      await createEnvironment(activeOrgId, selectedProj.id, { name: envName.trim(), kind: envKind })
      setEnvName('')
      await refreshWorkspace()
      await loadEnvs()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to create environment')
    }
  }

  if (!activeOrgId) {
    return (
      <EmptyState
        title="No organization selected"
        description="Create or select an organization first to manage projects and environments."
      />
    )
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Projects & Environments</h1>
        <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
          Organization: <strong>{activeOrg?.name}</strong>
        </p>
      </div>

      {error && <ErrorBanner message={error} />}

      <Card title="Create Project" subtitle="Projects group development, staging, and production environments">
        <form onSubmit={handleCreateProject} className="grid gap-3 md:grid-cols-4">
          <input
            type="text"
            required
            value={pName}
            onChange={(e) => {
              setPName(e.target.value)
              setPSlug(slugify(e.target.value))
            }}
            placeholder="Student Management"
            className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
          />
          <input
            type="text"
            required
            value={pSlug}
            onChange={(e) => setPSlug(e.target.value.toLowerCase())}
            placeholder="student-mgmt"
            className="rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs dark:border-slate-700 dark:bg-slate-900"
          />
          <input
            type="text"
            value={pDesc}
            onChange={(e) => setPDesc(e.target.value)}
            placeholder="Description (optional)"
            className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
          />
          <button
            type="submit"
            className="inline-flex items-center justify-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-2 text-xs font-medium text-white hover:bg-[#2d66db]"
          >
            <Plus className="h-3.5 w-3.5" /> Add Project
          </button>
        </form>
      </Card>

      <div className="grid gap-6 lg:grid-cols-2">
        <Card title="Projects" subtitle={`${projects.length} project(s)`}>
          {loading ? (
            <LoadingSkeleton rows={3} />
          ) : projects.length === 0 ? (
            <EmptyState title="No projects yet" description="Create your first project above." />
          ) : (
            <div className="space-y-2">
              {projects.map((p) => (
                <div
                  key={p.id}
                  onClick={() => setSelectedProj(p)}
                  className={`flex cursor-pointer items-center justify-between rounded-lg border p-3 text-xs transition-colors ${
                    selectedProj?.id === p.id
                      ? 'border-[#3978F6] bg-[#3978F6]/10'
                      : 'border-slate-200 hover:bg-slate-50 dark:border-slate-800 dark:hover:bg-slate-900/60'
                  }`}
                >
                  <div className="flex items-center gap-2.5">
                    <FolderKanban className="h-4 w-4 text-[#3978F6]" />
                    <div>
                      <div className="font-semibold">{p.name}</div>
                      <div className="font-mono text-[11px] text-slate-500">{p.slug}</div>
                    </div>
                  </div>
                  <div className="flex items-center gap-2" onClick={(e) => e.stopPropagation()}>
                    <Badge tone={p.status === 'active' ? 'success' : 'warning'}>{p.status}</Badge>
                    <button
                      type="button"
                      onClick={() => void handleToggleArchive(p)}
                      className="rounded border border-slate-300 px-2 py-1 text-[11px] dark:border-slate-700"
                    >
                      {p.status === 'active' ? 'Archive' : 'Activate'}
                    </button>
                    <button
                      type="button"
                      aria-label={`Delete project ${p.name}`}
                      onClick={() => setConfirmProjDelete(p)}
                      className="rounded p-1 text-slate-400 hover:text-[#EF4444]"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </div>
              ))}
            </div>
          )}
        </Card>

        <Card
          title={selectedProj ? `Environments — ${selectedProj.name}` : 'Environments'}
          subtitle="Unique environment names per project (case-insensitive)"
        >
          {!selectedProj ? (
            <EmptyState title="Select a project" description="Choose a project on the left to manage its environments." />
          ) : (
            <div className="space-y-4">
              <form onSubmit={handleCreateEnv} className="flex flex-wrap gap-2">
                <input
                  type="text"
                  required
                  value={envName}
                  onChange={(e) => setEnvName(e.target.value)}
                  placeholder="production"
                  className="flex-1 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
                />
                <select
                  value={envKind}
                  onChange={(e) => setEnvKind(e.target.value as Environment['kind'])}
                  className="rounded-lg border border-slate-300 bg-white px-2.5 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
                >
                  <option value="development">Development</option>
                  <option value="staging">Staging</option>
                  <option value="production">Production</option>
                </select>
                <button
                  type="submit"
                  className="rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db]"
                >
                  Add Env
                </button>
              </form>

              {envs.length === 0 ? (
                <EmptyState title="No environments" description="Add development, staging, or production environments." />
              ) : (
                <div className="space-y-2">
                  {envs.map((ev) => (
                    <div
                      key={ev.id}
                      className="flex items-center justify-between rounded-lg border border-slate-200 p-2.5 text-xs dark:border-slate-800"
                    >
                      <div className="flex items-center gap-2">
                        <Layers className="h-4 w-4 text-[#22D3EE]" />
                        <span className="font-medium">{ev.name}</span>
                        <Badge tone="info">{ev.kind}</Badge>
                      </div>
                      <button
                        type="button"
                        aria-label={`Delete environment ${ev.name}`}
                        onClick={() => setConfirmEnvDelete(ev)}
                        className="rounded p-1 text-slate-400 hover:text-[#EF4444]"
                      >
                        <Trash2 className="h-3.5 w-3.5" />
                      </button>
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
        </Card>
      </div>

      <ConfirmDialog
        open={!!confirmProjDelete}
        title="Delete Project"
        message={`Delete project "${confirmProjDelete?.name}" and all of its environments?`}
        onConfirm={async () => {
          if (confirmProjDelete && activeOrgId) {
            await deleteProject(activeOrgId, confirmProjDelete.id)
            setConfirmProjDelete(null)
            await refreshWorkspace()
            await loadProjects()
          }
        }}
        onCancel={() => setConfirmProjDelete(null)}
      />

      <ConfirmDialog
        open={!!confirmEnvDelete}
        title="Delete Environment"
        message={`Delete environment "${confirmEnvDelete?.name}"?`}
        onConfirm={async () => {
          if (confirmEnvDelete && activeOrgId && selectedProj) {
            await deleteEnvironment(activeOrgId, selectedProj.id, confirmEnvDelete.id)
            setConfirmEnvDelete(null)
            await refreshWorkspace()
            await loadEnvs()
          }
        }}
        onCancel={() => setConfirmEnvDelete(null)}
      />
    </div>
  )
}
