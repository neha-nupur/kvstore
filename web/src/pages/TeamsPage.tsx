import { FormEvent, useCallback, useEffect, useState } from 'react'
import { Plus, Trash2, UserPlus, Users } from 'lucide-react'
import {
  addTeamMember,
  createTeam,
  deleteTeam,
  listTeamMembers,
  listTeams,
  removeTeamMember,
  Team,
  TeamMember,
} from '../api/tenancy'
import { ConfirmDialog } from '../components/ConfirmDialog'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

export function TeamsPage() {
  const { activeOrgId, activeOrg } = useWorkspace()
  const [teams, setTeams] = useState<Team[]>([])
  const [selectedTeam, setSelectedTeam] = useState<Team | null>(null)
  const [members, setMembers] = useState<TeamMember[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const [teamName, setTeamName] = useState('')
  const [teamDesc, setTeamDesc] = useState('')
  const [memberEmail, setMemberEmail] = useState('')
  const [memberName, setMemberName] = useState('')
  const [confirmTeamDelete, setConfirmTeamDelete] = useState<Team | null>(null)
  const [confirmMemberRemove, setConfirmMemberRemove] = useState<TeamMember | null>(null)

  const loadTeams = useCallback(async () => {
    if (!activeOrgId) return
    setLoading(true)
    setError(null)
    try {
      const page = await listTeams(activeOrgId, 50, 0)
      setTeams(page.items)
      if (page.items.length > 0) {
        const next = selectedTeam && page.items.some((t) => t.id === selectedTeam.id)
          ? page.items.find((t) => t.id === selectedTeam.id)!
          : page.items[0]
        setSelectedTeam(next)
      } else {
        setSelectedTeam(null)
        setMembers([])
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load teams')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, selectedTeam])

  const loadMembers = useCallback(async () => {
    if (!activeOrgId || !selectedTeam) {
      setMembers([])
      return
    }
    try {
      const page = await listTeamMembers(activeOrgId, selectedTeam.id, 50, 0)
      setMembers(page.items)
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load team members')
    }
  }, [activeOrgId, selectedTeam])

  useEffect(() => {
    void loadTeams()
  }, [activeOrgId])

  useEffect(() => {
    void loadMembers()
  }, [loadMembers])

  const handleCreateTeam = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId) return
    setError(null)
    try {
      const t = await createTeam(activeOrgId, { name: teamName.trim(), description: teamDesc.trim() })
      setTeamName('')
      setTeamDesc('')
      setSelectedTeam(t)
      await loadTeams()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to create team')
    }
  }

  const handleAddMember = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !selectedTeam) return
    setError(null)
    try {
      await addTeamMember(activeOrgId, selectedTeam.id, {
        email: memberEmail.trim(),
        name: memberName.trim(),
      })
      setMemberEmail('')
      setMemberName('')
      await loadMembers()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to add member')
    }
  }

  if (!activeOrgId) {
    return (
      <EmptyState
        title="No organization selected"
        description="Create or select an organization first to manage teams and members."
      />
    )
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Teams & Members</h1>
        <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
          Organization: <strong>{activeOrg?.name}</strong> · Role-based access control arrives in Phase 3
        </p>
      </div>

      {error && <ErrorBanner message={error} />}

      <Card title="Create Team" subtitle="Group organization members by function or project">
        <form onSubmit={handleCreateTeam} className="grid gap-3 md:grid-cols-3">
          <input
            type="text"
            required
            value={teamName}
            onChange={(e) => setTeamName(e.target.value)}
            placeholder="Platform Engineering"
            className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
          />
          <input
            type="text"
            value={teamDesc}
            onChange={(e) => setTeamDesc(e.target.value)}
            placeholder="Description (optional)"
            className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
          />
          <button
            type="submit"
            className="inline-flex items-center justify-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-2 text-xs font-medium text-white hover:bg-[#2d66db]"
          >
            <Plus className="h-3.5 w-3.5" /> Add Team
          </button>
        </form>
      </Card>

      <div className="grid gap-6 lg:grid-cols-2">
        <Card title="Teams" subtitle={`${teams.length} team(s)`}>
          {loading ? (
            <LoadingSkeleton rows={3} />
          ) : teams.length === 0 ? (
            <EmptyState title="No teams yet" description="Create your first team above." />
          ) : (
            <div className="space-y-2">
              {teams.map((t) => (
                <div
                  key={t.id}
                  onClick={() => setSelectedTeam(t)}
                  className={`flex cursor-pointer items-center justify-between rounded-lg border p-3 text-xs ${
                    selectedTeam?.id === t.id
                      ? 'border-[#3978F6] bg-[#3978F6]/10'
                      : 'border-slate-200 hover:bg-slate-50 dark:border-slate-800 dark:hover:bg-slate-900/60'
                  }`}
                >
                  <div className="flex items-center gap-2.5">
                    <Users className="h-4 w-4 text-[#3978F6]" />
                    <div>
                      <div className="font-semibold">{t.name}</div>
                      {t.description && <div className="text-[11px] text-slate-500">{t.description}</div>}
                    </div>
                  </div>
                  <div className="flex items-center gap-2" onClick={(e) => e.stopPropagation()}>
                    <Badge tone={t.status === 'active' ? 'success' : 'warning'}>{t.status}</Badge>
                    <button
                      type="button"
                      aria-label={`Delete team ${t.name}`}
                      onClick={() => setConfirmTeamDelete(t)}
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

        <Card title={selectedTeam ? `Members — ${selectedTeam.name}` : 'Team Members'}>
          {!selectedTeam ? (
            <EmptyState title="Select a team" description="Choose a team on the left to manage its members." />
          ) : (
            <div className="space-y-4">
              <form onSubmit={handleAddMember} className="grid gap-2 sm:grid-cols-3">
                <input
                  type="email"
                  required
                  value={memberEmail}
                  onChange={(e) => setMemberEmail(e.target.value)}
                  placeholder="engineer@org.com"
                  className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
                />
                <input
                  type="text"
                  value={memberName}
                  onChange={(e) => setMemberName(e.target.value)}
                  placeholder="Display name"
                  className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
                />
                <button
                  type="submit"
                  className="inline-flex items-center justify-center gap-1 rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white hover:bg-[#2d66db]"
                >
                  <UserPlus className="h-3.5 w-3.5" /> Add
                </button>
              </form>

              {members.length === 0 ? (
                <EmptyState title="No members" description="Add team members by email above." />
              ) : (
                <div className="space-y-2">
                  {members.map((m) => (
                    <div
                      key={m.user_id}
                      className="flex items-center justify-between rounded-lg border border-slate-200 p-2.5 text-xs dark:border-slate-800"
                    >
                      <div>
                        <div className="font-medium">{m.name}</div>
                        <div className="font-mono text-[11px] text-slate-500">{m.email}</div>
                      </div>
                      <button
                        type="button"
                        aria-label={`Remove ${m.email}`}
                        onClick={() => setConfirmMemberRemove(m)}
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
        open={!!confirmTeamDelete}
        title="Delete Team"
        message={`Delete team "${confirmTeamDelete?.name}"?`}
        onConfirm={async () => {
          if (confirmTeamDelete && activeOrgId) {
            await deleteTeam(activeOrgId, confirmTeamDelete.id)
            setConfirmTeamDelete(null)
            await loadTeams()
          }
        }}
        onCancel={() => setConfirmTeamDelete(null)}
      />

      <ConfirmDialog
        open={!!confirmMemberRemove}
        title="Remove Team Member"
        message={`Remove ${confirmMemberRemove?.email} from ${selectedTeam?.name}?`}
        onConfirm={async () => {
          if (confirmMemberRemove && activeOrgId && selectedTeam) {
            await removeTeamMember(activeOrgId, selectedTeam.id, confirmMemberRemove.user_id)
            setConfirmMemberRemove(null)
            await loadMembers()
          }
        }}
        onCancel={() => setConfirmMemberRemove(null)}
      />
    </div>
  )
}
