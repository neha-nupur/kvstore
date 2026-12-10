import { FormEvent, useCallback, useEffect, useState } from 'react'
import { ShieldCheck, Trash2, UserPlus } from 'lucide-react'
import {
  AuditEvent,
  createInvitation,
  listAuditLogs,
  listInvitations,
  listOrgMembers,
  listRoles,
  OrgInvitation,
  OrgMembership,
  removeOrgMember,
  revokeInvitation,
  RoleDefinition,
  transferOwnership,
  updateMemberRole,
} from '../api/auth'
import { Badge, Card, EmptyState, ErrorBanner } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

export function SecurityPage() {
  const { activeOrgId, activeOrg } = useWorkspace()
  const [members, setMembers] = useState<OrgMembership[]>([])
  const [invites, setInvites] = useState<OrgInvitation[]>([])
  const [roles, setRoles] = useState<RoleDefinition[]>([])
  const [audits, setAudits] = useState<AuditEvent[]>([])
  const [invEmail, setInvEmail] = useState('')
  const [invRole, setInvRole] = useState('developer')
  const [issuedToken, setIssuedToken] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  const load = useCallback(async () => {
    if (!activeOrgId) return
    setError(null)
    try {
      const [m, i, r] = await Promise.all([
        listOrgMembers(activeOrgId),
        listInvitations(activeOrgId),
        listRoles(),
      ])
      setMembers(m.items)
      setInvites(i.items)
      setRoles(r.roles)
      try {
        const a = await listAuditLogs(activeOrgId)
        setAudits(a.items)
      } catch {
        setAudits([])
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load security settings')
    }
  }, [activeOrgId])

  useEffect(() => {
    void load()
  }, [load])

  const handleInvite = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId) return
    setError(null)
    setIssuedToken(null)
    try {
      const res = await createInvitation(activeOrgId, invEmail.trim(), invRole)
      setIssuedToken(res.token)
      setInvEmail('')
      await load()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to create invitation')
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="No organization selected" description="Select an organization to manage members, RBAC, and audit logs." />
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Security, RBAC & Audit</h1>
        <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
          Organization: <strong>{activeOrg?.name}</strong>
        </p>
      </div>

      {error && <ErrorBanner title="Security Error" message={error} />}

      <Card title="Invite Member" subtitle="Generate a single-use expiring invitation token">
        <form onSubmit={handleInvite} className="grid gap-3 md:grid-cols-3">
          <input
            type="email"
            required
            value={invEmail}
            onChange={(e) => setInvEmail(e.target.value)}
            placeholder="colleague@org.com"
            className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
          />
          <select
            value={invRole}
            onChange={(e) => setInvRole(e.target.value)}
            className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
          >
            {roles.map((r) => (
              <option key={r.name} value={r.name}>{r.name}</option>
            ))}
          </select>
          <button type="submit" className="inline-flex items-center justify-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-2 text-xs font-medium text-white">
            <UserPlus className="h-3.5 w-3.5" /> Send Invitation
          </button>
        </form>
        {issuedToken && (
          <div className="mt-3 rounded-lg border border-emerald-300 bg-emerald-50 p-3 font-mono text-xs text-emerald-900 dark:border-emerald-500/40 dark:bg-emerald-500/10 dark:text-emerald-200">
            Invitation token (share once): {issuedToken}
          </div>
        )}
      </Card>

      <div className="grid gap-6 lg:grid-cols-2">
        <Card title="Organization Members" subtitle={`${members.length} active member(s)`}>
          <div className="space-y-2">
            {members.map((m) => (
              <div key={m.user_id} className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-200 p-2.5 text-xs dark:border-slate-800">
                <div>
                  <div className="font-medium">{m.name}</div>
                  <div className="font-mono text-[11px] text-slate-500">{m.email}</div>
                </div>
                <div className="flex items-center gap-2">
                  <select
                    value={m.role_name}
                    onChange={async (e) => {
                      try {
                        await updateMemberRole(activeOrgId, m.user_id, e.target.value)
                        await load()
                      } catch (err) {
                        setError(err instanceof Error ? err.message : 'Role update failed')
                      }
                    }}
                    className="rounded border border-slate-300 bg-white px-2 py-1 text-xs dark:border-slate-700 dark:bg-slate-900"
                  >
                    {roles.map((r) => <option key={r.name} value={r.name}>{r.name}</option>)}
                  </select>
                  {m.role_name !== 'org_owner' && (
                    <button
                      type="button"
                      onClick={async () => {
                        try {
                          await transferOwnership(activeOrgId, m.user_id)
                          await load()
                        } catch (err) {
                          setError(err instanceof Error ? err.message : 'Transfer failed')
                        }
                      }}
                      className="rounded border border-slate-300 px-2 py-1 text-[11px] dark:border-slate-700"
                    >
                      Make Owner
                    </button>
                  )}
                  <button
                    type="button"
                    aria-label={`Remove ${m.email}`}
                    onClick={async () => {
                      try {
                        await removeOrgMember(activeOrgId, m.user_id)
                        await load()
                      } catch (err) {
                        setError(err instanceof Error ? err.message : 'Remove failed')
                      }
                    }}
                    className="rounded p-1 text-slate-400 hover:text-[#EF4444]"
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </button>
                </div>
              </div>
            ))}
          </div>
        </Card>

        <Card title="Pending Invitations" subtitle="Revoke unused invitations anytime">
          {invites.length === 0 ? (
            <EmptyState title="No invitations" description="Invite team members above." />
          ) : (
            <div className="space-y-2">
              {invites.map((inv) => (
                <div key={inv.id} className="flex items-center justify-between rounded-lg border border-slate-200 p-2.5 text-xs dark:border-slate-800">
                  <div>
                    <div className="font-mono">{inv.email}</div>
                    <div className="text-[11px] text-slate-500">role: {inv.role_name}</div>
                  </div>
                  <div className="flex items-center gap-2">
                    <Badge tone={inv.accepted_at ? 'success' : inv.revoked_at ? 'error' : 'warning'}>
                      {inv.accepted_at ? 'accepted' : inv.revoked_at ? 'revoked' : 'pending'}
                    </Badge>
                    {!inv.accepted_at && !inv.revoked_at && (
                      <button
                        type="button"
                        onClick={async () => {
                          await revokeInvitation(activeOrgId, inv.id)
                          await load()
                        }}
                        className="rounded p-1 text-slate-400 hover:text-[#EF4444]"
                      >
                        <Trash2 className="h-3.5 w-3.5" />
                      </button>
                    )}
                  </div>
                </div>
              ))}
            </div>
          )}
        </Card>
      </div>

      <Card title="System Roles & Permissions" subtitle="9 predefined least-privilege RBAC roles">
        <div className="grid gap-3 md:grid-cols-3">
          {roles.map((r) => (
            <div key={r.name} className="rounded-lg border border-slate-200 p-3 text-xs dark:border-slate-800">
              <div className="flex items-center gap-1.5 font-semibold">
                <ShieldCheck className="h-3.5 w-3.5 text-[#3978F6]" />
                <span className="font-mono">{r.name}</span>
              </div>
              <p className="mt-1.5 text-[11px] text-slate-500">{r.permissions.length} permissions</p>
            </div>
          ))}
        </div>
      </Card>

      <Card title="Security Audit Log" subtitle="Immutable trail of auth, RBAC, and API key events">
        {audits.length === 0 ? (
          <EmptyState title="No audit events visible" description="Audit events appear here for authorized roles (security:audit)." />
        ) : (
          <div className="max-h-80 space-y-1.5 overflow-y-auto text-xs">
            {audits.map((a) => (
              <div key={a.id} className="flex items-center justify-between rounded border border-slate-200 px-3 py-2 dark:border-slate-800">
                <div>
                  <span className="font-mono font-medium">{a.event_type}</span>
                  <span className="ml-2 text-slate-500">{a.resource_type} {a.resource_id}</span>
                </div>
                <div className="flex items-center gap-2">
                  <Badge tone={a.outcome === 'success' ? 'success' : 'error'}>{a.outcome}</Badge>
                  <span className="font-mono text-[11px] text-slate-500">{new Date(a.created_at).toLocaleTimeString()}</span>
                </div>
              </div>
            ))}
          </div>
        )}
      </Card>
    </div>
  )
}
