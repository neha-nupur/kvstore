import { FormEvent, useCallback, useEffect, useState } from 'react'
import { KeyRound, LogOut, ShieldCheck, Smartphone, Trash2 } from 'lucide-react'
import {
  acceptInvitation,
  activateMFA,
  changePassword,
  disableMFA,
  enrollMFA,
  listSessions,
  revokeSession,
  rotateRecoveryCodes,
  SessionItem,
  updateMe,
} from '../api/auth'
import { ConfirmDialog } from '../components/ConfirmDialog'
import { Badge, Card, ErrorBanner } from '../components/ui'
import { useAuth } from '../context/AuthContext'
import { useWorkspace } from '../context/WorkspaceContext'

export function AccountPage() {
  const { user, refreshUser, logoutAll } = useAuth()
  const { refreshWorkspace } = useWorkspace()

  const [name, setName] = useState(user?.name || '')
  const [curPw, setCurPw] = useState('')
  const [newPw, setNewPw] = useState('')
  const [sessions, setSessions] = useState<SessionItem[]>([])
  const [mfaSecret, setMfaSecret] = useState<string | null>(null)
  const [mfaUri, setMfaUri] = useState<string | null>(null)
  const [totpCode, setTotpCode] = useState('')
  const [disablePw, setDisablePw] = useState('')
  const [recoveryCodes, setRecoveryCodes] = useState<string[] | null>(null)
  const [inviteToken, setInviteToken] = useState('')
  const [notice, setNotice] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [confirmLogoutAll, setConfirmLogoutAll] = useState(false)

  const loadSessions = useCallback(async () => {
    try {
      const res = await listSessions()
      setSessions(res.items || [])
    } catch {
      // handled silently
    }
  }, [])

  useEffect(() => {
    if (user) setName(user.name)
    void loadSessions()
  }, [user, loadSessions])

  const handleProfile = async (e: FormEvent) => {
    e.preventDefault()
    setError(null)
    setNotice(null)
    try {
      await updateMe(name)
      await refreshUser()
      setNotice('Profile updated.')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to update profile')
    }
  }

  const handlePassword = async (e: FormEvent) => {
    e.preventDefault()
    setError(null)
    setNotice(null)
    try {
      await changePassword(curPw, newPw)
      setCurPw('')
      setNewPw('')
      setNotice('Password changed.')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to change password')
    }
  }

  const handleEnrollMFA = async () => {
    setError(null)
    try {
      const res = await enrollMFA()
      setMfaSecret(res.secret)
      setMfaUri(res.otpauth_uri)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to start MFA enrollment')
    }
  }

  const handleActivateMFA = async (e: FormEvent) => {
    e.preventDefault()
    setError(null)
    try {
      const res = await activateMFA(totpCode)
      setRecoveryCodes(res.recovery_codes)
      setMfaSecret(null)
      setMfaUri(null)
      setTotpCode('')
      await refreshUser()
      setNotice('MFA enabled. Save your recovery codes now — they are shown only once.')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Invalid TOTP code')
    }
  }

  const handleDisableMFA = async (e: FormEvent) => {
    e.preventDefault()
    setError(null)
    try {
      await disableMFA(disablePw)
      setDisablePw('')
      setRecoveryCodes(null)
      await refreshUser()
      setNotice('MFA disabled.')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to disable MFA')
    }
  }

  const handleAcceptInvite = async (e: FormEvent) => {
    e.preventDefault()
    setError(null)
    setNotice(null)
    try {
      const mem = await acceptInvitation(inviteToken.trim())
      setInviteToken('')
      await refreshWorkspace()
      setNotice(`Joined organization ${mem.org_id} as ${mem.role_name}.`)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to accept invitation')
    }
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Account & Security</h1>
          <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
            {user?.email} · MFA: {user?.mfa_enabled ? 'Enabled' : 'Disabled'}
          </p>
        </div>
        <button
          type="button"
          onClick={() => setConfirmLogoutAll(true)}
          className="inline-flex items-center gap-1.5 rounded-lg border border-red-300 px-3 py-1.5 text-xs font-medium text-[#EF4444] hover:bg-red-50 dark:border-red-500/40 dark:hover:bg-red-500/10"
        >
          <LogOut className="h-3.5 w-3.5" /> Logout All Sessions
        </button>
      </div>

      {error && <ErrorBanner title="Account Error" message={error} />}
      {notice && (
        <div className="rounded-xl border border-emerald-300 bg-emerald-50 px-4 py-2.5 text-xs text-emerald-800 dark:border-emerald-500/40 dark:bg-emerald-500/10 dark:text-emerald-300">
          {notice}
        </div>
      )}

      <div className="grid gap-6 lg:grid-cols-2">
        <Card title="User Profile" subtitle="Update your display name">
          <form onSubmit={handleProfile} className="space-y-3">
            <div>
              <label className="mb-1 block text-xs font-medium">Name</label>
              <input
                type="text"
                required
                value={name}
                onChange={(e) => setName(e.target.value)}
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <button type="submit" className="rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white">
              Save Profile
            </button>
          </form>
        </Card>

        <Card title="Change Password" subtitle="Requires current password verification">
          <form onSubmit={handlePassword} className="space-y-3">
            <input
              type="password"
              required
              value={curPw}
              onChange={(e) => setCurPw(e.target.value)}
              placeholder="Current password"
              className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
            />
            <input
              type="password"
              required
              minLength={10}
              value={newPw}
              onChange={(e) => setNewPw(e.target.value)}
              placeholder="New password (min 10 chars, upper/lower/digit)"
              className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
            />
            <button type="submit" className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white">
              <KeyRound className="h-3.5 w-3.5" /> Update Password
            </button>
          </form>
        </Card>

        <Card title="Multi-Factor Authentication (TOTP)" subtitle="Encrypted seed + single-use recovery codes">
          {!user?.mfa_enabled ? (
            <div className="space-y-3">
              {!mfaSecret ? (
                <button
                  type="button"
                  onClick={() => void handleEnrollMFA()}
                  className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white"
                >
                  <Smartphone className="h-3.5 w-3.5" /> Enroll Authenticator App
                </button>
              ) : (
                <form onSubmit={handleActivateMFA} className="space-y-3">
                  <div className="rounded-lg bg-slate-100 p-3 font-mono text-[11px] break-all dark:bg-slate-900">
                    <div>Secret: {mfaSecret}</div>
                    <div className="mt-1 text-slate-500">URI: {mfaUri}</div>
                  </div>
                  <input
                    type="text"
                    required
                    value={totpCode}
                    onChange={(e) => setTotpCode(e.target.value)}
                    placeholder="Enter 6-digit TOTP code"
                    className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs dark:border-slate-700 dark:bg-slate-900"
                  />
                  <button type="submit" className="rounded-lg bg-[#16A34A] px-4 py-2 text-xs font-medium text-white">
                    Verify & Activate MFA
                  </button>
                </form>
              )}
            </div>
          ) : (
            <div className="space-y-3">
              <Badge tone="success"><ShieldCheck className="h-3 w-3" /> MFA Active</Badge>
              <div className="flex flex-wrap gap-2">
                <button
                  type="button"
                  onClick={async () => {
                    const res = await rotateRecoveryCodes()
                    setRecoveryCodes(res.recovery_codes)
                  }}
                  className="rounded-lg border border-slate-300 px-3 py-1.5 text-xs dark:border-slate-700"
                >
                  Rotate Recovery Codes
                </button>
              </div>
              <form onSubmit={handleDisableMFA} className="flex gap-2 pt-2">
                <input
                  type="password"
                  required
                  value={disablePw}
                  onChange={(e) => setDisablePw(e.target.value)}
                  placeholder="Confirm password to disable MFA"
                  className="flex-1 rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
                />
                <button type="submit" className="rounded-lg bg-[#EF4444] px-3 py-1.5 text-xs font-medium text-white">
                  Disable
                </button>
              </form>
            </div>
          )}

          {recoveryCodes && (
            <div className="mt-4 rounded-lg border border-amber-300 bg-amber-50 p-3 dark:border-amber-500/40 dark:bg-amber-500/10">
              <div className="text-xs font-semibold text-amber-800 dark:text-amber-300">One-Time Recovery Codes</div>
              <div className="mt-2 grid grid-cols-2 gap-1.5 font-mono text-xs">
                {recoveryCodes.map((c) => <div key={c}>{c}</div>)}
              </div>
            </div>
          )}
        </Card>

        <Card title="Accept Organization Invitation" subtitle="Paste an invitation token sent by an organization admin">
          <form onSubmit={handleAcceptInvite} className="flex gap-2">
            <input
              type="text"
              required
              value={inviteToken}
              onChange={(e) => setInviteToken(e.target.value)}
              placeholder="Invitation token"
              className="flex-1 rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs dark:border-slate-700 dark:bg-slate-900"
            />
            <button type="submit" className="rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white">
              Join Org
            </button>
          </form>
        </Card>
      </div>

      <Card title="Active & Recent Sessions" subtitle="Server-managed refresh sessions">
        <div className="space-y-2">
          {sessions.map((s) => (
            <div key={s.id} className="flex items-center justify-between rounded-lg border border-slate-200 p-3 text-xs dark:border-slate-800">
              <div>
                <div className="font-mono">{s.id} · {s.ip_addr || 'unknown IP'}</div>
                <div className="text-[11px] text-slate-500">{s.user_agent || 'Unknown client'} · expires {new Date(s.expires_at).toLocaleString()}</div>
              </div>
              <div className="flex items-center gap-2">
                <Badge tone={s.revoked_at ? 'error' : 'success'}>{s.revoked_at ? 'revoked' : 'active'}</Badge>
                {!s.revoked_at && (
                  <button
                    type="button"
                    aria-label={`Revoke session ${s.id}`}
                    onClick={async () => {
                      await revokeSession(s.id)
                      await loadSessions()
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
      </Card>

      <ConfirmDialog
        open={confirmLogoutAll}
        title="Logout All Sessions"
        message="This will revoke all active refresh sessions across all devices."
        confirmLabel="Logout All"
        onConfirm={async () => {
          setConfirmLogoutAll(false)
          await logoutAll()
        }}
        onCancel={() => setConfirmLogoutAll(false)}
      />
    </div>
  )
}
