import { FormEvent, useCallback, useEffect, useState } from 'react'
import { KeyRound, Plus, RefreshCw, Trash2 } from 'lucide-react'
import { APIKeyItem, createAPIKey, listAPIKeys, revokeAPIKey, rotateAPIKey } from '../api/auth'
import { Badge, Card, EmptyState, ErrorBanner } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

const SCOPE_GROUPS: { title: string; scopes: string[] }[] = [
  {
    title: 'Organization & Workspace',
    scopes: ['org:read', 'project:read', 'project:write', 'env:read', 'env:write', 'team:read', 'team:write', 'apikey:read'],
  },
  {
    title: 'Clusters & Nodes (Read-Only)',
    scopes: ['cluster:read', 'cluster:health:read', 'cluster:quorum:validate', 'cluster:drift:read', 'cluster:operation:read', 'node:read'],
  },
  {
    title: 'Operations & Mutations (Privileged)',
    scopes: ['cluster:write', 'cluster:health:refresh', 'cluster:operation:manage', 'cluster:scale', 'cluster:archive', 'node:write', 'node:drain', 'dataplane:cred:read', 'dataplane:cred:manage'],
  },
  {
    title: 'Backups & Disaster Recovery',
    scopes: ['backup:read', 'backup:create', 'backup:verify', 'backup:policy:manage', 'backup:retention:manage', 'restore:read', 'restore:validate', 'restore:execute'],
  },
  {
    title: 'Multi-Shard Topology & Rebalancing',
    scopes: ['shard:read', 'shard:write', 'shard:plan', 'shard:rebalance', 'topology:read', 'topology:manage'],
  },
  {
    title: 'Data Explorer & Export (Read-Only)',
    scopes: ['data:read', 'data:keys:list', 'data:history:read', 'data:transactions:read', 'data:metadata:read', 'data:export'],
  },
  {
    title: 'Telemetry & Alerting (Phase 10)',
    scopes: ['telemetry:read', 'telemetry:query', 'telemetry:manage', 'alerts:read', 'alerts:manage', 'alerts:silence', 'notifications:manage'],
  },
  {
    title: 'Federated Intelligence & RCA',
    scopes: ['analytics:read', 'intelligence:investigate', 'ai:query'],
  },
  {
    title: 'Enterprise Identity, KMS & Compliance',
    scopes: ['sso:read', 'sso:manage', 'scim:read', 'scim:manage', 'email:manage', 'kms:read', 'kms:manage', 'siem:read', 'siem:manage', 'compliance:read', 'compliance:export'],
  },
  {
    title: 'Infrastructure & Global Scale',
    scopes: ['infra:read', 'infra:provision', 'infra:upgrade', 'infra:scale', 'infra:placement', 'infra:dr'],
  },
]

export function IntegrationsPage() {
  const { activeOrgId, activeOrg } = useWorkspace()
  const [keys, setKeys] = useState<APIKeyItem[]>([])
  const [name, setName] = useState('')
  const [scopes, setScopes] = useState<string[]>(['cluster:read', 'node:read'])
  const [expiresDays, setExpiresDays] = useState(30)
  const [oneTimeSecret, setOneTimeSecret] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  const load = useCallback(async () => {
    if (!activeOrgId) return
    setError(null)
    try {
      const page = await listAPIKeys(activeOrgId)
      setKeys(page.items)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load API keys')
    }
  }, [activeOrgId])

  useEffect(() => {
    void load()
  }, [load])

  const handleCreate = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId) return
    setError(null)
    setOneTimeSecret(null)
    try {
      const res = await createAPIKey(activeOrgId, {
        name: name.trim(),
        scopes,
        expires_in_days: Number(expiresDays) || 0,
      })
      setOneTimeSecret(res.secret)
      setName('')
      await load()
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to create API key')
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="No organization selected" description="Select an organization to manage API keys." />
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">API Keys & Integrations</h1>
        <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
          Organization: <strong>{activeOrg?.name}</strong> · Secrets are shown once on creation/rotation
        </p>
      </div>

      {error && <ErrorBanner title="API Key Error" message={error} />}

      {oneTimeSecret && (
        <div className="rounded-xl border border-amber-300 bg-amber-50 p-4 dark:border-amber-500/40 dark:bg-amber-500/10">
          <div className="text-xs font-semibold text-amber-800 dark:text-amber-300">
            Copy your API Key Secret now — it will never be shown again:
          </div>
          <div className="mt-1.5 font-mono text-xs break-all select-all">{oneTimeSecret}</div>
        </div>
      )}

      <Card title="Create Scoped API Key" subtitle="Authenticate programmatic requests via X-API-Key header">
        <form onSubmit={handleCreate} className="space-y-4">
          <div className="grid gap-3 md:grid-cols-2">
            <input
              type="text"
              required
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="CI/CD Pipeline Key"
              className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
            />
            <input
              type="number"
              min={0}
              max={3650}
              value={expiresDays}
              onChange={(e) => setExpiresDays(Number(e.target.value))}
              placeholder="Expires in days (0 = never)"
              className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
            />
          </div>
          <div className="space-y-3">
            {SCOPE_GROUPS.map((grp) => (
              <div key={grp.title}>
                <div className="mb-1.5 text-[11px] font-semibold text-slate-600 dark:text-slate-300">{grp.title}</div>
                <div className="flex flex-wrap gap-2">
                  {grp.scopes.map((sc) => (
                    <label key={sc} className="inline-flex items-center gap-1.5 rounded border border-slate-200 px-2.5 py-1 text-xs dark:border-slate-700">
                      <input
                        type="checkbox"
                        checked={scopes.includes(sc)}
                        onChange={(e) => {
                          if (e.target.checked) setScopes((prev) => [...prev, sc])
                          else setScopes((prev) => prev.filter((x) => x !== sc))
                        }}
                      />
                      <span className="font-mono">{sc}</span>
                    </label>
                  ))}
                </div>
              </div>
            ))}
          </div>
          <button type="submit" className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white">
            <Plus className="h-3.5 w-3.5" /> Create API Key
          </button>
        </form>
      </Card>

      <Card title="Organization API Keys" subtitle={`${keys.length} key(s)`}>
        {keys.length === 0 ? (
          <EmptyState title="No API keys yet" description="Create a scoped API key above." />
        ) : (
          <div className="space-y-2">
            {keys.map((k) => (
              <div key={k.id} className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-200 p-3 text-xs dark:border-slate-800">
                <div>
                  <div className="flex items-center gap-2 font-semibold">
                    <KeyRound className="h-3.5 w-3.5 text-[#3978F6]" />
                    <span>{k.name}</span>
                    <span className="font-mono text-[11px] text-slate-500">{k.key_prefix}...</span>
                  </div>
                  <div className="mt-1 font-mono text-[11px] text-slate-500">
                    scopes: {k.scopes.join(', ')}
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <Badge tone={k.revoked_at ? 'error' : 'success'}>{k.revoked_at ? 'revoked' : 'active'}</Badge>
                  {!k.revoked_at && (
                    <>
                      <button
                        type="button"
                        title="Rotate key"
                        onClick={async () => {
                          const res = await rotateAPIKey(activeOrgId, k.id)
                          setOneTimeSecret(res.secret)
                          await load()
                        }}
                        className="rounded border border-slate-300 p-1.5 text-slate-500 hover:text-[#3978F6] dark:border-slate-700"
                      >
                        <RefreshCw className="h-3.5 w-3.5" />
                      </button>
                      <button
                        type="button"
                        title="Revoke key"
                        onClick={async () => {
                          await revokeAPIKey(activeOrgId, k.id)
                          await load()
                        }}
                        className="rounded border border-slate-300 p-1.5 text-slate-500 hover:text-[#EF4444] dark:border-slate-700"
                      >
                        <Trash2 className="h-3.5 w-3.5" />
                      </button>
                    </>
                  )}
                </div>
              </div>
            ))}
          </div>
        )}
      </Card>
    </div>
  )
}
