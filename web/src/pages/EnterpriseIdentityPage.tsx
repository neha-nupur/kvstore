import { FormEvent, useCallback, useEffect, useState } from 'react'
import { KeyRound, Mail, Plus, RefreshCw, Shield, Trash2, Users } from 'lucide-react'
import {
  createSCIMToken,
  createSSOProvider,
  deleteSSOProvider,
  EmailConfiguration,
  EmailDelivery,
  getEmailConfig,
  listEmailDeliveries,
  listOrgSCIMIdentities,
  listSCIMTokens,
  listSSOProviders,
  parseSAMLMetadata,
  revokeSCIMToken,
  rotateSCIMToken,
  saveEmailConfig,
  SCIMIdentity,
  SCIMToken,
  SSOProvider,
  testEmailConfig,
  testSSOProvider,
} from '../api/enterprise'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'

export function EnterpriseIdentityPage() {
  const { activeOrgId } = useWorkspace()
  const [tab, setTab] = useState<'sso' | 'scim' | 'smtp'>('sso')
  const [loading, setLoading] = useState(false)
  const [err, setErr] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)

  const [providers, setProviders] = useState<SSOProvider[]>([])
  const [ssoName, setSSOName] = useState('')
  const [protocol, setProtocol] = useState<'oidc' | 'saml'>('oidc')
  const [providerType, setProviderType] = useState('entra_id')
  const [issuerUrl, setIssuerUrl] = useState('')
  const [clientId, setClientId] = useState('')
  const [clientSecret, setClientSecret] = useState('')
  const [samlMetaXml, setSamlMetaXml] = useState('')
  const [defaultRole, setDefaultRole] = useState('read_only')

  const [scimTokens, setScimTokens] = useState<SCIMToken[]>([])
  const [scimUsers, setScimUsers] = useState<SCIMIdentity[]>([])
  const [scimTokenName, setScimTokenName] = useState('')
  const [revealedSecret, setRevealedSecret] = useState<string | null>(null)

  const [emailCfg, setEmailCfg] = useState<EmailConfiguration | null>(null)
  const [deliveries, setDeliveries] = useState<EmailDelivery[]>([])
  const [smtpHost, setSmtpHost] = useState('')
  const [smtpPort, setSmtpPort] = useState(587)
  const [smtpTLS, setSmtpTLS] = useState('starttls')
  const [smtpUser, setSmtpUser] = useState('')
  const [smtpPass, setSmtpPass] = useState('')
  const [smtpFrom, setSmtpFrom] = useState('')
  const [smtpEnabled, setSmtpEnabled] = useState(false)
  const [testRecip, setTestRecip] = useState('')

  const refresh = useCallback(async () => {
    if (!activeOrgId) return
    setLoading(true)
    setErr(null)
    try {
      const [pRes, tRes, uRes, eRes, dRes] = await Promise.all([
        listSSOProviders(activeOrgId),
        listSCIMTokens(activeOrgId),
        listOrgSCIMIdentities(activeOrgId),
        getEmailConfig(activeOrgId),
        listEmailDeliveries(activeOrgId),
      ])
      setProviders(pRes.items ?? [])
      setScimTokens(tRes.items ?? [])
      setScimUsers(uRes.items ?? [])
      setEmailCfg(eRes)
      setSmtpHost(eRes.host || '')
      setSmtpPort(eRes.port || 587)
      setSmtpTLS(eRes.tls_mode || 'starttls')
      setSmtpUser(eRes.username || '')
      setSmtpFrom(eRes.from_address || '')
      setSmtpEnabled(eRes.enabled)
      setDeliveries(dRes.items ?? [])
    } catch (e: any) {
      setErr(e?.message || 'Failed to load identity settings')
    } finally {
      setLoading(false)
    }
  }, [activeOrgId])

  useEffect(() => {
    void refresh()
  }, [refresh])

  async function onCreateSSO(e: FormEvent) {
    e.preventDefault()
    if (!activeOrgId) return
    setErr(null)
    setNotice(null)
    try {
      await createSSOProvider(activeOrgId, {
        name: ssoName,
        protocol,
        provider_type: protocol === 'saml' ? 'saml2' : providerType,
        issuer_url: issuerUrl,
        client_id: clientId,
        client_secret: clientSecret,
        saml_metadata_xml: samlMetaXml,
        default_role: defaultRole,
        auto_provision: true,
      })
      setSSOName('')
      setIssuerUrl('')
      setClientId('')
      setClientSecret('')
      setSamlMetaXml('')
      setNotice('Identity provider saved.')
      await refresh()
    } catch (ex: any) {
      setErr(ex?.message || 'Failed to save SSO provider')
    }
  }

  async function onCreateSCIMToken(e: FormEvent) {
    e.preventDefault()
    if (!activeOrgId) return
    setErr(null)
    try {
      const res = await createSCIMToken(activeOrgId, scimTokenName, 'read_only')
      setRevealedSecret(res.secret_token)
      setScimTokenName('')
      await refresh()
    } catch (ex: any) {
      setErr(ex?.message || 'Failed to create SCIM token')
    }
  }

  async function onSaveSMTP(e: FormEvent) {
    e.preventDefault()
    if (!activeOrgId) return
    setErr(null)
    setNotice(null)
    try {
      await saveEmailConfig(activeOrgId, {
        enabled: smtpEnabled,
        host: smtpHost,
        port: Number(smtpPort),
        tls_mode: smtpTLS,
        username: smtpUser,
        password: smtpPass,
        from_address: smtpFrom,
      })
      setSmtpPass('')
      setNotice('SMTP configuration saved.')
      await refresh()
    } catch (ex: any) {
      setErr(ex?.message || 'Failed to save SMTP configuration')
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="No Organization Selected" description="Select an organization from the top workspace switcher to configure SSO, SCIM, and SMTP." />
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold text-slate-900 dark:text-slate-100">Enterprise Identity & Provisioning</h1>
          <p className="text-xs text-slate-500 dark:text-slate-400">
            Configure OIDC/SAML 2.0 Single Sign-On, SCIM 2.0 directory sync, and SMTP notification delivery per organization.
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

      <div className="flex gap-2 border-b border-slate-200 dark:border-slate-800">
        {([
          ['sso', 'SSO Providers (OIDC / SAML)', Shield],
          ['scim', 'SCIM 2.0 Provisioning', Users],
          ['smtp', 'SMTP & Transactional Email', Mail],
        ] as const).map(([key, label, Icon]) => (
          <button
            key={key}
            onClick={() => setTab(key)}
            className={`inline-flex items-center gap-1.5 border-b-2 px-3 py-2 text-xs font-medium transition-colors ${
              tab === key
                ? 'border-blue-600 text-blue-600 dark:border-cyan-400 dark:text-cyan-400'
                : 'border-transparent text-slate-500 hover:text-slate-700 dark:text-slate-400'
            }`}
          >
            <Icon className="h-3.5 w-3.5" />
            {label}
          </button>
        ))}
      </div>

      {loading && providers.length === 0 ? (
        <LoadingSkeleton rows={4} />
      ) : tab === 'sso' ? (
        <div className="grid gap-6 lg:grid-cols-2">
          <Card title="Configured Identity Providers" subtitle="Local password + MFA recovery remains active even if external IdPs are unreachable.">
            {providers.length === 0 ? (
              <EmptyState title="No SSO Providers" description="Add an OIDC (Entra ID, Google, Okta, Keycloak) or SAML 2.0 provider." />
            ) : (
              <div className="space-y-3">
                {providers.map((p) => (
                  <div key={p.id} className="rounded-lg border border-slate-200 p-3 dark:border-slate-800">
                    <div className="flex items-start justify-between gap-2">
                      <div>
                        <div className="flex items-center gap-2">
                          <span className="text-sm font-medium text-slate-900 dark:text-slate-100">{p.name}</span>
                          <Badge tone="info">{p.protocol.toUpperCase()}</Badge>
                          <Badge tone={p.health_status === 'healthy' ? 'success' : p.health_status === 'unavailable' || p.health_status === 'error' ? 'error' : 'neutral'}>
                            {p.health_status}
                          </Badge>
                        </div>
                        <p className="mt-1 text-xs text-slate-500">
                          Type: {p.provider_type} · Default role: {p.default_role} · SP Metadata:{' '}
                          {p.protocol === 'saml' ? `/api/v2/sso/saml/${p.id}/metadata` : `/api/v2/sso/oidc/${p.id}/callback`}
                        </p>
                        {p.last_error && <p className="mt-1 text-xs text-red-500">{p.last_error}</p>}
                      </div>
                      <div className="flex items-center gap-1.5">
                        <button
                          onClick={async () => {
                            const res = await testSSOProvider(activeOrgId, p.id)
                            setNotice(res.healthy ? `SSO provider ${p.name} verified.` : `Check failed: ${res.error || res.status}`)
                            await refresh()
                          }}
                          className="rounded border border-slate-200 px-2 py-1 text-xs hover:bg-slate-50 dark:border-slate-700 dark:hover:bg-slate-800"
                        >
                          Test
                        </button>
                        <button
                          onClick={async () => {
                            await deleteSSOProvider(activeOrgId, p.id)
                            await refresh()
                          }}
                          className="rounded border border-red-200 p-1 text-red-600 hover:bg-red-50 dark:border-red-900/50 dark:text-red-400"
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </button>
                      </div>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </Card>

          <Card title="Add OIDC or SAML 2.0 Provider" subtitle="Secrets are envelope-encrypted at rest and never echoed back.">
            <form onSubmit={onCreateSSO} className="space-y-3">
              <div className="grid grid-cols-2 gap-3">
                <input
                  required
                  value={ssoName}
                  onChange={(e) => setSSOName(e.target.value)}
                  placeholder="Display name (e.g. Okta Prod)"
                  className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-xs dark:border-slate-700"
                />
                <select
                  value={protocol}
                  onChange={(e) => setProtocol(e.target.value as 'oidc' | 'saml')}
                  className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-xs dark:border-slate-700"
                >
                  <option value="oidc">OpenID Connect (PKCE + JWKS)</option>
                  <option value="saml">SAML 2.0 Service Provider</option>
                </select>
              </div>
              {protocol === 'oidc' ? (
                <>
                  <div className="grid grid-cols-2 gap-3">
                    <select
                      value={providerType}
                      onChange={(e) => setProviderType(e.target.value)}
                      className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-xs dark:border-slate-700"
                    >
                      <option value="entra_id">Microsoft Entra ID</option>
                      <option value="google">Google Workspace</option>
                      <option value="okta">Okta</option>
                      <option value="keycloak">Keycloak</option>
                      <option value="generic_oidc">Generic OIDC</option>
                    </select>
                    <input
                      required
                      value={issuerUrl}
                      onChange={(e) => setIssuerUrl(e.target.value)}
                      placeholder="https://issuer.example.com"
                      className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-xs dark:border-slate-700"
                    />
                  </div>
                  <div className="grid grid-cols-2 gap-3">
                    <input
                      required
                      value={clientId}
                      onChange={(e) => setClientId(e.target.value)}
                      placeholder="Client ID"
                      className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-xs dark:border-slate-700"
                    />
                    <input
                      type="password"
                      value={clientSecret}
                      onChange={(e) => setClientSecret(e.target.value)}
                      placeholder="Client Secret"
                      className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-xs dark:border-slate-700"
                    />
                  </div>
                </>
              ) : (
                <div className="space-y-2">
                  <textarea
                    rows={5}
                    required
                    value={samlMetaXml}
                    onChange={(e) => setSamlMetaXml(e.target.value)}
                    placeholder="Paste IdP SAML 2.0 EntityDescriptor XML..."
                    className="w-full rounded-lg border border-slate-300 bg-transparent px-3 py-2 font-mono text-xs dark:border-slate-700"
                  />
                  <button
                    type="button"
                    onClick={async () => {
                      try {
                        const res = await parseSAMLMetadata(activeOrgId, samlMetaXml)
                        setNotice(`Parsed IdP EntityID=${res.entity_id}, SSO=${res.sso_url}`)
                      } catch (ex: any) {
                        setErr(ex?.message || 'Invalid SAML metadata XML')
                      }
                    }}
                    className="text-xs font-medium text-blue-600 hover:underline dark:text-cyan-400"
                  >
                    Validate Metadata XML
                  </button>
                </div>
              )}
              <div className="flex items-center justify-between">
                <select
                  value={defaultRole}
                  onChange={(e) => setDefaultRole(e.target.value)}
                  className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-xs dark:border-slate-700"
                >
                  <option value="read_only">Default Role: read_only</option>
                  <option value="analyst">Default Role: analyst</option>
                  <option value="developer">Default Role: developer</option>
                  <option value="operator">Default Role: operator</option>
                </select>
                <button type="submit" className="inline-flex items-center gap-1.5 rounded-lg bg-blue-600 px-3.5 py-2 text-xs font-medium text-white hover:bg-blue-700">
                  <Plus className="h-3.5 w-3.5" /> Save Provider
                </button>
              </div>
            </form>
          </Card>
        </div>
      ) : tab === 'scim' ? (
        <div className="grid gap-6 lg:grid-cols-2">
          <Card title="SCIM 2.0 Provisioning Tokens" subtitle="Endpoint base: /api/v2/scim/v2 (RFC 7643 Users & Groups)">
            <form onSubmit={onCreateSCIMToken} className="mb-4 flex gap-2">
              <input
                required
                value={scimTokenName}
                onChange={(e) => setScimTokenName(e.target.value)}
                placeholder="Token label (e.g. Okta SCIM)"
                className="flex-1 rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-xs dark:border-slate-700"
              />
              <button type="submit" className="inline-flex items-center gap-1 rounded-lg bg-blue-600 px-3 py-2 text-xs font-medium text-white hover:bg-blue-700">
                <KeyRound className="h-3.5 w-3.5" /> Generate Token
              </button>
            </form>
            {revealedSecret && (
              <div className="mb-4 rounded-lg border border-amber-300 bg-amber-50 p-3 text-xs dark:border-amber-800 dark:bg-amber-950/40">
                <div className="font-semibold text-amber-900 dark:text-amber-300">Copy SCIM Bearer Token now (shown once):</div>
                <code className="mt-1 block break-all font-mono text-amber-800 dark:text-amber-200">{revealedSecret}</code>
              </div>
            )}
            <div className="space-y-2">
              {scimTokens.map((t) => (
                <div key={t.id} className="flex items-center justify-between rounded-lg border border-slate-200 p-2.5 text-xs dark:border-slate-800">
                  <div>
                    <span className="font-medium text-slate-900 dark:text-slate-100">{t.name}</span>{' '}
                    <span className="font-mono text-slate-500">{t.token_prefix}...</span>{' '}
                    <Badge tone={t.revoked_at ? 'error' : 'success'}>{t.revoked_at ? 'revoked' : 'active'}</Badge>
                  </div>
                  {!t.revoked_at && (
                    <div className="flex gap-2">
                      <button
                        onClick={async () => {
                          const r = await rotateSCIMToken(activeOrgId, t.id)
                          setRevealedSecret(r.secret_token)
                          await refresh()
                        }}
                        className="rounded border border-slate-200 px-2 py-1 hover:bg-slate-50 dark:border-slate-700"
                      >
                        Rotate
                      </button>
                      <button
                        onClick={async () => {
                          await revokeSCIMToken(activeOrgId, t.id)
                          await refresh()
                        }}
                        className="rounded border border-red-200 px-2 py-1 text-red-600 dark:border-red-900"
                      >
                        Revoke
                      </button>
                    </div>
                  )}
                </div>
              ))}
            </div>
          </Card>

          <Card title="Provisioned SCIM Identities" subtitle="Synchronized external users and activation state.">
            {scimUsers.length === 0 ? (
              <EmptyState title="No SCIM Identities Synced" description="SCIM directory pushes create and manage organization users here." />
            ) : (
              <div className="space-y-2">
                {scimUsers.map((u) => (
                  <div key={u.id} className="flex items-center justify-between rounded-lg border border-slate-200 px-3 py-2 text-xs dark:border-slate-800">
                    <div>
                      <div className="font-medium text-slate-900 dark:text-slate-100">{u.display_name || u.user_name}</div>
                      <div className="text-slate-500">{u.user_name} · ext:{u.external_id}</div>
                    </div>
                    <Badge tone={u.active ? 'success' : 'warning'}>{u.active ? 'active' : 'deactivated'}</Badge>
                  </div>
                ))}
              </div>
            )}
          </Card>
        </div>
      ) : (
        <div className="grid gap-6 lg:grid-cols-2">
          <Card
            title="SMTP Server Configuration"
            subtitle="Reports honest unconfigured/error status until tested against an active SMTP server."
            action={emailCfg && <Badge tone={emailCfg.status === 'healthy' ? 'success' : emailCfg.status === 'error' ? 'error' : 'warning'}>{emailCfg.status}</Badge>}
          >
            <form onSubmit={onSaveSMTP} className="space-y-3 text-xs">
              <label className="flex items-center gap-2 font-medium">
                <input type="checkbox" checked={smtpEnabled} onChange={(e) => setSmtpEnabled(e.target.checked)} />
                Enable SMTP delivery for verification, password resets, invitations & security alerts
              </label>
              <div className="grid grid-cols-3 gap-2">
                <input value={smtpHost} onChange={(e) => setSmtpHost(e.target.value)} placeholder="smtp.example.com" className="col-span-2 rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700" />
                <input type="number" value={smtpPort} onChange={(e) => setSmtpPort(Number(e.target.value))} placeholder="587" className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700" />
              </div>
              <div className="grid grid-cols-3 gap-2">
                <select value={smtpTLS} onChange={(e) => setSmtpTLS(e.target.value)} className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700">
                  <option value="starttls">STARTTLS</option>
                  <option value="implicit_tls">Implicit TLS (465)</option>
                  <option value="none">Plaintext (Dev only)</option>
                </select>
                <input value={smtpUser} onChange={(e) => setSmtpUser(e.target.value)} placeholder="SMTP Username" className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700" />
                <input type="password" value={smtpPass} onChange={(e) => setSmtpPass(e.target.value)} placeholder="SMTP Password" className="rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700" />
              </div>
              <input value={smtpFrom} onChange={(e) => setSmtpFrom(e.target.value)} placeholder="From Email (noreply@example.com)" className="w-full rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700" />
              <div className="flex flex-wrap items-center gap-2 pt-1">
                <button type="submit" className="rounded-lg bg-blue-600 px-3.5 py-2 font-medium text-white hover:bg-blue-700">Save SMTP Config</button>
                <input value={testRecip} onChange={(e) => setTestRecip(e.target.value)} placeholder="Test recipient email (optional)" className="flex-1 rounded-lg border border-slate-300 bg-transparent px-3 py-2 dark:border-slate-700" />
                <button
                  type="button"
                  onClick={async () => {
                    const r = await testEmailConfig(activeOrgId, testRecip)
                    setNotice(r.healthy ? 'SMTP connection verified.' : `SMTP test result (${r.status}): ${r.error}`)
                    await refresh()
                  }}
                  className="rounded-lg border border-slate-300 px-3 py-2 font-medium hover:bg-slate-50 dark:border-slate-700 dark:hover:bg-slate-800"
                >
                  Test Connection
                </button>
              </div>
              {emailCfg?.last_error && <p className="text-red-500">Last error: {emailCfg.last_error}</p>}
            </form>
          </Card>

          <Card title="Recent Email Deliveries" subtitle="Delivery log without exposing reset tokens or SMTP credentials.">
            {deliveries.length === 0 ? (
              <EmptyState title="No Email Deliveries" description="Transactional email attempts appear here with bounded backoff retry status." />
            ) : (
              <div className="space-y-2 text-xs">
                {deliveries.map((d) => (
                  <div key={d.id} className="flex items-center justify-between rounded-lg border border-slate-200 px-3 py-2 dark:border-slate-800">
                    <div>
                      <div className="font-medium text-slate-900 dark:text-slate-100">{d.subject}</div>
                      <div className="text-slate-500">{d.recipient} · template: {d.template} · attempts: {d.attempts}</div>
                      {d.last_error && <div className="text-red-500">{d.last_error}</div>}
                    </div>
                    <Badge tone={d.status === 'sent' ? 'success' : d.status === 'unconfigured' ? 'warning' : 'error'}>{d.status}</Badge>
                  </div>
                ))}
              </div>
            )}
          </Card>
        </div>
      )}
    </div>
  )
}
