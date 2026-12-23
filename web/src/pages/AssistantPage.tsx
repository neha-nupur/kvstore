import { FormEvent, useCallback, useEffect, useState } from 'react'
import { Send, ShieldAlert, Sparkles } from 'lucide-react'
import { Cluster, listClusters } from '../api/clusters'
import {
  IntelligenceQueryRecord,
  IntelligenceQueryResponse,
  askIntelligence,
  listIntelligenceHistory,
} from '../api/intelligence'
import { Badge, Card, EmptyState, ErrorBanner } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

const SUGGESTED_QUESTIONS = [
  'Why is this cluster experiencing high write latency?',
  'Which shard is contributing most to the current imbalance?',
  'Are repeated Raft elections correlated with network degradation?',
  'How has replication lag changed over the past 24 hours?',
  'Which nodes are approaching storage capacity?',
  'What caused the latest backup failure?',
  'What are the top risks for this cluster?',
  'Summarize the last hour of operational incidents.',
]

export function AssistantPage() {
  const { activeOrgId } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)
  const canQuery = can('ai:query')

  const [clusters, setClusters] = useState<Cluster[]>([])
  const [clusterId, setClusterId] = useState('')
  const [question, setQuestion] = useState('')
  const [response, setResponse] = useState<IntelligenceQueryResponse | null>(null)
  const [history, setHistory] = useState<IntelligenceQueryRecord[]>([])
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const loadContext = useCallback(async () => {
    if (!activeOrgId) return
    try {
      const [clsPage, hist] = await Promise.all([
        listClusters(activeOrgId),
        listIntelligenceHistory(activeOrgId, clusterId),
      ])
      setClusters(clsPage.items)
      setHistory(hist.items || [])
      if (!clusterId && clsPage.items.length > 0) {
        setClusterId(clsPage.items[0].id)
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load intelligence assistant history')
    }
  }, [activeOrgId, clusterId])

  useEffect(() => {
    void loadContext()
  }, [loadContext])

  async function submitQuestion(text: string) {
    if (!activeOrgId || !canQuery) return
    const trimmed = text.trim()
    if (!trimmed) return
    setSubmitting(true)
    setError(null)
    try {
      const res = await askIntelligence(activeOrgId, { cluster_id: clusterId || undefined, question: trimmed })
      setResponse(res)
      const hist = await listIntelligenceHistory(activeOrgId, clusterId)
      setHistory(hist.items || [])
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to query intelligence assistant')
    } finally {
      setSubmitting(false)
    }
  }

  function handleSubmit(e: FormEvent) {
    e.preventDefault()
    void submitQuestion(question)
  }

  if (!activeOrgId) {
    return (
      <Card>
        <EmptyState title="No organization selected" description="Select an organization to ask evidence-grounded intelligence questions." />
      </Card>
    )
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="flex items-center gap-2 text-2xl font-semibold text-slate-900 dark:text-slate-100">
            <Sparkles className="h-6 w-6 text-[#8B5CF6]" /> Operational Intelligence Assistant
          </h1>
          <p className="mt-1 text-sm text-slate-600 dark:text-slate-400">
            Read-only, tenant-scoped natural-language queries answered exclusively from persisted telemetry, correlations, RCA, and backups.
          </p>
        </div>

        <select
          aria-label="Target cluster"
          value={clusterId}
          onChange={(e) => setClusterId(e.target.value)}
          className="rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-sm dark:border-[#1E293B] dark:bg-[#101828]"
        >
          {clusters.length === 0 && <option value="">Default cluster</option>}
          {clusters.map((c) => (
            <option key={c.id} value={c.id}>{c.name}</option>
          ))}
        </select>
      </div>

      {error && <ErrorBanner message={error} />}

      {!canQuery ? (
        <Card>
          <EmptyState
            title="Permission required (ai:query)"
            description="Your current role or API key lacks the ai:query permission needed to execute intelligence queries."
          />
        </Card>
      ) : (
        <Card title="Ask an Operational Question">
          <form onSubmit={handleSubmit} className="space-y-3">
            <div className="flex flex-col gap-2 sm:flex-row">
              <input
                type="text"
                value={question}
                maxLength={512}
                onChange={(e) => setQuestion(e.target.value)}
                placeholder="Ask about latency, shard imbalance, Raft elections, replication lag, storage growth, or backups..."
                className="flex-1 rounded-lg border border-slate-200 bg-white px-3 py-2 text-sm text-slate-900 dark:border-[#1E293B] dark:bg-[#0B1220] dark:text-slate-100"
              />
              <button
                type="submit"
                disabled={submitting || question.trim() === ''}
                className="inline-flex items-center justify-center gap-1.5 rounded-lg bg-[#3978F6] px-4 py-2 text-sm font-medium text-white hover:bg-blue-600 disabled:opacity-50"
              >
                <Send className="h-4 w-4" /> {submitting ? 'Querying…' : 'Ask'}
              </button>
            </div>
            <div className="flex flex-wrap gap-1.5">
              {SUGGESTED_QUESTIONS.map((q) => (
                <button
                  key={q}
                  type="button"
                  onClick={() => {
                    setQuestion(q)
                    void submitQuestion(q)
                  }}
                  className="rounded-full border border-slate-200 px-2.5 py-1 text-xs text-slate-600 hover:border-[#3978F6] hover:text-[#3978F6] dark:border-[#1E293B] dark:text-slate-300"
                >
                  {q}
                </button>
              ))}
            </div>
          </form>
        </Card>
      )}

      {response && (
        <Card
          title="Evidence-Grounded Response"
          subtitle={`Intent: ${response.intent} · ${response.algo_version} · Freshness ${response.freshness_sec}s · Coverage ${(response.coverage_ratio * 100).toFixed(0)}%`}
          action={
            <div className="flex items-center gap-1.5">
              <Badge tone={response.status === 'answered' ? 'success' : response.status === 'rejected' ? 'error' : 'warning'}>
                {response.status}
              </Badge>
              <Badge tone="info">conf {(response.confidence * 100).toFixed(0)}%</Badge>
            </div>
          }
        >
          <div className="space-y-4">
            <p className="text-sm leading-relaxed text-slate-900 dark:text-slate-100">{response.answer}</p>

            {response.missing_info && response.missing_info.length > 0 && (
              <div className="flex items-start gap-2 rounded-lg border border-amber-500/30 bg-amber-500/10 p-2.5 text-xs text-amber-700 dark:text-amber-300">
                <ShieldAlert className="mt-0.5 h-4 w-4 shrink-0" />
                <div>
                  <div className="font-medium">Missing or unavailable telemetry noticed:</div>
                  <ul className="mt-0.5 list-disc pl-4">
                    {response.missing_info.map((m, idx) => <li key={idx}>{m}</li>)}
                  </ul>
                </div>
              </div>
            )}

            <div>
              <div className="text-xs font-semibold uppercase tracking-wide text-slate-500">
                Supporting Observations ({response.evidence?.length || 0})
              </div>
              {!response.evidence || response.evidence.length === 0 ? (
                <p className="mt-1 text-xs text-slate-500">No telemetry or event citations matched this query.</p>
              ) : (
                <div className="mt-2 space-y-1.5">
                  {response.evidence.map((ev, idx) => (
                    <div key={idx} className="rounded border border-slate-200 px-3 py-2 text-xs dark:border-[#1E293B]">
                      <span className="font-mono font-medium text-[#3978F6]">{ev.source_type}:{ev.source_id || 'cluster'}</span>{' '}
                      <span className="text-slate-700 dark:text-slate-300">{ev.summary}</span>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>
        </Card>
      )}

      <Card title="Recent Query Audit History">
        {history.length === 0 ? (
          <EmptyState title="No queries recorded" description="Submitted intelligence queries are audited here per organization." />
        ) : (
          <div className="space-y-2">
            {history.slice(0, 15).map((h) => (
              <div key={h.id} className="rounded-lg border border-slate-200 p-3 text-xs dark:border-[#1E293B]">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="font-medium text-slate-900 dark:text-slate-100">{h.question}</span>
                  <div className="flex items-center gap-1.5">
                    <Badge tone={h.status === 'answered' ? 'success' : h.status === 'rejected' ? 'error' : 'warning'}>{h.status}</Badge>
                    <span className="text-slate-500">{new Date(h.created_at).toLocaleString()}</span>
                  </div>
                </div>
                <p className="mt-1 text-slate-600 dark:text-slate-400">{h.answer_summary}</p>
              </div>
            ))}
          </div>
        )}
      </Card>
    </div>
  )
}
