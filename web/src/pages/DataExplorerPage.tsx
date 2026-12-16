import { FormEvent, useCallback, useEffect, useRef, useState } from 'react'
import {
  AlertTriangle,
  ArrowLeftRight,
  Clock,
  Database,
  Download,
  Eye,
  FileCode2,
  GitCommitHorizontal,
  History,
  Lock,
  RefreshCw,
  Search,
  ShieldAlert,
} from 'lucide-react'
import { Cluster, listClusters } from '../api/clusters'
import {
  compareExplorerVersions,
  ConsistencyMode,
  downloadExplorerExport,
  getExplorerHistory,
  getExplorerShardStats,
  getExplorerVersion,
  inspectExplorerKey,
  inspectExplorerTransaction,
  KeyHistoryResponse,
  KeyInspection,
  KeyListItem,
  KeyListResult,
  listExplorerKeys,
  listExplorerTransactions,
  RenderedValue,
  ShardStatistics,
  TransactionInspection,
  TransactionListResponse,
  TTLMetadata,
  VersionComparison,
  VersionSummary,
} from '../api/explorer'
import { listShards, ShardRecord } from '../api/sharding'
import { Badge, Card, EmptyState, ErrorBanner, LoadingSkeleton } from '../components/ui'
import { useWorkspace } from '../context/WorkspaceContext'
import { useOrgPermissions } from '../hooks/useOrgPermissions'

function statusTone(status: string): 'success' | 'warning' | 'error' | 'violet' | 'neutral' {
  switch (status) {
    case 'present':
    case 'committed':
    case 'active':
      return 'success'
    case 'expired':
    case 'expired_pending_cleanup':
    case 'prepared':
    case 'commit_pending':
      return 'warning'
    case 'tombstone':
    case 'aborted':
    case 'failed':
      return 'error'
    default:
      return 'neutral'
  }
}

function ttlBadgeText(ttl?: TTLMetadata): string {
  if (!ttl) return 'No TTL'
  switch (ttl.state) {
    case 'active':
      return `TTL ${Math.max(1, Math.round((ttl.remaining_ms || 0) / 1000))}s left`
    case 'expired_pending_cleanup':
      return 'Expired (pending cleanup)'
    case 'tombstone':
      return 'Tombstone'
    default:
      return 'No expiration'
  }
}

function formatSafeValueText(val?: RenderedValue, viewMode: 'pretty' | 'raw' | 'base64' | 'hex' = 'pretty'): string {
  if (!val) return ''
  if (viewMode === 'base64') return val.base64 || ''
  if (viewMode === 'hex') return val.hex_preview || ''
  if (val.encoding === 'empty') return '(empty value · 0 bytes)'
  if (val.encoding === 'binary') return val.preview || `[binary ${val.byte_length} bytes]`
  const raw = val.text ?? val.preview ?? ''
  if (viewMode === 'pretty' && val.encoding === 'json') {
    try {
      return JSON.stringify(JSON.parse(raw), null, 2)
    } catch {
      return raw
    }
  }
  return raw
}

export function DataExplorerPage({ initialTab = 'keys' }: { initialTab?: 'keys' | 'transactions' }) {
  const { activeOrgId } = useWorkspace()
  const { can } = useOrgPermissions(activeOrgId)

  const canRead = can('data:read')
  const canList = can('data:keys:list')
  const canHistory = can('data:history:read')
  const canTxns = can('data:transactions:read')
  const canMeta = can('data:metadata:read')
  const canExport = can('data:export')

  const [tab, setTab] = useState<'keys' | 'transactions'>(initialTab)
  const [clusters, setClusters] = useState<Cluster[]>([])
  const [selectedClusterId, setSelectedClusterId] = useState('')
  const [shards, setShards] = useState<ShardRecord[]>([])
  const [selectedShardId, setSelectedShardId] = useState('')

  // Search / query filters
  const [consistency, setConsistency] = useState<ConsistencyMode>('linearizable')
  const [exactKeyInput, setExactKeyInput] = useState('')
  const [prefix, setPrefix] = useState('')
  const [startKey, setStartKey] = useState('')
  const [endKey, setEndKey] = useState('')
  const [includeStart, setIncludeStart] = useState(true)
  const [includeEnd, setIncludeEnd] = useState(false)
  const [includeTombstones, setIncludeTombstones] = useState(false)
  const [includeExpired, setIncludeExpired] = useState(true)
  const [pageSize, setPageSize] = useState(50)

  // Results & pagination state
  const [listResult, setListResult] = useState<KeyListResult | null>(null)
  const [cursorHistory, setCursorHistory] = useState<string[]>([''])
  const [pageIdx, setPageIdx] = useState(0)
  const [selectedKey, setSelectedKey] = useState<string>('')
  const [inspection, setInspection] = useState<KeyInspection | null>(null)
  const [historyData, setHistoryData] = useState<KeyHistoryResponse | null>(null)
  const [selectedVersion, setSelectedVersion] = useState<VersionSummary | null>(null)
  const [compareLeftId, setCompareLeftId] = useState('')
  const [compareRightId, setCompareRightId] = useState('')
  const [comparison, setComparison] = useState<VersionComparison | null>(null)
  const [viewMode, setViewMode] = useState<'pretty' | 'raw' | 'base64' | 'hex'>('pretty')

  // Shard stats & Transactions
  const [shardStats, setShardStats] = useState<ShardStatistics | null>(null)
  const [txns, setTxns] = useState<TransactionListResponse | null>(null)
  const [txnLookupInput, setTxnLookupInput] = useState('')
  const [selectedTxn, setSelectedTxn] = useState<TransactionInspection | null>(null)

  const [loadingList, setLoadingList] = useState(false)
  const [loadingDetail, setLoadingDetail] = useState(false)
  const [exporting, setExporting] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const listAbortRef = useRef<AbortController | null>(null)
  const detailAbortRef = useRef<AbortController | null>(null)

  useEffect(() => {
    setTab(initialTab)
  }, [initialTab])

  useEffect(() => {
    if (!activeOrgId) return
    listClusters(activeOrgId, { limit: 100 })
      .then((page) => {
        setClusters(page.items)
        if (page.items.length > 0 && !selectedClusterId) {
          setSelectedClusterId(page.items[0].id)
        }
      })
      .catch((err) => setError(err instanceof Error ? err.message : 'Failed loading clusters'))
  }, [activeOrgId, selectedClusterId])

  useEffect(() => {
    if (!activeOrgId || !selectedClusterId) return
    listShards(activeOrgId, selectedClusterId)
      .then((res) => setShards(res.items || []))
      .catch(() => setShards([]))
  }, [activeOrgId, selectedClusterId])

  const fetchKeysPage = useCallback(
    async (cursor: string, resetCursors = false) => {
      if (!activeOrgId || !selectedClusterId || !canList) return
      listAbortRef.current?.abort()
      const ac = new AbortController()
      listAbortRef.current = ac
      setLoadingList(true)
      setError(null)
      try {
        const res = await listExplorerKeys(
          activeOrgId,
          selectedClusterId,
          {
            prefix: prefix.trim() || undefined,
            start_key: startKey.trim() || undefined,
            end_key: endKey.trim() || undefined,
            include_start: includeStart,
            include_end: includeEnd,
            include_tombstones: includeTombstones,
            include_expired: includeExpired,
            shard_id: selectedShardId || undefined,
            consistency: consistency === 'historical' ? 'linearizable' : consistency,
            limit: pageSize,
            cursor: cursor || undefined,
          },
          ac.signal
        )
        setListResult(res)
        if (resetCursors) {
          setCursorHistory([''])
          setPageIdx(0)
        }
      } catch (err) {
        if ((err as Error).name !== 'AbortError') {
          setError(err instanceof Error ? err.message : 'Failed to list keys')
        }
      } finally {
        setLoadingList(false)
      }
    },
    [
      activeOrgId,
      selectedClusterId,
      canList,
      prefix,
      startKey,
      endKey,
      includeStart,
      includeEnd,
      includeTombstones,
      includeExpired,
      selectedShardId,
      consistency,
      pageSize,
    ]
  )

  const loadKeyDetail = useCallback(
    async (key: string, loadFull = false) => {
      if (!activeOrgId || !selectedClusterId || !key || !canRead) return
      detailAbortRef.current?.abort()
      const ac = new AbortController()
      detailAbortRef.current = ac
      setLoadingDetail(true)
      setError(null)
      setSelectedKey(key)
      setSelectedVersion(null)
      setComparison(null)
      try {
        const insp = await inspectExplorerKey(
          activeOrgId,
          selectedClusterId,
          {
            key,
            consistency: consistency === 'historical' ? 'linearizable' : consistency,
            include_history: canHistory,
            full: loadFull,
            shard_id: selectedShardId || undefined,
          },
          ac.signal
        )
        setInspection(insp)
        if (canHistory) {
          const hist = await getExplorerHistory(
            activeOrgId,
            selectedClusterId,
            {
              key,
              consistency: consistency === 'historical' ? 'linearizable' : consistency,
              limit: 50,
              shard_id: selectedShardId || undefined,
            },
            ac.signal
          )
          setHistoryData(hist)
          if (hist.versions && hist.versions.length >= 2) {
            setCompareLeftId(hist.versions[1].version_id)
            setCompareRightId(hist.versions[0].version_id)
          } else if (hist.versions && hist.versions.length === 1) {
            setCompareLeftId(hist.versions[0].version_id)
            setCompareRightId(hist.versions[0].version_id)
          }
        }
      } catch (err) {
        if ((err as Error).name !== 'AbortError') {
          setError(err instanceof Error ? err.message : 'Failed inspecting key')
        }
      } finally {
        setLoadingDetail(false)
      }
    },
    [activeOrgId, selectedClusterId, canRead, canHistory, consistency, selectedShardId]
  )

  const loadTransactions = useCallback(async () => {
    if (!activeOrgId || !selectedClusterId || !canTxns) return
    setError(null)
    try {
      const res = await listExplorerTransactions(activeOrgId, selectedClusterId, 50)
      setTxns(res)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed loading transactions')
    }
  }, [activeOrgId, selectedClusterId, canTxns])

  useEffect(() => {
    if (!selectedClusterId) return
    if (tab === 'keys' && canList) {
      void fetchKeysPage('', true)
    }
    if (tab === 'transactions' && canTxns) {
      void loadTransactions()
    }
  }, [selectedClusterId, tab, canList, canTxns, fetchKeysPage, loadTransactions])

  useEffect(() => {
    if (!activeOrgId || !selectedClusterId || !canMeta) return
    const targetShard = selectedShardId || (shards[0]?.shard_id ?? 'default')
    getExplorerShardStats(activeOrgId, selectedClusterId, targetShard)
      .then((s) => setShardStats(s))
      .catch(() => setShardStats(null))
  }, [activeOrgId, selectedClusterId, selectedShardId, shards, canMeta])

  const handleSearchSubmit = (e: FormEvent) => {
    e.preventDefault()
    if (exactKeyInput.trim()) {
      void loadKeyDetail(exactKeyInput.trim(), false)
      return
    }
    void fetchKeysPage('', true)
  }

  const handleNextPage = () => {
    if (!listResult?.next_cursor) return
    const nextIdx = pageIdx + 1
    const nextHist = [...cursorHistory.slice(0, nextIdx), listResult.next_cursor]
    setCursorHistory(nextHist)
    setPageIdx(nextIdx)
    void fetchKeysPage(listResult.next_cursor, false)
  }

  const handlePrevPage = () => {
    if (pageIdx <= 0) return
    const prevIdx = pageIdx - 1
    setPageIdx(prevIdx)
    void fetchKeysPage(cursorHistory[prevIdx] || '', false)
  }

  const handleInspectVersion = async (versionId: string) => {
    if (!activeOrgId || !selectedClusterId || !selectedKey || !canHistory) return
    setError(null)
    try {
      const res = await getExplorerVersion(activeOrgId, selectedClusterId, {
        key: selectedKey,
        version_id: versionId,
        full: true,
        shard_id: inspection?.shard_id || selectedShardId || undefined,
      })
      setSelectedVersion(res.version)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed reading version')
    }
  }

  const handleCompareVersions = async () => {
    if (!activeOrgId || !selectedClusterId || !selectedKey || !compareLeftId || !compareRightId || !canHistory) return
    setError(null)
    try {
      const res = await compareExplorerVersions(activeOrgId, selectedClusterId, {
        key: selectedKey,
        left: compareLeftId,
        right: compareRightId,
        shard_id: inspection?.shard_id || selectedShardId || undefined,
      })
      setComparison(res)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed comparing versions')
    }
  }

  const handleTxnLookup = async (e: FormEvent) => {
    e.preventDefault()
    if (!activeOrgId || !selectedClusterId || !txnLookupInput.trim() || !canTxns) return
    setError(null)
    try {
      const res = await inspectExplorerTransaction(activeOrgId, selectedClusterId, txnLookupInput.trim())
      setSelectedTxn(res)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Transaction not found')
    }
  }

  const handleExport = async () => {
    if (!activeOrgId || !selectedClusterId || !canExport) return
    setExporting(true)
    setError(null)
    try {
      const blob = await downloadExplorerExport(activeOrgId, selectedClusterId, {
        prefix: prefix.trim() || undefined,
        start_key: startKey.trim() || undefined,
        end_key: endKey.trim() || undefined,
        shard_id: selectedShardId || undefined,
        consistency: consistency === 'historical' ? 'linearizable' : consistency,
        max_items: 500,
      })
      const url = URL.createObjectURL(blob)
      const a = document.createElement('a')
      a.href = url
      a.download = `${selectedClusterId}-export.ndjson`
      a.click()
      URL.revokeObjectURL(url)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Bounded export failed')
    } finally {
      setExporting(false)
    }
  }

  if (!activeOrgId) {
    return <EmptyState title="No organization selected" description="Select an organization to inspect stored cluster data." />
  }

  if (!canRead && !canList && !canTxns) {
    return (
      <Card title="Data Explorer Access Restricted">
        <ErrorBanner
          title="Permission Denied"
          message="Your role does not grant data:read, data:keys:list, or data:transactions:read in this organization."
        />
      </Card>
    )
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <div className="flex items-center gap-2">
            <h1 className="text-xl font-semibold tracking-tight">Enterprise Data Explorer</h1>
            <Badge tone="info">
              <Lock className="mr-1 inline h-3 w-3" /> Read-Only Inspector
            </Badge>
          </div>
          <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
            Authoritative Data Plane key/value inspection, shard placement, MVCC version history, TTL metadata, and 2PC state
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <select
            aria-label="Select cluster"
            value={selectedClusterId}
            onChange={(e) => setSelectedClusterId(e.target.value)}
            className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
          >
            {clusters.map((c) => (
              <option key={c.id} value={c.id}>
                {c.name} ({c.slug})
              </option>
            ))}
          </select>

          <select
            aria-label="Filter shard"
            value={selectedShardId}
            onChange={(e) => setSelectedShardId(e.target.value)}
            className="rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-xs dark:border-slate-700 dark:bg-slate-900"
          >
            <option value="">All shards</option>
            {shards.map((s) => (
              <option key={s.shard_id} value={s.shard_id}>
                {s.shard_id} ({s.state})
              </option>
            ))}
          </select>

          <div className="inline-flex rounded-lg border border-slate-200 p-0.5 dark:border-slate-800">
            <button
              type="button"
              onClick={() => setTab('keys')}
              className={`rounded-md px-3 py-1 text-xs font-medium ${tab === 'keys' ? 'bg-[#3978F6] text-white' : 'text-slate-500'}`}
            >
              Keys & MVCC
            </button>
            <button
              type="button"
              onClick={() => setTab('transactions')}
              className={`rounded-md px-3 py-1 text-xs font-medium ${tab === 'transactions' ? 'bg-[#3978F6] text-white' : 'text-slate-500'}`}
            >
              Transactions (2PC)
            </button>
          </div>
        </div>
      </div>

      {error && <ErrorBanner title="Data Explorer Error" message={error} />}

      {shardStats && (
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
          <div className="rounded-xl border border-slate-200 bg-white p-3 dark:border-slate-800 dark:bg-slate-900/60">
            <div className="text-[11px] text-slate-500">Live Keys / Total</div>
            <div className="mt-1 text-sm font-semibold">
              {shardStats.live_key_count} / {shardStats.key_count}
            </div>
          </div>
          <div className="rounded-xl border border-slate-200 bg-white p-3 dark:border-slate-800 dark:bg-slate-900/60">
            <div className="text-[11px] text-slate-500">Retained MVCC Versions</div>
            <div className="mt-1 text-sm font-semibold">{shardStats.version_count}</div>
          </div>
          <div className="rounded-xl border border-slate-200 bg-white p-3 dark:border-slate-800 dark:bg-slate-900/60">
            <div className="text-[11px] text-slate-500">Expired (Pending Cleanup)</div>
            <div className="mt-1 text-sm font-semibold text-amber-500">{shardStats.expired_pending_count}</div>
          </div>
          <div className="rounded-xl border border-slate-200 bg-white p-3 dark:border-slate-800 dark:bg-slate-900/60">
            <div className="text-[11px] text-slate-500">Tombstones / GC Pruned</div>
            <div className="mt-1 text-sm font-semibold">
              {shardStats.tombstone_key_count} / {shardStats.gc_collected_total}
            </div>
          </div>
          <div className="rounded-xl border border-slate-200 bg-white p-3 dark:border-slate-800 dark:bg-slate-900/60">
            <div className="text-[11px] text-slate-500">Pending 2PC Intents</div>
            <div className="mt-1 text-sm font-semibold">{shardStats.pending_intents}</div>
          </div>
        </div>
      )}

      {tab === 'keys' ? (
        <div className="space-y-4">
          <Card title="Query Keyspace" subtitle="Bounded server-side cursor pagination with explicit consistency guarantees">
            <form onSubmit={handleSearchSubmit} className="space-y-3">
              <div className="grid gap-3 md:grid-cols-4">
                <input
                  type="text"
                  value={exactKeyInput}
                  onChange={(e) => setExactKeyInput(e.target.value)}
                  placeholder="Exact key lookup (optional)"
                  aria-label="Exact key lookup"
                  className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs font-mono dark:border-slate-700 dark:bg-slate-900"
                />
                <input
                  type="text"
                  value={prefix}
                  onChange={(e) => setPrefix(e.target.value)}
                  placeholder="Prefix filter (e.g. orders/)"
                  aria-label="Prefix filter"
                  className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs font-mono dark:border-slate-700 dark:bg-slate-900"
                />
                <div className="flex gap-2">
                  <input
                    type="text"
                    value={startKey}
                    onChange={(e) => setStartKey(e.target.value)}
                    placeholder="Start key"
                    aria-label="Start key"
                    className="w-1/2 rounded-lg border border-slate-300 bg-white px-2.5 py-2 text-xs font-mono dark:border-slate-700 dark:bg-slate-900"
                  />
                  <input
                    type="text"
                    value={endKey}
                    onChange={(e) => setEndKey(e.target.value)}
                    placeholder="End key"
                    aria-label="End key"
                    className="w-1/2 rounded-lg border border-slate-300 bg-white px-2.5 py-2 text-xs font-mono dark:border-slate-700 dark:bg-slate-900"
                  />
                </div>
                <select
                  aria-label="Consistency mode"
                  value={consistency}
                  onChange={(e) => setConsistency(e.target.value as ConsistencyMode)}
                  className="rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
                >
                  <option value="linearizable">Linearizable Read (Leader ReadIndex)</option>
                  <option value="snapshot">Snapshot Read (MVCC Timestamp)</option>
                  <option value="local">Local Replica State (Best Effort)</option>
                </select>
              </div>

              <div className="flex flex-wrap items-center justify-between gap-3 text-xs text-slate-600 dark:text-slate-300">
                <div className="flex flex-wrap items-center gap-4">
                  <label className="flex items-center gap-1.5">
                    <input type="checkbox" checked={includeStart} onChange={(e) => setIncludeStart(e.target.checked)} />
                    Include start
                  </label>
                  <label className="flex items-center gap-1.5">
                    <input type="checkbox" checked={includeEnd} onChange={(e) => setIncludeEnd(e.target.checked)} />
                    Include end
                  </label>
                  <label className="flex items-center gap-1.5">
                    <input type="checkbox" checked={includeTombstones} onChange={(e) => setIncludeTombstones(e.target.checked)} />
                    Show tombstones
                  </label>
                  <label className="flex items-center gap-1.5">
                    <input type="checkbox" checked={includeExpired} onChange={(e) => setIncludeExpired(e.target.checked)} />
                    Show expired
                  </label>
                  <select
                    aria-label="Page size"
                    value={pageSize}
                    onChange={(e) => setPageSize(Number(e.target.value))}
                    className="rounded border border-slate-300 bg-white px-2 py-1 text-xs dark:border-slate-700 dark:bg-slate-900"
                  >
                    <option value={25}>25 / page</option>
                    <option value={50}>50 / page</option>
                    <option value={100}>100 / page</option>
                    <option value={200}>200 / page (max)</option>
                  </select>
                </div>

                <div className="flex items-center gap-2">
                  {canExport && (
                    <button
                      type="button"
                      disabled={exporting}
                      onClick={() => void handleExport()}
                      className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 disabled:opacity-50 dark:border-slate-700 dark:hover:bg-slate-800"
                    >
                      <Download className="h-3.5 w-3.5" />
                      {exporting ? 'Exporting...' : 'Bounded NDJSON Export'}
                    </button>
                  )}
                  <button
                    type="submit"
                    className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-3.5 py-1.5 text-xs font-medium text-white hover:bg-[#2F64D4]"
                  >
                    <Search className="h-3.5 w-3.5" />
                    {exactKeyInput.trim() ? 'Inspect Key' : 'Run Query'}
                  </button>
                </div>
              </div>
            </form>
          </Card>

          {listResult?.partial && (
            <div className="flex items-start gap-2.5 rounded-xl border border-amber-300 bg-amber-50 p-3 text-xs text-amber-900 dark:border-amber-500/40 dark:bg-amber-500/10 dark:text-amber-200">
              <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
              <div>
                <div className="font-semibold">Partial Multi-Shard Results</div>
                <div>
                  Unavailable shard(s): {(listResult.unavailable_shards || []).join(', ')}. Results from reachable shards are displayed honestly with explicit exclusions.
                </div>
              </div>
            </div>
          )}

          <div className="grid gap-6 lg:grid-cols-12">
            {/* Key Listing */}
            <div className="lg:col-span-5">
              <Card
                title="Key Inventory"
                subtitle={
                  listResult
                    ? `Topology v${listResult.topology_version || 1} · ${listResult.consistency} · Scanned ${listResult.keys_scanned}`
                    : 'Paginated Data Plane keys'
                }
              >
                {loadingList ? (
                  <LoadingSkeleton rows={5} />
                ) : !canList ? (
                  <p className="text-xs text-slate-500">Missing data:keys:list permission; use Exact Key Lookup above if permitted.</p>
                ) : !listResult || listResult.items.length === 0 ? (
                  <EmptyState title="No matching keys" description="Adjust prefix/range bounds or select another cluster." />
                ) : (
                  <div className="space-y-2">
                    <div className="max-h-[540px] divide-y divide-slate-200 overflow-y-auto dark:divide-slate-800">
                      {listResult.items.map((item: KeyListItem) => (
                        <button
                          key={`${item.shard_id || 's'}:${item.key}`}
                          type="button"
                          onClick={() => void loadKeyDetail(item.key, false)}
                          className={`w-full px-2 py-2.5 text-left transition-colors hover:bg-slate-50 dark:hover:bg-slate-800/50 ${
                            selectedKey === item.key ? 'bg-[#3978F6]/10 dark:bg-[#3978F6]/15' : ''
                          }`}
                        >
                          <div className="flex items-center justify-between gap-2">
                            <span className="truncate font-mono text-xs font-medium">{item.key}</span>
                            <div className="flex items-center gap-1.5">
                              {item.shard_id && <Badge tone="neutral">{item.shard_id}</Badge>}
                              <Badge tone={statusTone(item.status)}>{item.status}</Badge>
                            </div>
                          </div>
                          <div className="mt-1 truncate font-mono text-[11px] text-slate-500 dark:text-slate-400">
                            {item.value.encoding === 'empty'
                              ? '(empty)'
                              : item.value.preview || `[${item.value.encoding} ${item.value.byte_length}B]`}
                          </div>
                          <div className="mt-1 flex items-center justify-between text-[10px] text-slate-400">
                            <span>
                              {item.value.byte_length} B · {item.version_count} ver(s)
                            </span>
                            <span>{ttlBadgeText(item.ttl)}</span>
                          </div>
                        </button>
                      ))}
                    </div>

                    <div className="flex items-center justify-between border-t border-slate-200 pt-3 text-xs dark:border-slate-800">
                      <button
                        type="button"
                        disabled={pageIdx === 0}
                        onClick={handlePrevPage}
                        className="rounded border border-slate-300 px-2.5 py-1 disabled:opacity-40 dark:border-slate-700"
                      >
                        Previous
                      </button>
                      <span className="text-slate-500">
                        Page {pageIdx + 1} · Model: {listResult.cursor_model}
                      </span>
                      <button
                        type="button"
                        disabled={!listResult.has_more || !listResult.next_cursor}
                        onClick={handleNextPage}
                        className="rounded border border-slate-300 px-2.5 py-1 disabled:opacity-40 dark:border-slate-700"
                      >
                        Next
                      </button>
                    </div>
                  </div>
                )}
              </Card>
            </div>

            {/* Key Detail & MVCC Version History */}
            <div className="space-y-6 lg:col-span-7">
              <Card
                title={selectedKey ? `Key Inspection: ${selectedKey}` : 'Select a key to inspect'}
                subtitle={
                  inspection
                    ? `Shard ${inspection.shard_id || 'default'} · Topology v${inspection.topology_version || 1} · ${inspection.consistency}`
                    : 'Safe rendering (no active script/HTML execution)'
                }
              >
                {loadingDetail ? (
                  <LoadingSkeleton rows={4} />
                ) : !inspection ? (
                  <EmptyState title="No key selected" description="Click any key on the left or run an exact key lookup." />
                ) : (
                  <div className="space-y-4">
                    <div className="flex flex-wrap items-center gap-2">
                      <Badge tone={statusTone(inspection.status)}>{inspection.status}</Badge>
                      <Badge tone={statusTone(inspection.ttl.state)}>{ttlBadgeText(inspection.ttl)}</Badge>
                      <Badge tone="neutral">{inspection.encoding}</Badge>
                      {inspection.has_pending_intent && (
                        <Badge tone="warning">
                          <ShieldAlert className="mr-1 inline h-3 w-3" /> Prepared 2PC Intent Lock Present
                        </Badge>
                      )}
                      {inspection.fenced_by_migration && (
                        <Badge tone="error">Range Fenced ({inspection.fenced_by_migration})</Badge>
                      )}
                    </div>

                    <div className="grid gap-2 rounded-lg bg-slate-50 p-3 text-xs sm:grid-cols-2 dark:bg-slate-950/60">
                      <div>
                        <span className="text-slate-500">MVCC Version:</span>{' '}
                        <span className="font-mono">{inspection.current_version_id || 'none'}</span>
                      </div>
                      <div>
                        <span className="text-slate-500">HLC Timestamp:</span>{' '}
                        <span className="font-mono">{inspection.commit_ts_text || 'none'}</span>
                      </div>
                      <div>
                        <span className="text-slate-500">Size / SHA-256:</span>{' '}
                        <span className="font-mono">
                          {inspection.byte_length} B ({inspection.checksum_sha256?.slice(0, 16) || 'n/a'}…)
                        </span>
                      </div>
                      <div>
                        <span className="text-slate-500">Raft Commit / Applied:</span>{' '}
                        <span className="font-mono">
                          term {inspection.term || 0} · readIdx {inspection.read_index || 0} / applied {inspection.applied_index || 0}
                        </span>
                      </div>
                      {inspection.ttl.has_ttl && (
                        <div className="sm:col-span-2">
                          <Clock className="mr-1 inline h-3.5 w-3.5 text-slate-400" />
                          <span className="text-slate-500">Expiration:</span>{' '}
                          <span className="font-mono">{inspection.ttl.expires_at}</span> ·{' '}
                          <span>
                            {inspection.ttl.visible_to_normal_reads ? 'Visible to normal reads' : 'Invisible to normal reads'}
                          </span>
                        </div>
                      )}
                    </div>

                    {inspection.note && (
                      <div className="rounded-lg border border-slate-200 bg-slate-50 px-3 py-2 text-[11px] text-slate-600 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-400">
                        {inspection.note}
                      </div>
                    )}

                    <div className="space-y-2">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex items-center gap-1.5 text-xs font-medium">
                          <FileCode2 className="h-4 w-4 text-slate-400" />
                          Value Payload
                          {inspection.value?.truncated && <Badge tone="warning">Truncated Preview</Badge>}
                        </div>
                        <div className="flex items-center gap-1.5">
                          {(['pretty', 'raw', 'base64', 'hex'] as const).map((m) => (
                            <button
                              key={m}
                              type="button"
                              onClick={() => setViewMode(m)}
                              className={`rounded px-2 py-0.5 text-[11px] ${
                                viewMode === m ? 'bg-[#3978F6] text-white' : 'border border-slate-300 dark:border-slate-700'
                              }`}
                            >
                              {m.toUpperCase()}
                            </button>
                          ))}
                          {inspection.value?.truncated && (
                            <button
                              type="button"
                              onClick={() => void loadKeyDetail(selectedKey, true)}
                              className="rounded border border-amber-400 px-2 py-0.5 text-[11px] text-amber-600 dark:text-amber-300"
                            >
                              Load Full (Bounded)
                            </button>
                          )}
                        </div>
                      </div>
                      <pre className="max-h-64 overflow-auto rounded-lg border border-slate-200 bg-slate-950 p-3 font-mono text-xs text-slate-100 whitespace-pre-wrap break-all dark:border-slate-800">
                        {formatSafeValueText(inspection.value, viewMode)}
                      </pre>
                    </div>
                  </div>
                )}
              </Card>

              {canHistory && historyData && (
                <Card
                  title="MVCC Version History & Comparison"
                  subtitle={`Retained: ${historyData.retained_version_count} · GC Collected Total: ${historyData.gc_collected_total}`}
                >
                  {historyData.history_may_be_compacted && (
                    <div className="mb-3 flex items-center gap-2 rounded-lg border border-amber-300 bg-amber-50 p-2.5 text-xs text-amber-900 dark:border-amber-500/40 dark:bg-amber-500/10 dark:text-amber-200">
                      <History className="h-4 w-4 shrink-0" />
                      <span>
                        Background MVCC GC has compacted older versions (total pruned on shard: {historyData.gc_collected_total}); retained versions below represent available history.
                      </span>
                    </div>
                  )}

                  {historyData.versions && historyData.versions.length > 0 ? (
                    <div className="space-y-4">
                      <div className="overflow-x-auto">
                        <table className="w-full text-left text-xs">
                          <thead className="border-b border-slate-200 text-[11px] text-slate-500 dark:border-slate-800">
                            <tr>
                              <th className="py-1.5 pr-3">Version ID</th>
                              <th className="py-1.5 pr-3">State</th>
                              <th className="py-1.5 pr-3">Bytes</th>
                              <th className="py-1.5 pr-3">TTL</th>
                              <th className="py-1.5">Inspect</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-slate-200 dark:divide-slate-800">
                            {historyData.versions.map((v) => (
                              <tr key={v.version_id}>
                                <td className="py-1.5 pr-3 font-mono text-[11px]">
                                  {v.version_id}{' '}
                                  {v.current_visible && <Badge tone="success">current</Badge>}
                                </td>
                                <td className="py-1.5 pr-3">
                                  {v.deleted ? <Badge tone="error">tombstone</Badge> : <Badge tone="neutral">committed</Badge>}
                                </td>
                                <td className="py-1.5 pr-3 font-mono">{v.value.byte_length} B</td>
                                <td className="py-1.5 pr-3">{ttlBadgeText(v.ttl)}</td>
                                <td className="py-1.5">
                                  <button
                                    type="button"
                                    onClick={() => void handleInspectVersion(v.version_id)}
                                    className="inline-flex items-center gap-1 rounded border border-slate-300 px-2 py-0.5 text-[11px] hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
                                  >
                                    <Eye className="h-3 w-3" /> View
                                  </button>
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>

                      {historyData.versions.length >= 2 && (
                        <div className="flex flex-wrap items-center gap-2 border-t border-slate-200 pt-3 text-xs dark:border-slate-800">
                          <GitCommitHorizontal className="h-4 w-4 text-slate-400" />
                          <span>Compare:</span>
                          <select
                            aria-label="Left version"
                            value={compareLeftId}
                            onChange={(e) => setCompareLeftId(e.target.value)}
                            className="rounded border border-slate-300 bg-white px-2 py-1 font-mono text-[11px] dark:border-slate-700 dark:bg-slate-900"
                          >
                            {historyData.versions.map((v) => (
                              <option key={v.version_id} value={v.version_id}>
                                {v.version_id}
                              </option>
                            ))}
                          </select>
                          <span>vs</span>
                          <select
                            aria-label="Right version"
                            value={compareRightId}
                            onChange={(e) => setCompareRightId(e.target.value)}
                            className="rounded border border-slate-300 bg-white px-2 py-1 font-mono text-[11px] dark:border-slate-700 dark:bg-slate-900"
                          >
                            {historyData.versions.map((v) => (
                              <option key={v.version_id} value={v.version_id}>
                                {v.version_id}
                              </option>
                            ))}
                          </select>
                          <button
                            type="button"
                            onClick={() => void handleCompareVersions()}
                            className="rounded bg-slate-900 px-2.5 py-1 text-[11px] font-medium text-white dark:bg-slate-100 dark:text-slate-900"
                          >
                            Compare Versions
                          </button>
                        </div>
                      )}

                      {selectedVersion && (
                        <div className="rounded-lg border border-slate-200 p-3 dark:border-slate-800">
                          <div className="mb-1 text-xs font-semibold">
                            Historical Version {selectedVersion.version_id} ({selectedVersion.value.encoding})
                          </div>
                          <pre className="max-h-40 overflow-auto rounded bg-slate-950 p-2 font-mono text-[11px] text-slate-100 whitespace-pre-wrap break-all">
                            {selectedVersion.deleted ? '(tombstone deletion)' : formatSafeValueText(selectedVersion.value, 'pretty')}
                          </pre>
                        </div>
                      )}

                      {comparison && (
                        <div className="grid gap-3 rounded-lg border border-slate-200 p-3 md:grid-cols-2 dark:border-slate-800">
                          <div className="md:col-span-2 flex flex-wrap items-center gap-2 text-xs">
                            <Badge tone={comparison.identical_bytes ? 'success' : 'warning'}>
                              {comparison.identical_bytes ? 'Identical Value Bytes' : `Changed (${comparison.byte_delta >= 0 ? '+' : ''}${comparison.byte_delta} B)`}
                            </Badge>
                            <Badge tone={comparison.same_ttl ? 'neutral' : 'warning'}>
                              {comparison.same_ttl ? 'Same TTL' : 'TTL Changed'}
                            </Badge>
                          </div>
                          <div>
                            <div className="mb-1 font-mono text-[11px] text-slate-500">Left: {comparison.left.version_id}</div>
                            <pre className="max-h-40 overflow-auto rounded bg-slate-950 p-2 font-mono text-[11px] text-slate-100 whitespace-pre-wrap break-all">
                              {comparison.left.deleted ? '(tombstone)' : formatSafeValueText(comparison.left.value, 'raw')}
                            </pre>
                          </div>
                          <div>
                            <div className="mb-1 font-mono text-[11px] text-slate-500">Right: {comparison.right.version_id}</div>
                            <pre className="max-h-40 overflow-auto rounded bg-slate-950 p-2 font-mono text-[11px] text-slate-100 whitespace-pre-wrap break-all">
                              {comparison.right.deleted ? '(tombstone)' : formatSafeValueText(comparison.right.value, 'raw')}
                            </pre>
                          </div>
                        </div>
                      )}
                    </div>
                  ) : (
                    <EmptyState title="No retained versions" description="This key has no retained MVCC versions." />
                  )}
                </Card>
              )}
            </div>
          </div>
        </div>
      ) : (
        <div className="space-y-4">
          <Card
            title="Read-Only Transaction Inspector (2PC)"
            subtitle={
              txns
                ? `Source: ${txns.source} · Coordinator available: ${txns.coordinator_available ? 'Yes' : 'No (shard participant intents only)'}`
                : 'Inspect cross-shard 2PC coordinator WAL decisions and participant locks without exposing uncommitted values'
            }
          >
            {!canTxns ? (
              <ErrorBanner title="Permission Denied" message="Missing data:transactions:read permission." />
            ) : (
              <div className="space-y-4">
                <form onSubmit={handleTxnLookup} className="flex flex-wrap items-center gap-2">
                  <input
                    type="text"
                    value={txnLookupInput}
                    onChange={(e) => setTxnLookupInput(e.target.value)}
                    placeholder="Lookup Transaction ID (uint64)"
                    className="w-64 rounded-lg border border-slate-300 bg-white px-3 py-1.5 font-mono text-xs dark:border-slate-700 dark:bg-slate-900"
                  />
                  <button
                    type="submit"
                    className="inline-flex items-center gap-1.5 rounded-lg bg-[#3978F6] px-3 py-1.5 text-xs font-medium text-white"
                  >
                    <ArrowLeftRight className="h-3.5 w-3.5" /> Lookup Txn
                  </button>
                  <button
                    type="button"
                    onClick={() => void loadTransactions()}
                    className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-1.5 text-xs dark:border-slate-700"
                  >
                    <RefreshCw className="h-3.5 w-3.5" /> Refresh
                  </button>
                </form>

                {selectedTxn && (
                  <div className="rounded-lg border border-slate-200 bg-slate-50 p-3 text-xs dark:border-slate-800 dark:bg-slate-900/50">
                    <div className="flex items-center gap-2 font-semibold">
                      <Database className="h-4 w-4 text-[#3978F6]" />
                      Txn {selectedTxn.txn_id} <Badge tone={statusTone(selectedTxn.state)}>{selectedTxn.state}</Badge>
                    </div>
                    <div className="mt-2 grid gap-1.5 sm:grid-cols-2">
                      <div>Decision: {selectedTxn.decision || 'undecided'}</div>
                      <div>Source: {selectedTxn.source}</div>
                      <div>Shards: {(selectedTxn.participating_shards || []).join(', ') || 'none'}</div>
                      <div>Key Count (Redacted): {selectedTxn.intent_key_count ?? 0}</div>
                      <div>Recovery: {selectedTxn.recovery_status || 'n/a'}</div>
                    </div>
                  </div>
                )}

                {txns && txns.items.length > 0 ? (
                  <div className="overflow-x-auto">
                    <table className="w-full text-left text-xs">
                      <thead className="border-b border-slate-200 text-[11px] text-slate-500 dark:border-slate-800">
                        <tr>
                          <th className="py-2 pr-3">Txn ID</th>
                          <th className="py-2 pr-3">State</th>
                          <th className="py-2 pr-3">Decision</th>
                          <th className="py-2 pr-3">Participating Shards</th>
                          <th className="py-2 pr-3">Source</th>
                          <th className="py-2">Recovery Status</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-200 dark:divide-slate-800">
                        {txns.items.map((tx) => (
                          <tr key={tx.txn_id}>
                            <td className="py-2 pr-3 font-mono">{tx.txn_id}</td>
                            <td className="py-2 pr-3">
                              <Badge tone={statusTone(tx.state)}>{tx.state}</Badge>
                            </td>
                            <td className="py-2 pr-3">{tx.decision || 'undecided'}</td>
                            <td className="py-2 pr-3">{(tx.participating_shards || []).join(', ') || 'n/a'}</td>
                            <td className="py-2 pr-3 font-mono text-[11px]">{tx.source}</td>
                            <td className="py-2 text-slate-500">{tx.recovery_status || 'n/a'}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                ) : (
                  <EmptyState
                    title="No active or recorded 2PC transactions"
                    description={txns?.note || 'Transactions appear here when cross-shard 2PC or participant locks exist.'}
                  />
                )}
              </div>
            )}
          </Card>
        </div>
      )}
    </div>
  )
}
