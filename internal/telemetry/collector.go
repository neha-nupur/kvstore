package telemetry

import (
	"runtime"
	"strings"
	"time"

	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

// GatewayMetricsSource exposes read-only gateway status snapshots for telemetry collection.
type GatewayMetricsSource interface {
	ShardAvailabilityCounts() (total, available, stale, pending2PC int)
}

// CollectNodeSamples builds bounded telemetry samples from genuine local Go runtime,
// metrics.Registry, Raft status, and MVCC/storage state. No host CPU or fake values are synthesized.
func CollectNodeSamples(
	reg *metrics.Registry,
	node *raft.Node,
	eng *storage.Engine,
	shardID string,
	now time.Time,
) []Sample {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	tsMs := now.UnixMilli()
	var out []Sample
	baseLabels := map[string]string{}
	if shardID != "" {
		baseLabels["shard"] = shardID
	}

	// 1. Go process runtime telemetry (genuine measured process stats only).
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	out = append(out,
		Sample{Name: "process_goroutines", Kind: KindGauge, Unit: "count", Value: float64(runtime.NumGoroutine()), Labels: copyLabels(baseLabels), TsMs: tsMs},
		Sample{Name: "process_heap_alloc_bytes", Kind: KindGauge, Unit: "bytes", Value: float64(ms.HeapAlloc), Labels: copyLabels(baseLabels), TsMs: tsMs},
		Sample{Name: "process_heap_sys_bytes", Kind: KindGauge, Unit: "bytes", Value: float64(ms.HeapSys), Labels: copyLabels(baseLabels), TsMs: tsMs},
		Sample{Name: "process_gc_cycles_total", Kind: KindCounter, Unit: "count", Value: float64(ms.NumGC), Labels: copyLabels(baseLabels), TsMs: tsMs},
		Sample{Name: "process_gc_pause_total_ms", Kind: KindCounter, Unit: "ms", Value: float64(ms.PauseTotalNs) / 1e6, Labels: copyLabels(baseLabels), TsMs: tsMs},
	)

	// 2. Metrics registry counters, gauges, histograms (with real EWMA/min/max/sum/count).
	if reg != nil {
		snap := reg.Snapshot()
		out = append(out, Sample{Name: "node_uptime_seconds", Kind: KindGauge, Unit: "seconds", Value: snap.UptimeSec, Labels: copyLabels(baseLabels), TsMs: tsMs})
		for name, val := range snap.Counters {
			n := normalizeMetricName(name)
			if n == "" {
				continue
			}
			out = append(out, Sample{
				Name:   n,
				Kind:   KindCounter,
				Unit:   unitForMetric(n),
				Value:  float64(val),
				Labels: copyLabels(baseLabels),
				TsMs:   tsMs,
			})
		}
		for name, val := range snap.Gauges {
			n := normalizeMetricName(name)
			if n == "" {
				continue
			}
			out = append(out, Sample{
				Name:   n,
				Kind:   KindGauge,
				Unit:   unitForMetric(n),
				Value:  val,
				Labels: copyLabels(baseLabels),
				TsMs:   tsMs,
			})
		}
		for name, h := range snap.Histograms {
			n := normalizeMetricName(name)
			if n == "" {
				continue
			}
			out = append(out, Sample{
				Name:   n,
				Kind:   KindHistogram,
				Unit:   "ms",
				Value:  h.EWMA,
				Count:  h.Count,
				Sum:    h.Sum,
				Min:    h.Min,
				Max:    h.Max,
				Labels: copyLabels(baseLabels),
				TsMs:   tsMs,
			})
		}
	}

	// 3. Authoritative Raft state & replication lag telemetry.
	if node != nil {
		st := node.StatusSnapshot()
		var applyLag, commitLag uint64
		if st.CommitIndex > st.LastApplied {
			applyLag = st.CommitIndex - st.LastApplied
		}
		if st.LastLogIdx > st.CommitIndex {
			commitLag = st.LastLogIdx - st.CommitIndex
		}
		isLeaderVal := 0.0
		if st.Role == raft.Leader {
			isLeaderVal = 1.0
		}
		hasLeaderVal := 0.0
		if st.HasLeader {
			hasLeaderVal = 1.0
		}
		var maxRepLag uint64
		if st.Role == raft.Leader {
			for _, prog := range st.ReplicationProgress {
				if st.LastLogIdx > prog.MatchIndex {
					lag := st.LastLogIdx - prog.MatchIndex
					if lag > maxRepLag {
						maxRepLag = lag
					}
				}
			}
		}

		out = append(out,
			Sample{Name: "raft_term", Kind: KindGauge, Unit: "count", Value: float64(st.Term), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_is_leader", Kind: KindGauge, Unit: "bool", Value: isLeaderVal, Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_has_leader", Kind: KindGauge, Unit: "bool", Value: hasLeaderVal, Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_commit_index", Kind: KindGauge, Unit: "count", Value: float64(st.CommitIndex), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_applied_index", Kind: KindGauge, Unit: "count", Value: float64(st.LastApplied), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_commit_to_apply_lag", Kind: KindGauge, Unit: "count", Value: float64(applyLag), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_log_lag", Kind: KindGauge, Unit: "count", Value: float64(commitLag), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_replication_max_lag", Kind: KindGauge, Unit: "count", Value: float64(maxRepLag), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_voters_count", Kind: KindGauge, Unit: "count", Value: float64(len(st.Config.Voters)), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_learners_count", Kind: KindGauge, Unit: "count", Value: float64(len(st.Config.Learners)), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_wal_failures_total", Kind: KindCounter, Unit: "count", Value: float64(st.WALFailures), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_elections_total", Kind: KindCounter, Unit: "count", Value: float64(st.ElectionCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_leader_changes_total", Kind: KindCounter, Unit: "count", Value: float64(st.LeaderChangeCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_snapshots_total", Kind: KindCounter, Unit: "count", Value: float64(st.SnapshotCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_wal_compactions_total", Kind: KindCounter, Unit: "count", Value: float64(st.WALCompactionCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_wal_bytes", Kind: KindGauge, Unit: "bytes", Value: float64(st.WALBytes), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_snapshot_last_bytes", Kind: KindGauge, Unit: "bytes", Value: float64(st.LastSnapshotBytes), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "raft_snapshot_last_duration_ms", Kind: KindGauge, Unit: "ms", Value: float64(st.LastSnapshotDurationMS), Labels: copyLabels(baseLabels), TsMs: tsMs},
		)
	}

	// 4. MVCC & Storage Engine counts (read-only snapshot).
	if eng != nil {
		ss := eng.ExploreShardStats(shardID)
		out = append(out,
			Sample{Name: "storage_keys_total", Kind: KindGauge, Unit: "count", Value: float64(ss.KeyCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "storage_live_keys", Kind: KindGauge, Unit: "count", Value: float64(ss.LiveKeyCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "storage_tombstone_keys", Kind: KindGauge, Unit: "count", Value: float64(ss.TombstoneKeyCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "storage_expired_pending_keys", Kind: KindGauge, Unit: "count", Value: float64(ss.ExpiredPendingCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "storage_value_bytes", Kind: KindGauge, Unit: "bytes", Value: float64(ss.TotalValueBytes), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "mvcc_versions_retained", Kind: KindGauge, Unit: "count", Value: float64(ss.VersionCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "mvcc_gc_collected_total", Kind: KindCounter, Unit: "count", Value: float64(ss.GCCollectedTotal), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "txn_pending_intents", Kind: KindGauge, Unit: "count", Value: float64(ss.PendingIntents), Labels: copyLabels(baseLabels), TsMs: tsMs},
			Sample{Name: "txn_applied_count", Kind: KindGauge, Unit: "count", Value: float64(ss.AppliedTxnsCount), Labels: copyLabels(baseLabels), TsMs: tsMs},
		)
	}

	if len(out) > MaxBatchSamples {
		out = out[:MaxBatchSamples]
	}
	return out
}

// CollectGatewaySamples builds telemetry samples from kvgateway's metrics registry and coordinator.
func CollectGatewaySamples(reg *metrics.Registry, src GatewayMetricsSource, now time.Time) []Sample {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	tsMs := now.UnixMilli()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	labels := map[string]string{"role": "gateway"}
	out := []Sample{
		{Name: "process_goroutines", Kind: KindGauge, Unit: "count", Value: float64(runtime.NumGoroutine()), Labels: copyLabels(labels), TsMs: tsMs},
		{Name: "process_heap_alloc_bytes", Kind: KindGauge, Unit: "bytes", Value: float64(ms.HeapAlloc), Labels: copyLabels(labels), TsMs: tsMs},
		{Name: "process_gc_cycles_total", Kind: KindCounter, Unit: "count", Value: float64(ms.NumGC), Labels: copyLabels(labels), TsMs: tsMs},
	}
	if reg != nil {
		snap := reg.Snapshot()
		out = append(out, Sample{Name: "node_uptime_seconds", Kind: KindGauge, Unit: "seconds", Value: snap.UptimeSec, Labels: copyLabels(labels), TsMs: tsMs})
		for name, val := range snap.Counters {
			if n := normalizeMetricName(name); n != "" {
				out = append(out, Sample{Name: n, Kind: KindCounter, Unit: unitForMetric(n), Value: float64(val), Labels: copyLabels(labels), TsMs: tsMs})
			}
		}
		for name, val := range snap.Gauges {
			if n := normalizeMetricName(name); n != "" {
				out = append(out, Sample{Name: n, Kind: KindGauge, Unit: unitForMetric(n), Value: val, Labels: copyLabels(labels), TsMs: tsMs})
			}
		}
		for name, h := range snap.Histograms {
			if n := normalizeMetricName(name); n != "" {
				out = append(out, Sample{Name: n, Kind: KindHistogram, Unit: "ms", Value: h.EWMA, Count: h.Count, Sum: h.Sum, Min: h.Min, Max: h.Max, Labels: copyLabels(labels), TsMs: tsMs})
			}
		}
	}
	if src != nil {
		tot, avail, stale, pending := src.ShardAvailabilityCounts()
		out = append(out,
			Sample{Name: "gateway_shards_total", Kind: KindGauge, Unit: "count", Value: float64(tot), Labels: copyLabels(labels), TsMs: tsMs},
			Sample{Name: "gateway_shards_available", Kind: KindGauge, Unit: "count", Value: float64(avail), Labels: copyLabels(labels), TsMs: tsMs},
			Sample{Name: "gateway_shards_stale", Kind: KindGauge, Unit: "count", Value: float64(stale), Labels: copyLabels(labels), TsMs: tsMs},
			Sample{Name: "gateway_xtxn_pending", Kind: KindGauge, Unit: "count", Value: float64(pending), Labels: copyLabels(labels), TsMs: tsMs},
		)
	}
	if len(out) > MaxBatchSamples {
		out = out[:MaxBatchSamples]
	}
	return out
}

func normalizeMetricName(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	for i := 0; i < len(s) && i < 95; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	res := b.String()
	if !metricNameRe.MatchString(res) {
		return ""
	}
	return res
}

func unitForMetric(name string) string {
	switch {
	case strings.HasSuffix(name, "_ms"):
		return "ms"
	case strings.HasSuffix(name, "_seconds"):
		return "seconds"
	case strings.HasSuffix(name, "_bytes"):
		return "bytes"
	default:
		return "count"
	}
}

func copyLabels(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
