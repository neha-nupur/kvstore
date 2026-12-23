package intelligence

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

type seriesPoint struct {
	ts    time.Time
	value float64
}

type seriesGroup struct {
	series repository.TelemetrySeriesRecord
	points []seriesPoint
}

// BuildClusterSnapshot aggregates persistent telemetry samples, ingestion freshness,
// Data Plane cached health, cluster operations, shard topology/migrations, backup
// records, and alert transitions into a single bounded federated snapshot.
func (s *Service) BuildClusterSnapshot(ctx context.Context, orgID, clusterID string, window time.Duration) (ClusterSnapshot, map[string]*seriesGroup, error) {
	now := time.Now().UTC()
	if window <= 0 {
		window = DefaultEvalWindow
	}
	if window > MaxTimeWindow {
		window = MaxTimeWindow
	}
	winStart := now.Add(-window)

	cls, err := s.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return ClusterSnapshot{}, nil, err
	}

	snap := ClusterSnapshot{
		OrgID:          orgID,
		ClusterID:      clusterID,
		ClusterName:    cls.Name,
		ObservedHealth: cls.ObservedState,
		HealthScore:    100.0,
		WindowStart:    winStart,
		WindowEnd:      now,
		AlgoVersion:    AlgoVersion,
		DataQuality: DataQuality{
			UnavailableSignals: defaultUnavailableSignals(),
		},
	}

	if s.health != nil {
		if rep, ok, herr := s.health.GetCachedHealth(ctx, orgID, clusterID, now); herr == nil && ok {
			snap.ObservedHealth = string(rep.Health)
		}
	}
	if strings.TrimSpace(snap.ObservedHealth) == "" {
		snap.ObservedHealth = "unknown"
	}

	nodePage, err := s.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: MaxNodesPerCluster})
	if err != nil {
		return ClusterSnapshot{}, nil, err
	}
	ingestStates, err := s.telemetry.ListIngestionStates(ctx, orgID, clusterID)
	if err != nil {
		return ClusterSnapshot{}, nil, err
	}
	ingestBySender := make(map[string]repository.TelemetryIngestionState, len(ingestStates))
	for _, st := range ingestStates {
		ingestBySender[st.SenderID] = st
	}

	seriesList, err := s.telemetry.ListTelemetrySeries(ctx, orgID, clusterID, "", MaxSeriesPerAnalysis)
	if err != nil {
		return ClusterSnapshot{}, nil, err
	}

	var pointsSamples []repository.TelemetrySampleRecord
	if window > 2*time.Hour {
		res := "5m"
		if window > 7*24*time.Hour {
			res = "1h"
		}
		if aggs, aerr := s.telemetry.QueryTelemetryAggregates(ctx, repository.TelemetryQueryFilter{
			OrgID:      orgID,
			ClusterID:  clusterID,
			Resolution: res,
			StartMs:    winStart.UnixMilli(),
			EndMs:      now.UnixMilli(),
			Limit:      2000,
		}); aerr == nil && len(aggs) > 0 {
			for _, ag := range aggs {
				val := ag.LastVal
				if ag.MetricKind == "histogram" && ag.AvgVal > 0 {
					val = ag.AvgVal
				}
				pointsSamples = append(pointsSamples, repository.TelemetrySampleRecord{
					OrgID: ag.OrgID, ClusterID: ag.ClusterID, SeriesID: ag.SeriesID,
					MetricName: ag.MetricName, MetricKind: ag.MetricKind, Unit: ag.Unit,
					Value: val, SampleCount: uint64(ag.SampleCount), TsMs: ag.BucketStartMs,
				})
			}
		}
	}
	if len(pointsSamples) == 0 {
		raw, err := s.telemetry.QueryRawTelemetrySamples(ctx, repository.TelemetryQueryFilter{
			OrgID:     orgID,
			ClusterID: clusterID,
			StartMs:   winStart.UnixMilli(),
			EndMs:     now.UnixMilli(),
			Limit:     5000,
		})
		if err != nil {
			return ClusterSnapshot{}, nil, err
		}
		pointsSamples = raw
	}

	groups := make(map[string]*seriesGroup)
	for _, sr := range seriesList {
		groups[sr.ID] = &seriesGroup{series: sr}
	}
	for _, sm := range pointsSamples {
		g, ok := groups[sm.SeriesID]
		if !ok {
			g = &seriesGroup{series: repository.TelemetrySeriesRecord{
				ID: sm.SeriesID, OrgID: sm.OrgID, ClusterID: sm.ClusterID,
				SenderID: sm.SenderID, ShardID: sm.ShardID, MetricName: sm.MetricName, MetricKind: sm.MetricKind, Unit: sm.Unit,
			}}
			groups[sm.SeriesID] = g
		}
		val := sm.Value
		if sm.MetricKind == "histogram" && sm.SampleCount > 0 && val == 0 {
			val = sm.SampleSum / float64(sm.SampleCount)
		}
		g.points = append(g.points, seriesPoint{
			ts:    time.UnixMilli(sm.TsMs).UTC(),
			value: val,
		})
	}
	for _, g := range groups {
		sort.Slice(g.points, func(i, j int) bool { return g.points[i].ts.Before(g.points[j].ts) })
		for i := 1; i < len(g.points); i++ {
			if g.points[i].ts.Sub(g.points[i-1].ts) > 10*time.Minute {
				snap.DataQuality.TelemetryGapsCount++
			}
		}
	}

	// Map expected registered nodes vs reporting ingestion senders to detect missing/stale nodes accurately.
	expectedSenders := make(map[string]repository.ClusterNode)
	for _, n := range nodePage.Items {
		if n.Status == "removed" {
			continue
		}
		key := n.Name
		if strings.TrimSpace(key) == "" {
			key = n.ID
		}
		expectedSenders[key] = n
	}

	seenSenders := make(map[string]bool)
	nodeMap := make(map[string]*NodeSignalSummary)
	ensureNode := func(senderID, role, shardID string) *NodeSignalSummary {
		if ns, ok := nodeMap[senderID]; ok {
			if ns.ShardID == "" && shardID != "" {
				ns.ShardID = shardID
			}
			return ns
		}
		ns := &NodeSignalSummary{
			SenderID: senderID,
			Role:     role,
			ShardID:  shardID,
			Metrics:  make(map[string]float64),
		}
		nodeMap[senderID] = ns
		return ns
	}

	var freshestSeen time.Time
	staleAfter := s.opts.StaleAfter
	if staleAfter <= 0 {
		staleAfter = DefaultStaleThreshold
	}

	for senderID, n := range expectedSenders {
		ns := ensureNode(senderID, n.Role, "")
		if st, ok := ingestBySender[senderID]; ok {
			t := st.LastSeenAt.UTC()
			ns.LastSeenAt = &t
			seenSenders[senderID] = true
			if t.After(freshestSeen) {
				freshestSeen = t
			}
			if now.Sub(t) > staleAfter {
				ns.Stale = true
				snap.DataQuality.StaleSources = append(snap.DataQuality.StaleSources, senderID)
			}
		} else {
			ns.Missing = true
			snap.DataQuality.MissingSources = append(snap.DataQuality.MissingSources, senderID)
		}
	}
	for _, st := range ingestStates {
		if st.SenderRole == "kvgateway" || seenSenders[st.SenderID] {
			if st.SenderRole == "kvgateway" && st.LastSeenAt.After(freshestSeen) {
				freshestSeen = st.LastSeenAt.UTC()
			}
			continue
		}
		ns := ensureNode(st.SenderID, st.SenderRole, "")
		t := st.LastSeenAt.UTC()
		ns.LastSeenAt = &t
		if t.After(freshestSeen) {
			freshestSeen = t
		}
		if now.Sub(t) > staleAfter {
			ns.Stale = true
			snap.DataQuality.StaleSources = append(snap.DataQuality.StaleSources, st.SenderID)
		}
	}

	keysByShard := make(map[string]float64)
	bytesByShard := make(map[string]float64)

	for _, g := range groups {
		if len(g.points) == 0 {
			continue
		}
		first := g.points[0]
		last := g.points[len(g.points)-1]
		delta := math.Max(0, last.value-first.value)
		if g.series.SenderID == "gateway-primary" || strings.HasPrefix(g.series.MetricName, "gateway_") {
			snap.Gateway.Present = true
			switch g.series.MetricName {
			case "gateway_shards_total":
				snap.Gateway.ShardsTotal = last.value
			case "gateway_shards_available":
				snap.Gateway.ShardsAvailable = last.value
			case "gateway_shards_stale":
				snap.Gateway.ShardsStale = last.value
			case "gateway_kv_latency_ms":
				snap.Gateway.KVLatencyMs = last.value
			case "gateway_xtxn_latency_ms":
				snap.Gateway.XTxnLatencyMs = last.value
			case "gateway_routing_errors_total":
				snap.Gateway.RoutingErrorsDelta += delta
			case "gateway_stale_topology_rejects_total":
				snap.Gateway.StaleTopoRejects += delta
			case "gateway_fenced_writes_rejected_total":
				snap.Gateway.FencedWritesDelta += delta
			case "gateway_xtxn_pending":
				snap.Gateway.PendingXTxns = last.value
			}
		}

		if g.series.SenderID != "" && g.series.SenderID != "gateway-primary" {
			ns := ensureNode(g.series.SenderID, "kvnode", g.series.ShardID)
			ns.Metrics[g.series.MetricName] = last.value
			switch g.series.MetricName {
			case "raft_is_leader":
				ns.IsLeader = last.value >= 1
			case "raft_has_leader":
				ns.HasLeader = last.value >= 1
			case "raft_term":
				if last.value >= 0 {
					ns.Term = uint64(last.value)
				}
			case "raft_replication_max_lag":
				ns.ReplicationMaxLag = last.value
			case "raft_commit_to_apply_lag":
				ns.CommitApplyLag = last.value
			case "raft_wal_bytes":
				ns.WALBytes = last.value
			case "raft_wal_failures_total":
				ns.WALFailuresDelta += delta
			case "raft_elections_total":
				ns.ElectionsDelta += delta
			case "raft_leader_changes_total":
				ns.LeaderChangesDelta += delta
			case "storage_keys_total", "storage_live_keys":
				if last.value > ns.StorageKeys {
					ns.StorageKeys = last.value
				}
				if g.series.ShardID != "" && last.value > keysByShard[g.series.ShardID] {
					keysByShard[g.series.ShardID] = last.value
				}
			case "storage_value_bytes":
				ns.StorageValueBytes = last.value
				if g.series.ShardID != "" && last.value > bytesByShard[g.series.ShardID] {
					bytesByShard[g.series.ShardID] = last.value
				}
			case "txn_pending_intents":
				ns.PendingIntents = last.value
			case "op_latency_ms":
				ns.OpLatencyEWMAms = last.value
			case "ops_errors_total":
				ns.OpsErrorsDelta += delta
			case "backup_failure_total":
				ns.BackupFailures += delta
			}
		}
	}

	// Enrich cluster state with operations, shard topology, migrations, backups, and alerts.
	if s.ops != nil {
		if page, oerr := s.ops.ListClusterOperations(ctx, orgID, clusterID, repository.OperationFilter{}, repository.ListOptions{Limit: 25}); oerr == nil {
			snap.RecentOps = page.Items
			for _, op := range page.Items {
				if !op.State.IsTerminal() {
					snap.ActiveMaintenance = fmt.Sprintf("cluster_operation:%s(%s)", op.OpType, op.State)
					break
				}
			}
		}
	}
	if s.sharding != nil {
		if shards, serr := s.sharding.ListShards(ctx, orgID, clusterID); serr == nil {
			for _, sh := range shards {
				if sh.ObservedKeys != nil && *sh.ObservedKeys > 0 && keysByShard[sh.ShardID] == 0 {
					keysByShard[sh.ShardID] = float64(*sh.ObservedKeys)
				}
				if sh.ObservedBytes != nil && *sh.ObservedBytes > 0 && bytesByShard[sh.ShardID] == 0 {
					bytesByShard[sh.ShardID] = float64(*sh.ObservedBytes)
				}
				if sh.TopologyVersion > snap.Gateway.TopologyVersion {
					snap.Gateway.TopologyVersion = sh.TopologyVersion
				}
			}
		}
		if migs, merr := s.sharding.ListMigrations(ctx, orgID, clusterID, 20); merr == nil {
			snap.RecentMigrations = migs
			for _, m := range migs {
				if m.State == repository.MigrationStateRunning || m.State == repository.MigrationStateCuttingOver {
					snap.ActiveMaintenance = fmt.Sprintf("shard_migration:%s(%s)", m.ID, m.State)
					break
				}
			}
		}
	}
	if s.backups != nil {
		if bks, berr := s.backups.ListBackups(ctx, orgID, clusterID, 20); berr == nil {
			snap.RecentBackups = bks
		}
	}
	if alerts, aerr := s.telemetry.ListAlerts(ctx, orgID, clusterID, "", 100); aerr == nil {
		for _, a := range alerts {
			if a.State == "firing" || a.State == "pending" {
				snap.ActiveAlertsCount++
				if a.Severity == "critical" {
					snap.CriticalAlertsCount++
				}
			}
		}
	}
	if hist, herr := s.telemetry.ListAlertHistory(ctx, orgID, clusterID, "", 50); herr == nil {
		snap.RecentAlerts = hist
	}

	for _, ns := range nodeMap {
		snap.Nodes = append(snap.Nodes, *ns)
	}
	sort.Slice(snap.Nodes, func(i, j int) bool { return snap.Nodes[i].SenderID < snap.Nodes[j].SenderID })

	expected := len(expectedSenders)
	if expected == 0 {
		expected = len(snap.Nodes)
	}
	reporting := 0
	for _, n := range snap.Nodes {
		if !n.Missing {
			reporting++
		}
	}
	snap.DataQuality.ExpectedSources = expected
	snap.DataQuality.ReportingSources = reporting
	if expected > 0 {
		snap.DataQuality.CoverageRatio = math.Round(float64(reporting)/float64(expected)*1000) / 1000
	}
	if !freshestSeen.IsZero() {
		snap.DataQuality.FreshnessSec = int64(math.Max(0, now.Sub(freshestSeen).Seconds()))
	} else {
		snap.DataQuality.FreshnessSec = int64(window.Seconds())
		snap.DataQuality.Incomplete = true
	}
	if len(snap.DataQuality.MissingSources) > 0 || len(snap.DataQuality.StaleSources) > 0 || reporting == 0 {
		snap.DataQuality.Incomplete = true
	}

	snap.ShardImbalance = computeShardImbalance(keysByShard, bytesByShard)
	snap.HealthScore = computeClusterHealthScore(snap)
	if snap.HealthScore < 60 && snap.ObservedHealth == "healthy" {
		snap.ObservedHealth = "degraded"
	}

	return snap, groups, nil
}

func computeShardImbalance(keysByShard, bytesByShard map[string]float64) ShardImbalanceSummary {
	out := ShardImbalanceSummary{
		ShardCount:   len(keysByShard),
		KeysByShard:  keysByShard,
		BytesByShard: bytesByShard,
	}
	if len(keysByShard) < 2 {
		return out
	}
	var sum, maxVal float64
	var hot string
	for sid, v := range keysByShard {
		sum += v
		if v > maxVal {
			maxVal = v
			hot = sid
		}
	}
	mean := sum / float64(len(keysByShard))
	out.HottestShardID = hot
	if mean > 0 {
		out.MaxToMeanKeyRatio = math.Round((maxVal/mean)*100) / 100
		out.Imbalanced = out.MaxToMeanKeyRatio >= 1.75 && (maxVal-mean) >= 10
	}
	return out
}

func computeClusterHealthScore(s ClusterSnapshot) float64 {
	score := 100.0
	if s.DataQuality.ExpectedSources > 0 && s.DataQuality.ReportingSources == 0 {
		score -= 35
	} else if s.DataQuality.CoverageRatio > 0 && s.DataQuality.CoverageRatio < 1.0 {
		score -= (1.0 - s.DataQuality.CoverageRatio) * 30
	}
	for _, n := range s.Nodes {
		if n.WALFailuresDelta > 0 {
			score -= 25
		}
		if n.ReplicationMaxLag > 10 {
			score -= math.Min(15, n.ReplicationMaxLag*0.25)
		}
		if n.LeaderChangesDelta >= 3 {
			score -= 12
		}
	}
	if s.Gateway.Present && s.Gateway.ShardsTotal > 0 && s.Gateway.ShardsAvailable < s.Gateway.ShardsTotal {
		score -= 20
	}
	score -= float64(s.CriticalAlertsCount) * 10
	if s.ShardImbalance.Imbalanced {
		score -= 8
	}
	if score < 0 {
		score = 0
	}
	return math.Round(score*10) / 10
}

func defaultUnavailableSignals() []UnavailableSignal {
	return []UnavailableSignal{
		{
			Signal:   "host_disk_free_bytes",
			Reason:   "kvnode telemetry_v1 exports raft_wal_bytes and storage_value_bytes but not OS filesystem capacity/free space",
			WorkHint: "Collect statfs disk usage inside internal/telemetry/collector.go or pass an explicit storage quota",
		},
		{
			Signal:   "host_cpu_utilization_pct",
			Reason:   "kvnode exports process_goroutines and process_gc_pause_total_ms rather than host CPU percentage",
			WorkHint: "Emit process CPU seconds in CollectNodeSamples",
		},
		{
			Signal:   "per_shard_gateway_latency_ms",
			Reason:   "kvgateway currently emits cluster-wide gateway_kv_latency_ms without shard labels",
			WorkHint: "Record per-shard histograms in cmd/kvgateway/main.go",
		},
	}
}
