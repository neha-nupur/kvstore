package intelligence

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

type anomalyEvidencePayload struct {
	SampleCount     int     `json:"sample_count"`
	Mean            float64 `json:"mean"`
	StdDev          float64 `json:"stddev"`
	Median          float64 `json:"median"`
	MAD             float64 `json:"mad"`
	EWMA            float64 `json:"ewma"`
	ChangePointDiff float64 `json:"change_point_diff,omitempty"`
	PeerMedian      float64 `json:"peer_median,omitempty"`
	Unit            string  `json:"unit,omitempty"`
}

// EvaluateAnomalies computes baselines and detects statistical, change-point,
// cross-node peer-divergence, and safety guardrail anomalies for a cluster,
// while deduplicating with cooldowns and annotating maintenance suppression.
func (s *Service) EvaluateAnomalies(ctx context.Context, orgID, clusterID string, window time.Duration) (ClusterSnapshot, []repository.IntelligenceFinding, error) {
	snap, _, findings, err := s.evaluateAnomaliesInternal(ctx, orgID, clusterID, window)
	return snap, findings, err
}

func (s *Service) evaluateAnomaliesInternal(ctx context.Context, orgID, clusterID string, window time.Duration) (ClusterSnapshot, map[string]*seriesGroup, []repository.IntelligenceFinding, error) {
	started := time.Now()
	snap, groups, err := s.BuildClusterSnapshot(ctx, orgID, clusterID, window)
	if err != nil {
		return ClusterSnapshot{}, nil, nil, err
	}

	now := snap.WindowEnd
	cooldown := s.opts.FindingCooldown
	if cooldown <= 0 {
		cooldown = DefaultCooldown
	}
	cooldownUntil := now.Add(cooldown)
	var findings []repository.IntelligenceFinding
	createdNew := 0

	// 1. Per-series statistical baselines + MAD/Z-Score/EWMA/Change-point detection.
	peerLatest := make(map[string]map[string]float64) // metric_name -> sender -> latest
	for _, g := range groups {
		if len(g.points) < 4 {
			continue
		}
		vals := make([]float64, len(g.points))
		for i, p := range g.points {
			vals[i] = p.value
		}
		stats := computeRobustStats(vals)
		baseVals := vals
		if len(vals) >= 8 {
			baseVals = vals[:len(vals)-2]
		}
		baseStats := computeRobustStats(baseVals)
		_, _ = s.repo.UpsertBaseline(ctx, repository.IntelligenceBaseline{
			OrgID:       orgID,
			ClusterID:   clusterID,
			SenderID:    g.series.SenderID,
			ShardID:     g.series.ShardID,
			MetricName:  g.series.MetricName,
			WindowLabel: formatWindowLabel(window),
			SampleCount: int64(len(vals)),
			MeanVal:     stats.mean,
			StdDevVal:   stats.stddev,
			MedianVal:   stats.median,
			MADVal:      stats.mad,
			EWMAVal:     stats.ewma,
			AlgoVersion: AlgoVersion,
		})

		if g.series.SenderID != "" && g.series.SenderID != "gateway-primary" {
			if peerLatest[g.series.MetricName] == nil {
				peerLatest[g.series.MetricName] = make(map[string]float64)
			}
			peerLatest[g.series.MetricName][g.series.SenderID] = vals[len(vals)-1]
		}

		// Evaluate only metrics meaningful for operational degradation or counter safety.
		if !isMonitoredAnomalyMetric(g.series.MetricName) {
			continue
		}

		latest := vals[len(vals)-1]
		prev := vals[len(vals)-2]
		sustained := len(vals) >= 6 && isElevated(vals[len(vals)-1], baseStats) && isElevated(prev, baseStats)
		changeDiff := computeChangePointDelta(vals)
		modZ := modifiedZScore(latest, baseStats)
		zScore := standardZScore(latest, baseStats)
		score := math.Max(math.Abs(modZ), math.Abs(zScore))

		// Static hard failure guardrails (never tolerate silent WAL or backup failures).
		counterDelta := math.Max(0, latest-vals[0])
		triggered := false
		detector := "robust_mad_ewma"
		sev := "warning"
		if g.series.MetricName == "raft_wal_failures_total" && counterDelta > 0 {
			triggered, detector, sev, score, sustained = true, "wal_failure_guardrail", "critical", counterDelta+5, true
		} else if g.series.MetricName == "backup_failure_total" && counterDelta > 0 {
			triggered, detector, sev, score, sustained = true, "backup_failure_guardrail", "critical", counterDelta+3, true
		} else if len(vals) >= 8 && (modZ >= 3.5 || (zScore >= 3.0 && latest > baseStats.ewma*1.25)) && latest > 0 {
			triggered = true
			if sustained && score >= 5.0 {
				sev = "critical"
			} else if !sustained {
				// Single short-lived spike stays informational/warning, never critical.
				sev = "info"
			}
			if changeDiff > baseStats.stddev*2 && baseStats.stddev > 0 {
				detector = "change_point_mad"
			}
		}

		if !triggered {
			continue
		}

		suppressed := ""
		if snap.ActiveMaintenance != "" && isMaintenanceSensitiveMetric(g.series.MetricName) && g.series.MetricName != "raft_wal_failures_total" {
			suppressed = fmt.Sprintf("active maintenance (%s)", snap.ActiveMaintenance)
			sev = "info"
		}

		evBytes, _ := json.Marshal(anomalyEvidencePayload{
			SampleCount:     len(vals),
			Mean:            round3(baseStats.mean),
			StdDev:          round3(baseStats.stddev),
			Median:          round3(baseStats.median),
			MAD:             round3(baseStats.mad),
			EWMA:            round3(stats.ewma),
			ChangePointDiff: round3(changeDiff),
			Unit:            g.series.Unit,
		})
		epistemic := EpistemicObserved
		if sustained {
			epistemic = EpistemicConfirmed
		}
		title := fmt.Sprintf("%s anomaly on %s", g.series.MetricName, nonEmpty(g.series.SenderID, clusterID))
		summary := fmt.Sprintf("Observed %.3f vs baseline median %.3f (MAD %.3f, score %.2f, sustained=%v).",
			latest, baseStats.median, baseStats.mad, score, sustained)
		if suppressed != "" {
			summary += " Attenuated due to " + suppressed + "."
		}
		f, isNew, uerr := s.repo.UpsertFinding(ctx, repository.IntelligenceFinding{
			OrgID:            orgID,
			ClusterID:        clusterID,
			FindingKey:       fmt.Sprintf("anom:%s:%s:%s", g.series.SenderID, g.series.ShardID, g.series.MetricName),
			FindingType:      "anomaly",
			MetricName:       g.series.MetricName,
			NodeID:           g.series.SenderID,
			ShardID:          g.series.ShardID,
			Detector:         detector,
			Severity:         sev,
			EpistemicState:   epistemic,
			ObservedVal:      round3(latest),
			BaselineVal:      round3(baseStats.median),
			DeviationScore:   round3(score),
			Sustained:        sustained,
			SuppressedReason: suppressed,
			Title:            RedactSensitive(title),
			Summary:          RedactSensitive(summary),
			EvidenceJSON:     string(evBytes),
			WindowStart:      snap.WindowStart,
			WindowEnd:        snap.WindowEnd,
			CooldownUntil:    &cooldownUntil,
			AlgoVersion:      AlgoVersion,
		})
		if uerr == nil {
			findings = append(findings, f)
			if isNew {
				createdNew++
			}
		}
	}

	// 2. Cross-node peer divergence detection (e.g., straggler follower lag / WAL divergence).
	for metricName, bySender := range peerLatest {
		if len(bySender) < 3 || !isPeerComparableMetric(metricName) {
			continue
		}
		vals := make([]float64, 0, len(bySender))
		for _, v := range bySender {
			vals = append(vals, v)
		}
		peerStats := computeRobustStats(vals)
		for senderID, v := range bySender {
			modZ := modifiedZScore(v, peerStats)
			if modZ >= 3.0 && v > peerStats.median*1.5 && v > 1 {
				evBytes, _ := json.Marshal(anomalyEvidencePayload{
					SampleCount: len(vals),
					Median:      round3(peerStats.median),
					MAD:         round3(peerStats.mad),
					PeerMedian:  round3(peerStats.median),
				})
				f, isNew, uerr := s.repo.UpsertFinding(ctx, repository.IntelligenceFinding{
					OrgID:          orgID,
					ClusterID:      clusterID,
					FindingKey:     fmt.Sprintf("peer_div:%s:%s", senderID, metricName),
					FindingType:    "anomaly",
					MetricName:     metricName,
					NodeID:         senderID,
					Detector:       "cross_node_peer_mad",
					Severity:       "warning",
					EpistemicState: EpistemicStronglyCorrelated,
					ObservedVal:    round3(v),
					BaselineVal:    round3(peerStats.median),
					DeviationScore: round3(modZ),
					Sustained:      true,
					Title:          fmt.Sprintf("Cross-node divergence: %s on %s", metricName, senderID),
					Summary:        fmt.Sprintf("%s on %s (%.2f) diverges from peer median (%.2f, modified Z=%.2f).", metricName, senderID, v, peerStats.median, modZ),
					EvidenceJSON:   string(evBytes),
					WindowStart:    snap.WindowStart,
					WindowEnd:      snap.WindowEnd,
					CooldownUntil:  &cooldownUntil,
					AlgoVersion:    AlgoVersion,
				})
				if uerr == nil {
					findings = append(findings, f)
					if isNew {
						createdNew++
					}
				}
			}
		}
	}

	// 3. Distributed shard imbalance finding.
	if snap.ShardImbalance.Imbalanced {
		evBytes, _ := json.Marshal(snap.ShardImbalance)
		f, isNew, uerr := s.repo.UpsertFinding(ctx, repository.IntelligenceFinding{
			OrgID:          orgID,
			ClusterID:      clusterID,
			FindingKey:     fmt.Sprintf("shard_imbalance:%s", snap.ShardImbalance.HottestShardID),
			FindingType:    "imbalance",
			MetricName:     "storage_keys_total",
			ShardID:        snap.ShardImbalance.HottestShardID,
			Detector:       "shard_distribution_ratio",
			Severity:       "warning",
			EpistemicState: EpistemicConfirmed,
			ObservedVal:    snap.ShardImbalance.MaxToMeanKeyRatio,
			BaselineVal:    1.0,
			DeviationScore: snap.ShardImbalance.MaxToMeanKeyRatio,
			Sustained:      true,
			Title:          fmt.Sprintf("Shard imbalance centered on %s", snap.ShardImbalance.HottestShardID),
			Summary:        fmt.Sprintf("Hottest shard %s holds %.2fx cluster mean key count across %d shards.", snap.ShardImbalance.HottestShardID, snap.ShardImbalance.MaxToMeanKeyRatio, snap.ShardImbalance.ShardCount),
			EvidenceJSON:   string(evBytes),
			WindowStart:    snap.WindowStart,
			WindowEnd:      snap.WindowEnd,
			CooldownUntil:  &cooldownUntil,
			AlgoVersion:    AlgoVersion,
		})
		if uerr == nil {
			findings = append(findings, f)
			if isNew {
				createdNew++
			}
		}
	}

	// 4. Stale / missing telemetry coverage finding (never hide telemetry gaps).
	if len(snap.DataQuality.MissingSources) > 0 || len(snap.DataQuality.StaleSources) > 0 {
		evBytes, _ := json.Marshal(snap.DataQuality)
		f, isNew, uerr := s.repo.UpsertFinding(ctx, repository.IntelligenceFinding{
			OrgID:          orgID,
			ClusterID:      clusterID,
			FindingKey:     "telemetry_coverage_gap",
			FindingType:    "health_risk",
			Detector:       "telemetry_completeness",
			Severity:       "warning",
			EpistemicState: EpistemicObserved,
			ObservedVal:    snap.DataQuality.CoverageRatio,
			BaselineVal:    1.0,
			DeviationScore: round3(1.0 - snap.DataQuality.CoverageRatio),
			Sustained:      true,
			Title:          "Incomplete or stale cluster telemetry coverage",
			Summary:        fmt.Sprintf("Reporting %d/%d sources (missing=%v, stale=%v).", snap.DataQuality.ReportingSources, snap.DataQuality.ExpectedSources, snap.DataQuality.MissingSources, snap.DataQuality.StaleSources),
			EvidenceJSON:   string(evBytes),
			WindowStart:    snap.WindowStart,
			WindowEnd:      snap.WindowEnd,
			CooldownUntil:  &cooldownUntil,
			AlgoVersion:    AlgoVersion,
		})
		if uerr == nil {
			findings = append(findings, f)
			if isNew {
				createdNew++
			}
		}
	}

	status := "completed"
	if snap.DataQuality.Incomplete {
		status = "partial"
	}
	_, _ = s.repo.RecordEvaluationRun(ctx, repository.IntelligenceEvaluationRun{
		OrgID:           orgID,
		ClusterID:       clusterID,
		RunKind:         "anomaly_eval",
		Status:          status,
		WindowStart:     snap.WindowStart,
		WindowEnd:       snap.WindowEnd,
		CoverageRatio:   snap.DataQuality.CoverageRatio,
		FindingsCreated: createdNew,
		DurationMs:      time.Since(started).Milliseconds(),
		AlgoVersion:     AlgoVersion,
		Summary:         fmt.Sprintf("evaluated %d series across %d nodes", len(groups), len(snap.Nodes)),
	})

	return snap, groups, findings, nil
}

type robustStats struct {
	mean   float64
	stddev float64
	median float64
	mad    float64
	ewma   float64
}

func computeRobustStats(vals []float64) robustStats {
	n := len(vals)
	if n == 0 {
		return robustStats{}
	}
	var sum float64
	ewma := vals[0]
	const alpha = 0.25
	for i, v := range vals {
		sum += v
		if i > 0 {
			ewma = alpha*v + (1-alpha)*ewma
		}
	}
	mean := sum / float64(n)
	var sq float64
	for _, v := range vals {
		d := v - mean
		sq += d * d
	}
	stddev := math.Sqrt(sq / float64(n))

	sorted := make([]float64, n)
	copy(sorted, vals)
	sort.Float64s(sorted)
	med := sortedMedian(sorted)
	devs := make([]float64, n)
	for i, v := range sorted {
		devs[i] = math.Abs(v - med)
	}
	sort.Float64s(devs)
	mad := sortedMedian(devs)

	return robustStats{
		mean:   mean,
		stddev: stddev,
		median: med,
		mad:    mad,
		ewma:   ewma,
	}
}

func sortedMedian(s []float64) float64 {
	n := len(s)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return s[n/2]
	}
	return 0.5 * (s[n/2-1] + s[n/2])
}

func modifiedZScore(x float64, st robustStats) float64 {
	scale := st.mad
	if scale < 1e-6 {
		scale = st.stddev * 0.6745
	}
	if scale < 1e-6 {
		scale = math.Max(math.Abs(st.median)*0.1, 0.5)
	}
	return 0.6745 * (x - st.median) / scale
}

func standardZScore(x float64, st robustStats) float64 {
	if st.stddev < 1e-6 {
		return 0
	}
	return (x - st.mean) / st.stddev
}

func isElevated(x float64, st robustStats) bool {
	return modifiedZScore(x, st) >= 2.5 || standardZScore(x, st) >= 2.5
}

func computeChangePointDelta(vals []float64) float64 {
	if len(vals) < 8 {
		return 0
	}
	mid := len(vals) / 2
	var a, b float64
	for _, v := range vals[:mid] {
		a += v
	}
	for _, v := range vals[mid:] {
		b += v
	}
	a /= float64(mid)
	b /= float64(len(vals) - mid)
	return math.Abs(b - a)
}

func isMonitoredAnomalyMetric(name string) bool {
	switch name {
	case "raft_replication_max_lag", "raft_commit_to_apply_lag", "raft_log_lag",
		"raft_wal_failures_total", "raft_elections_total", "raft_leader_changes_total",
		"raft_wal_bytes", "raft_snapshot_last_duration_ms",
		"op_latency_ms", "ops_errors_total", "txn_pending_intents",
		"gateway_kv_latency_ms", "gateway_xtxn_latency_ms", "gateway_routing_errors_total",
		"gateway_stale_topology_rejects_total", "gateway_fenced_writes_rejected_total",
		"backup_failure_total", "backup_duration_ms",
		"process_heap_alloc_bytes", "process_gc_pause_total_ms":
		return true
	default:
		return false
	}
}

func isPeerComparableMetric(name string) bool {
	switch name {
	case "raft_replication_max_lag", "raft_commit_to_apply_lag", "raft_wal_bytes",
		"op_latency_ms", "process_heap_alloc_bytes", "storage_keys_total":
		return true
	default:
		return false
	}
}

func isMaintenanceSensitiveMetric(name string) bool {
	switch name {
	case "raft_replication_max_lag", "raft_leader_changes_total", "gateway_stale_topology_rejects_total":
		return true
	default:
		return false
	}
}

func formatWindowLabel(d time.Duration) string {
	if d >= 24*time.Hour {
		return fmt.Sprintf("%dd", int(d.Hours()/24))
	}
	if d >= time.Hour {
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dm", int(d.Minutes()))
}

func round3(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*1000) / 1000
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) != "" {
		return v
	}
	return fallback
}
