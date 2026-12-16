package intelligence

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"

	"kvstore/internal/controlplane/repository"
)

// DistributedEvent normalizes cross-component signals and lifecycle events onto a bounded timeline.
type DistributedEvent struct {
	Timestamp   time.Time `json:"timestamp"`
	Category    string    `json:"category"` // raft_leader_change | election_activity | replication_lag | wal_failure | snapshot_delay | backup_failure | shard_migration | shard_imbalance | network_gap | gateway_error | write_latency | txn_contention | alert_firing | cluster_op
	SourceID    string    `json:"source_id"`
	ShardID     string    `json:"shard_id,omitempty"`
	MetricName  string    `json:"metric_name,omitempty"`
	Value       float64   `json:"value,omitempty"`
	Summary     string    `json:"summary"`
	TopologyVer uint64    `json:"topology_version,omitempty"`
}

// CorrelateEvents extracts cross-node, cross-shard, gateway, backup, and operation
// events and evaluates temporal/causal rules within bounded windows and clock-skew tolerance.
func (s *Service) CorrelateEvents(ctx context.Context, snap ClusterSnapshot, groups map[string]*seriesGroup) ([]DistributedEvent, []repository.IntelligenceCorrelation, error) {
	events := extractDistributedEvents(snap, groups)
	if len(events) == 0 {
		return nil, nil, nil
	}
	skewTol := s.opts.SkewTolerance
	if skewTol <= 0 {
		skewTol = 5 * time.Second
	}
	skewMs := skewTol.Milliseconds()
	corrWin := 30 * time.Minute
	if span := snap.WindowEnd.Sub(snap.WindowStart); span > 0 && span < MaxCorrelationWindow {
		corrWin = span
	}

	type corrRule struct {
		name      string
		causeCat  string
		effectCat string
		baseConf  float64
		epistemic string
		desc      string
	}
	rules := []corrRule{
		{
			name:      "leader_change_followed_by_replication_lag",
			causeCat:  "raft_leader_change",
			effectCat: "replication_lag",
			baseConf:  0.74,
			epistemic: EpistemicStronglyCorrelated,
			desc:      "Raft leader transition preceded or coincided with elevated follower replication lag",
		},
		{
			name:      "election_storm_reduced_availability",
			causeCat:  "election_activity",
			effectCat: "write_latency",
			baseConf:  0.76,
			epistemic: EpistemicStronglyCorrelated,
			desc:      "Repeated Raft elections coincided with elevated operation latency or error rate",
		},
		{
			name:      "network_gap_followed_by_gateway_errors",
			causeCat:  "network_gap",
			effectCat: "gateway_error",
			baseConf:  0.72,
			epistemic: EpistemicHypothesized,
			desc:      "Node telemetry staleness/disconnection coincided with gateway routing errors or shard unavailability",
		},
		{
			name:      "migration_followed_by_imbalance_or_routing",
			causeCat:  "shard_migration",
			effectCat: "shard_imbalance",
			baseConf:  0.78,
			epistemic: EpistemicStronglyCorrelated,
			desc:      "Shard migration or rebalancing activity coincided with temporary shard load skew or routing rejects",
		},
		{
			name:      "wal_or_snapshot_issue_backup_failure",
			causeCat:  "wal_failure",
			effectCat: "backup_failure",
			baseConf:  0.84,
			epistemic: EpistemicConfirmed,
			desc:      "WAL or snapshot durability issue observed before/alongside failed backup attempt",
		},
		{
			name:      "storage_latency_transaction_delays",
			causeCat:  "write_latency",
			effectCat: "txn_contention",
			baseConf:  0.70,
			epistemic: EpistemicHypothesized,
			desc:      "Elevated storage/op latency coincided with pending 2PC or transaction intents",
		},
	}

	var out []repository.IntelligenceCorrelation
	for _, r := range rules {
		causes := filterEvents(events, r.causeCat)
		effects := filterEvents(events, r.effectCat)
		if len(causes) == 0 || len(effects) == 0 {
			continue
		}

		// Pair first matching cause with effect within [-skewTol, +corrWin].
		var bestCause, bestEffect *DistributedEvent
		bestGap := corrWin + skewTol
		for i := range causes {
			for j := range effects {
				diff := effects[j].Timestamp.Sub(causes[i].Timestamp)
				if diff >= -skewTol && diff <= corrWin {
					absGap := diff
					if absGap < 0 {
						absGap = -absGap
					}
					if absGap <= bestGap {
						bestGap = absGap
						bestCause = &causes[i]
						bestEffect = &effects[j]
					}
				}
			}
		}
		if bestCause == nil || bestEffect == nil {
			continue
		}

		epistemic := r.epistemic
		conf := r.baseConf
		if bestEffect.Timestamp.Before(bestCause.Timestamp) {
			// Within clock skew tolerance, causality order is uncertain -> never claim confirmed.
			epistemic = EpistemicHypothesized
			conf = math.Min(conf, 0.65)
		}
		if snap.DataQuality.Incomplete {
			conf *= math.Max(0.55, snap.DataQuality.CoverageRatio)
		}
		conf = round3(math.Min(0.95, conf))

		evJSON, _ := json.Marshal(map[string]any{
			"cause":        bestCause,
			"effect":       bestEffect,
			"delta_ms":     bestEffect.Timestamp.Sub(bestCause.Timestamp).Milliseconds(),
			"note":         "Temporal/cross-component correlation requires causal verification; coincidence alone is not proof.",
			"data_coverage": snap.DataQuality.CoverageRatio,
		})
		summary := fmt.Sprintf("%s: %s (%s) -> %s (%s); delta=%s",
			r.desc, bestCause.SourceID, bestCause.Summary, bestEffect.SourceID, bestEffect.Summary,
			bestEffect.Timestamp.Sub(bestCause.Timestamp).Round(time.Millisecond))

		corrKey := fmt.Sprintf("%s:%s:%s", r.name, bestCause.SourceID, bestEffect.SourceID)
		saved, _, err := s.repo.UpsertCorrelation(ctx, repository.IntelligenceCorrelation{
			OrgID:           snap.OrgID,
			ClusterID:       snap.ClusterID,
			CorrelationKey:  corrKey,
			RuleName:        r.name,
			CauseType:       r.causeCat,
			EffectType:      r.effectCat,
			NodeID:          bestEffect.SourceID,
			ShardID:         nonEmpty(bestEffect.ShardID, bestCause.ShardID),
			EpistemicState:  epistemic,
			Confidence:      conf,
			SkewToleranceMs: skewMs,
			Summary:         RedactSensitive(summary),
			EvidenceJSON:    string(evJSON),
			WindowStart:     snap.WindowStart,
			WindowEnd:       snap.WindowEnd,
			AlgoVersion:     AlgoVersion,
		})
		if err == nil {
			out = append(out, saved)
		}
	}

	// Backup failure direct check with snapshot delay/error metadata even if WAL metric was absent.
	for _, b := range snap.RecentBackups {
		if b.Status == repository.BackupStatusFailed {
			snaps := filterEvents(events, "snapshot_delay")
			if len(snaps) > 0 {
				evJSON, _ := json.Marshal(map[string]any{"backup_id": b.ID, "failure_reason": RedactSensitive(b.FailureReason), "snapshot_event": snaps[0]})
				if saved, _, err := s.repo.UpsertCorrelation(ctx, repository.IntelligenceCorrelation{
					OrgID:           snap.OrgID,
					ClusterID:       snap.ClusterID,
					CorrelationKey:  fmt.Sprintf("snapshot_backup:%s", b.ID),
					RuleName:        "snapshot_delay_followed_by_backup_failure",
					CauseType:       "snapshot_delay",
					EffectType:      "backup_failure",
					ShardID:         b.ShardID,
					EpistemicState:  EpistemicStronglyCorrelated,
					Confidence:      0.77,
					SkewToleranceMs: skewMs,
					Summary:         RedactSensitive(fmt.Sprintf("Elevated snapshot duration coincided with failed backup %s (%s)", b.ID, b.FailureReason)),
					EvidenceJSON:    string(evJSON),
					WindowStart:     snap.WindowStart,
					WindowEnd:       snap.WindowEnd,
					AlgoVersion:     AlgoVersion,
				}); err == nil {
					out = append(out, saved)
				}
			}
		}
	}

	sort.Slice(events, func(i, j int) bool { return events[i].Timestamp.Before(events[j].Timestamp) })
	return events, out, nil
}

func extractDistributedEvents(snap ClusterSnapshot, groups map[string]*seriesGroup) []DistributedEvent {
	var events []DistributedEvent

	// Telemetry signal transitions within the window.
	for _, g := range groups {
		if len(g.points) == 0 {
			continue
		}
		first := g.points[0]
		last := g.points[len(g.points)-1]
		peak := first
		for _, p := range g.points {
			if p.value > peak.value {
				peak = p
			}
		}
		delta := math.Max(0, last.value-first.value)

		switch g.series.MetricName {
		case "raft_leader_changes_total":
			if delta >= 1 {
				events = append(events, DistributedEvent{
					Timestamp:  last.ts,
					Category:   "raft_leader_change",
					SourceID:   g.series.SenderID,
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      delta,
					Summary:    fmt.Sprintf("leader changes delta=%.0f", delta),
				})
			}
		case "raft_elections_total":
			if delta >= 2 {
				events = append(events, DistributedEvent{
					Timestamp:  last.ts,
					Category:   "election_activity",
					SourceID:   g.series.SenderID,
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      delta,
					Summary:    fmt.Sprintf("elections delta=%.0f", delta),
				})
			}
		case "raft_replication_max_lag":
			if peak.value >= 10 {
				events = append(events, DistributedEvent{
					Timestamp:  peak.ts,
					Category:   "replication_lag",
					SourceID:   g.series.SenderID,
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      peak.value,
					Summary:    fmt.Sprintf("peak replication lag=%.1f entries", peak.value),
				})
			}
		case "raft_wal_failures_total":
			if delta > 0 {
				events = append(events, DistributedEvent{
					Timestamp:  last.ts,
					Category:   "wal_failure",
					SourceID:   g.series.SenderID,
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      delta,
					Summary:    fmt.Sprintf("WAL failures delta=%.0f", delta),
				})
			}
		case "raft_snapshot_last_duration_ms":
			if peak.value >= 1000 {
				events = append(events, DistributedEvent{
					Timestamp:  peak.ts,
					Category:   "snapshot_delay",
					SourceID:   g.series.SenderID,
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      peak.value,
					Summary:    fmt.Sprintf("snapshot duration=%.0fms", peak.value),
				})
			}
		case "op_latency_ms", "gateway_kv_latency_ms":
			if peak.value >= 50 {
				events = append(events, DistributedEvent{
					Timestamp:  peak.ts,
					Category:   "write_latency",
					SourceID:   g.series.SenderID,
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      peak.value,
					Summary:    fmt.Sprintf("peak latency=%.1fms", peak.value),
				})
			}
		case "txn_pending_intents", "gateway_xtxn_pending":
			if peak.value >= 3 {
				events = append(events, DistributedEvent{
					Timestamp:  peak.ts,
					Category:   "txn_contention",
					SourceID:   g.series.SenderID,
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      peak.value,
					Summary:    fmt.Sprintf("pending txn intents=%.0f", peak.value),
				})
			}
		case "gateway_routing_errors_total", "gateway_stale_topology_rejects_total", "gateway_fenced_writes_rejected_total":
			if delta > 0 {
				events = append(events, DistributedEvent{
					Timestamp:  last.ts,
					Category:   "gateway_error",
					SourceID:   nonEmpty(g.series.SenderID, "gateway-primary"),
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      delta,
					Summary:    fmt.Sprintf("%s delta=%.0f", g.series.MetricName, delta),
				})
			}
		case "backup_failure_total":
			if delta > 0 {
				events = append(events, DistributedEvent{
					Timestamp:  last.ts,
					Category:   "backup_failure",
					SourceID:   g.series.SenderID,
					ShardID:    g.series.ShardID,
					MetricName: g.series.MetricName,
					Value:      delta,
					Summary:    fmt.Sprintf("backup failure metric delta=%.0f", delta),
				})
			}
		}
	}

	// Missing/stale nodes -> network/telemetry gap events.
	for _, n := range snap.Nodes {
		if n.Missing || n.Stale {
			ts := snap.WindowEnd
			if n.LastSeenAt != nil {
				ts = *n.LastSeenAt
			}
			events = append(events, DistributedEvent{
				Timestamp: ts,
				Category:  "network_gap",
				SourceID:  n.SenderID,
				ShardID:   n.ShardID,
				Summary:   fmt.Sprintf("telemetry stale=%v missing=%v", n.Stale, n.Missing),
			})
		}
	}

	// Control Plane lifecycle events: operations, shard migrations, backups, alert transitions.
	for _, op := range snap.RecentOps {
		if op.CreatedAt.Before(snap.WindowStart.Add(-snap.WindowEnd.Sub(snap.WindowStart))) {
			continue
		}
		cat := "cluster_op"
		if op.OpType == repository.OpTransferLeadership {
			cat = "raft_leader_change"
		}
		target := op.TargetNodeID
		if target == "" && op.TargetRaftNodeID > 0 {
			target = fmt.Sprintf("node-%d", op.TargetRaftNodeID)
		}
		events = append(events, DistributedEvent{
			Timestamp: op.CreatedAt.UTC(),
			Category:  cat,
			SourceID:  target,
			Summary:   fmt.Sprintf("op %s state=%s", op.OpType, op.State),
		})
	}
	for _, m := range snap.RecentMigrations {
		events = append(events, DistributedEvent{
			Timestamp: m.CreatedAt.UTC(),
			Category:  "shard_migration",
			SourceID:  m.ClusterID,
			ShardID:   m.TargetShardID,
			Summary:   fmt.Sprintf("migration %s (%s->%s) state=%s step=%s", m.ID, m.SourceShardID, m.TargetShardID, m.State, m.CurrentStep),
		})
	}
	if snap.ShardImbalance.Imbalanced {
		events = append(events, DistributedEvent{
			Timestamp: snap.WindowEnd,
			Category:  "shard_imbalance",
			SourceID:  snap.ShardImbalance.HottestShardID,
			ShardID:   snap.ShardImbalance.HottestShardID,
			Value:     snap.ShardImbalance.MaxToMeanKeyRatio,
			Summary:   fmt.Sprintf("shard skew ratio=%.2fx", snap.ShardImbalance.MaxToMeanKeyRatio),
		})
	}
	for _, b := range snap.RecentBackups {
		if b.Status == repository.BackupStatusFailed {
			events = append(events, DistributedEvent{
				Timestamp: b.StartedAt.UTC(),
				Category:  "backup_failure",
				SourceID:  b.ClusterID,
				ShardID:   b.ShardID,
				Summary:   fmt.Sprintf("backup %s failed: %s", b.ID, RedactSensitive(b.FailureReason)),
			})
		}
	}
	for _, tr := range snap.RecentAlerts {
		if tr.ToState == "firing" {
			events = append(events, DistributedEvent{
				Timestamp:  tr.CreatedAt.UTC(),
				Category:   "alert_firing",
				SourceID:   tr.ClusterID,
				MetricName: tr.RuleID,
				Value:      tr.ObservedVal,
				Summary:    fmt.Sprintf("alert firing: %s", RedactSensitive(tr.Message)),
			})
		}
	}
	return events
}

func filterEvents(events []DistributedEvent, category string) []DistributedEvent {
	var out []DistributedEvent
	for _, e := range events {
		if e.Category == category {
			out = append(out, e)
		}
	}
	return out
}
