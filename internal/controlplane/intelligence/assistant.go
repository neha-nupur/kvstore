package intelligence

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

var disallowedQueryPatterns = []string{
	";", "--", "/*", "*/", "drop table", "delete from", "insert into", "update ", "alter table",
	"truncate ", "exec ", "xp_", "transfer leadership", "remove node", "migrate shard", "restore backup",
}

// Ask converts an operator natural-language question into validated, tenant-scoped
// structured intelligence queries backed strictly by observed telemetry, findings,
// correlations, investigations, forecasts, backups, and shard topology.
func (s *Service) Ask(ctx context.Context, orgID, actorID string, req QueryRequest) (QueryResponse, error) {
	q := strings.TrimSpace(req.Question)
	if q == "" || len(q) > MaxQuestionLength {
		return QueryResponse{}, fmt.Errorf("%w: question must be 1..%d characters", repository.ErrValidation, MaxQuestionLength)
	}
	now := time.Now().UTC()
	safeQ := RedactSensitive(q)
	lower := strings.ToLower(q)

	resp := QueryResponse{
		OrgID:       orgID,
		ClusterID:   strings.TrimSpace(req.ClusterID),
		Question:    safeQ,
		AlgoVersion: AlgoVersion,
		AnsweredAt:  now,
	}

	// Reject SQL-like, prompt-injection, or mutating commands cleanly.
	for _, pat := range disallowedQueryPatterns {
		if strings.Contains(lower, pat) {
			resp.Intent = "rejected"
			resp.Status = "rejected"
			resp.Answer = "Rejected: the Intelligence Assistant is strictly read-only and does not execute SQL or mutating Data Plane/Control Plane actions."
			saved, _ := s.persistQueryRecord(ctx, actorID, resp)
			resp.QueryID = saved.ID
			return resp, nil
		}
	}

	// Resolve tenant-scoped cluster target.
	clusterID := resp.ClusterID
	if clusterID != "" {
		if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
			return QueryResponse{}, err
		}
	} else {
		page, err := s.clusters.ListClusters(ctx, orgID, repository.ClusterFilter{}, repository.ListOptions{Limit: 10})
		if err != nil {
			return QueryResponse{}, err
		}
		if len(page.Items) == 0 {
			resp.Intent = "fleet_empty"
			resp.Status = "insufficient_data"
			resp.Answer = "No clusters are registered in this organization yet."
			resp.MissingInfo = []string{"No registered clusters available to inspect"}
			saved, _ := s.persistQueryRecord(ctx, actorID, resp)
			resp.QueryID = saved.ID
			return resp, nil
		}
		clusterID = page.Items[0].ID
		resp.ClusterID = clusterID
	}

	intent := classifyIntent(lower)
	resp.Intent = intent

	snap, groups, err := s.BuildClusterSnapshot(ctx, orgID, clusterID, 24*time.Hour)
	if err != nil {
		return QueryResponse{}, err
	}
	resp.FreshnessSec = snap.DataQuality.FreshnessSec
	resp.CoverageRatio = snap.DataQuality.CoverageRatio
	if snap.DataQuality.Incomplete {
		if len(snap.DataQuality.MissingSources) > 0 {
			resp.MissingInfo = append(resp.MissingInfo, fmt.Sprintf("Missing telemetry senders: %v", snap.DataQuality.MissingSources))
		}
		if len(snap.DataQuality.StaleSources) > 0 {
			resp.MissingInfo = append(resp.MissingInfo, fmt.Sprintf("Stale telemetry senders: %v", snap.DataQuality.StaleSources))
		}
	}

	findings, _ := s.repo.ListFindings(ctx, orgID, clusterID, "", 25, 0)
	_, corrs, _ := s.CorrelateEvents(ctx, snap, groups)
	if len(corrs) == 0 {
		corrs, _ = s.repo.ListCorrelations(ctx, orgID, clusterID, 20, 0)
	}
	forecasts, _ := s.ComputeClusterForecasts(ctx, orgID, clusterID, 24)
	invs, _ := s.repo.ListInvestigations(ctx, orgID, clusterID, 10, 0)

	switch intent {
	case "write_latency_rca":
		var maxOpLat float64
		var hotNode string
		for _, n := range snap.Nodes {
			if n.OpLatencyEWMAms > maxOpLat {
				maxOpLat = n.OpLatencyEWMAms
				hotNode = n.SenderID
			}
			if n.OpLatencyEWMAms > 0 {
				resp.Evidence = append(resp.Evidence, EvidenceRef{
					SourceType: "telemetry", SourceID: n.SenderID, MetricName: "op_latency_ms",
					ObservedAt: snap.WindowEnd, Summary: fmt.Sprintf("node=%s op_latency_ms=%.2f repl_lag=%.1f leader_changes=%.0f", n.SenderID, n.OpLatencyEWMAms, n.ReplicationMaxLag, n.LeaderChangesDelta),
				})
			}
		}
		if snap.Gateway.Present && snap.Gateway.KVLatencyMs > 0 {
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "gateway", SourceID: "gateway-primary", MetricName: "gateway_kv_latency_ms",
				ObservedAt: snap.WindowEnd, Summary: fmt.Sprintf("gateway_kv_latency_ms=%.2f routing_errors=%.0f", snap.Gateway.KVLatencyMs, snap.Gateway.RoutingErrorsDelta),
			})
		}
		for _, c := range corrs {
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "correlation", SourceID: c.ID, ObservedAt: c.UpdatedAt, Summary: c.Summary,
			})
		}
		if len(resp.Evidence) == 0 {
			resp.Status = "insufficient_data"
			resp.Confidence = round3(math.Min(0.3, snap.DataQuality.CoverageRatio*0.3))
			resp.MissingInfo = append(resp.MissingInfo, "No op_latency_ms or gateway_kv_latency_ms telemetry samples present in the last 24h")
			resp.Answer = fmt.Sprintf("Insufficient telemetry to diagnose write latency on cluster %s (%d/%d sources reporting).", snap.ClusterName, snap.DataQuality.ReportingSources, snap.DataQuality.ExpectedSources)
		} else {
			resp.Status = "answered"
			resp.Confidence = round3(math.Min(0.9, 0.45+0.45*snap.DataQuality.CoverageRatio))
			causeNote := "no strongly correlated cause recorded yet"
			if len(corrs) > 0 {
				causeNote = fmt.Sprintf("%s (%s)", corrs[0].Summary, corrs[0].EpistemicState)
			} else if len(findings) > 0 {
				causeNote = findings[0].Title + ": " + findings[0].Summary
			}
			resp.Answer = fmt.Sprintf("Observed peak node op_latency_ms=%.2fms (node=%s) and gateway_kv_latency_ms=%.2fms on %s; primary correlated signal: %s.",
				maxOpLat, nonEmpty(hotNode, "n/a"), snap.Gateway.KVLatencyMs, snap.ClusterName, causeNote)
		}

	case "shard_imbalance":
		if snap.ShardImbalance.ShardCount == 0 {
			resp.Status = "insufficient_data"
			resp.Confidence = 0.25
			resp.MissingInfo = append(resp.MissingInfo, "No shard-scoped storage_keys_total or sharding records available")
			resp.Answer = fmt.Sprintf("Insufficient shard distribution telemetry for cluster %s.", snap.ClusterName)
		} else {
			resp.Status = "answered"
			resp.Confidence = round3(math.Min(0.92, 0.5+0.42*snap.DataQuality.CoverageRatio))
			for sid, k := range snap.ShardImbalance.KeysByShard {
				resp.Evidence = append(resp.Evidence, EvidenceRef{
					SourceType: "shard_metric", SourceID: sid, MetricName: "storage_keys_total",
					ObservedAt: snap.WindowEnd, Summary: fmt.Sprintf("shard=%s keys=%.0f bytes=%.0f", sid, k, snap.ShardImbalance.BytesByShard[sid]),
				})
			}
			resp.Answer = fmt.Sprintf("Across %d shards on %s, hottest shard is %s at %.2fx cluster mean key count (imbalanced=%v).",
				snap.ShardImbalance.ShardCount, snap.ClusterName, snap.ShardImbalance.HottestShardID, snap.ShardImbalance.MaxToMeanKeyRatio, snap.ShardImbalance.Imbalanced)
		}

	case "election_network_correlation":
		for _, c := range corrs {
			if c.CauseType == "election_activity" || c.CauseType == "raft_leader_change" || c.CauseType == "network_gap" {
				resp.Evidence = append(resp.Evidence, EvidenceRef{
					SourceType: "correlation", SourceID: c.ID, ObservedAt: c.UpdatedAt,
					Summary: fmt.Sprintf("[%s conf=%.2f] %s", c.EpistemicState, c.Confidence, c.Summary),
				})
			}
		}
		for _, n := range snap.Nodes {
			if n.ElectionsDelta > 0 || n.LeaderChangesDelta > 0 || n.Stale || n.Missing {
				resp.Evidence = append(resp.Evidence, EvidenceRef{
					SourceType: "node_state", SourceID: n.SenderID, MetricName: "raft_elections_total",
					ObservedAt: snap.WindowEnd, Summary: fmt.Sprintf("node=%s elections_delta=%.0f leader_changes=%.0f stale=%v missing=%v", n.SenderID, n.ElectionsDelta, n.LeaderChangesDelta, n.Stale, n.Missing),
				})
			}
		}
		if len(resp.Evidence) == 0 {
			resp.Status = "answered"
			resp.Confidence = round3(0.6 * math.Max(0.4, snap.DataQuality.CoverageRatio))
			resp.Answer = fmt.Sprintf("No repeated Raft election storms or network-gap correlations were observed in the last 24h on %s (coverage=%.0f%%).", snap.ClusterName, snap.DataQuality.CoverageRatio*100)
		} else {
			resp.Status = "answered"
			resp.Confidence = round3(math.Min(0.88, 0.4+0.48*snap.DataQuality.CoverageRatio))
			resp.Answer = fmt.Sprintf("Found %d election/network evidence item(s) on %s (stale=%d, missing=%d). Correlations indicate association within skew tolerance rather than proven causation.",
				len(resp.Evidence), snap.ClusterName, len(snap.DataQuality.StaleSources), len(snap.DataQuality.MissingSources))
		}

	case "replication_lag_trend":
		var fcFound *repository.IntelligenceForecast
		for i := range forecasts {
			if forecasts[i].TargetMetric == "raft_replication_max_lag" && forecasts[i].ScopeType == "cluster" {
				fcFound = &forecasts[i]
				break
			}
		}
		for _, n := range snap.Nodes {
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "telemetry", SourceID: n.SenderID, MetricName: "raft_replication_max_lag",
				ObservedAt: snap.WindowEnd, Summary: fmt.Sprintf("node=%s current_max_lag=%.1f", n.SenderID, n.ReplicationMaxLag),
			})
		}
		if fcFound != nil && !fcFound.InsufficientData {
			resp.Status = "answered"
			resp.Confidence = round3(math.Min(0.9, 0.45+0.45*snap.DataQuality.CoverageRatio))
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "forecast", SourceID: fcFound.ID, MetricName: fcFound.TargetMetric, ObservedAt: fcFound.ComputedAt,
				Summary: fmt.Sprintf("slope=%.3f/hr projected_24h=%.2f [%.2f..%.2f] R^2=%.2f", fcFound.SlopePerHour, fcFound.ProjectedVal, fcFound.LowerBound, fcFound.UpperBound, fcFound.RSquared),
			})
			resp.Answer = fmt.Sprintf("Replication lag on %s is currently %.2f entries (slope %+.3f/hr, 24h forecast %.2f [%.2f..%.2f], R^2=%.2f).",
				snap.ClusterName, fcFound.CurrentVal, fcFound.SlopePerHour, fcFound.ProjectedVal, fcFound.LowerBound, fcFound.UpperBound, fcFound.RSquared)
		} else {
			resp.Status = "insufficient_data"
			resp.Confidence = 0.35
			resp.MissingInfo = append(resp.MissingInfo, "Fewer than 6 replication lag samples available across the 24h trend window")
			resp.Answer = fmt.Sprintf("Insufficient 24h replication lag history on %s to compute a reliable trend.", snap.ClusterName)
		}

	case "storage_capacity":
		resp.MissingInfo = append(resp.MissingInfo, "OS host filesystem disk capacity (host_disk_free_bytes) is not collected in telemetry.v1; reporting storage_value_bytes and raft_wal_bytes growth instead.")
		for _, fc := range forecasts {
			if fc.TargetMetric == "storage_value_bytes" || fc.TargetMetric == "raft_wal_bytes" || fc.TargetMetric == "process_heap_alloc_bytes" {
				resp.Evidence = append(resp.Evidence, EvidenceRef{
					SourceType: "forecast", SourceID: fc.ID, MetricName: fc.TargetMetric, ObservedAt: fc.ComputedAt,
					Summary: fmt.Sprintf("scope=%s:%s current=%.0f slope=%.2f/hr insufficient=%v", fc.ScopeType, fc.ScopeID, fc.CurrentVal, fc.SlopePerHour, fc.InsufficientData),
				})
			}
		}
		for _, n := range snap.Nodes {
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "node_state", SourceID: n.SenderID, MetricName: "raft_wal_bytes",
				ObservedAt: snap.WindowEnd, Summary: fmt.Sprintf("node=%s wal_bytes=%.0f storage_value_bytes=%.0f", n.SenderID, n.WALBytes, n.StorageValueBytes),
			})
		}
		if len(snap.Nodes) == 0 {
			resp.Status = "insufficient_data"
			resp.Confidence = 0.2
			resp.Answer = fmt.Sprintf("No storage or WAL telemetry available for %s.", snap.ClusterName)
		} else {
			resp.Status = "answered"
			resp.Confidence = round3(math.Min(0.82, 0.35+0.47*snap.DataQuality.CoverageRatio))
			resp.Answer = fmt.Sprintf("Storage/WAL growth across %d node(s) on %s is tracked via storage_value_bytes and raft_wal_bytes (see evidence); exact disk exhaustion dates cannot be claimed without OS disk capacity telemetry.", len(snap.Nodes), snap.ClusterName)
		}

	case "backup_failure_rca":
		var failedBackups []repository.BackupRecord
		for _, b := range snap.RecentBackups {
			if b.Status == repository.BackupStatusFailed {
				failedBackups = append(failedBackups, b)
				resp.Evidence = append(resp.Evidence, EvidenceRef{
					SourceType: "backup", SourceID: b.ID, ObservedAt: b.StartedAt,
					Summary: fmt.Sprintf("backup=%s type=%s failure_reason=%q", b.ID, b.BackupType, RedactSensitive(b.FailureReason)),
				})
			}
		}
		if len(failedBackups) == 0 {
			resp.Status = "answered"
			resp.Confidence = 0.85
			resp.Answer = fmt.Sprintf("No failed backup records were found for cluster %s.", snap.ClusterName)
		} else {
			latest := failedBackups[0]
			resp.Status = "answered"
			resp.Confidence = round3(math.Min(0.92, 0.55+0.35*snap.DataQuality.CoverageRatio))
			resp.Answer = fmt.Sprintf("Latest failed backup %s (%s) reported failure_reason: %s.", latest.ID, latest.BackupType, nonEmpty(RedactSensitive(latest.FailureReason), "unspecified"))
		}

	case "top_risks":
		for _, f := range findings {
			if len(resp.Evidence) >= 6 {
				break
			}
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "finding", SourceID: f.ID, MetricName: f.MetricName, ObservedAt: f.UpdatedAt,
				Summary: fmt.Sprintf("[%s] %s — %s", f.Severity, f.Title, f.Summary),
			})
		}
		for _, inv := range invs {
			if len(resp.Evidence) >= 8 {
				break
			}
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "investigation", SourceID: inv.ID, ObservedAt: inv.CreatedAt,
				Summary: fmt.Sprintf("RCA (%s conf=%.2f): %s", inv.Status, inv.Confidence, inv.SuspectedRootCause),
			})
		}
		if snap.DataQuality.ReportingSources == 0 && len(resp.Evidence) == 0 {
			resp.Status = "insufficient_data"
			resp.Confidence = 0.25
			resp.Answer = fmt.Sprintf("No telemetry or risk findings observed yet for %s.", snap.ClusterName)
		} else {
			resp.Status = "answered"
			resp.Confidence = round3(math.Min(0.9, 0.4+0.5*snap.DataQuality.CoverageRatio))
			resp.Answer = fmt.Sprintf("Cluster %s health score is %.1f/100 with %d persisted finding(s), %d active alert(s), and reporting coverage %d/%d.",
				snap.ClusterName, snap.HealthScore, len(findings), snap.ActiveAlertsCount, snap.DataQuality.ReportingSources, snap.DataQuality.ExpectedSources)
		}

	default: // incident_summary
		for _, tr := range snap.RecentAlerts {
			if len(resp.Evidence) >= 5 {
				break
			}
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "alert_transition", SourceID: tr.AlertID, ObservedAt: tr.CreatedAt,
				Summary: fmt.Sprintf("alert rule=%s %s->%s val=%.2f: %s", tr.RuleID, tr.FromState, tr.ToState, tr.ObservedVal, RedactSensitive(tr.Message)),
			})
		}
		for _, f := range findings {
			if len(resp.Evidence) >= 8 {
				break
			}
			resp.Evidence = append(resp.Evidence, EvidenceRef{
				SourceType: "finding", SourceID: f.ID, MetricName: f.MetricName, ObservedAt: f.UpdatedAt,
				Summary: fmt.Sprintf("[%s] %s", f.Severity, f.Title),
			})
		}
		resp.Status = "answered"
		resp.Confidence = round3(math.Min(0.9, 0.45+0.45*snap.DataQuality.CoverageRatio))
		resp.Answer = fmt.Sprintf("Incident summary for %s: health=%s (%.1f/100), %d active alerts, %d findings, %d alert transitions, %d correlations.",
			snap.ClusterName, snap.ObservedHealth, snap.HealthScore, snap.ActiveAlertsCount, len(findings), len(snap.RecentAlerts), len(corrs))
	}

	if s.opts.Explainer != nil && s.opts.Explainer.Available() && resp.Status == "answered" {
		evBytes, _ := json.Marshal(resp.Evidence)
		if summary, err := s.opts.Explainer.Summarize(ctx, safeQ, string(evBytes)); err == nil && strings.TrimSpace(summary) != "" {
			resp.Answer = RedactSensitive(summary)
		}
	}

	saved, err := s.persistQueryRecord(ctx, actorID, resp)
	if err == nil {
		resp.QueryID = saved.ID
	}
	return resp, nil
}

func (s *Service) persistQueryRecord(ctx context.Context, actorID string, resp QueryResponse) (repository.IntelligenceQueryRecord, error) {
	evJSON, _ := json.Marshal(resp.Evidence)
	missJSON, _ := json.Marshal(resp.MissingInfo)
	return s.repo.RecordQueryHistory(ctx, repository.IntelligenceQueryRecord{
		OrgID:            resp.OrgID,
		ClusterID:        resp.ClusterID,
		ActorID:          actorID,
		Question:         resp.Question,
		Intent:           resp.Intent,
		Status:           resp.Status,
		Confidence:       resp.Confidence,
		FreshnessSec:     resp.FreshnessSec,
		CoverageRatio:    resp.CoverageRatio,
		AnswerSummary:    RedactSensitive(resp.Answer),
		EvidenceRefsJSON: string(evJSON),
		MissingInfoJSON:  string(missJSON),
		CreatedAt:        resp.AnsweredAt,
	})
}

func classifyIntent(lower string) string {
	switch {
	case strings.Contains(lower, "latency") || strings.Contains(lower, "slow"):
		return "write_latency_rca"
	case strings.Contains(lower, "imbalance") || strings.Contains(lower, "skew") || strings.Contains(lower, "shard"):
		return "shard_imbalance"
	case strings.Contains(lower, "election") || strings.Contains(lower, "network"):
		return "election_network_correlation"
	case strings.Contains(lower, "replication") || strings.Contains(lower, "lag"):
		return "replication_lag_trend"
	case strings.Contains(lower, "capacity") || strings.Contains(lower, "storage") || strings.Contains(lower, "wal") || strings.Contains(lower, "disk"):
		return "storage_capacity"
	case strings.Contains(lower, "backup"):
		return "backup_failure_rca"
	case strings.Contains(lower, "risk"):
		return "top_risks"
	default:
		return "incident_summary"
	}
}
