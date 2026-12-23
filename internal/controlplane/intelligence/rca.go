package intelligence

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"kvstore/internal/controlplane/repository"
)

// InvestigateCluster executes a reproducible distributed Root Cause Analysis (RCA)
// over current cluster health, federated telemetry, anomalies, correlations, shard
// migrations, operations, backups, and alerts, persisting the result and evidence.
func (s *Service) InvestigateCluster(ctx context.Context, orgID, actorID string, req InvestigationRequest) (InvestigationDetail, error) {
	if strings.TrimSpace(orgID) == "" || strings.TrimSpace(req.ClusterID) == "" {
		return InvestigationDetail{}, fmt.Errorf("%w: org_id and cluster_id are required", repository.ErrValidation)
	}
	window := DefaultEvalWindow
	if !req.WindowFrom.IsZero() || !req.WindowTo.IsZero() {
		if req.WindowFrom.IsZero() || req.WindowTo.IsZero() || !req.WindowTo.After(req.WindowFrom) {
			return InvestigationDetail{}, fmt.Errorf("%w: window_from and window_to must define a positive interval", repository.ErrValidation)
		}
		window = req.WindowTo.Sub(req.WindowFrom)
		if window > MaxTimeWindow {
			return InvestigationDetail{}, fmt.Errorf("%w: investigation window cannot exceed %s", repository.ErrValidation, MaxTimeWindow)
		}
	}

	snap, groups, findings, err := s.evaluateAnomaliesInternal(ctx, orgID, req.ClusterID, window)
	if err != nil {
		return InvestigationDetail{}, err
	}
	events, correlations, err := s.CorrelateEvents(ctx, snap, groups)
	if err != nil {
		return InvestigationDetail{}, err
	}

	var evRows []repository.IntelligenceEvidence
	affectedSet := make(map[string]bool)
	addAffected := func(v string) {
		v = strings.TrimSpace(v)
		if v != "" {
			affectedSet[v] = true
		}
	}
	addAffected("cluster:" + snap.ClusterID)

	for _, f := range findings {
		if req.NodeID != "" && f.NodeID != "" && f.NodeID != req.NodeID {
			continue
		}
		if req.ShardID != "" && f.ShardID != "" && f.ShardID != req.ShardID {
			continue
		}
		addAffected("node:" + f.NodeID)
		addAffected("shard:" + f.ShardID)
		weight := 0.25
		if f.Severity == "critical" {
			weight = 0.45
		} else if f.Severity == "warning" {
			weight = 0.35
		}
		evRows = append(evRows, repository.IntelligenceEvidence{
			SourceType:   "finding",
			SourceID:     f.ID,
			ObservedAt:   f.WindowEnd,
			MetricName:   f.MetricName,
			ObservedVal:  f.ObservedVal,
			Weight:       weight,
			Summary:      RedactSensitive(f.Title + ": " + f.Summary),
			MetadataJSON: f.EvidenceJSON,
		})
	}
	for _, c := range correlations {
		addAffected("node:" + c.NodeID)
		addAffected("shard:" + c.ShardID)
		evRows = append(evRows, repository.IntelligenceEvidence{
			SourceType:   "correlation",
			SourceID:     c.ID,
			ObservedAt:   c.WindowEnd,
			Weight:       round3(c.Confidence * 0.4),
			Summary:      RedactSensitive(c.Summary),
			MetadataJSON: c.EvidenceJSON,
		})
	}
	for _, b := range snap.RecentBackups {
		if b.Status == repository.BackupStatusFailed {
			addAffected("backup:" + b.ID)
			evRows = append(evRows, repository.IntelligenceEvidence{
				SourceType: "backup",
				SourceID:   b.ID,
				ObservedAt: b.StartedAt,
				Weight:     0.4,
				Summary:    RedactSensitive(fmt.Sprintf("Backup %s failed: %s", b.ID, b.FailureReason)),
			})
		}
	}
	for _, n := range snap.Nodes {
		if n.Missing || n.Stale || n.WALFailuresDelta > 0 || n.ReplicationMaxLag > 10 {
			addAffected("node:" + n.SenderID)
			obsAt := snap.WindowEnd
			if n.LastSeenAt != nil {
				obsAt = *n.LastSeenAt
			}
			evRows = append(evRows, repository.IntelligenceEvidence{
				SourceType: "node_state",
				SourceID:   n.SenderID,
				ObservedAt: obsAt,
				MetricName: "raft_replication_max_lag",
				ObservedVal: n.ReplicationMaxLag,
				Weight:     0.25,
				Summary:    fmt.Sprintf("Node %s stale=%v missing=%v wal_failures=%.0f repl_lag=%.1f", n.SenderID, n.Stale, n.Missing, n.WALFailuresDelta, n.ReplicationMaxLag),
			})
		}
	}

	// Score candidate root causes strictly from recorded evidence.
	primaryFinding := "No critical distributed anomalies observed in evaluation window"
	suspected := "Cluster operating within normal baseline bounds"
	status := "completed"
	var alternatives []AlternativeHypothesis
	var recommendations []string

	// Hypothesis scoring.
	hasWALFail := false
	hasLag := false
	hasLeaderChurn := false
	hasGap := len(snap.DataQuality.MissingSources) > 0 || len(snap.DataQuality.StaleSources) > 0
	hasGatewayErr := snap.Gateway.RoutingErrorsDelta > 0 || (snap.Gateway.Present && snap.Gateway.ShardsAvailable < snap.Gateway.ShardsTotal)
	hasBackupFail := false
	hasImbalance := snap.ShardImbalance.Imbalanced

	for _, n := range snap.Nodes {
		if n.WALFailuresDelta > 0 {
			hasWALFail = true
		}
		if n.ReplicationMaxLag > 10 || n.CommitApplyLag > 10 {
			hasLag = true
		}
		if n.LeaderChangesDelta >= 2 || n.ElectionsDelta >= 3 {
			hasLeaderChurn = true
		}
	}
	for _, b := range snap.RecentBackups {
		if b.Status == repository.BackupStatusFailed {
			hasBackupFail = true
			break
		}
	}

	switch {
	case snap.DataQuality.ReportingSources == 0 || (snap.DataQuality.CoverageRatio < 0.5 && len(evRows) < 2):
		status = "undetermined"
		primaryFinding = fmt.Sprintf("Telemetry coverage insufficient (%d/%d expected sources reporting)", snap.DataQuality.ReportingSources, snap.DataQuality.ExpectedSources)
		suspected = "undetermined: insufficient live or historical telemetry to establish a root cause"
		alternatives = append(alternatives,
			AlternativeHypothesis{Hypothesis: "Telemetry shipper disabled or misconfigured on nodes", Confidence: 0.4, Rationale: "No recent batches received in telemetry_ingestion_state"},
			AlternativeHypothesis{Hypothesis: "Control Plane / network partition preventing batch delivery", Confidence: 0.35, Rationale: "Nodes may still serve Raft traffic locally while buffered telemetry awaits flush"},
		)
		recommendations = append(recommendations,
			"Verify node -telemetry-endpoint and telemetry:write credentials on unreported nodes (read-only check).",
			"Inspect Control Plane /api/v2/telemetry/ingestion-status and Data Plane /api/v1/status directly before acting.",
		)
	case hasWALFail:
		primaryFinding = "Raft WAL write failure detected"
		suspected = "Storage/WAL durability fault on node(s) impairing log persistence and downstream backups"
		alternatives = append(alternatives, AlternativeHypothesis{
			Hypothesis: "Disk space exhaustion or permission issue on node WAL directory",
			Confidence: 0.45,
			Rationale:  "raft_wal_failures_total increased; OS filesystem capacity metric is unavailable in telemetry.v1",
		})
		recommendations = append(recommendations,
			"Inspect host disk capacity, I/O errors, and WAL directory permissions on affected node(s).",
			"Verify raft_wal_failures_total and snapshot status before allowing backup promotion.",
		)
	case hasLeaderChurn && hasLag:
		primaryFinding = "Repeated Raft elections/leader transitions coupled with replication lag"
		suspected = "Leadership instability causing follower catch-up lag and elevated client tail latency"
		if hasGap {
			alternatives = append(alternatives, AlternativeHypothesis{
				Hypothesis: "Intermittent network partition isolating a voter or leader",
				Confidence: 0.62,
				Rationale:  "Stale/missing telemetry senders observed alongside leader transitions",
			})
		}
		recommendations = append(recommendations,
			"Inspect network RTT/packet loss between Raft TCP peer ports across cluster nodes.",
			"Review cluster operation history for operator-triggered leadership transfers or node drains.",
		)
	case hasGap && hasGatewayErr:
		primaryFinding = "Partial cluster connectivity / stale nodes impacting gateway routing"
		suspected = "Node disconnection or degraded peer visibility reducing shard quorum/availability at gateway"
		alternatives = append(alternatives, AlternativeHypothesis{
			Hypothesis: "Stale gateway topology cache triggering routing_stale rejects",
			Confidence: 0.5,
			Rationale:  fmt.Sprintf("gateway stale_topology_rejects_delta=%.0f", snap.Gateway.StaleTopoRejects),
		})
		recommendations = append(recommendations,
			"Compare gateway /api/v1/status shard observations with Control Plane Data Plane health view.",
			"Check stale/missing senders before attempting any manual membership reconciliation.",
		)
	case hasBackupFail:
		primaryFinding = "Backup execution failure(s) recorded"
		suspected = "Snapshot or backup artifact/encryption failure reported in backup catalog"
		alternatives = append(alternatives, AlternativeHypothesis{
			Hypothesis: "Transient node unavailability or snapshot timeout during consistent capture",
			Confidence: 0.48,
			Rationale:  "Inspect recorded backup failure_reason and concurrent node snapshot duration metrics",
		})
		recommendations = append(recommendations,
			"Inspect failed backup record failure_reason in Backups view and verify target object storage accessibility.",
		)
	case hasImbalance:
		primaryFinding = fmt.Sprintf("Key/byte concentration skew on shard %s (%.2fx mean)", snap.ShardImbalance.HottestShardID, snap.ShardImbalance.MaxToMeanKeyRatio)
		suspected = "Uneven workload/key distribution concentrating keys on a subset of shards"
		alternatives = append(alternatives, AlternativeHypothesis{
			Hypothesis: "Recent shard migration in progress or incomplete rebalance",
			Confidence: 0.4,
			Rationale:  "Check recent shard_migrations state in Shards & Migrations view",
		})
		recommendations = append(recommendations,
			"Review shard placement and key-range distribution; if sustained, plan an explicit operator-reviewed shard migration.",
		)
	case len(findings) > 0:
		top := findings[0]
		primaryFinding = top.Title
		suspected = top.Summary
		recommendations = append(recommendations, "Review correlated metrics and alert transitions across the incident window.")
	default:
		recommendations = append(recommendations, "No anomaly intervention required; continue routine monitoring.")
	}

	if hasGap && status != "undetermined" {
		alternatives = append(alternatives, AlternativeHypothesis{
			Hypothesis: "Unreported nodes may mask additional contributing faults",
			Confidence: round3(math.Max(0.2, 1.0-snap.DataQuality.CoverageRatio)),
			Rationale:  fmt.Sprintf("Missing=%v Stale=%v", snap.DataQuality.MissingSources, snap.DataQuality.StaleSources),
		})
	}

	// Deterministic confidence derived strictly from evidence weight sum * data coverage.
	var weightSum float64
	for _, e := range evRows {
		weightSum += e.Weight
	}
	evidenceFactor := math.Min(1.0, weightSum/1.1)
	if len(evRows) == 0 && status == "completed" {
		evidenceFactor = 0.75 * snap.DataQuality.CoverageRatio // healthy negative observation
	}
	confidence := round3(math.Min(0.95, evidenceFactor*(0.35+0.65*snap.DataQuality.CoverageRatio)))
	if status == "undetermined" {
		confidence = round3(math.Min(0.35, confidence))
	}

	affected := make([]string, 0, len(affectedSet))
	for k := range affectedSet {
		affected = append(affected, k)
	}
	sort.Strings(affected)

	if len(events) > 25 {
		events = events[len(events)-25:]
	}
	affJSON, _ := json.Marshal(affected)
	relJSON, _ := json.Marshal(events)
	altJSON, _ := json.Marshal(alternatives)
	recJSON, _ := json.Marshal(recommendations)
	dqJSON, _ := json.Marshal(snap.DataQuality)

	savedInv, err := s.repo.CreateInvestigation(ctx, repository.IntelligenceInvestigation{
		OrgID:               orgID,
		ClusterID:           req.ClusterID,
		NodeID:              req.NodeID,
		ShardID:             req.ShardID,
		TriggerSource:       nonEmpty(req.Trigger, "operator"),
		ActorID:             actorID,
		Status:              status,
		WindowStart:         snap.WindowStart,
		WindowEnd:           snap.WindowEnd,
		PrimaryFinding:      RedactSensitive(primaryFinding),
		SuspectedRootCause:  RedactSensitive(suspected),
		Confidence:          confidence,
		DataCoverageRatio:   snap.DataQuality.CoverageRatio,
		FreshnessSec:        snap.DataQuality.FreshnessSec,
		AffectedJSON:        string(affJSON),
		RelatedEventsJSON:   string(relJSON),
		AlternativesJSON:    string(altJSON),
		RecommendationsJSON: string(recJSON),
		DataQualityJSON:     string(dqJSON),
		AlgoVersion:         AlgoVersion,
	}, evRows)
	if err != nil {
		return InvestigationDetail{}, err
	}

	_, storedEv, err := s.repo.GetInvestigation(ctx, orgID, savedInv.ID)
	if err != nil {
		storedEv = evRows
	}
	return InvestigationDetail{
		Investigation:         savedInv,
		Evidence:              storedEv,
		AffectedComponents:    affected,
		AlternativeHypotheses: alternatives,
		Recommendations:       recommendations,
		DataQuality:           snap.DataQuality,
	}, nil
}

// GetInvestigationDetail loads a persisted investigation and decodes structured sections.
func (s *Service) GetInvestigationDetail(ctx context.Context, orgID, id string) (InvestigationDetail, error) {
	inv, ev, err := s.repo.GetInvestigation(ctx, orgID, id)
	if err != nil {
		return InvestigationDetail{}, err
	}
	detail := InvestigationDetail{
		Investigation: inv,
		Evidence:      ev,
	}
	_ = json.Unmarshal([]byte(inv.AffectedJSON), &detail.AffectedComponents)
	_ = json.Unmarshal([]byte(inv.AlternativesJSON), &detail.AlternativeHypotheses)
	_ = json.Unmarshal([]byte(inv.RecommendationsJSON), &detail.Recommendations)
	_ = json.Unmarshal([]byte(inv.DataQualityJSON), &detail.DataQuality)
	return detail, nil
}
