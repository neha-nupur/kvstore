package db

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

var _ repository.IntelligenceRepository = (*DB)(nil)

func newIntelID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b[:]))
}

func (d *DB) UpsertBaseline(ctx context.Context, b repository.IntelligenceBaseline) (repository.IntelligenceBaseline, error) {
	if strings.TrimSpace(b.OrgID) == "" || strings.TrimSpace(b.ClusterID) == "" || strings.TrimSpace(b.MetricName) == "" {
		return repository.IntelligenceBaseline{}, fmt.Errorf("%w: org_id, cluster_id, and metric_name are required", repository.ErrValidation)
	}
	if strings.TrimSpace(b.ID) == "" {
		b.ID = newIntelID("ib")
	}
	if strings.TrimSpace(b.WindowLabel) == "" {
		b.WindowLabel = "1h"
	}
	if strings.TrimSpace(b.AlgoVersion) == "" {
		b.AlgoVersion = "intel.v1"
	}
	now := time.Now().UTC()
	b.UpdatedAt = now
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, d.q(`
			INSERT INTO intelligence_baselines (
				id, org_id, cluster_id, sender_id, shard_id, metric_name, window_label,
				sample_count, mean_val, stddev_val, median_val, mad_val, ewma_val, algo_version, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(org_id, cluster_id, sender_id, shard_id, metric_name, window_label) DO UPDATE SET
				sample_count = excluded.sample_count,
				mean_val = excluded.mean_val,
				stddev_val = excluded.stddev_val,
				median_val = excluded.median_val,
				mad_val = excluded.mad_val,
				ewma_val = excluded.ewma_val,
				algo_version = excluded.algo_version,
				updated_at = excluded.updated_at`),
			b.ID, b.OrgID, b.ClusterID, b.SenderID, b.ShardID, b.MetricName, b.WindowLabel,
			b.SampleCount, b.MeanVal, b.StdDevVal, b.MedianVal, b.MADVal, b.EWMAVal, b.AlgoVersion, now,
		); err != nil {
			return err
		}
		return tx.Commit()
	})
	return b, err
}

func (d *DB) ListBaselines(ctx context.Context, orgID, clusterID, metricName string, limit int) ([]repository.IntelligenceBaseline, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	cond := []string{"org_id = ?", "cluster_id = ?"}
	args := []any{orgID, clusterID}
	if strings.TrimSpace(metricName) != "" {
		cond = append(cond, "metric_name = ?")
		args = append(args, metricName)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, sender_id, shard_id, metric_name, window_label,
			sample_count, mean_val, stddev_val, median_val, mad_val, ewma_val, algo_version, updated_at
		FROM intelligence_baselines
		WHERE `+strings.Join(cond, " AND ")+`
		ORDER BY updated_at DESC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.IntelligenceBaseline
	for rows.Next() {
		var b repository.IntelligenceBaseline
		if err := rows.Scan(
			&b.ID, &b.OrgID, &b.ClusterID, &b.SenderID, &b.ShardID, &b.MetricName, &b.WindowLabel,
			&b.SampleCount, &b.MeanVal, &b.StdDevVal, &b.MedianVal, &b.MADVal, &b.EWMAVal, &b.AlgoVersion, &b.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (d *DB) RecordEvaluationRun(ctx context.Context, r repository.IntelligenceEvaluationRun) (repository.IntelligenceEvaluationRun, error) {
	if strings.TrimSpace(r.OrgID) == "" || strings.TrimSpace(r.ClusterID) == "" {
		return repository.IntelligenceEvaluationRun{}, fmt.Errorf("%w: org_id and cluster_id are required", repository.ErrValidation)
	}
	if strings.TrimSpace(r.ID) == "" {
		r.ID = newIntelID("irun")
	}
	if strings.TrimSpace(r.RunKind) == "" {
		r.RunKind = "anomaly_eval"
	}
	if strings.TrimSpace(r.Status) == "" {
		r.Status = "completed"
	}
	if strings.TrimSpace(r.AlgoVersion) == "" {
		r.AlgoVersion = "intel.v1"
	}
	r.CreatedAt = time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO intelligence_evaluation_runs (
			id, org_id, cluster_id, run_kind, status, window_start, window_end,
			coverage_ratio, findings_created, correlations_new, duration_ms, algo_version, summary, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		r.ID, r.OrgID, r.ClusterID, r.RunKind, r.Status, r.WindowStart.UTC(), r.WindowEnd.UTC(),
		r.CoverageRatio, r.FindingsCreated, r.CorrelationsNew, r.DurationMs, r.AlgoVersion, r.Summary, r.CreatedAt,
	)
	return r, err
}

func (d *DB) UpsertFinding(ctx context.Context, f repository.IntelligenceFinding) (repository.IntelligenceFinding, bool, error) {
	if strings.TrimSpace(f.OrgID) == "" || strings.TrimSpace(f.ClusterID) == "" || strings.TrimSpace(f.FindingKey) == "" {
		return repository.IntelligenceFinding{}, false, fmt.Errorf("%w: org_id, cluster_id, and finding_key are required", repository.ErrValidation)
	}
	if strings.TrimSpace(f.ID) == "" {
		f.ID = newIntelID("ifnd")
	}
	if strings.TrimSpace(f.EvidenceJSON) == "" {
		f.EvidenceJSON = "{}"
	}
	if strings.TrimSpace(f.AlgoVersion) == "" {
		f.AlgoVersion = "intel.v1"
	}
	now := time.Now().UTC()
	f.UpdatedAt = now
	if f.CreatedAt.IsZero() {
		f.CreatedAt = now
	}
	createdNew := false

	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var existingID string
		var existingCooldown sql.NullTime
		err = tx.QueryRowContext(ctx, d.q(`
			SELECT id, cooldown_until FROM intelligence_findings
			WHERE org_id = ? AND cluster_id = ? AND finding_key = ?`),
			f.OrgID, f.ClusterID, f.FindingKey,
		).Scan(&existingID, &existingCooldown)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if errors.Is(err, sql.ErrNoRows) {
			createdNew = true
			if _, err := tx.ExecContext(ctx, d.q(`
				INSERT INTO intelligence_findings (
					id, org_id, cluster_id, finding_key, finding_type, metric_name, node_id, shard_id,
					detector, severity, epistemic_state, observed_val, baseline_val, deviation_score,
					sustained, suppressed_reason, title, summary, evidence_json,
					window_start, window_end, cooldown_until, algo_version, created_at, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
				f.ID, f.OrgID, f.ClusterID, f.FindingKey, f.FindingType, f.MetricName, f.NodeID, f.ShardID,
				f.Detector, f.Severity, f.EpistemicState, f.ObservedVal, f.BaselineVal, f.DeviationScore,
				f.Sustained, f.SuppressedReason, f.Title, f.Summary, f.EvidenceJSON,
				f.WindowStart.UTC(), f.WindowEnd.UTC(), f.CooldownUntil, f.AlgoVersion, f.CreatedAt, now,
			); err != nil {
				return err
			}
			return tx.Commit()
		}

		f.ID = existingID
		// Deduplication cooldown: if an existing finding is still inside cooldown and severity didn't escalate,
		// update observed metrics quietly while marking createdNew=false.
		if _, err := tx.ExecContext(ctx, d.q(`
			UPDATE intelligence_findings SET
				finding_type = ?, metric_name = ?, node_id = ?, shard_id = ?,
				detector = ?, severity = ?, epistemic_state = ?,
				observed_val = ?, baseline_val = ?, deviation_score = ?,
				sustained = ?, suppressed_reason = ?, title = ?, summary = ?, evidence_json = ?,
				window_start = ?, window_end = ?, cooldown_until = ?, algo_version = ?, updated_at = ?
			WHERE id = ? AND org_id = ?`),
			f.FindingType, f.MetricName, f.NodeID, f.ShardID,
			f.Detector, f.Severity, f.EpistemicState,
			f.ObservedVal, f.BaselineVal, f.DeviationScore,
			f.Sustained, f.SuppressedReason, f.Title, f.Summary, f.EvidenceJSON,
			f.WindowStart.UTC(), f.WindowEnd.UTC(), f.CooldownUntil, f.AlgoVersion, now,
			existingID, f.OrgID,
		); err != nil {
			return err
		}
		return tx.Commit()
	})
	return f, createdNew, err
}

func (d *DB) ListFindings(ctx context.Context, orgID, clusterID, severity string, limit, offset int) ([]repository.IntelligenceFinding, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	if strings.TrimSpace(severity) != "" {
		cond = append(cond, "severity = ?")
		args = append(args, severity)
	}
	args = append(args, limit, offset)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, finding_key, finding_type, metric_name, node_id, shard_id,
			detector, severity, epistemic_state, observed_val, baseline_val, deviation_score,
			sustained, suppressed_reason, title, summary, evidence_json,
			window_start, window_end, cooldown_until, algo_version, created_at, updated_at
		FROM intelligence_findings
		WHERE `+strings.Join(cond, " AND ")+`
		ORDER BY updated_at DESC LIMIT ? OFFSET ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.IntelligenceFinding
	for rows.Next() {
		var f repository.IntelligenceFinding
		var cd sql.NullTime
		if err := rows.Scan(
			&f.ID, &f.OrgID, &f.ClusterID, &f.FindingKey, &f.FindingType, &f.MetricName, &f.NodeID, &f.ShardID,
			&f.Detector, &f.Severity, &f.EpistemicState, &f.ObservedVal, &f.BaselineVal, &f.DeviationScore,
			&f.Sustained, &f.SuppressedReason, &f.Title, &f.Summary, &f.EvidenceJSON,
			&f.WindowStart, &f.WindowEnd, &cd, &f.AlgoVersion, &f.CreatedAt, &f.UpdatedAt,
		); err != nil {
			return nil, err
		}
		if cd.Valid {
			t := cd.Time.UTC()
			f.CooldownUntil = &t
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

func (d *DB) UpsertCorrelation(ctx context.Context, c repository.IntelligenceCorrelation) (repository.IntelligenceCorrelation, bool, error) {
	if strings.TrimSpace(c.OrgID) == "" || strings.TrimSpace(c.ClusterID) == "" || strings.TrimSpace(c.CorrelationKey) == "" {
		return repository.IntelligenceCorrelation{}, false, fmt.Errorf("%w: org_id, cluster_id, and correlation_key are required", repository.ErrValidation)
	}
	if strings.TrimSpace(c.ID) == "" {
		c.ID = newIntelID("icorr")
	}
	if strings.TrimSpace(c.EvidenceJSON) == "" {
		c.EvidenceJSON = "{}"
	}
	if strings.TrimSpace(c.AlgoVersion) == "" {
		c.AlgoVersion = "intel.v1"
	}
	now := time.Now().UTC()
	c.UpdatedAt = now
	if c.CreatedAt.IsZero() {
		c.CreatedAt = now
	}
	createdNew := false

	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var existingID string
		err = tx.QueryRowContext(ctx, d.q(`
			SELECT id FROM intelligence_correlations
			WHERE org_id = ? AND cluster_id = ? AND correlation_key = ?`),
			c.OrgID, c.ClusterID, c.CorrelationKey,
		).Scan(&existingID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if errors.Is(err, sql.ErrNoRows) {
			createdNew = true
			if _, err := tx.ExecContext(ctx, d.q(`
				INSERT INTO intelligence_correlations (
					id, org_id, cluster_id, correlation_key, rule_name, cause_type, effect_type,
					node_id, shard_id, epistemic_state, confidence, skew_tolerance_ms, summary,
					evidence_json, window_start, window_end, algo_version, created_at, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
				c.ID, c.OrgID, c.ClusterID, c.CorrelationKey, c.RuleName, c.CauseType, c.EffectType,
				c.NodeID, c.ShardID, c.EpistemicState, c.Confidence, c.SkewToleranceMs, c.Summary,
				c.EvidenceJSON, c.WindowStart.UTC(), c.WindowEnd.UTC(), c.AlgoVersion, c.CreatedAt, now,
			); err != nil {
				return err
			}
			return tx.Commit()
		}

		c.ID = existingID
		if _, err := tx.ExecContext(ctx, d.q(`
			UPDATE intelligence_correlations SET
				rule_name = ?, cause_type = ?, effect_type = ?, node_id = ?, shard_id = ?,
				epistemic_state = ?, confidence = ?, skew_tolerance_ms = ?, summary = ?,
				evidence_json = ?, window_start = ?, window_end = ?, algo_version = ?, updated_at = ?
			WHERE id = ? AND org_id = ?`),
			c.RuleName, c.CauseType, c.EffectType, c.NodeID, c.ShardID,
			c.EpistemicState, c.Confidence, c.SkewToleranceMs, c.Summary,
			c.EvidenceJSON, c.WindowStart.UTC(), c.WindowEnd.UTC(), c.AlgoVersion, now,
			existingID, c.OrgID,
		); err != nil {
			return err
		}
		return tx.Commit()
	})
	return c, createdNew, err
}

func (d *DB) ListCorrelations(ctx context.Context, orgID, clusterID string, limit, offset int) ([]repository.IntelligenceCorrelation, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	args = append(args, limit, offset)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, correlation_key, rule_name, cause_type, effect_type,
			node_id, shard_id, epistemic_state, confidence, skew_tolerance_ms, summary,
			evidence_json, window_start, window_end, algo_version, created_at, updated_at
		FROM intelligence_correlations
		WHERE `+strings.Join(cond, " AND ")+`
		ORDER BY updated_at DESC LIMIT ? OFFSET ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.IntelligenceCorrelation
	for rows.Next() {
		var c repository.IntelligenceCorrelation
		if err := rows.Scan(
			&c.ID, &c.OrgID, &c.ClusterID, &c.CorrelationKey, &c.RuleName, &c.CauseType, &c.EffectType,
			&c.NodeID, &c.ShardID, &c.EpistemicState, &c.Confidence, &c.SkewToleranceMs, &c.Summary,
			&c.EvidenceJSON, &c.WindowStart, &c.WindowEnd, &c.AlgoVersion, &c.CreatedAt, &c.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (d *DB) CreateInvestigation(ctx context.Context, inv repository.IntelligenceInvestigation, ev []repository.IntelligenceEvidence) (repository.IntelligenceInvestigation, error) {
	if strings.TrimSpace(inv.OrgID) == "" || strings.TrimSpace(inv.ClusterID) == "" {
		return repository.IntelligenceInvestigation{}, fmt.Errorf("%w: org_id and cluster_id are required", repository.ErrValidation)
	}
	if strings.TrimSpace(inv.ID) == "" {
		inv.ID = newIntelID("inv")
	}
	if strings.TrimSpace(inv.Status) == "" {
		inv.Status = "completed"
	}
	if strings.TrimSpace(inv.AffectedJSON) == "" {
		inv.AffectedJSON = "[]"
	}
	if strings.TrimSpace(inv.RelatedEventsJSON) == "" {
		inv.RelatedEventsJSON = "[]"
	}
	if strings.TrimSpace(inv.AlternativesJSON) == "" {
		inv.AlternativesJSON = "[]"
	}
	if strings.TrimSpace(inv.RecommendationsJSON) == "" {
		inv.RecommendationsJSON = "[]"
	}
	if strings.TrimSpace(inv.DataQualityJSON) == "" {
		inv.DataQualityJSON = "{}"
	}
	if strings.TrimSpace(inv.AlgoVersion) == "" {
		inv.AlgoVersion = "intel.v1"
	}
	if inv.CreatedAt.IsZero() {
		inv.CreatedAt = time.Now().UTC()
	}

	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		var exists int
		err = tx.QueryRowContext(ctx, d.q(`SELECT 1 FROM clusters WHERE id = ? AND org_id = ?`), inv.ClusterID, inv.OrgID).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ErrNotFound
		}
		if err != nil {
			return err
		}

		if _, err := tx.ExecContext(ctx, d.q(`
			INSERT INTO intelligence_investigations (
				id, org_id, cluster_id, node_id, shard_id, trigger_source, actor_id, status,
				window_start, window_end, primary_finding, suspected_root_cause, confidence,
				data_coverage_ratio, freshness_sec, affected_json, related_events_json,
				alternatives_json, recommendations_json, data_quality_json, algo_version, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			inv.ID, inv.OrgID, inv.ClusterID, inv.NodeID, inv.ShardID, inv.TriggerSource, inv.ActorID, inv.Status,
			inv.WindowStart.UTC(), inv.WindowEnd.UTC(), inv.PrimaryFinding, inv.SuspectedRootCause, inv.Confidence,
			inv.DataCoverageRatio, inv.FreshnessSec, inv.AffectedJSON, inv.RelatedEventsJSON,
			inv.AlternativesJSON, inv.RecommendationsJSON, inv.DataQualityJSON, inv.AlgoVersion, inv.CreatedAt.UTC(),
		); err != nil {
			return err
		}

		for _, item := range ev {
			evID := item.ID
			if strings.TrimSpace(evID) == "" {
				evID = newIntelID("iev")
			}
			meta := item.MetadataJSON
			if strings.TrimSpace(meta) == "" {
				meta = "{}"
			}
			if _, err := tx.ExecContext(ctx, d.q(`
				INSERT INTO intelligence_evidence (
					id, investigation_id, org_id, cluster_id, source_type, source_id,
					observed_at, metric_name, observed_val, weight, summary, metadata_json
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
				evID, inv.ID, inv.OrgID, inv.ClusterID, item.SourceType, item.SourceID,
				item.ObservedAt.UTC(), item.MetricName, item.ObservedVal, item.Weight, item.Summary, meta,
			); err != nil {
				return err
			}
		}
		return tx.Commit()
	})
	return inv, err
}

func (d *DB) ListInvestigations(ctx context.Context, orgID, clusterID string, limit, offset int) ([]repository.IntelligenceInvestigation, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	args = append(args, limit, offset)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, node_id, shard_id, trigger_source, actor_id, status,
			window_start, window_end, primary_finding, suspected_root_cause, confidence,
			data_coverage_ratio, freshness_sec, affected_json, related_events_json,
			alternatives_json, recommendations_json, data_quality_json, algo_version, created_at
		FROM intelligence_investigations
		WHERE `+strings.Join(cond, " AND ")+`
		ORDER BY created_at DESC LIMIT ? OFFSET ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.IntelligenceInvestigation
	for rows.Next() {
		var inv repository.IntelligenceInvestigation
		if err := rows.Scan(
			&inv.ID, &inv.OrgID, &inv.ClusterID, &inv.NodeID, &inv.ShardID, &inv.TriggerSource, &inv.ActorID, &inv.Status,
			&inv.WindowStart, &inv.WindowEnd, &inv.PrimaryFinding, &inv.SuspectedRootCause, &inv.Confidence,
			&inv.DataCoverageRatio, &inv.FreshnessSec, &inv.AffectedJSON, &inv.RelatedEventsJSON,
			&inv.AlternativesJSON, &inv.RecommendationsJSON, &inv.DataQualityJSON, &inv.AlgoVersion, &inv.CreatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, inv)
	}
	return out, rows.Err()
}

func (d *DB) GetInvestigation(ctx context.Context, orgID, id string) (repository.IntelligenceInvestigation, []repository.IntelligenceEvidence, error) {
	var inv repository.IntelligenceInvestigation
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, node_id, shard_id, trigger_source, actor_id, status,
			window_start, window_end, primary_finding, suspected_root_cause, confidence,
			data_coverage_ratio, freshness_sec, affected_json, related_events_json,
			alternatives_json, recommendations_json, data_quality_json, algo_version, created_at
		FROM intelligence_investigations WHERE id = ? AND org_id = ?`), id, orgID,
	).Scan(
		&inv.ID, &inv.OrgID, &inv.ClusterID, &inv.NodeID, &inv.ShardID, &inv.TriggerSource, &inv.ActorID, &inv.Status,
		&inv.WindowStart, &inv.WindowEnd, &inv.PrimaryFinding, &inv.SuspectedRootCause, &inv.Confidence,
		&inv.DataCoverageRatio, &inv.FreshnessSec, &inv.AffectedJSON, &inv.RelatedEventsJSON,
		&inv.AlternativesJSON, &inv.RecommendationsJSON, &inv.DataQualityJSON, &inv.AlgoVersion, &inv.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return inv, nil, repository.ErrNotFound
	}
	if err != nil {
		return inv, nil, err
	}

	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, investigation_id, org_id, cluster_id, source_type, source_id,
			observed_at, metric_name, observed_val, weight, summary, metadata_json
		FROM intelligence_evidence
		WHERE investigation_id = ? AND org_id = ?
		ORDER BY observed_at ASC`), id, orgID)
	if err != nil {
		return inv, nil, err
	}
	defer rows.Close()
	var ev []repository.IntelligenceEvidence
	for rows.Next() {
		var item repository.IntelligenceEvidence
		if err := rows.Scan(
			&item.ID, &item.InvestigationID, &item.OrgID, &item.ClusterID, &item.SourceType, &item.SourceID,
			&item.ObservedAt, &item.MetricName, &item.ObservedVal, &item.Weight, &item.Summary, &item.MetadataJSON,
		); err != nil {
			return inv, nil, err
		}
		ev = append(ev, item)
	}
	return inv, ev, rows.Err()
}

func (d *DB) UpsertForecast(ctx context.Context, f repository.IntelligenceForecast) (repository.IntelligenceForecast, error) {
	if strings.TrimSpace(f.OrgID) == "" || strings.TrimSpace(f.ClusterID) == "" || strings.TrimSpace(f.TargetMetric) == "" {
		return repository.IntelligenceForecast{}, fmt.Errorf("%w: org_id, cluster_id, and target_metric are required", repository.ErrValidation)
	}
	if strings.TrimSpace(f.ID) == "" {
		f.ID = newIntelID("ifrc")
	}
	if strings.TrimSpace(f.ScopeType) == "" {
		f.ScopeType = "cluster"
	}
	if strings.TrimSpace(f.Unit) == "" {
		f.Unit = "count"
	}
	if strings.TrimSpace(f.AssumptionsJSON) == "" {
		f.AssumptionsJSON = "[]"
	}
	if strings.TrimSpace(f.AlgoVersion) == "" {
		f.AlgoVersion = "intel.v1"
	}
	now := time.Now().UTC()
	f.ComputedAt = now
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, d.q(`
			INSERT INTO intelligence_forecasts (
				id, org_id, cluster_id, target_metric, scope_type, scope_id, horizon_hours,
				current_val, projected_val, lower_bound, upper_bound, slope_per_hour, r_squared,
				sample_count, insufficient_data, unit, assumptions_json, recommendation, algo_version, computed_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(org_id, cluster_id, target_metric, scope_type, scope_id, horizon_hours) DO UPDATE SET
				current_val = excluded.current_val,
				projected_val = excluded.projected_val,
				lower_bound = excluded.lower_bound,
				upper_bound = excluded.upper_bound,
				slope_per_hour = excluded.slope_per_hour,
				r_squared = excluded.r_squared,
				sample_count = excluded.sample_count,
				insufficient_data = excluded.insufficient_data,
				unit = excluded.unit,
				assumptions_json = excluded.assumptions_json,
				recommendation = excluded.recommendation,
				algo_version = excluded.algo_version,
				computed_at = excluded.computed_at`),
			f.ID, f.OrgID, f.ClusterID, f.TargetMetric, f.ScopeType, f.ScopeID, f.HorizonHours,
			f.CurrentVal, f.ProjectedVal, f.LowerBound, f.UpperBound, f.SlopePerHour, f.RSquared,
			f.SampleCount, f.InsufficientData, f.Unit, f.AssumptionsJSON, f.Recommendation, f.AlgoVersion, now,
		); err != nil {
			return err
		}
		return tx.Commit()
	})
	return f, err
}

func (d *DB) ListForecasts(ctx context.Context, orgID, clusterID string, limit int) ([]repository.IntelligenceForecast, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, target_metric, scope_type, scope_id, horizon_hours,
			current_val, projected_val, lower_bound, upper_bound, slope_per_hour, r_squared,
			sample_count, insufficient_data, unit, assumptions_json, recommendation, algo_version, computed_at
		FROM intelligence_forecasts
		WHERE `+strings.Join(cond, " AND ")+`
		ORDER BY computed_at DESC, target_metric ASC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.IntelligenceForecast
	for rows.Next() {
		var f repository.IntelligenceForecast
		if err := rows.Scan(
			&f.ID, &f.OrgID, &f.ClusterID, &f.TargetMetric, &f.ScopeType, &f.ScopeID, &f.HorizonHours,
			&f.CurrentVal, &f.ProjectedVal, &f.LowerBound, &f.UpperBound, &f.SlopePerHour, &f.RSquared,
			&f.SampleCount, &f.InsufficientData, &f.Unit, &f.AssumptionsJSON, &f.Recommendation, &f.AlgoVersion, &f.ComputedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

func (d *DB) RecordQueryHistory(ctx context.Context, q repository.IntelligenceQueryRecord) (repository.IntelligenceQueryRecord, error) {
	if strings.TrimSpace(q.OrgID) == "" || strings.TrimSpace(q.Question) == "" {
		return repository.IntelligenceQueryRecord{}, fmt.Errorf("%w: org_id and question are required", repository.ErrValidation)
	}
	if strings.TrimSpace(q.ID) == "" {
		q.ID = newIntelID("iqry")
	}
	if strings.TrimSpace(q.EvidenceRefsJSON) == "" {
		q.EvidenceRefsJSON = "[]"
	}
	if strings.TrimSpace(q.MissingInfoJSON) == "" {
		q.MissingInfoJSON = "[]"
	}
	if q.CreatedAt.IsZero() {
		q.CreatedAt = time.Now().UTC()
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO intelligence_query_history (
			id, org_id, cluster_id, actor_id, question, intent, status,
			confidence, freshness_sec, coverage_ratio, answer_summary, evidence_refs_json, missing_info_json, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		q.ID, q.OrgID, q.ClusterID, q.ActorID, q.Question, q.Intent, q.Status,
		q.Confidence, q.FreshnessSec, q.CoverageRatio, q.AnswerSummary, q.EvidenceRefsJSON, q.MissingInfoJSON, q.CreatedAt.UTC(),
	)
	return q, err
}

func (d *DB) ListQueryHistory(ctx context.Context, orgID, clusterID string, limit, offset int) ([]repository.IntelligenceQueryRecord, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	args = append(args, limit, offset)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, actor_id, question, intent, status,
			confidence, freshness_sec, coverage_ratio, answer_summary, evidence_refs_json, missing_info_json, created_at
		FROM intelligence_query_history
		WHERE `+strings.Join(cond, " AND ")+`
		ORDER BY created_at DESC LIMIT ? OFFSET ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.IntelligenceQueryRecord
	for rows.Next() {
		var q repository.IntelligenceQueryRecord
		if err := rows.Scan(
			&q.ID, &q.OrgID, &q.ClusterID, &q.ActorID, &q.Question, &q.Intent, &q.Status,
			&q.Confidence, &q.FreshnessSec, &q.CoverageRatio, &q.AnswerSummary, &q.EvidenceRefsJSON, &q.MissingInfoJSON, &q.CreatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

func (d *DB) PurgeIntelligenceBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	c := cutoff.UTC()
	const batchSize = 1000
	var total int64
	queries := []string{
		`DELETE FROM intelligence_evaluation_runs WHERE id IN (SELECT id FROM intelligence_evaluation_runs WHERE created_at < ? LIMIT ?)`,
		`DELETE FROM intelligence_findings WHERE id IN (SELECT id FROM intelligence_findings WHERE updated_at < ? LIMIT ?)`,
		`DELETE FROM intelligence_correlations WHERE id IN (SELECT id FROM intelligence_correlations WHERE updated_at < ? LIMIT ?)`,
		`DELETE FROM intelligence_investigations WHERE id IN (SELECT id FROM intelligence_investigations WHERE created_at < ? LIMIT ?)`,
		`DELETE FROM intelligence_query_history WHERE id IN (SELECT id FROM intelligence_query_history WHERE created_at < ? LIMIT ?)`,
	}
	for _, stmt := range queries {
		for {
			res, err := d.SQL.ExecContext(ctx, d.q(stmt), c, batchSize)
			if err != nil {
				return total, err
			}
			n, _ := res.RowsAffected()
			total += n
			if n < batchSize {
				break
			}
		}
	}
	return total, nil
}
