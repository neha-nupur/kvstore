package db

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/telemetry"
)

var _ repository.TelemetryRepository = (*DB)(nil)

func newTelemetryID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b[:]))
}

func (d *DB) IngestTelemetryBatch(ctx context.Context, in repository.TelemetryIngestInput) (repository.TelemetryIngestOutcome, error) {
	if strings.TrimSpace(in.OrgID) == "" || strings.TrimSpace(in.ClusterID) == "" || strings.TrimSpace(in.SenderID) == "" || strings.TrimSpace(in.BatchID) == "" {
		return repository.TelemetryIngestOutcome{}, fmt.Errorf("%w: org_id, cluster_id, sender_id, and batch_id are required", repository.ErrValidation)
	}
	maxSeries := in.MaxSeries
	if maxSeries <= 0 {
		maxSeries = 2000
	}
	now := in.ReceivedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	senderKey := in.OrgID + "|" + in.ClusterID + "|" + in.SenderID

	var out repository.TelemetryIngestOutcome
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		// 1. Validate org & cluster existence.
		var clsExists int
		err = tx.QueryRowContext(ctx, d.q(`SELECT 1 FROM clusters WHERE id = ? AND org_id = ?`), in.ClusterID, in.OrgID).Scan(&clsExists)
		if errors.Is(err, sql.ErrNoRows) {
			return repository.ErrNotFound
		}
		if err != nil {
			return err
		}

		// 2. Duplicate batch check via unique batch record.
		var dupBatch string
		err = tx.QueryRowContext(ctx, d.q(`
			SELECT id FROM telemetry_batches
			WHERE org_id = ? AND cluster_id = ? AND sender_id = ? AND batch_id = ?`),
			in.OrgID, in.ClusterID, in.SenderID, in.BatchID,
		).Scan(&dupBatch)
		if err == nil {
			if _, uerr := tx.ExecContext(ctx, d.q(`
				INSERT INTO telemetry_ingestion_state (
					sender_key, org_id, cluster_id, sender_id, sender_role,
					last_sequence, last_batch_id, last_seen_at, duplicate_batches
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
				ON CONFLICT(sender_key) DO UPDATE SET
					last_seen_at = excluded.last_seen_at,
					duplicate_batches = telemetry_ingestion_state.duplicate_batches + 1`),
				senderKey, in.OrgID, in.ClusterID, in.SenderID, in.SenderRole,
				int64(in.Sequence), in.BatchID, now,
			); uerr != nil {
				return uerr
			}
			if cerr := tx.Commit(); cerr != nil {
				return cerr
			}
			out = repository.TelemetryIngestOutcome{Duplicate: true}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		// 3. Track active series count for cardinality enforcement.
		var activeSeries int
		if err := tx.QueryRowContext(ctx, d.q(`
			SELECT COUNT(*) FROM telemetry_series WHERE org_id = ? AND cluster_id = ?`),
			in.OrgID, in.ClusterID,
		).Scan(&activeSeries); err != nil {
			return err
		}

		accepted := 0
		rejected := 0
		seriesCache := make(map[string]string)

		for _, s := range in.Samples {
			var lbls map[string]string
			if strings.TrimSpace(s.LabelsJSON) != "" && s.LabelsJSON != "{}" {
				_ = json.Unmarshal([]byte(s.LabelsJSON), &lbls)
			}
			sHash := telemetry.SeriesHash(s.MetricName, s.ShardID, s.SenderID, lbls)
			seriesID, ok := seriesCache[sHash]
			if !ok {
				err := tx.QueryRowContext(ctx, d.q(`
					SELECT id FROM telemetry_series
					WHERE org_id = ? AND cluster_id = ? AND series_hash = ?`),
					in.OrgID, in.ClusterID, sHash,
				).Scan(&seriesID)
				if errors.Is(err, sql.ErrNoRows) {
					if activeSeries >= maxSeries {
						rejected++
						continue
					}
					seriesID = newTelemetryID("tsr")
					_, ierr := tx.ExecContext(ctx, d.q(`
						INSERT INTO telemetry_series (
							id, org_id, cluster_id, sender_id, shard_id, metric_name, metric_kind, unit,
							labels_json, series_hash, last_seen_at, created_at
						) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
						ON CONFLICT(org_id, cluster_id, series_hash) DO UPDATE SET
							last_seen_at = excluded.last_seen_at`),
						seriesID, in.OrgID, in.ClusterID, s.SenderID, s.ShardID, s.MetricName, s.MetricKind, s.Unit,
						s.LabelsJSON, sHash, now, now,
					)
					if ierr != nil {
						return ierr
					}
					if serr := tx.QueryRowContext(ctx, d.q(`
						SELECT id FROM telemetry_series
						WHERE org_id = ? AND cluster_id = ? AND series_hash = ?`),
						in.OrgID, in.ClusterID, sHash,
					).Scan(&seriesID); serr != nil {
						return serr
					}
					activeSeries++
				} else if err != nil {
					return err
				} else {
					if _, uerr := tx.ExecContext(ctx, d.q(`UPDATE telemetry_series SET last_seen_at = ? WHERE id = ?`), now, seriesID); uerr != nil {
						return uerr
					}
				}
				seriesCache[sHash] = seriesID
			}

			sampleID := newTelemetryID("smp")
			_, err := tx.ExecContext(ctx, d.q(`
				INSERT INTO telemetry_samples (
					id, org_id, cluster_id, series_id, sender_id, shard_id, metric_name, metric_kind, unit,
					labels_json, val, sample_count, sample_sum, min_val, max_val, buckets_json, ts_ms, received_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
				sampleID, in.OrgID, in.ClusterID, seriesID, s.SenderID, s.ShardID, s.MetricName, s.MetricKind, s.Unit,
				s.LabelsJSON, s.Value, int64(s.SampleCount), s.SampleSum, s.MinVal, s.MaxVal, s.BucketsJSON, s.TsMs, now,
			)
			if err != nil {
				return err
			}
			accepted++
		}

		if accepted == 0 && rejected > 0 {
			return fmt.Errorf("%w: active series limit (%d) reached", telemetry.ErrCardinalityCap, maxSeries)
		}

		// Record deduplication batch & sender ingestion state.
		batchRowID := newTelemetryID("tbat")
		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO telemetry_batches (
				id, org_id, cluster_id, sender_id, batch_id, sequence_num, sent_at, received_at, samples_accepted, samples_rejected
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			batchRowID, in.OrgID, in.ClusterID, in.SenderID, in.BatchID, int64(in.Sequence), in.SentAt, now, accepted, rejected,
		)
		if err != nil {
			return err
		}

		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO telemetry_ingestion_state (
				sender_key, org_id, cluster_id, sender_id, sender_role,
				last_sequence, last_batch_id, last_seen_at,
				batches_accepted, duplicate_batches, samples_accepted, samples_rejected, last_error
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, 0, ?, ?, '')
			ON CONFLICT(sender_key) DO UPDATE SET
				sender_role = excluded.sender_role,
				last_sequence = CASE WHEN excluded.last_sequence > telemetry_ingestion_state.last_sequence THEN excluded.last_sequence ELSE telemetry_ingestion_state.last_sequence END,
				last_batch_id = excluded.last_batch_id,
				last_seen_at = excluded.last_seen_at,
				batches_accepted = telemetry_ingestion_state.batches_accepted + 1,
				samples_accepted = telemetry_ingestion_state.samples_accepted + excluded.samples_accepted,
				samples_rejected = telemetry_ingestion_state.samples_rejected + excluded.samples_rejected,
				last_error = ''`),
			senderKey, in.OrgID, in.ClusterID, in.SenderID, in.SenderRole,
			int64(in.Sequence), in.BatchID, now, accepted, rejected,
		)
		if err != nil {
			return err
		}

		if err := tx.Commit(); err != nil {
			return err
		}
		out = repository.TelemetryIngestOutcome{
			Duplicate:       false,
			SamplesAccepted: accepted,
			SamplesRejected: rejected,
			SeriesCount:     activeSeries,
		}
		return nil
	})
	return out, err
}

func (d *DB) ListTelemetrySeries(ctx context.Context, orgID, clusterID, metricName string, limit int) ([]repository.TelemetrySeriesRecord, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	var cond []string
	var args []any
	cond = append(cond, "org_id = ?")
	args = append(args, orgID)
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	if strings.TrimSpace(metricName) != "" {
		cond = append(cond, "metric_name = ?")
		args = append(args, metricName)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, sender_id, shard_id, metric_name, metric_kind, unit, labels_json, series_hash, last_seen_at, created_at
		FROM telemetry_series WHERE `+strings.Join(cond, " AND ")+` ORDER BY metric_name ASC, sender_id ASC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.TelemetrySeriesRecord
	for rows.Next() {
		var r repository.TelemetrySeriesRecord
		if err := rows.Scan(&r.ID, &r.OrgID, &r.ClusterID, &r.SenderID, &r.ShardID, &r.MetricName, &r.MetricKind, &r.Unit, &r.LabelsJSON, &r.SeriesHash, &r.LastSeenAt, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) QueryRawTelemetrySamples(ctx context.Context, f repository.TelemetryQueryFilter) ([]repository.TelemetrySampleRecord, error) {
	limit := f.Limit
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}
	cond := []string{"org_id = ?"}
	args := []any{f.OrgID}
	if strings.TrimSpace(f.ClusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, f.ClusterID)
	}
	if strings.TrimSpace(f.MetricName) != "" {
		cond = append(cond, "metric_name = ?")
		args = append(args, f.MetricName)
	}
	if strings.TrimSpace(f.SenderID) != "" {
		cond = append(cond, "sender_id = ?")
		args = append(args, f.SenderID)
	}
	if strings.TrimSpace(f.ShardID) != "" {
		cond = append(cond, "shard_id = ?")
		args = append(args, f.ShardID)
	}
	if f.StartMs > 0 {
		cond = append(cond, "ts_ms >= ?")
		args = append(args, f.StartMs)
	}
	if f.EndMs > 0 {
		cond = append(cond, "ts_ms <= ?")
		args = append(args, f.EndMs)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, series_id, sender_id, shard_id, metric_name, metric_kind, unit, labels_json,
			val, sample_count, sample_sum, min_val, max_val, buckets_json, ts_ms, received_at
		FROM telemetry_samples WHERE `+strings.Join(cond, " AND ")+` ORDER BY ts_ms ASC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.TelemetrySampleRecord
	for rows.Next() {
		var r repository.TelemetrySampleRecord
		var cnt int64
		if err := rows.Scan(&r.ID, &r.OrgID, &r.ClusterID, &r.SeriesID, &r.SenderID, &r.ShardID, &r.MetricName, &r.MetricKind, &r.Unit, &r.LabelsJSON,
			&r.Value, &cnt, &r.SampleSum, &r.MinVal, &r.MaxVal, &r.BucketsJSON, &r.TsMs, &r.ReceivedAt); err != nil {
			return nil, err
		}
		if cnt > 0 {
			r.SampleCount = uint64(cnt)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) QueryTelemetryAggregates(ctx context.Context, f repository.TelemetryQueryFilter) ([]repository.TelemetryAggregateRecord, error) {
	limit := f.Limit
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	cond := []string{"a.org_id = ?", "a.resolution = ?"}
	args := []any{f.OrgID, f.Resolution}
	if strings.TrimSpace(f.ClusterID) != "" {
		cond = append(cond, "a.cluster_id = ?")
		args = append(args, f.ClusterID)
	}
	if strings.TrimSpace(f.MetricName) != "" {
		cond = append(cond, "a.metric_name = ?")
		args = append(args, f.MetricName)
	}
	if strings.TrimSpace(f.SenderID) != "" {
		cond = append(cond, "s.sender_id = ?")
		args = append(args, f.SenderID)
	}
	if strings.TrimSpace(f.ShardID) != "" {
		cond = append(cond, "s.shard_id = ?")
		args = append(args, f.ShardID)
	}
	if f.StartMs > 0 {
		cond = append(cond, "a.bucket_start_ms >= ?")
		args = append(args, f.StartMs)
	}
	if f.EndMs > 0 {
		cond = append(cond, "a.bucket_start_ms <= ?")
		args = append(args, f.EndMs)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT a.id, a.org_id, a.cluster_id, a.series_id, a.resolution, a.bucket_start_ms,
			a.metric_name, a.metric_kind, a.unit, a.sample_count, a.avg_val, a.min_val, a.max_val,
			a.last_val, a.delta_val, a.rate_per_sec, a.hist_count, a.hist_sum, a.buckets_json, a.updated_at
		FROM telemetry_aggregates a
		JOIN telemetry_series s ON s.id = a.series_id
		WHERE `+strings.Join(cond, " AND ")+` ORDER BY a.bucket_start_ms ASC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.TelemetryAggregateRecord
	for rows.Next() {
		var r repository.TelemetryAggregateRecord
		if err := rows.Scan(&r.ID, &r.OrgID, &r.ClusterID, &r.SeriesID, &r.Resolution, &r.BucketStartMs,
			&r.MetricName, &r.MetricKind, &r.Unit, &r.SampleCount, &r.AvgVal, &r.MinVal, &r.MaxVal,
			&r.LastVal, &r.DeltaVal, &r.RatePerSec, &r.HistCount, &r.HistSum, &r.BucketsJSON, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func resolutionDurationMs(res string) (int64, error) {
	switch res {
	case "1m":
		return 60_000, nil
	case "5m":
		return 300_000, nil
	case "1h":
		return 3_600_000, nil
	case "1d":
		return 86_400_000, nil
	default:
		return 0, fmt.Errorf("%w: unsupported aggregate resolution %q", repository.ErrValidation, res)
	}
}

// ComputeRollupsForWindow aggregates raw samples inside [bucketStartMs, bucketEndMs] per series
// using reset-safe counter deltas/rates, gauge min/max/avg/last, and histogram count/sum/min/max.
func (d *DB) ComputeRollupsForWindow(ctx context.Context, orgID, clusterID, resolution string, bucketStartMs, bucketEndMs int64) (int, error) {
	stepMs, err := resolutionDurationMs(resolution)
	if err != nil {
		return 0, err
	}
	samples, err := d.QueryRawTelemetrySamples(ctx, repository.TelemetryQueryFilter{
		OrgID:     orgID,
		ClusterID: clusterID,
		StartMs:   bucketStartMs,
		EndMs:     bucketEndMs,
		Limit:     5000,
	})
	if err != nil {
		return 0, err
	}
	if len(samples) == 0 {
		return 0, nil
	}

	type bucketKey struct {
		seriesID    string
		bucketStart int64
	}
	grouped := make(map[bucketKey][]repository.TelemetrySampleRecord)
	for _, s := range samples {
		bStart := (s.TsMs / stepMs) * stepMs
		k := bucketKey{seriesID: s.SeriesID, bucketStart: bStart}
		grouped[k] = append(grouped[k], s)
	}

	written := 0
	now := time.Now().UTC()
	err = runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		written = 0

		for k, list := range grouped {
			sort.Slice(list, func(i, j int) bool { return list[i].TsMs < list[j].TsMs })
			first := list[0]
			last := list[len(list)-1]
			var sum, minVal, maxVal, delta float64
			var histCnt int64
			var histSum float64
			minVal = first.Value
			maxVal = first.Value

			for idx, item := range list {
				sum += item.Value
				if item.Value < minVal {
					minVal = item.Value
				}
				if item.Value > maxVal {
					maxVal = item.Value
				}
				if first.MetricKind == string(telemetry.KindCounter) && idx > 0 {
					prev := list[idx-1].Value
					if item.Value >= prev {
						delta += item.Value - prev
					} else {
						// Counter reset across node restart: treat new sample value as post-reset increment.
						delta += item.Value
					}
				}
				if first.MetricKind == string(telemetry.KindHistogram) {
					if int64(item.SampleCount) > histCnt {
						histCnt = int64(item.SampleCount)
					}
					if item.SampleSum > histSum {
						histSum = item.SampleSum
					}
					if item.MinVal > 0 && item.MinVal < minVal {
						minVal = item.MinVal
					}
					if item.MaxVal > maxVal {
						maxVal = item.MaxVal
					}
				}
			}

			avg := sum / float64(len(list))
			rate := delta / (float64(stepMs) / 1000.0)
			if len(list) == 1 && first.MetricKind == string(telemetry.KindCounter) {
				rate = 0
			}

			aggID := newTelemetryID("tagg")
			_, err := tx.ExecContext(ctx, d.q(`
				INSERT INTO telemetry_aggregates (
					id, org_id, cluster_id, series_id, resolution, bucket_start_ms,
					metric_name, metric_kind, unit, sample_count,
					avg_val, min_val, max_val, last_val, delta_val, rate_per_sec,
					hist_count, hist_sum, buckets_json, updated_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(org_id, cluster_id, series_id, resolution, bucket_start_ms) DO UPDATE SET
					sample_count = excluded.sample_count,
					avg_val = excluded.avg_val,
					min_val = excluded.min_val,
					max_val = excluded.max_val,
					last_val = excluded.last_val,
					delta_val = excluded.delta_val,
					rate_per_sec = excluded.rate_per_sec,
					hist_count = excluded.hist_count,
					hist_sum = excluded.hist_sum,
					updated_at = excluded.updated_at`),
				aggID, orgID, first.ClusterID, k.seriesID, resolution, k.bucketStart,
				first.MetricName, first.MetricKind, first.Unit, int64(len(list)),
				avg, minVal, maxVal, last.Value, delta, rate,
				histCnt, histSum, last.BucketsJSON, now,
			)
			if err != nil {
				return err
			}
			written++
		}
		return tx.Commit()
	})
	return written, err
}

func (d *DB) ListIngestionStates(ctx context.Context, orgID, clusterID string) ([]repository.TelemetryIngestionState, error) {
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT sender_key, org_id, cluster_id, sender_id, sender_role, last_sequence, last_batch_id, last_seen_at,
			batches_accepted, duplicate_batches, samples_accepted, samples_rejected, last_error
		FROM telemetry_ingestion_state WHERE `+strings.Join(cond, " AND ")+` ORDER BY last_seen_at DESC`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.TelemetryIngestionState
	for rows.Next() {
		var r repository.TelemetryIngestionState
		var seq int64
		if err := rows.Scan(&r.SenderKey, &r.OrgID, &r.ClusterID, &r.SenderID, &r.SenderRole, &seq, &r.LastBatchID, &r.LastSeenAt,
			&r.BatchesAccepted, &r.DuplicateBatches, &r.SamplesAccepted, &r.SamplesRejected, &r.LastError); err != nil {
			return nil, err
		}
		if seq >= 0 {
			r.LastSequence = uint64(seq)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) GetRetentionPolicy(ctx context.Context, orgID string) (repository.TelemetryRetentionPolicy, error) {
	var p repository.TelemetryRetentionPolicy
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, raw_retention_hours, agg_1m_retention_days, agg_1h_retention_days, alert_history_retention_days, updated_by, updated_at
		FROM telemetry_retention_policies WHERE org_id = ?`), orgID,
	).Scan(&p.ID, &p.OrgID, &p.RawRetentionHours, &p.Agg1mRetentionDays, &p.Agg1hRetentionDays, &p.AlertHistoryRetentionDays, &p.UpdatedBy, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.TelemetryRetentionPolicy{
			OrgID:                     orgID,
			RawRetentionHours:         24,
			Agg1mRetentionDays:        7,
			Agg1hRetentionDays:        30,
			AlertHistoryRetentionDays: 90,
		}, nil
	}
	return p, err
}

func (d *DB) UpsertRetentionPolicy(ctx context.Context, p repository.TelemetryRetentionPolicy) (repository.TelemetryRetentionPolicy, error) {
	if strings.TrimSpace(p.OrgID) == "" {
		return repository.TelemetryRetentionPolicy{}, fmt.Errorf("%w: org_id is required", repository.ErrValidation)
	}
	if p.RawRetentionHours < 1 || p.RawRetentionHours > 720 || p.Agg1mRetentionDays < 1 || p.Agg1mRetentionDays > 365 ||
		p.Agg1hRetentionDays < 1 || p.Agg1hRetentionDays > 1095 || p.AlertHistoryRetentionDays < 1 || p.AlertHistoryRetentionDays > 1095 {
		return repository.TelemetryRetentionPolicy{}, fmt.Errorf("%w: retention policy duration out of supported range", repository.ErrValidation)
	}
	if strings.TrimSpace(p.ID) == "" {
		p.ID = newTelemetryID("tret")
	}
	now := time.Now().UTC()
	p.UpdatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO telemetry_retention_policies (
			id, org_id, raw_retention_hours, agg_1m_retention_days, agg_1h_retention_days, alert_history_retention_days, updated_by, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id) DO UPDATE SET
			raw_retention_hours = excluded.raw_retention_hours,
			agg_1m_retention_days = excluded.agg_1m_retention_days,
			agg_1h_retention_days = excluded.agg_1h_retention_days,
			alert_history_retention_days = excluded.alert_history_retention_days,
			updated_by = excluded.updated_by,
			updated_at = excluded.updated_at`),
		p.ID, p.OrgID, p.RawRetentionHours, p.Agg1mRetentionDays, p.Agg1hRetentionDays, p.AlertHistoryRetentionDays, p.UpdatedBy, now,
	)
	if err != nil {
		return repository.TelemetryRetentionPolicy{}, err
	}
	return d.GetRetentionPolicy(ctx, p.OrgID)
}

func (d *DB) ListTelemetryOrgIDs(ctx context.Context) ([]string, error) {
	rows, err := d.SQL.QueryContext(ctx, `SELECT id FROM organizations WHERE status = 'active'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (d *DB) RunTelemetryRetentionCleanup(ctx context.Context, orgID string, now time.Time, batchLimit int) (repository.RetentionCleanupStats, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if batchLimit <= 0 || batchLimit > 5000 {
		batchLimit = 1000
	}
	pol, err := d.GetRetentionPolicy(ctx, orgID)
	if err != nil {
		return repository.RetentionCleanupStats{}, err
	}

	rawCutoffMs := now.Add(-time.Duration(pol.RawRetentionHours) * time.Hour).UnixMilli()
	agg1mCutoffMs := now.Add(-time.Duration(pol.Agg1mRetentionDays) * 24 * time.Hour).UnixMilli()
	agg1hCutoffMs := now.Add(-time.Duration(pol.Agg1hRetentionDays) * 24 * time.Hour).UnixMilli()
	histCutoff := now.Add(-time.Duration(pol.AlertHistoryRetentionDays) * 24 * time.Hour)
	batchCutoff := now.Add(-time.Duration(pol.RawRetentionHours) * time.Hour)

	var stats repository.RetentionCleanupStats
	res, err := d.SQL.ExecContext(ctx, d.q(`
		DELETE FROM telemetry_samples WHERE id IN (
			SELECT id FROM telemetry_samples WHERE org_id = ? AND ts_ms < ? LIMIT ?
		)`), orgID, rawCutoffMs, batchLimit)
	if err != nil {
		return stats, err
	}
	stats.RawSamplesDeleted, _ = res.RowsAffected()

	resAgg1m, err := d.SQL.ExecContext(ctx, d.q(`
		DELETE FROM telemetry_aggregates WHERE id IN (
			SELECT id FROM telemetry_aggregates WHERE org_id = ? AND resolution IN ('1m', '5m') AND bucket_start_ms < ? LIMIT ?
		)`), orgID, agg1mCutoffMs, batchLimit)
	if err != nil {
		return stats, err
	}
	n1, _ := resAgg1m.RowsAffected()

	resAgg1h, err := d.SQL.ExecContext(ctx, d.q(`
		DELETE FROM telemetry_aggregates WHERE id IN (
			SELECT id FROM telemetry_aggregates WHERE org_id = ? AND resolution IN ('1h', '1d') AND bucket_start_ms < ? LIMIT ?
		)`), orgID, agg1hCutoffMs, batchLimit)
	if err != nil {
		return stats, err
	}
	n2, _ := resAgg1h.RowsAffected()
	stats.AggregatesDeleted = n1 + n2

	resBat, err := d.SQL.ExecContext(ctx, d.q(`
		DELETE FROM telemetry_batches WHERE id IN (
			SELECT id FROM telemetry_batches WHERE org_id = ? AND received_at < ? LIMIT ?
		)`), orgID, batchCutoff, batchLimit)
	if err != nil {
		return stats, err
	}
	stats.BatchesDeleted, _ = resBat.RowsAffected()

	resHist, err := d.SQL.ExecContext(ctx, d.q(`
		DELETE FROM alert_history WHERE id IN (
			SELECT id FROM alert_history WHERE org_id = ? AND created_at < ? LIMIT ?
		)`), orgID, histCutoff, batchLimit)
	if err != nil {
		return stats, err
	}
	stats.AlertHistoryDeleted, _ = resHist.RowsAffected()

	return stats, nil
}

func (d *DB) CreateAlertRule(ctx context.Context, r repository.AlertRule) (repository.AlertRule, error) {
	if strings.TrimSpace(r.ID) == "" {
		r.ID = newTelemetryID("arule")
	}
	now := time.Now().UTC()
	r.CreatedAt = now
	r.UpdatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO alert_rules (
			id, org_id, cluster_id, name, description, metric_name, operator, threshold,
			eval_interval_sec, for_duration_sec, severity, shard_id, node_id, cooldown_sec,
			enabled, webhook_id, created_by, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		r.ID, r.OrgID, r.ClusterID, r.Name, r.Description, r.MetricName, r.Operator, r.Threshold,
		r.EvalIntervalSec, r.ForDurationSec, r.Severity, r.ShardID, r.NodeID, r.CooldownSec,
		r.Enabled, nullString(r.WebhookID), r.CreatedBy, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.AlertRule{}, fmt.Errorf("%w: alert rule %q already exists on cluster", repository.ErrConflict, r.Name)
		}
		return repository.AlertRule{}, err
	}
	return d.GetAlertRule(ctx, r.OrgID, r.ID)
}

func (d *DB) UpdateAlertRule(ctx context.Context, r repository.AlertRule) (repository.AlertRule, error) {
	now := time.Now().UTC()
	res, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE alert_rules SET
			name = ?, description = ?, metric_name = ?, operator = ?, threshold = ?,
			eval_interval_sec = ?, for_duration_sec = ?, severity = ?, shard_id = ?, node_id = ?,
			cooldown_sec = ?, enabled = ?, webhook_id = ?, updated_at = ?
		WHERE id = ? AND org_id = ?`),
		r.Name, r.Description, r.MetricName, r.Operator, r.Threshold,
		r.EvalIntervalSec, r.ForDurationSec, r.Severity, r.ShardID, r.NodeID,
		r.CooldownSec, r.Enabled, nullString(r.WebhookID), now, r.ID, r.OrgID,
	)
	if err != nil {
		return repository.AlertRule{}, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.AlertRule{}, repository.ErrNotFound
	}
	return d.GetAlertRule(ctx, r.OrgID, r.ID)
}

func scanAlertRule(scanner interface{ Scan(...any) error }) (repository.AlertRule, error) {
	var r repository.AlertRule
	var whID sql.NullString
	err := scanner.Scan(
		&r.ID, &r.OrgID, &r.ClusterID, &r.Name, &r.Description, &r.MetricName, &r.Operator, &r.Threshold,
		&r.EvalIntervalSec, &r.ForDurationSec, &r.Severity, &r.ShardID, &r.NodeID, &r.CooldownSec,
		&r.Enabled, &whID, &r.CreatedBy, &r.CreatedAt, &r.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.AlertRule{}, repository.ErrNotFound
		}
		return repository.AlertRule{}, err
	}
	r.WebhookID = whID.String
	return r, nil
}

const alertRuleCols = `id, org_id, cluster_id, name, description, metric_name, operator, threshold,
	eval_interval_sec, for_duration_sec, severity, shard_id, node_id, cooldown_sec,
	enabled, webhook_id, created_by, created_at, updated_at`

func (d *DB) GetAlertRule(ctx context.Context, orgID, ruleID string) (repository.AlertRule, error) {
	return scanAlertRule(d.SQL.QueryRowContext(ctx, d.q(`SELECT `+alertRuleCols+` FROM alert_rules WHERE id = ? AND org_id = ?`), ruleID, orgID))
}

func (d *DB) ListAlertRules(ctx context.Context, orgID, clusterID string, onlyEnabled bool) ([]repository.AlertRule, error) {
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	if onlyEnabled {
		cond = append(cond, "enabled = ?")
		args = append(args, true)
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`SELECT `+alertRuleCols+` FROM alert_rules WHERE `+strings.Join(cond, " AND ")+` ORDER BY created_at DESC`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.AlertRule
	for rows.Next() {
		r, err := scanAlertRule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) ListAllEnabledAlertRules(ctx context.Context) ([]repository.AlertRule, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`SELECT `+alertRuleCols+` FROM alert_rules WHERE enabled = ? ORDER BY org_id, created_at`), true)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.AlertRule
	for rows.Next() {
		r, err := scanAlertRule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

const alertCols = `id, org_id, cluster_id, rule_id, rule_name, resource_key, state, severity,
	metric_name, observed_val, threshold, summary, first_seen_at, pending_since, fired_at,
	resolved_at, silenced_until, silence_reason, last_evaluated_at, last_notified_at,
	notify_status, notify_attempts, last_notify_error`

func scanAlertRecord(scanner interface{ Scan(...any) error }) (repository.AlertRecord, error) {
	var a repository.AlertRecord
	var pend, fired, resolved, silenced, notified sql.NullTime
	err := scanner.Scan(
		&a.ID, &a.OrgID, &a.ClusterID, &a.RuleID, &a.RuleName, &a.ResourceKey, &a.State, &a.Severity,
		&a.MetricName, &a.ObservedVal, &a.Threshold, &a.Summary, &a.FirstSeenAt, &pend, &fired,
		&resolved, &silenced, &a.SilenceReason, &a.LastEvaluatedAt, &notified,
		&a.NotifyStatus, &a.NotifyAttempts, &a.LastNotifyError,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.AlertRecord{}, repository.ErrNotFound
		}
		return repository.AlertRecord{}, err
	}
	if pend.Valid {
		t := pend.Time.UTC()
		a.PendingSince = &t
	}
	if fired.Valid {
		t := fired.Time.UTC()
		a.FiredAt = &t
	}
	if resolved.Valid {
		t := resolved.Time.UTC()
		a.ResolvedAt = &t
	}
	if silenced.Valid {
		t := silenced.Time.UTC()
		a.SilencedUntil = &t
	}
	if notified.Valid {
		t := notified.Time.UTC()
		a.LastNotifiedAt = &t
	}
	return a, nil
}

func (d *DB) GetAlert(ctx context.Context, orgID, alertID string) (repository.AlertRecord, error) {
	return scanAlertRecord(d.SQL.QueryRowContext(ctx, d.q(`SELECT `+alertCols+` FROM alerts WHERE id = ? AND org_id = ?`), alertID, orgID))
}

func (d *DB) GetAlertByRuleResource(ctx context.Context, orgID, ruleID, resourceKey string) (repository.AlertRecord, error) {
	return scanAlertRecord(d.SQL.QueryRowContext(ctx, d.q(`SELECT `+alertCols+` FROM alerts WHERE org_id = ? AND rule_id = ? AND resource_key = ?`), orgID, ruleID, resourceKey))
}

func (d *DB) ListAlerts(ctx context.Context, orgID, clusterID, state string, limit int) ([]repository.AlertRecord, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	if strings.TrimSpace(state) != "" {
		cond = append(cond, "state = ?")
		args = append(args, state)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`SELECT `+alertCols+` FROM alerts WHERE `+strings.Join(cond, " AND ")+` ORDER BY last_evaluated_at DESC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.AlertRecord
	for rows.Next() {
		a, err := scanAlertRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (d *DB) SaveAlertWithTransition(ctx context.Context, alert repository.AlertRecord, transition *repository.AlertTransitionRecord) (repository.AlertRecord, error) {
	if strings.TrimSpace(alert.ID) == "" {
		alert.ID = newTelemetryID("alrt")
	}
	if alert.FirstSeenAt.IsZero() {
		alert.FirstSeenAt = time.Now().UTC()
	}
	if alert.LastEvaluatedAt.IsZero() {
		alert.LastEvaluatedAt = time.Now().UTC()
	}
	err := runTxRetry(ctx, func() error {
		tx, err := d.beginTx(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		_, err = tx.ExecContext(ctx, d.q(`
			INSERT INTO alerts (
				id, org_id, cluster_id, rule_id, rule_name, resource_key, state, severity,
				metric_name, observed_val, threshold, summary, first_seen_at, pending_since,
				fired_at, resolved_at, silenced_until, silence_reason, last_evaluated_at,
				last_notified_at, notify_status, notify_attempts, last_notify_error
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(org_id, rule_id, resource_key) DO UPDATE SET
				rule_name = excluded.rule_name,
				state = excluded.state,
				severity = excluded.severity,
				observed_val = excluded.observed_val,
				threshold = excluded.threshold,
				summary = excluded.summary,
				pending_since = excluded.pending_since,
				fired_at = excluded.fired_at,
				resolved_at = excluded.resolved_at,
				silenced_until = excluded.silenced_until,
				silence_reason = excluded.silence_reason,
				last_evaluated_at = excluded.last_evaluated_at,
				last_notified_at = excluded.last_notified_at,
				notify_status = excluded.notify_status,
				notify_attempts = excluded.notify_attempts,
				last_notify_error = excluded.last_notify_error`),
			alert.ID, alert.OrgID, alert.ClusterID, alert.RuleID, alert.RuleName, alert.ResourceKey, alert.State, alert.Severity,
			alert.MetricName, alert.ObservedVal, alert.Threshold, alert.Summary, alert.FirstSeenAt, nullTime(alert.PendingSince),
			nullTime(alert.FiredAt), nullTime(alert.ResolvedAt), nullTime(alert.SilencedUntil), alert.SilenceReason, alert.LastEvaluatedAt,
			nullTime(alert.LastNotifiedAt), alert.NotifyStatus, alert.NotifyAttempts, alert.LastNotifyError,
		)
		if err != nil {
			return err
		}
		if transition != nil {
			if strings.TrimSpace(transition.ID) == "" {
				transition.ID = newTelemetryID("ahis")
			}
			if transition.CreatedAt.IsZero() {
				transition.CreatedAt = time.Now().UTC()
			}
			_, err = tx.ExecContext(ctx, d.q(`
				INSERT INTO alert_history (
					id, alert_id, org_id, cluster_id, rule_id, from_state, to_state,
					observed_val, threshold, message, actor_id, created_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
				transition.ID, alert.ID, alert.OrgID, alert.ClusterID, alert.RuleID, transition.FromState, transition.ToState,
				transition.ObservedVal, transition.Threshold, transition.Message, transition.ActorID, transition.CreatedAt,
			)
			if err != nil {
				return err
			}
		}
		return tx.Commit()
	})
	if err != nil {
		return repository.AlertRecord{}, err
	}
	return d.GetAlertByRuleResource(ctx, alert.OrgID, alert.RuleID, alert.ResourceKey)
}

func (d *DB) ListAlertHistory(ctx context.Context, orgID, clusterID, alertID string, limit int) ([]repository.AlertTransitionRecord, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	cond := []string{"org_id = ?"}
	args := []any{orgID}
	if strings.TrimSpace(clusterID) != "" {
		cond = append(cond, "cluster_id = ?")
		args = append(args, clusterID)
	}
	if strings.TrimSpace(alertID) != "" {
		cond = append(cond, "alert_id = ?")
		args = append(args, alertID)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, alert_id, org_id, cluster_id, rule_id, from_state, to_state, observed_val, threshold, message, actor_id, created_at
		FROM alert_history WHERE `+strings.Join(cond, " AND ")+` ORDER BY created_at DESC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.AlertTransitionRecord
	for rows.Next() {
		var r repository.AlertTransitionRecord
		if err := rows.Scan(&r.ID, &r.AlertID, &r.OrgID, &r.ClusterID, &r.RuleID, &r.FromState, &r.ToState, &r.ObservedVal, &r.Threshold, &r.Message, &r.ActorID, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) CreateNotificationWebhook(ctx context.Context, w repository.NotificationWebhook) (repository.NotificationWebhook, error) {
	if strings.TrimSpace(w.ID) == "" {
		w.ID = newTelemetryID("whk")
	}
	now := time.Now().UTC()
	w.CreatedAt = now
	w.UpdatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO notification_webhooks (
			id, org_id, name, target_url, secret_ciphertext, secret_hint, enabled, created_by, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		w.ID, w.OrgID, w.Name, w.TargetURL, w.SecretCiphertext, w.SecretHint, w.Enabled, w.CreatedBy, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.NotificationWebhook{}, fmt.Errorf("%w: webhook %q already exists", repository.ErrConflict, w.Name)
		}
		return repository.NotificationWebhook{}, err
	}
	return d.GetNotificationWebhook(ctx, w.OrgID, w.ID)
}

func scanWebhook(scanner interface{ Scan(...any) error }) (repository.NotificationWebhook, error) {
	var w repository.NotificationWebhook
	var delAt sql.NullTime
	err := scanner.Scan(
		&w.ID, &w.OrgID, &w.Name, &w.TargetURL, &w.SecretCiphertext, &w.SecretHint, &w.Enabled,
		&delAt, &w.LastStatus, &w.LastError, &w.CreatedBy, &w.CreatedAt, &w.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return repository.NotificationWebhook{}, repository.ErrNotFound
		}
		return repository.NotificationWebhook{}, err
	}
	if delAt.Valid {
		t := delAt.Time.UTC()
		w.LastDeliveryAt = &t
	}
	return w, nil
}

const webhookCols = `id, org_id, name, target_url, secret_ciphertext, secret_hint, enabled, last_delivery_at, last_status, last_error, created_by, created_at, updated_at`

func (d *DB) GetNotificationWebhook(ctx context.Context, orgID, webhookID string) (repository.NotificationWebhook, error) {
	return scanWebhook(d.SQL.QueryRowContext(ctx, d.q(`SELECT `+webhookCols+` FROM notification_webhooks WHERE id = ? AND org_id = ?`), webhookID, orgID))
}

func (d *DB) ListNotificationWebhooks(ctx context.Context, orgID string) ([]repository.NotificationWebhook, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`SELECT `+webhookCols+` FROM notification_webhooks WHERE org_id = ? ORDER BY created_at DESC`), orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.NotificationWebhook
	for rows.Next() {
		w, err := scanWebhook(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (d *DB) UpdateNotificationWebhookDelivery(ctx context.Context, orgID, webhookID, status, lastErr string, deliveredAt time.Time) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE notification_webhooks SET last_delivery_at = ?, last_status = ?, last_error = ?, updated_at = ?
		WHERE id = ? AND org_id = ?`),
		deliveredAt, status, lastErr, time.Now().UTC(), webhookID, orgID,
	)
	return err
}

func (d *DB) DeleteNotificationWebhook(ctx context.Context, orgID, webhookID string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM notification_webhooks WHERE id = ? AND org_id = ?`), webhookID, orgID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func nullString(s string) sql.NullString {
	if strings.TrimSpace(s) == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}

func nullTime(t *time.Time) sql.NullTime {
	if t == nil {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: t.UTC(), Valid: true}
}
