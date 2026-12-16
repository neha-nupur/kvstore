// Package telemetry implements the Control Plane's authenticated telemetry ingestion,
// cardinality enforcement, reset-safe rollups, bounded downsampling query engine,
// retention cleanup, persistent alert lifecycle evaluation, and SSRF-safe webhooks.
package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/dpauth"
	"kvstore/internal/telemetry"
)

const (
	MaxQueryRange       = 30 * 24 * time.Hour
	MaxQueryPoints      = 500
	MaxQuerySeries      = 25
	MaxSeriesPerCluster = 2000
	DefaultQueryTimeout = 5 * time.Second
)

type Options struct {
	MaxSeriesPerCluster int
	EvalInterval        time.Duration
	RollupInterval      time.Duration
	RetentionInterval   time.Duration
	WebhookPolicy       dataplane.NetworkPolicy
	WebhookTimeout      time.Duration
	Logger              *slog.Logger
}

type Service struct {
	repo      repository.TelemetryRepository
	clusters  repository.ClusterRepository
	audit     repository.SecurityRepository
	secretBox *security.SecretBox
	opts      Options
	whClient  *http.Client
	logger    *slog.Logger

	bgMu     sync.Mutex
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
}

func NewService(
	repo repository.TelemetryRepository,
	clusters repository.ClusterRepository,
	audit repository.SecurityRepository,
	secretBox *security.SecretBox,
	opts Options,
) *Service {
	if opts.MaxSeriesPerCluster <= 0 {
		opts.MaxSeriesPerCluster = MaxSeriesPerCluster
	}
	if opts.EvalInterval <= 0 {
		opts.EvalInterval = 15 * time.Second
	}
	if opts.RollupInterval <= 0 {
		opts.RollupInterval = 60 * time.Second
	}
	if opts.RetentionInterval <= 0 {
		opts.RetentionInterval = 10 * time.Minute
	}
	if opts.WebhookTimeout <= 0 {
		opts.WebhookTimeout = 3 * time.Second
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	whHTTP := &http.Client{
		Timeout: opts.WebhookTimeout,
		Transport: &http.Transport{
			Proxy:       nil, // Never inherit env proxies that could bypass SSRF policy.
			DialContext: dataplane.SafeDialContext(opts.WebhookPolicy, 2*time.Second),
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	return &Service{
		repo:      repo,
		clusters:  clusters,
		audit:     audit,
		secretBox: secretBox,
		opts:      opts,
		whClient:  whHTTP,
		logger:    logger,
	}
}

func (s *Service) Start(parent context.Context) {
	s.bgMu.Lock()
	if s.bgCancel != nil {
		s.bgMu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	s.bgCancel = cancel
	s.bgWG.Add(1)
	s.bgMu.Unlock()

	go func() {
		defer s.bgWG.Done()
		evalTick := time.NewTicker(s.opts.EvalInterval)
		rollupTick := time.NewTicker(s.opts.RollupInterval)
		retTick := time.NewTicker(s.opts.RetentionInterval)
		defer evalTick.Stop()
		defer rollupTick.Stop()
		defer retTick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-evalTick.C:
				eCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				_, _ = s.EvaluateAlerts(eCtx, time.Now().UTC())
				cancel()
			case <-rollupTick.C:
				rCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
				s.runPeriodicRollups(rCtx, time.Now().UTC())
				cancel()
			case <-retTick.C:
				cCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				_, _ = s.RunRetentionCleanupAll(cCtx, time.Now().UTC(), 500)
				cancel()
			}
		}
	}()
}

func (s *Service) Stop() {
	s.bgMu.Lock()
	cancel := s.bgCancel
	s.bgCancel = nil
	s.bgMu.Unlock()
	if cancel != nil {
		cancel()
		s.bgWG.Wait()
	}
}

// Ingest verifies sender credentials against registered cluster/node metadata, validates
// schema, labels, skew, and bounds, and persists samples + immediate 1m rollups transactionally.
func (s *Service) Ingest(ctx context.Context, claims dpauth.Claims, env telemetry.Envelope) (repository.TelemetryIngestOutcome, error) {
	now := time.Now().UTC()
	if err := telemetry.ValidateEnvelope(&env, now); err != nil {
		return repository.TelemetryIngestOutcome{}, err
	}
	if claims.OrgID != "" && claims.OrgID != env.OrgID {
		return repository.TelemetryIngestOutcome{}, fmt.Errorf("%w: credential org mismatch", telemetry.ErrUnauthorizedSender)
	}
	if claims.ClusterID != "" && claims.ClusterID != env.ClusterID {
		return repository.TelemetryIngestOutcome{}, fmt.Errorf("%w: credential cluster mismatch", telemetry.ErrUnauthorizedSender)
	}

	cls, err := s.clusters.GetCluster(ctx, env.OrgID, env.ClusterID)
	if err != nil {
		return repository.TelemetryIngestOutcome{}, err
	}
	nodesPage, err := s.clusters.ListClusterNodes(ctx, env.OrgID, env.ClusterID, repository.ListOptions{Limit: 250})
	if err != nil {
		return repository.TelemetryIngestOutcome{}, err
	}
	if !isRegisteredSender(cls, nodesPage.Items, env) {
		return repository.TelemetryIngestOutcome{}, fmt.Errorf("%w: sender %q is not registered on cluster %s", telemetry.ErrUnauthorizedSender, env.SenderID, env.ClusterID)
	}

	samples := make([]repository.TelemetrySampleRecord, 0, len(env.Samples))
	var minTs, maxTs int64
	defaultTsMs := time.Unix(0, env.CollectedAtUnixNs).UnixMilli()
	for _, sm := range env.Samples {
		tsMs := sm.TsMs
		if tsMs <= 0 {
			tsMs = defaultTsMs
		}
		if minTs == 0 || tsMs < minTs {
			minTs = tsMs
		}
		if tsMs > maxTs {
			maxTs = tsMs
		}
		lblJSON, _ := json.Marshal(sm.Labels)
		if len(lblJSON) == 0 {
			lblJSON = []byte("{}")
		}
		bktJSON, _ := json.Marshal(sm.Buckets)
		if len(bktJSON) == 0 {
			bktJSON = []byte("[]")
		}
		shardLbl := env.ShardID
		if sl := sm.Labels["shard"]; sl != "" {
			shardLbl = sl
		}
		samples = append(samples, repository.TelemetrySampleRecord{
			SenderID:    env.SenderID,
			ShardID:     shardLbl,
			MetricName:  sm.Name,
			MetricKind:  string(sm.Kind),
			Unit:        sm.Unit,
			LabelsJSON:  string(lblJSON),
			Value:       sm.Value,
			SampleCount: sm.Count,
			SampleSum:   sm.Sum,
			MinVal:      sm.Min,
			MaxVal:      sm.Max,
			BucketsJSON: string(bktJSON),
			TsMs:        tsMs,
		})
	}

	out, err := s.repo.IngestTelemetryBatch(ctx, repository.TelemetryIngestInput{
		OrgID:      env.OrgID,
		ClusterID:  env.ClusterID,
		SenderID:   env.SenderID,
		SenderRole: env.SenderRole,
		ShardID:    env.ShardID,
		BatchID:    env.BatchID,
		Sequence:   env.Sequence,
		SentAt:     time.Unix(0, env.SentAtUnixNs).UTC(),
		ReceivedAt: now,
		MaxSeries:  s.opts.MaxSeriesPerCluster,
		Samples:    samples,
	})
	if err != nil {
		return out, err
	}
	if !out.Duplicate && minTs > 0 {
		bStart := (minTs / 60_000) * 60_000
		bEnd := ((maxTs / 60_000) * 60_000) + 59_999
		_, _ = s.repo.ComputeRollupsForWindow(ctx, env.OrgID, env.ClusterID, "1m", bStart, bEnd)
	}
	return out, nil
}

func isRegisteredSender(cls repository.Cluster, nodes []repository.ClusterNode, env telemetry.Envelope) bool {
	if env.SenderRole == "kvgateway" {
		if strings.TrimSpace(cls.GatewayURL) != "" {
			return true
		}
		for _, n := range nodes {
			if n.Status != "removed" && strings.EqualFold(n.Role, "gateway") {
				return true
			}
		}
		return false
	}
	for _, n := range nodes {
		if n.Status == "removed" {
			continue
		}
		if n.ID == env.SenderID || n.Name == env.SenderID || (env.NodeID > 0 && uint64(n.RaftNodeID) == env.NodeID) || fmt.Sprintf("node-%d", n.RaftNodeID) == env.SenderID {
			return true
		}
	}
	return false
}

// QueryOptions specifies bounded tenant-scoped historical telemetry queries.
type QueryOptions struct {
	ClusterID       string
	MetricName      string
	SenderID        string
	ShardID         string
	Resolution      string // auto | raw | 1m | 5m | 1h | 1d
	StartMs         int64
	EndMs           int64
	MaxPoints       int
	ComparePrevious bool
}

type MissingInterval struct {
	StartMs int64 `json:"start_ms"`
	EndMs   int64 `json:"end_ms"`
	GapMs   int64 `json:"gap_ms"`
}

type QueryPoint struct {
	TsMs       int64   `json:"ts_ms"`
	Value      float64 `json:"value"`
	Avg        float64 `json:"avg,omitempty"`
	Min        float64 `json:"min,omitempty"`
	Max        float64 `json:"max,omitempty"`
	Delta      float64 `json:"delta,omitempty"`
	RatePerSec float64 `json:"rate_per_sec,omitempty"`
	Count      int64   `json:"count,omitempty"`
}

type QuerySeries struct {
	SeriesID   string       `json:"series_id"`
	ClusterID  string       `json:"cluster_id"`
	SenderID   string       `json:"sender_id"`
	ShardID    string       `json:"shard_id,omitempty"`
	MetricName string       `json:"metric_name"`
	MetricKind string       `json:"metric_kind"`
	Unit       string       `json:"unit"`
	Points     []QueryPoint `json:"points"`
}

type WindowComparison struct {
	PreviousMean float64 `json:"previous_mean"`
	CurrentMean  float64 `json:"current_mean"`
	DeltaPct     float64 `json:"delta_pct"`
}

type QueryResponse struct {
	OrgID               string            `json:"org_id"`
	ClusterID           string            `json:"cluster_id,omitempty"`
	MetricName          string            `json:"metric_name"`
	RequestedResolution string            `json:"requested_resolution"`
	ActualResolution    string            `json:"actual_resolution"`
	Downsampled         bool              `json:"downsampled"`
	StartMs             int64             `json:"start_ms"`
	EndMs               int64             `json:"end_ms"`
	TotalPoints         int               `json:"total_points"`
	TruncatedSeries     bool              `json:"truncated_series,omitempty"`
	Partial             bool              `json:"partial,omitempty"`
	Status              string            `json:"status"`
	MissingIntervals    []MissingInterval `json:"missing_intervals,omitempty"`
	Comparison          *WindowComparison `json:"comparison,omitempty"`
	Series              []QuerySeries     `json:"series"`
}

func chooseEffectiveResolution(req string, span time.Duration) (string, bool) {
	req = strings.ToLower(strings.TrimSpace(req))
	if req == "" || req == "auto" {
		switch {
		case span <= 2*time.Hour:
			return "raw", false
		case span <= 24*time.Hour:
			return "1m", true
		case span <= 7*24*time.Hour:
			return "5m", true
		default:
			return "1h", true
		}
	}
	if req == "raw" && span > 6*time.Hour {
		return "1m", true
	}
	return req, false
}

// Query executes bounded historical queries with automatic downsampling and honest gap reporting.
func (s *Service) Query(ctx context.Context, orgID string, opts QueryOptions) (QueryResponse, error) {
	if strings.TrimSpace(opts.MetricName) == "" {
		return QueryResponse{}, fmt.Errorf("%w: metric_name is required", repository.ErrValidation)
	}
	if opts.ClusterID != "" {
		if _, err := s.clusters.GetCluster(ctx, orgID, opts.ClusterID); err != nil {
			return QueryResponse{}, err
		}
	}
	now := time.Now().UTC()
	endMs := opts.EndMs
	if endMs <= 0 {
		endMs = now.UnixMilli()
	}
	startMs := opts.StartMs
	if startMs <= 0 {
		startMs = endMs - int64(time.Hour/time.Millisecond)
	}
	if startMs >= endMs {
		return QueryResponse{}, fmt.Errorf("%w: start_ms must be before end_ms", repository.ErrValidation)
	}
	span := time.Duration(endMs-startMs) * time.Millisecond
	if span > MaxQueryRange {
		return QueryResponse{}, fmt.Errorf("%w: time range exceeds maximum 30 days", repository.ErrValidation)
	}
	maxPts := opts.MaxPoints
	if maxPts <= 0 || maxPts > MaxQueryPoints {
		maxPts = MaxQueryPoints
	}

	reqRes := opts.Resolution
	if reqRes == "" {
		reqRes = "auto"
	}
	actualRes, autoDown := chooseEffectiveResolution(reqRes, span)
	if actualRes != "raw" && actualRes != "1m" && actualRes != "5m" && actualRes != "1h" && actualRes != "1d" {
		return QueryResponse{}, fmt.Errorf("%w: invalid resolution %q", repository.ErrValidation, opts.Resolution)
	}

	// Ensure up-to-date rollup exists for non-raw resolution windows on demand (bounded).
	if actualRes != "raw" && opts.ClusterID != "" {
		_, _ = s.repo.ComputeRollupsForWindow(ctx, orgID, opts.ClusterID, actualRes, startMs, endMs)
	}

	seriesRecords, err := s.repo.ListTelemetrySeries(ctx, orgID, opts.ClusterID, opts.MetricName, MaxQuerySeries+1)
	if err != nil {
		return QueryResponse{}, err
	}
	truncatedSeries := len(seriesRecords) > MaxQuerySeries
	if truncatedSeries {
		seriesRecords = seriesRecords[:MaxQuerySeries]
	}
	metaMap := make(map[string]repository.TelemetrySeriesRecord, len(seriesRecords))
	for _, sr := range seriesRecords {
		metaMap[sr.ID] = sr
	}

	seriesPts := make(map[string][]QueryPoint)
	if actualRes == "raw" {
		rawRows, qerr := s.repo.QueryRawTelemetrySamples(ctx, repository.TelemetryQueryFilter{
			OrgID: orgID, ClusterID: opts.ClusterID, MetricName: opts.MetricName,
			SenderID: opts.SenderID, ShardID: opts.ShardID, StartMs: startMs, EndMs: endMs, Limit: 4000,
		})
		if qerr != nil {
			return QueryResponse{}, qerr
		}
		for _, r := range rawRows {
			if _, ok := metaMap[r.SeriesID]; !ok {
				metaMap[r.SeriesID] = repository.TelemetrySeriesRecord{
					ID: r.SeriesID, OrgID: r.OrgID, ClusterID: r.ClusterID,
					SenderID: r.SenderID, ShardID: r.ShardID, MetricName: r.MetricName, MetricKind: r.MetricKind, Unit: r.Unit,
				}
			}
			seriesPts[r.SeriesID] = append(seriesPts[r.SeriesID], QueryPoint{
				TsMs: r.TsMs, Value: r.Value, Avg: r.Value, Min: r.Value, Max: r.Value, Count: 1,
			})
		}
	} else {
		aggRows, qerr := s.repo.QueryTelemetryAggregates(ctx, repository.TelemetryQueryFilter{
			OrgID: orgID, ClusterID: opts.ClusterID, MetricName: opts.MetricName,
			SenderID: opts.SenderID, ShardID: opts.ShardID, Resolution: actualRes, StartMs: startMs, EndMs: endMs, Limit: 2000,
		})
		if qerr != nil {
			return QueryResponse{}, qerr
		}
		for _, r := range aggRows {
			val := r.AvgVal
			if r.MetricKind == string(telemetry.KindCounter) {
				val = r.RatePerSec
			}
			seriesPts[r.SeriesID] = append(seriesPts[r.SeriesID], QueryPoint{
				TsMs: r.BucketStartMs, Value: val, Avg: r.AvgVal, Min: r.MinVal, Max: r.MaxVal,
				Delta: r.DeltaVal, RatePerSec: r.RatePerSec, Count: r.SampleCount,
			})
		}
	}

	var seriesList []QuerySeries
	totalPts := 0
	var allTimestamps []int64
	var curSum float64
	var curCount int

	for sid, pts := range seriesPts {
		if len(pts) > maxPts {
			pts = strideDownsample(pts, maxPts)
			autoDown = true
		}
		sr := metaMap[sid]
		if opts.SenderID != "" && sr.SenderID != opts.SenderID {
			continue
		}
		if opts.ShardID != "" && sr.ShardID != opts.ShardID {
			continue
		}
		for _, p := range pts {
			allTimestamps = append(allTimestamps, p.TsMs)
			curSum += p.Value
			curCount++
		}
		totalPts += len(pts)
		seriesList = append(seriesList, QuerySeries{
			SeriesID:   sid,
			ClusterID:  sr.ClusterID,
			SenderID:   sr.SenderID,
			ShardID:    sr.ShardID,
			MetricName: sr.MetricName,
			MetricKind: sr.MetricKind,
			Unit:       sr.Unit,
			Points:     pts,
		})
	}
	sort.Slice(seriesList, func(i, j int) bool { return seriesList[i].SeriesID < seriesList[j].SeriesID })

	gaps := detectMissingIntervals(allTimestamps, startMs, endMs, actualRes)
	var comp *WindowComparison
	if opts.ComparePrevious && curCount > 0 {
		prevStart := startMs - (endMs - startMs)
		prevEnd := startMs - 1
		prevMean, prevCnt := s.windowMean(ctx, orgID, opts, actualRes, prevStart, prevEnd)
		if prevCnt > 0 {
			curMean := curSum / float64(curCount)
			deltaPct := 0.0
			if prevMean != 0 {
				deltaPct = ((curMean - prevMean) / prevMean) * 100.0
			}
			comp = &WindowComparison{
				PreviousMean: prevMean,
				CurrentMean:  curMean,
				DeltaPct:     deltaPct,
			}
		}
	}

	return QueryResponse{
		OrgID:               orgID,
		ClusterID:           opts.ClusterID,
		MetricName:          opts.MetricName,
		RequestedResolution: reqRes,
		ActualResolution:    actualRes,
		Downsampled:         autoDown,
		StartMs:             startMs,
		EndMs:               endMs,
		TotalPoints:         totalPts,
		TruncatedSeries:     truncatedSeries,
		Status:              "ok",
		MissingIntervals:    gaps,
		Comparison:          comp,
		Series:              seriesList,
	}, nil
}

func (s *Service) windowMean(ctx context.Context, orgID string, opts QueryOptions, res string, startMs, endMs int64) (float64, int) {
	if res == "raw" {
		rows, err := s.repo.QueryRawTelemetrySamples(ctx, repository.TelemetryQueryFilter{
			OrgID: orgID, ClusterID: opts.ClusterID, MetricName: opts.MetricName,
			SenderID: opts.SenderID, ShardID: opts.ShardID, StartMs: startMs, EndMs: endMs, Limit: 1000,
		})
		if err != nil || len(rows) == 0 {
			return 0, 0
		}
		var sum float64
		for _, r := range rows {
			sum += r.Value
		}
		return sum / float64(len(rows)), len(rows)
	}
	rows, err := s.repo.QueryTelemetryAggregates(ctx, repository.TelemetryQueryFilter{
		OrgID: orgID, ClusterID: opts.ClusterID, MetricName: opts.MetricName,
		SenderID: opts.SenderID, ShardID: opts.ShardID, Resolution: res, StartMs: startMs, EndMs: endMs, Limit: 1000,
	})
	if err != nil || len(rows) == 0 {
		return 0, 0
	}
	var sum float64
	for _, r := range rows {
		if r.MetricKind == string(telemetry.KindCounter) {
			sum += r.RatePerSec
		} else {
			sum += r.AvgVal
		}
	}
	return sum / float64(len(rows)), len(rows)
}

func strideDownsample(pts []QueryPoint, maxPts int) []QueryPoint {
	if len(pts) <= maxPts || maxPts <= 0 {
		return pts
	}
	step := float64(len(pts)) / float64(maxPts)
	out := make([]QueryPoint, 0, maxPts)
	for i := 0; i < maxPts; i++ {
		idx := int(float64(i) * step)
		if idx >= len(pts) {
			idx = len(pts) - 1
		}
		out = append(out, pts[idx])
	}
	return out
}

func detectMissingIntervals(ts []int64, startMs, endMs int64, res string) []MissingInterval {
	if len(ts) == 0 {
		return []MissingInterval{{StartMs: startMs, EndMs: endMs, GapMs: endMs - startMs}}
	}
	sort.Slice(ts, func(i, j int) bool { return ts[i] < ts[j] })
	expectedGap := int64(120_000)
	switch res {
	case "5m":
		expectedGap = 600_000
	case "1h":
		expectedGap = 7_200_000
	case "1d":
		expectedGap = 172_800_000
	}
	var gaps []MissingInterval
	if ts[0]-startMs > expectedGap {
		gaps = append(gaps, MissingInterval{StartMs: startMs, EndMs: ts[0], GapMs: ts[0] - startMs})
	}
	for i := 1; i < len(ts); i++ {
		diff := ts[i] - ts[i-1]
		if diff > expectedGap {
			gaps = append(gaps, MissingInterval{StartMs: ts[i-1], EndMs: ts[i], GapMs: diff})
		}
	}
	if endMs-ts[len(ts)-1] > expectedGap {
		gaps = append(gaps, MissingInterval{StartMs: ts[len(ts)-1], EndMs: endMs, GapMs: endMs - ts[len(ts)-1]})
	}
	return gaps
}

func (s *Service) ListMetrics(ctx context.Context, orgID, clusterID string) ([]repository.TelemetrySeriesRecord, error) {
	if clusterID != "" {
		if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
			return nil, err
		}
	}
	return s.repo.ListTelemetrySeries(ctx, orgID, clusterID, "", 500)
}

func (s *Service) ListIngestionStatus(ctx context.Context, orgID, clusterID string) ([]repository.TelemetryIngestionState, error) {
	if clusterID != "" {
		if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
			return nil, err
		}
	}
	return s.repo.ListIngestionStates(ctx, orgID, clusterID)
}

func (s *Service) GetRetentionPolicy(ctx context.Context, orgID string) (repository.TelemetryRetentionPolicy, error) {
	return s.repo.GetRetentionPolicy(ctx, orgID)
}

func (s *Service) UpsertRetentionPolicy(ctx context.Context, orgID, actorID string, pol repository.TelemetryRetentionPolicy) (repository.TelemetryRetentionPolicy, error) {
	pol.OrgID = orgID
	pol.UpdatedBy = actorID
	saved, err := s.repo.UpsertRetentionPolicy(ctx, pol)
	if err == nil && s.audit != nil {
		meta, _ := json.Marshal(saved)
		_ = s.audit.AppendAuditEvent(ctx, repository.AuditEvent{
			OrgID: orgID, ActorUserID: actorID, EventType: "telemetry.retention.updated",
			ResourceType: "telemetry_retention_policy", ResourceID: saved.ID, Outcome: "success", MetadataJSON: string(meta),
		})
	}
	return saved, err
}

func (s *Service) RunRetentionCleanupAll(ctx context.Context, now time.Time, batchLimit int) (repository.RetentionCleanupStats, error) {
	orgs, err := s.repo.ListTelemetryOrgIDs(ctx)
	if err != nil {
		return repository.RetentionCleanupStats{}, err
	}
	var agg repository.RetentionCleanupStats
	for _, orgID := range orgs {
		st, cerr := s.repo.RunTelemetryRetentionCleanup(ctx, orgID, now, batchLimit)
		if cerr != nil {
			return agg, cerr
		}
		agg.RawSamplesDeleted += st.RawSamplesDeleted
		agg.AggregatesDeleted += st.AggregatesDeleted
		agg.BatchesDeleted += st.BatchesDeleted
		agg.AlertHistoryDeleted += st.AlertHistoryDeleted
	}
	return agg, nil
}

func (s *Service) runPeriodicRollups(ctx context.Context, now time.Time) {
	orgs, err := s.repo.ListTelemetryOrgIDs(ctx)
	if err != nil {
		return
	}
	endMs := now.UnixMilli()
	for _, orgID := range orgs {
		for _, res := range []string{"1m", "5m", "1h", "1d"} {
			var lookback time.Duration
			switch res {
			case "1m":
				lookback = 10 * time.Minute
			case "5m":
				lookback = 30 * time.Minute
			case "1h":
				lookback = 3 * time.Hour
			case "1d":
				lookback = 48 * time.Hour
			}
			_, _ = s.repo.ComputeRollupsForWindow(ctx, orgID, "", res, now.Add(-lookback).UnixMilli(), endMs)
		}
	}
}

func (s *Service) ClusterOverview(ctx context.Context, orgID, clusterID string) (map[string]any, error) {
	cls, err := s.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return nil, err
	}
	series, err := s.repo.ListTelemetrySeries(ctx, orgID, clusterID, "", 500)
	if err != nil {
		return nil, err
	}
	ingest, err := s.repo.ListIngestionStates(ctx, orgID, clusterID)
	if err != nil {
		return nil, err
	}
	alerts, err := s.repo.ListAlerts(ctx, orgID, clusterID, "", 100)
	if err != nil {
		return nil, err
	}

	latestEnd := time.Now().UTC().UnixMilli()
	latestStart := latestEnd - int64(15*time.Minute/time.Millisecond)
	recent, _ := s.repo.QueryRawTelemetrySamples(ctx, repository.TelemetryQueryFilter{
		OrgID: orgID, ClusterID: clusterID, StartMs: latestStart, EndMs: latestEnd, Limit: 2000,
	})
	latestByMetric := make(map[string]float64)
	for _, sm := range recent {
		latestByMetric[sm.MetricName] = sm.Value
	}

	activeAlerts := 0
	criticalAlerts := 0
	for _, a := range alerts {
		if a.State == "firing" || a.State == "pending" {
			activeAlerts++
			if a.Severity == "critical" {
				criticalAlerts++
			}
		}
	}

	return map[string]any{
		"cluster":          cls,
		"series_count":     len(series),
		"ingestion_states": ingest,
		"active_alerts":    activeAlerts,
		"critical_alerts":  criticalAlerts,
		"latest_metrics":   latestByMetric,
	}, nil
}

func newTelemetryRandHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

var _ = errors.Is
