package intelligence

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"kvstore/internal/controlplane/repository"
)

// Service orchestrates federated telemetry aggregation, statistical anomaly
// detection, cross-component event correlation, distributed RCA, predictive
// forecasting, and evidence-grounded natural-language query answering.
type Service struct {
	repo      repository.IntelligenceRepository
	clusters  repository.ClusterRepository
	telemetry TelemetrySource
	health    HealthObserver
	ops       repository.OperationRepository
	sharding  repository.ShardingRepository
	backups   repository.BackupRepository
	audit     repository.SecurityRepository
	opts      Options
	logger    *slog.Logger

	sem    chan struct{}
	stopMu sync.Mutex
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewService constructs a Federated Intelligence service backed by persistent repositories.
func NewService(
	repo repository.IntelligenceRepository,
	clusters repository.ClusterRepository,
	telemetry TelemetrySource,
	health HealthObserver,
	ops repository.OperationRepository,
	sharding repository.ShardingRepository,
	backups repository.BackupRepository,
	audit repository.SecurityRepository,
	opts Options,
	logger *slog.Logger,
) *Service {
	def := DefaultOptions()
	if opts.EvalInterval <= 0 {
		opts.EvalInterval = def.EvalInterval
	}
	if opts.ForecastInterval <= 0 {
		opts.ForecastInterval = def.ForecastInterval
	}
	if opts.RetentionInterval <= 0 {
		opts.RetentionInterval = def.RetentionInterval
	}
	if opts.RetentionDays <= 0 {
		opts.RetentionDays = def.RetentionDays
	}
	if opts.StaleAfter <= 0 {
		opts.StaleAfter = def.StaleAfter
	}
	if opts.FindingCooldown <= 0 {
		opts.FindingCooldown = def.FindingCooldown
	}
	if opts.SkewTolerance <= 0 {
		opts.SkewTolerance = def.SkewTolerance
	}
	if opts.MaxConcurrentEvaluations <= 0 {
		opts.MaxConcurrentEvaluations = def.MaxConcurrentEvaluations
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		repo:      repo,
		clusters:  clusters,
		telemetry: telemetry,
		health:    health,
		ops:       ops,
		sharding:  sharding,
		backups:   backups,
		audit:     audit,
		opts:      opts,
		logger:    logger,
		sem:       make(chan struct{}, opts.MaxConcurrentEvaluations),
	}
}

// Start launches bounded background evaluation, forecasting, and retention loops.
func (s *Service) Start(parent context.Context) {
	s.stopMu.Lock()
	defer s.stopMu.Unlock()
	if s.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		evalTick := time.NewTicker(s.opts.EvalInterval)
		forecastTick := time.NewTicker(s.opts.ForecastInterval)
		retTick := time.NewTicker(s.opts.RetentionInterval)
		defer evalTick.Stop()
		defer forecastTick.Stop()
		defer retTick.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-evalTick.C:
				s.runFleetPass(ctx, false)
			case <-forecastTick.C:
				s.runFleetPass(ctx, true)
			case <-retTick.C:
				cutoff := time.Now().UTC().Add(-time.Duration(s.opts.RetentionDays) * 24 * time.Hour)
				if _, err := s.repo.PurgeIntelligenceBefore(ctx, cutoff); err != nil {
					s.logger.Warn("intelligence retention cleanup failed", slog.String("error", err.Error()))
				}
			}
		}
	}()
}

// Stop halts background intelligence loops gracefully.
func (s *Service) Stop() {
	s.stopMu.Lock()
	cancel := s.cancel
	s.cancel = nil
	s.stopMu.Unlock()
	if cancel != nil {
		cancel()
		s.wg.Wait()
	}
}

func (s *Service) runFleetPass(ctx context.Context, withForecasts bool) {
	// Evaluate organizations through existing telemetry org helper if available.
	type orgLister interface {
		ListTelemetryOrgIDs(ctx context.Context) ([]string, error)
	}
	lister, ok := s.telemetry.(orgLister)
	if !ok {
		return
	}
	orgIDs, err := lister.ListTelemetryOrgIDs(ctx)
	if err != nil {
		return
	}
	for _, orgID := range orgIDs {
		page, cerr := s.clusters.ListClusters(ctx, orgID, repository.ClusterFilter{}, repository.ListOptions{Limit: MaxClustersPerOverview})
		if cerr != nil {
			continue
		}
		for _, cls := range page.Items {
			select {
			case <-ctx.Done():
				return
			case s.sem <- struct{}{}:
			}
			tctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			snap, groups, _, eerr := s.evaluateAnomaliesInternal(tctx, orgID, cls.ID, DefaultEvalWindow)
			if eerr == nil && snap.ActiveAlertsCount > 0 {
				_, _, _ = s.CorrelateEvents(tctx, snap, groups)
			}
			if withForecasts {
				_, _ = s.ComputeClusterForecasts(tctx, orgID, cls.ID, 24)
			}
			cancel()
			<-s.sem
		}
	}
}

// FleetOverview aggregates cross-cluster health, active findings, and forecast risks for an org.
func (s *Service) FleetOverview(ctx context.Context, orgID string, refresh bool) (FleetOverviewResponse, error) {
	if orgID == "" {
		return FleetOverviewResponse{}, fmt.Errorf("%w: org_id is required", repository.ErrValidation)
	}
	page, err := s.clusters.ListClusters(ctx, orgID, repository.ClusterFilter{}, repository.ListOptions{Limit: MaxClustersPerOverview})
	if err != nil {
		return FleetOverviewResponse{}, err
	}
	resp := FleetOverviewResponse{
		OrgID:       orgID,
		GeneratedAt: time.Now().UTC(),
		AlgoVersion: AlgoVersion,
		ClusterCount: len(page.Items),
	}

	findings, _ := s.repo.ListFindings(ctx, orgID, "", "", MaxResultRows, 0)
	forecasts, _ := s.repo.ListForecasts(ctx, orgID, "", MaxResultRows)
	invs, _ := s.repo.ListInvestigations(ctx, orgID, "", MaxResultRows, 0)

	findingsByCluster := make(map[string][]repository.IntelligenceFinding)
	for _, f := range findings {
		findingsByCluster[f.ClusterID] = append(findingsByCluster[f.ClusterID], f)
	}
	latestCause := make(map[string]string)
	for _, inv := range invs {
		if _, exists := latestCause[inv.ClusterID]; !exists {
			latestCause[inv.ClusterID] = inv.SuspectedRootCause
		}
	}
	forecastRisksByCluster := make(map[string]int)
	var topRisks []repository.IntelligenceForecast
	for _, fc := range forecasts {
		if !fc.InsufficientData && fc.SlopePerHour > 0 && fc.RSquared >= 0.4 {
			forecastRisksByCluster[fc.ClusterID]++
			resp.ForecastRisksCount++
			if len(topRisks) < 10 {
				topRisks = append(topRisks, fc)
			}
		}
	}

	for _, cls := range page.Items {
		var snap ClusterSnapshot
		if refresh {
			evalSnap, _, eerr := s.EvaluateAnomalies(ctx, orgID, cls.ID, DefaultEvalWindow)
			if eerr == nil {
				snap = evalSnap
				// Re-load findings if refreshed.
				if clsf, ferr := s.repo.ListFindings(ctx, orgID, cls.ID, "", 100, 0); ferr == nil {
					findingsByCluster[cls.ID] = clsf
				}
			}
		}
		if snap.ClusterID == "" {
			built, _, berr := s.BuildClusterSnapshot(ctx, orgID, cls.ID, DefaultEvalWindow)
			if berr == nil {
				snap = built
			} else {
				snap = ClusterSnapshot{ClusterID: cls.ID, ClusterName: cls.Name, ObservedHealth: cls.ObservedState, HealthScore: 0}
			}
		}

		clFindings := findingsByCluster[cls.ID]
		crit := 0
		for _, f := range clFindings {
			if f.Severity == "critical" {
				crit++
			}
		}
		resp.ActiveAnomalies += len(clFindings)
		resp.CriticalFindingsCount += crit
		if snap.ObservedHealth == "healthy" && snap.HealthScore >= 75 {
			resp.HealthyClusters++
		} else {
			resp.DegradedClusters++
		}

		resp.Clusters = append(resp.Clusters, ClusterOverviewItem{
			ClusterID:        cls.ID,
			ClusterName:      cls.Name,
			ObservedHealth:   snap.ObservedHealth,
			HealthScore:      snap.HealthScore,
			ActiveAnomalies:  len(clFindings),
			CriticalFindings: crit,
			ForecastRisks:    forecastRisksByCluster[cls.ID],
			LatestRootCause:  latestCause[cls.ID],
			DataQuality:      snap.DataQuality,
		})
	}

	if refresh {
		findings, _ = s.repo.ListFindings(ctx, orgID, "", "", MaxResultRows, 0)
	}
	sort.Slice(findings, func(i, j int) bool {
		return findings[i].DeviationScore > findings[j].DeviationScore
	})
	if len(findings) > 10 {
		findings = findings[:10]
	}
	resp.TopFindings = findings
	resp.TopForecastRisks = topRisks
	return resp, nil
}
