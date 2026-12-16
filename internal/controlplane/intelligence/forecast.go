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

const minForecastPoints = 6

var forecastTargets = []struct {
	metric string
	unit   string
}{
	{metric: "storage_value_bytes", unit: "bytes"},
	{metric: "raft_wal_bytes", unit: "bytes"},
	{metric: "telemetry_samples_delivered_total", unit: "count"},
	{metric: "storage_keys_total", unit: "count"},
	{metric: "raft_replication_max_lag", unit: "entries"},
	{metric: "ops_total", unit: "count"},
	{metric: "op_latency_ms", unit: "ms"},
	{metric: "gateway_kv_latency_ms", unit: "ms"},
	{metric: "process_heap_alloc_bytes", unit: "bytes"},
}

// ComputeClusterForecasts computes bounded OLS trend forecasts with 95% confidence
// intervals over historical telemetry for cluster and shard scopes.
func (s *Service) ComputeClusterForecasts(ctx context.Context, orgID, clusterID string, horizonHours int) ([]repository.IntelligenceForecast, error) {
	if strings.TrimSpace(orgID) == "" || strings.TrimSpace(clusterID) == "" {
		return nil, fmt.Errorf("%w: org_id and cluster_id are required", repository.ErrValidation)
	}
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return nil, err
	}
	if horizonHours <= 0 {
		horizonHours = 24
	}
	if horizonHours > MaxForecastHorizonHrs {
		horizonHours = MaxForecastHorizonHrs
	}

	now := time.Now().UTC()
	lookback := 24 * time.Hour
	if horizonHours > 48 {
		lookback = 7 * 24 * time.Hour
	}
	from := now.Add(-lookback)

	raw, err := s.telemetry.QueryRawTelemetrySamples(ctx, repository.TelemetryQueryFilter{
		OrgID:     orgID,
		ClusterID: clusterID,
		StartMs:   from.UnixMilli(),
		EndMs:     now.UnixMilli(),
		Limit:     MaxResultRows * 6,
	})
	if err != nil {
		return nil, err
	}

	type scopeKey struct {
		metric    string
		scopeType string
		scopeID   string
	}
	buckets := make(map[scopeKey][]seriesPoint)
	for _, sm := range raw {
		val := sm.Value
		if sm.MetricKind == "histogram" && sm.SampleCount > 0 && val == 0 {
			val = sm.SampleSum / float64(sm.SampleCount)
		}
		buckets[scopeKey{metric: sm.MetricName, scopeType: "cluster", scopeID: clusterID}] = append(
			buckets[scopeKey{metric: sm.MetricName, scopeType: "cluster", scopeID: clusterID}],
			seriesPoint{ts: time.UnixMilli(sm.TsMs).UTC(), value: val},
		)
		if sm.ShardID != "" && (sm.MetricName == "storage_keys_total" || sm.MetricName == "storage_value_bytes" || sm.MetricName == "raft_replication_max_lag") {
			sk := scopeKey{metric: sm.MetricName, scopeType: "shard", scopeID: sm.ShardID}
			buckets[sk] = append(buckets[sk], seriesPoint{ts: time.UnixMilli(sm.TsMs).UTC(), value: val})
		}
	}

	var out []repository.IntelligenceForecast
	// Evaluate canonical cluster targets plus observed shard scopes.
	seen := make(map[scopeKey]bool)
	for _, tgt := range forecastTargets {
		sk := scopeKey{metric: tgt.metric, scopeType: "cluster", scopeID: clusterID}
		seen[sk] = true
		pts := averageCoincidentPoints(buckets[sk])
		fc := buildOLSForecast(orgID, clusterID, tgt.metric, "cluster", clusterID, tgt.unit, horizonHours, pts)
		saved, uerr := s.repo.UpsertForecast(ctx, fc)
		if uerr == nil {
			out = append(out, saved)
		}
	}
	for sk, pts := range buckets {
		if seen[sk] || sk.scopeType != "shard" {
			continue
		}
		unit := "count"
		if sk.metric == "storage_value_bytes" {
			unit = "bytes"
		} else if sk.metric == "raft_replication_max_lag" {
			unit = "entries"
		}
		fc := buildOLSForecast(orgID, clusterID, sk.metric, sk.scopeType, sk.scopeID, unit, horizonHours, averageCoincidentPoints(pts))
		saved, uerr := s.repo.UpsertForecast(ctx, fc)
		if uerr == nil {
			out = append(out, saved)
		}
	}
	return out, nil
}

// averageCoincidentPoints collapses multi-sender observations at identical timestamps so OLS reflects cluster level cleanly.
func averageCoincidentPoints(pts []seriesPoint) []seriesPoint {
	if len(pts) <= 1 {
		return pts
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].ts.Before(pts[j].ts) })
	var out []seriesPoint
	for i := 0; i < len(pts); {
		j := i + 1
		sum := pts[i].value
		for j < len(pts) && pts[j].ts.Sub(pts[i].ts) < time.Second {
			sum += pts[j].value
			j++
		}
		out = append(out, seriesPoint{ts: pts[i].ts, value: sum / float64(j-i)})
		i = j
	}
	return out
}

func buildOLSForecast(orgID, clusterID, metric, scopeType, scopeID, unit string, horizonHours int, pts []seriesPoint) repository.IntelligenceForecast {
	assumptions := []string{
		fmt.Sprintf("Ordinary least squares linear projection over %dh horizon", horizonHours),
		"Forecast is an extrapolated trend, not a direct measurement; assumes workload linearity",
	}
	if metric == "storage_value_bytes" || metric == "raft_wal_bytes" {
		assumptions = append(assumptions, "OS filesystem disk capacity/free bytes are uncollected in telemetry.v1; exhaustion date is not claimed without explicit disk quota")
	}

	if len(pts) < minForecastPoints || pts[len(pts)-1].ts.Sub(pts[0].ts) < 2*time.Minute {
		assumptions = append(assumptions, fmt.Sprintf("Insufficient history: %d samples (minimum %d spanning >=2m required)", len(pts), minForecastPoints))
		assJSON, _ := json.Marshal(assumptions)
		cur := 0.0
		if len(pts) > 0 {
			cur = round3(pts[len(pts)-1].value)
		}
		return repository.IntelligenceForecast{
			OrgID:            orgID,
			ClusterID:        clusterID,
			TargetMetric:     metric,
			ScopeType:        scopeType,
			ScopeID:          scopeID,
			HorizonHours:     horizonHours,
			CurrentVal:       cur,
			ProjectedVal:     cur,
			LowerBound:       cur,
			UpperBound:       cur,
			SampleCount:      len(pts),
			InsufficientData: true,
			Unit:             unit,
			AssumptionsJSON:  string(assJSON),
			Recommendation:   "Collect additional historical samples before relying on trend projection.",
			AlgoVersion:      AlgoVersion,
		}
	}

	t0 := pts[0].ts
	xs := make([]float64, len(pts))
	ys := make([]float64, len(pts))
	var sumX, sumY float64
	for i, p := range pts {
		xs[i] = p.ts.Sub(t0).Hours()
		ys[i] = p.value
		sumX += xs[i]
		sumY += ys[i]
	}
	n := float64(len(pts))
	meanX := sumX / n
	meanY := sumY / n
	var sxx, sxy, syy float64
	for i := range xs {
		dx := xs[i] - meanX
		dy := ys[i] - meanY
		sxx += dx * dx
		sxy += dx * dy
		syy += dy * dy
	}
	slope := 0.0
	if sxx > 1e-9 {
		slope = sxy / sxx
	}
	intercept := meanY - slope*meanX

	var sse float64
	for i := range xs {
		pred := intercept + slope*xs[i]
		r := ys[i] - pred
		sse += r * r
	}
	r2 := 0.0
	if syy > 1e-9 {
		r2 = math.Max(0, math.Min(1, 1.0-(sse/syy)))
	} else {
		r2 = 1.0
	}

	cur := ys[len(ys)-1]
	targetX := xs[len(xs)-1] + float64(horizonHours)
	proj := intercept + slope*targetX
	stdErr := math.Sqrt(sse / math.Max(1, n-2))
	margin := 1.96 * stdErr * math.Sqrt(1.0+1.0/n+math.Pow(targetX-meanX, 2)/math.Max(1e-6, sxx))
	lower := proj - margin
	upper := proj + margin
	if lower < 0 {
		lower = 0
	}
	if proj < 0 {
		proj = 0
	}

	rec := fmt.Sprintf("Observed %s is %.2f %s; %dh projected range [%.2f, %.2f] %s (R^2=%.2f). Maintain baseline monitoring.",
		metric, cur, unit, horizonHours, lower, upper, unit, r2)
	if slope > 0 && r2 >= 0.5 && cur > 0 && proj > cur*1.35 {
		rec = fmt.Sprintf("Advisory: upward %s trend (+%.2f %s/hr, R^2=%.2f) projects ~%.0f%% increase over %dh; review capacity/workload drivers before threshold impact.",
			metric, slope, unit, r2, ((proj-cur)/cur)*100, horizonHours)
	} else if r2 < 0.4 {
		assumptions = append(assumptions, fmt.Sprintf("Low linear fit (R^2=%.2f); wide uncertainty band reflects non-linear or noisy signal", r2))
	}
	assJSON, _ := json.Marshal(assumptions)

	return repository.IntelligenceForecast{
		OrgID:            orgID,
		ClusterID:        clusterID,
		TargetMetric:     metric,
		ScopeType:        scopeType,
		ScopeID:          scopeID,
		HorizonHours:     horizonHours,
		CurrentVal:       round3(cur),
		ProjectedVal:     round3(proj),
		LowerBound:       round3(lower),
		UpperBound:       round3(upper),
		SlopePerHour:     round3(slope),
		RSquared:         round3(r2),
		SampleCount:      len(pts),
		InsufficientData: false,
		Unit:             unit,
		AssumptionsJSON:  string(assJSON),
		Recommendation:   rec,
		AlgoVersion:      AlgoVersion,
	}
}
