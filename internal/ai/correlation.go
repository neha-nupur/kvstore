package ai

import (
	"math"
	"sort"
)

// SeriesCorrelation is one other series found to move together with a
// subject series over their shared recent history — the deterministic,
// auditable half of "what else is going on" when an anomaly fires. Every
// number here is a plain, checkable statistic (a Pearson correlation
// coefficient over N paired samples), not a model's opinion.
type SeriesCorrelation struct {
	Series      string  `json:"series"`
	Coefficient float64 `json:"coefficient"` // Pearson r, in [-1, 1]
	Samples     int     `json:"samples"`     // number of paired (overlapping-tick) points used
}

// minCorrelationSamples is the fewest paired points CorrelatedSeries will
// trust enough to report a coefficient for — below this, a Pearson r is
// little more than noise dressed up as a number.
const minCorrelationSamples = 8

// CorrelatedSeries finds other tracked series whose recent history moves
// together with subject's, restricted to ticks both series were actually
// observed at (see AnomalyDetector.BeginRound). This is what turns "metric
// X spiked" into "metric X spiked, and so did Y and Z at the same moments"
// — the deterministic first pass of root-cause analysis, entirely
// statistics, no LLM involved. Results are sorted by |coefficient|
// descending and capped at topK; only correlations with at least
// minCorrelationSamples paired points and |r| >= minAbsR are included.
func (a *AnomalyDetector) CorrelatedSeries(subject string, minAbsR float64, topK int) []SeriesCorrelation {
	a.mu.Lock()
	subjectDet, ok := a.series[subject]
	if !ok {
		a.mu.Unlock()
		return nil
	}
	subjectHistory := append([]historyPoint{}, subjectDet.history...)
	others := make(map[string][]historyPoint, len(a.series))
	for name, d := range a.series {
		if name == subject {
			continue
		}
		others[name] = append([]historyPoint{}, d.history...)
	}
	a.mu.Unlock()

	subjectByTick := make(map[uint64]float64, len(subjectHistory))
	for _, p := range subjectHistory {
		subjectByTick[p.tick] = p.value
	}

	var results []SeriesCorrelation
	for name, hist := range others {
		var xs, ys []float64
		for _, p := range hist {
			if v, ok := subjectByTick[p.tick]; ok {
				xs = append(xs, v)
				ys = append(ys, p.value)
			}
		}
		if len(xs) < minCorrelationSamples {
			continue
		}
		r, ok := pearson(xs, ys)
		if !ok || math.Abs(r) < minAbsR {
			continue
		}
		results = append(results, SeriesCorrelation{Series: name, Coefficient: r, Samples: len(xs)})
	}

	sort.Slice(results, func(i, j int) bool {
		return math.Abs(results[i].Coefficient) > math.Abs(results[j].Coefficient)
	})
	if topK > 0 && len(results) > topK {
		results = results[:topK]
	}
	return results
}

// pearson computes the Pearson product-moment correlation coefficient
// between two equal-length paired samples. ok is false if either series
// has zero variance (a constant series has no meaningful correlation with
// anything, and the formula would otherwise divide by zero).
func pearson(xs, ys []float64) (r float64, ok bool) {
	n := len(xs)
	if n == 0 || n != len(ys) {
		return 0, false
	}
	var sumX, sumY float64
	for i := 0; i < n; i++ {
		sumX += xs[i]
		sumY += ys[i]
	}
	meanX, meanY := sumX/float64(n), sumY/float64(n)

	var cov, varX, varY float64
	for i := 0; i < n; i++ {
		dx := xs[i] - meanX
		dy := ys[i] - meanY
		cov += dx * dy
		varX += dx * dx
		varY += dy * dy
	}
	if varX <= 0 || varY <= 0 {
		return 0, false
	}
	return cov / math.Sqrt(varX*varY), true
}

// Forecast is a linear trend fit over a series' retained history: "at the
// current rate of change, here's where this metric is headed." Like
// CorrelatedSeries, this is plain least-squares regression, not a learned
// model — every field is independently checkable from the raw history.
type Forecast struct {
	Series       string  `json:"series"`
	Samples      int     `json:"samples"`
	SlopePerTick float64 `json:"slope_per_tick"` // change in value per sampling round
	Current      float64 `json:"current"`        // most recent raw sample
	Projected    float64 `json:"projected"`      // predicted value horizonTicks rounds ahead
	HorizonTicks int     `json:"horizon_ticks"`
	RSquared     float64 `json:"r_squared"` // goodness of fit, 0..1; low means "trend" is mostly noise
}

// minForecastSamples mirrors minCorrelationSamples' reasoning: a trend
// line fit through fewer points than this is not worth reporting as a
// forecast.
const minForecastSamples = 10

// Forecast fits a least-squares line through subject's retained raw
// history (tick on the x-axis, value on the y-axis) and projects it
// horizonTicks sampling rounds into the future. ok is false if the series
// isn't tracked yet or doesn't have enough history.
func (a *AnomalyDetector) Forecast(subject string, horizonTicks int) (f Forecast, ok bool) {
	a.mu.Lock()
	d, exists := a.series[subject]
	var history []historyPoint
	if exists {
		history = append([]historyPoint{}, d.history...)
	}
	a.mu.Unlock()
	if !exists || len(history) < minForecastSamples {
		return Forecast{}, false
	}

	n := float64(len(history))
	var sumT, sumV, sumTT, sumTV float64
	for _, p := range history {
		t := float64(p.tick)
		sumT += t
		sumV += p.value
		sumTT += t * t
		sumTV += t * p.value
	}
	denom := n*sumTT - sumT*sumT
	if denom == 0 {
		// Every retained point shares the same tick (e.g. Observe was
		// called directly without BeginRound, as in some unit tests) —
		// there is no time axis to fit a trend against.
		return Forecast{}, false
	}
	slope := (n*sumTV - sumT*sumV) / denom
	intercept := (sumV - slope*sumT) / n

	meanV := sumV / n
	var ssTot, ssRes float64
	for _, p := range history {
		predicted := intercept + slope*float64(p.tick)
		ssRes += (p.value - predicted) * (p.value - predicted)
		ssTot += (p.value - meanV) * (p.value - meanV)
	}
	rSquared := 1.0
	if ssTot > 0 {
		rSquared = 1 - ssRes/ssTot
		if rSquared < 0 {
			rSquared = 0 // a fit worse than the flat mean; report "no trend" rather than a negative score
		}
	}

	last := history[len(history)-1]
	projectedTick := float64(last.tick) + float64(horizonTicks)
	projected := intercept + slope*projectedTick

	return Forecast{
		Series:       subject,
		Samples:      len(history),
		SlopePerTick: slope,
		Current:      last.value,
		Projected:    projected,
		HorizonTicks: horizonTicks,
		RSquared:     rSquared,
	}, true
}
