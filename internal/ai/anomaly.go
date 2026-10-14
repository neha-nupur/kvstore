package ai

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"time"
)

// seriesDetector tracks one named metric series online using a *dual-EWMA*
// scheme: a slow-moving baseline (mean + variance) that represents "normal"
// and a fast-moving EWMA that represents "right now". This is deliberately
// different from folding every sample into a single cumulative Welford
// estimator: if the baseline absorbed anomalous samples at the same rate as
// everything else, a sustained spike would drag the baseline up right along
// with it and mask itself. Keeping the baseline slow and the signal fast is
// what makes the detector actually responsive to step changes and spikes
// within a handful of samples, which is what operators need in practice.
// historyPoint is one raw (not EWMA-smoothed) sample retained for
// correlation and trend analysis — deliberately separate from the
// dual-EWMA baseline/fast state above, which discards raw shape by design.
// Correlation needs to compare the actual co-movement of two series at
// matching moments, and forecasting needs a real trend line to fit, so
// both require the raw values the baseline intentionally throws away.
type historyPoint struct {
	tick  uint64
	value float64
}

// historyWindow bounds how far back correlation/forecasting can see. At a
// typical few-second sampling interval this is on the order of minutes —
// long enough to catch a developing trend or a multi-metric incident,
// short enough that a ring buffer per series stays cheap even with dozens
// of tracked metrics.
const historyWindow = 120

type seriesDetector struct {
	n uint64

	baselineMean float64
	baselineVar  float64 // robust EWMA of squared deviation from baselineMean
	slowAlpha    float64 // mean smoothing factor
	varAlpha     float64 // variance smoothing factor

	fastEWMA  float64
	fastSet   bool
	fastAlpha float64

	warmup int // minimum samples before the baseline is trusted

	history []historyPoint // ring buffer, oldest first, capped at historyWindow
}

// robustClipFactor bounds how many baseline standard deviations a single
// sample's deviation may contribute to the *next* variance update. This is
// what lets the detector stay sensitive to a sustained anomaly instead of
// learning to treat it as the new normal after just one sample.
const robustClipFactor = 3.0

func newSeriesDetector() *seriesDetector {
	return &seriesDetector{
		slowAlpha: 0.05,
		varAlpha:  0.05,
		fastAlpha: 0.3,
		warmup:    20,
	}
}

// varianceFloor guards against a near-zero baseline variance (e.g. a
// perfectly flat metric) producing a divide-by-near-zero blowup that would
// make the detector oversensitive to the tiniest wobble.
func (d *seriesDetector) varianceFloor() float64 {
	floor := 0.0001*math.Abs(d.baselineMean) + 1e-6
	return floor * floor
}

// observe folds in a new sample and returns the current z-score of the fast
// EWMA against the slow baseline (0 if not yet warmed up). tick tags this
// sample's position in the retained history ring buffer for later
// correlation/forecasting — see AnomalyDetector.round below for how it's
// assigned consistently across every series observed in the same pass.
func (d *seriesDetector) observe(v float64, tick uint64) (z float64, ready bool) {
	d.n++

	d.history = append(d.history, historyPoint{tick: tick, value: v})
	if len(d.history) > historyWindow {
		d.history = d.history[len(d.history)-historyWindow:]
	}

	if d.n == 1 {
		d.baselineMean = v
		d.baselineVar = 0
	} else {
		dev := v - d.baselineMean
		d.baselineMean += d.slowAlpha * dev

		if d.n <= uint64(d.warmup) {
			// Bootstrap phase: the caller's initial samples are trusted to
			// represent normal behavior, so variance is allowed to absorb
			// them freely — this is what actually establishes "how noisy is
			// this metric normally", and it must happen unclipped or the
			// baseline could never learn a spread wider than the tiny
			// floor it starts from.
			d.baselineVar = (1-d.varAlpha)*d.baselineVar + d.varAlpha*dev*dev
		} else {
			// Monitoring phase: the variance update is now *robust* — an
			// outlier's own deviation is clipped, in units of the already-
			// established baseline stddev, before it's allowed to inflate
			// the baseline spread further. Without this, a single large
			// spike would blow up baselineVar by dev^2 on the spot and mask
			// itself (and every subsequent spike of similar size) behind
			// its own noise.
			effStd := math.Sqrt(math.Max(d.baselineVar, d.varianceFloor()))
			maxDev := robustClipFactor * effStd
			clipDev := dev
			if clipDev > maxDev {
				clipDev = maxDev
			} else if clipDev < -maxDev {
				clipDev = -maxDev
			}
			d.baselineVar = (1-d.varAlpha)*d.baselineVar + d.varAlpha*clipDev*clipDev
		}
	}

	if !d.fastSet {
		d.fastEWMA = v
		d.fastSet = true
	} else {
		d.fastEWMA = d.fastAlpha*v + (1-d.fastAlpha)*d.fastEWMA
	}

	if d.n < uint64(d.warmup) {
		return 0, false
	}

	variance := d.baselineVar
	if floor := d.varianceFloor(); variance < floor {
		variance = floor
	}
	return (d.fastEWMA - d.baselineMean) / math.Sqrt(variance), true
}

// AnomalyDetector runs one seriesDetector per named metric and turns
// significant deviations into Insights. It is safe for concurrent use; the
// AI engine's background loop calls Observe once per sampling tick per
// metric.
type AnomalyDetector struct {
	mu       sync.Mutex
	series   map[string]*seriesDetector
	zWarn    float64
	zCrit    float64
	cooldown time.Duration
	lastFire map[string]time.Time
	round    uint64
}

// NewAnomalyDetector builds a detector. zWarn/zCrit are z-score thresholds
// (in standard deviations from the slow baseline) for warning vs. critical
// severity. cooldown suppresses repeat alerts for the same series so a
// sustained anomaly doesn't flood the insight feed; pass 0 to disable
// suppression (mainly useful in tests).
func NewAnomalyDetector(zWarn, zCrit float64, cooldown time.Duration) *AnomalyDetector {
	return &AnomalyDetector{
		series:   make(map[string]*seriesDetector),
		zWarn:    zWarn,
		zCrit:    zCrit,
		cooldown: cooldown,
		lastFire: make(map[string]time.Time),
	}
}

// BeginRound starts a new sampling round, returning its tick number. The
// engine calls this once per Sample() pass, before observing any series,
// so that every series observed in the same pass is tagged with the same
// tick — which is what lets CorrelatedSeries later line samples up across
// series by "what else happened at the same moment" rather than by wall
// clock (sampling jitter would otherwise make wall-clock alignment noisy).
// Callers that never call BeginRound (e.g. existing direct-Observe tests)
// keep tick at its zero value, which is harmless: their samples just all
// share one tick and correlation/forecasting simply has nothing to say
// about them yet, exactly as before this feature existed.
func (a *AnomalyDetector) BeginRound() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.round++
	return a.round
}

// Observe feeds one sample of a named series (e.g. "node.3.latency_ms_p99")
// into the detector and returns an Insight if this sample constitutes a
// statistically significant anomaly worth surfacing, or nil otherwise.
func (a *AnomalyDetector) Observe(series string, value float64) *Insight {
	a.mu.Lock()
	defer a.mu.Unlock()

	d, ok := a.series[series]
	if !ok {
		d = newSeriesDetector()
		a.series[series] = d
	}
	z, ready := d.observe(value, a.round)
	if !ready {
		return nil
	}
	absZ := math.Abs(z)
	if absZ < a.zWarn {
		return nil
	}
	if a.cooldown > 0 {
		if last, fired := a.lastFire[series]; fired && time.Since(last) < a.cooldown {
			return nil
		}
	} else {
		// cooldown == 0 still means "don't repeat the exact same standing
		// alert on every single subsequent sample"; tests that want the
		// immediate-repeat-suppressed behavior pass an explicit cooldown.
		delete(a.lastFire, series) // no-op if never fired
	}
	sev := SeverityWarning
	if absZ >= a.zCrit {
		sev = SeverityCritical
	}
	direction := "above"
	if z < 0 {
		direction = "below"
	}
	a.lastFire[series] = time.Now()

	return &Insight{
		Timestamp: time.Now(),
		Kind:      "anomaly",
		Severity:  sev,
		Subject:   series,
		Message: fmt.Sprintf(
			"%s is %.1f std-devs %s its rolling baseline (current %.3f, baseline mean %.3f)",
			series, absZ, direction, d.fastEWMA, d.baselineMean,
		),
		Detail: fmt.Sprintf("z=%.2f n=%d", z, d.n),
	}
}

// SeriesSnapshot is a stable, JSON-friendly view of one tracked series, for
// the dashboard's anomaly panel.
type SeriesSnapshot struct {
	Series       string  `json:"series"`
	BaselineMean float64 `json:"baseline_mean"`
	Current      float64 `json:"current"`
	N            uint64  `json:"n"`
}

func (a *AnomalyDetector) Snapshot() []SeriesSnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]SeriesSnapshot, 0, len(a.series))
	for name, d := range a.series {
		out = append(out, SeriesSnapshot{Series: name, BaselineMean: d.baselineMean, Current: d.fastEWMA, N: d.n})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Series < out[j].Series })
	return out
}
