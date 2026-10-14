// Package metrics is a small, dependency-free instrumentation library.
//
// It exists so the rest of the system (the HTTP API, the live dashboard, and
// the AI subsystem in internal/ai) all observe the *same* numbers instead of
// each layer scraping raft/storage state independently. Everything here is
// safe for concurrent use and allocation-light on the hot path: recording a
// sample is a mutex + a handful of float64 ops, no channels, no goroutines
// per metric.
//
// Three primitive types are provided:
//
//   - Counter   monotonically increasing integer (ops served, errors, bytes)
//   - Gauge     a point-in-time value that can go up or down (queue depth)
//   - Histogram records a stream of float64 samples (latencies) and answers
//     three questions cheaply and online, without storing the raw samples:
//     mean/variance (via Welford's algorithm), an EWMA (for "what's it doing
//     *right now*"), and approximate percentiles (via fixed logarithmic
//     buckets, i.e. the same technique Prometheus/HdrHistogram use).
package metrics

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"time"
)

// Counter is a monotonically increasing 64-bit counter.
type Counter struct {
	mu  sync.Mutex
	val uint64
}

func (c *Counter) Add(delta uint64) {
	c.mu.Lock()
	c.val += delta
	c.mu.Unlock()
}

func (c *Counter) Inc() { c.Add(1) }

func (c *Counter) Value() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.val
}

// Gauge is a value that can move in either direction.
type Gauge struct {
	mu  sync.Mutex
	val float64
}

func (g *Gauge) Set(v float64) {
	g.mu.Lock()
	g.val = v
	g.mu.Unlock()
}

func (g *Gauge) Add(delta float64) {
	g.mu.Lock()
	g.val += delta
	g.mu.Unlock()
}

func (g *Gauge) Value() float64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.val
}

// histogramBucketBounds are upper bounds (in the histogram's unit, typically
// milliseconds) of a fixed set of logarithmically-spaced buckets. This is
// the same fixed-bucket approach Prometheus histograms use: it trades a
// small, bounded amount of precision for O(1) memory regardless of how many
// samples are recorded.
var histogramBucketBounds = []float64{
	0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500,
	1000, 2500, 5000, 10000, math.Inf(1),
}

// Histogram records a stream of samples and maintains, online (i.e. without
// retaining the samples themselves):
//
//   - count, sum, min, max
//   - mean and variance via Welford's online algorithm (numerically stable,
//     single pass, O(1) memory)
//   - an exponentially weighted moving average (EWMA) for "current" latency,
//     which reacts to trend shifts far faster than a cumulative mean does —
//     this is what the anomaly detector in internal/ai watches.
//   - bucket counts for approximate quantile estimation
type Histogram struct {
	mu sync.Mutex

	count   uint64
	sum     float64
	min     float64
	max     float64
	mean    float64 // Welford running mean
	m2      float64 // Welford running sum of squared deviations
	ewma    float64
	ewmaSet bool
	alpha   float64 // EWMA smoothing factor

	buckets []uint64 // parallel to histogramBucketBounds
}

// NewHistogram creates a histogram. alpha is the EWMA smoothing factor in
// (0,1]; smaller values weight history more heavily and smooth out noise,
// larger values track recent samples more aggressively. 0.2 is a reasonable
// default for per-second-scale metrics traffic.
func NewHistogram(alpha float64) *Histogram {
	if alpha <= 0 || alpha > 1 {
		alpha = 0.2
	}
	return &Histogram{
		min:     math.Inf(1),
		max:     math.Inf(-1),
		alpha:   alpha,
		buckets: make([]uint64, len(histogramBucketBounds)),
	}
}

func (h *Histogram) Observe(v float64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.count++
	h.sum += v
	if v < h.min {
		h.min = v
	}
	if v > h.max {
		h.max = v
	}

	// Welford's online mean/variance update.
	delta := v - h.mean
	h.mean += delta / float64(h.count)
	delta2 := v - h.mean
	h.m2 += delta * delta2

	if !h.ewmaSet {
		h.ewma = v
		h.ewmaSet = true
	} else {
		h.ewma = h.alpha*v + (1-h.alpha)*h.ewma
	}

	for i, bound := range histogramBucketBounds {
		if v <= bound {
			h.buckets[i]++
			break
		}
	}
}

// Stat is a point-in-time, immutable snapshot of a Histogram, safe to read
// and pass around without further locking.
type Stat struct {
	Count  uint64  `json:"count"`
	Sum    float64 `json:"sum"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
	Mean   float64 `json:"mean"`
	StdDev float64 `json:"stddev"`
	EWMA   float64 `json:"ewma"`
	P50    float64 `json:"p50"`
	P90    float64 `json:"p90"`
	P99    float64 `json:"p99"`
}

func (h *Histogram) Snapshot() Stat {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return Stat{}
	}
	variance := 0.0
	if h.count > 1 {
		variance = h.m2 / float64(h.count-1)
	}
	return Stat{
		Count:  h.count,
		Sum:    h.sum,
		Min:    h.min,
		Max:    h.max,
		Mean:   h.mean,
		StdDev: math.Sqrt(variance),
		EWMA:   h.ewma,
		P50:    h.quantileLocked(0.50),
		P90:    h.quantileLocked(0.90),
		P99:    h.quantileLocked(0.99),
	}
}

// quantileLocked estimates a quantile from the bucket histogram using
// linear interpolation of the bucket upper bound preceding the target rank —
// standard bucketed-histogram quantile estimation. Must be called with h.mu
// held.
func (h *Histogram) quantileLocked(q float64) float64 {
	if h.count == 0 {
		return 0
	}
	target := q * float64(h.count)
	var cumulative uint64
	for i, c := range h.buckets {
		cumulative += c
		if float64(cumulative) >= target {
			if math.IsInf(histogramBucketBounds[i], 1) {
				return h.max
			}
			return histogramBucketBounds[i]
		}
	}
	return h.max
}

// Timer is a convenience for the common "time an operation, record it"
// pattern:
//
//	stop := hist.StartTimer()
//	... do work ...
//	stop()
func (h *Histogram) StartTimer() func() {
	start := time.Now()
	return func() {
		h.Observe(float64(time.Since(start).Microseconds()) / 1000.0) // ms
	}
}

// Registry is a named collection of counters, gauges, and histograms. It is
// the single point every other subsystem (HTTP API, dashboard, AI) reads
// from, so all observability is consistent across the process.
type Registry struct {
	mu         sync.RWMutex
	counters   map[string]*Counter
	gauges     map[string]*Gauge
	histograms map[string]*Histogram
	started    time.Time
}

func NewRegistry() *Registry {
	return &Registry{
		counters:   make(map[string]*Counter),
		gauges:     make(map[string]*Gauge),
		histograms: make(map[string]*Histogram),
		started:    time.Now(),
	}
}

func (r *Registry) Counter(name string) *Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.counters[name]; ok {
		return c
	}
	c := &Counter{}
	r.counters[name] = c
	return c
}

func (r *Registry) Gauge(name string) *Gauge {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g, ok := r.gauges[name]; ok {
		return g
	}
	g := &Gauge{}
	r.gauges[name] = g
	return g
}

func (r *Registry) Histogram(name string) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok := r.histograms[name]; ok {
		return h
	}
	h := NewHistogram(0.2)
	r.histograms[name] = h
	return h
}

// Uptime is how long this registry (i.e. the process) has been running.
func (r *Registry) Uptime() time.Duration { return time.Since(r.started) }

// Snapshot is a fully-materialized, JSON-friendly view of every metric in
// the registry at one instant, used by the HTTP API, the dashboard's live
// stream, and the AI anomaly detector.
type Snapshot struct {
	Timestamp  time.Time          `json:"timestamp"`
	UptimeSec  float64            `json:"uptime_seconds"`
	Counters   map[string]uint64  `json:"counters"`
	Gauges     map[string]float64 `json:"gauges"`
	Histograms map[string]Stat    `json:"histograms"`
}

func (r *Registry) Snapshot() Snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()

	snap := Snapshot{
		Timestamp:  time.Now(),
		UptimeSec:  r.Uptime().Seconds(),
		Counters:   make(map[string]uint64, len(r.counters)),
		Gauges:     make(map[string]float64, len(r.gauges)),
		Histograms: make(map[string]Stat, len(r.histograms)),
	}
	for k, c := range r.counters {
		snap.Counters[k] = c.Value()
	}
	for k, g := range r.gauges {
		snap.Gauges[k] = g.Value()
	}
	for k, h := range r.histograms {
		snap.Histograms[k] = h.Snapshot()
	}
	return snap
}

// RenderProm renders the current state in the Prometheus text exposition
// format, so the process can be scraped by standard tooling without any
// extra dependency.
func (r *Registry) RenderProm() string {
	snap := r.Snapshot()
	names := make([]string, 0, len(snap.Counters)+len(snap.Gauges)+len(snap.Histograms))
	for k := range snap.Counters {
		names = append(names, "counter:"+k)
	}
	for k := range snap.Gauges {
		names = append(names, "gauge:"+k)
	}
	for k := range snap.Histograms {
		names = append(names, "hist:"+k)
	}
	sort.Strings(names)

	out := ""
	for _, n := range names {
		kind, name, _ := cut(n, ':')
		metric := sanitizeMetricName(name)
		switch kind {
		case "counter":
			out += fmt.Sprintf("# TYPE %s counter\n%s %d\n", metric, metric, snap.Counters[name])
		case "gauge":
			out += fmt.Sprintf("# TYPE %s gauge\n%s %g\n", metric, metric, snap.Gauges[name])
		case "hist":
			s := snap.Histograms[name]
			out += fmt.Sprintf("# TYPE %s summary\n", metric)
			out += fmt.Sprintf("%s{quantile=\"0.5\"} %g\n", metric, s.P50)
			out += fmt.Sprintf("%s{quantile=\"0.9\"} %g\n", metric, s.P90)
			out += fmt.Sprintf("%s{quantile=\"0.99\"} %g\n", metric, s.P99)
			out += fmt.Sprintf("%s_sum %g\n", metric, s.Sum)
			out += fmt.Sprintf("%s_count %d\n", metric, s.Count)
		}
	}
	return out
}

func cut(s string, sep byte) (before, after string, found bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == sep {
			return s[:i], s[i+1:], true
		}
	}
	return s, "", false
}

func sanitizeMetricName(name string) string {
	out := make([]byte, len(name))
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			out[i] = c
		} else {
			out[i] = '_'
		}
	}
	return "kvstore_" + string(out)
}
