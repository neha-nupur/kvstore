package metrics

import (
	"math"
	"strings"
	"sync"
	"testing"
)

func TestCounterConcurrent(t *testing.T) {
	c := &Counter{}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c.Inc()
			}
		}()
	}
	wg.Wait()
	if got := c.Value(); got != 10000 {
		t.Fatalf("counter = %d, want 10000", got)
	}
}

func TestGauge(t *testing.T) {
	g := &Gauge{}
	g.Set(5)
	g.Add(-2)
	if got := g.Value(); got != 3 {
		t.Fatalf("gauge = %v, want 3", got)
	}
}

func TestHistogramMeanAndStdDev(t *testing.T) {
	h := NewHistogram(0.2)
	samples := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	for _, s := range samples {
		h.Observe(s)
	}
	snap := h.Snapshot()
	if snap.Count != 10 {
		t.Fatalf("count = %d, want 10", snap.Count)
	}
	if math.Abs(snap.Mean-5.5) > 1e-9 {
		t.Fatalf("mean = %v, want 5.5", snap.Mean)
	}
	// Sample stddev of 1..10 is ~3.0277
	if math.Abs(snap.StdDev-3.0277) > 0.01 {
		t.Fatalf("stddev = %v, want ~3.0277", snap.StdDev)
	}
	if snap.Min != 1 || snap.Max != 10 {
		t.Fatalf("min/max = %v/%v, want 1/10", snap.Min, snap.Max)
	}
}

func TestHistogramQuantilesMonotonic(t *testing.T) {
	h := NewHistogram(0.2)
	for i := 1; i <= 1000; i++ {
		h.Observe(float64(i % 100))
	}
	snap := h.Snapshot()
	if !(snap.P50 <= snap.P90 && snap.P90 <= snap.P99) {
		t.Fatalf("quantiles not monotonic: p50=%v p90=%v p99=%v", snap.P50, snap.P90, snap.P99)
	}
}

func TestHistogramEWMATracksRecentTrend(t *testing.T) {
	h := NewHistogram(0.5) // aggressive smoothing so the test converges fast
	for i := 0; i < 50; i++ {
		h.Observe(1)
	}
	before := h.Snapshot().EWMA
	for i := 0; i < 50; i++ {
		h.Observe(100)
	}
	after := h.Snapshot().EWMA
	if after <= before {
		t.Fatalf("EWMA did not rise with a spike: before=%v after=%v", before, after)
	}
	// EWMA should track the spike much faster than the cumulative mean would.
	mean := h.Snapshot().Mean
	if after <= mean {
		t.Fatalf("EWMA (%v) should react faster/higher than cumulative mean (%v) right after a spike", after, mean)
	}
}

func TestRegistrySnapshotAndProm(t *testing.T) {
	r := NewRegistry()
	r.Counter("ops_total").Add(42)
	r.Gauge("queue_depth").Set(7)
	r.Histogram("op_latency_ms").Observe(12.5)

	snap := r.Snapshot()
	if snap.Counters["ops_total"] != 42 {
		t.Fatalf("counter snapshot wrong: %v", snap.Counters)
	}
	if snap.Gauges["queue_depth"] != 7 {
		t.Fatalf("gauge snapshot wrong: %v", snap.Gauges)
	}
	if snap.Histograms["op_latency_ms"].Count != 1 {
		t.Fatalf("histogram snapshot wrong: %v", snap.Histograms)
	}

	prom := r.RenderProm()
	for _, want := range []string{"kvstore_ops_total", "kvstore_queue_depth", "kvstore_op_latency_ms"} {
		if !strings.Contains(prom, want) {
			t.Fatalf("prom output missing %q:\n%s", want, prom)
		}
	}
}

func TestSameNameReturnsSameInstance(t *testing.T) {
	r := NewRegistry()
	c1 := r.Counter("x")
	c2 := r.Counter("x")
	c1.Inc()
	if c2.Value() != 1 {
		t.Fatalf("expected same counter instance for the same name")
	}
}
