package ai

import (
	"math"
	"testing"
)

func TestCorrelatedSeriesFindsCoMovingSeries(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0)

	// "b" tracks "a" almost exactly (y = 2x); "c" is unrelated noise that
	// happens to oscillate with no relationship to a/b's trend.
	for i := 0; i < 40; i++ {
		round := d.BeginRound()
		a := float64(10 + i)
		b := 2 * a
		c := 5.0 + float64(i%2) // oscillates independently of a/b's steady climb
		d.Observe("a", a)
		d.Observe("b", b)
		d.Observe("c", c)
		_ = round
	}

	got := d.CorrelatedSeries("a", 0.5, 3)
	if len(got) == 0 {
		t.Fatal("expected at least one correlated series for 'a', got none")
	}
	found := false
	for _, c := range got {
		if c.Series == "b" {
			found = true
			if c.Coefficient < 0.9 {
				t.Fatalf("expected b's correlation with a to be near 1.0, got %.3f", c.Coefficient)
			}
			if c.Samples < minCorrelationSamples {
				t.Fatalf("expected at least %d paired samples, got %d", minCorrelationSamples, c.Samples)
			}
		}
		if c.Series == "c" {
			t.Fatalf("did not expect uncorrelated series 'c' to be reported, got r=%.3f", c.Coefficient)
		}
	}
	if !found {
		t.Fatalf("expected 'b' among correlated series, got %+v", got)
	}
}

func TestCorrelatedSeriesRequiresMinimumSamples(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0)
	// Fewer rounds than minCorrelationSamples.
	for i := 0; i < minCorrelationSamples-2; i++ {
		d.BeginRound()
		d.Observe("a", float64(i))
		d.Observe("b", float64(i)*2)
	}
	got := d.CorrelatedSeries("a", 0.1, 5)
	if len(got) != 0 {
		t.Fatalf("expected no correlations reported below the minimum sample threshold, got %+v", got)
	}
}

func TestCorrelatedSeriesUnknownSubjectReturnsNil(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0)
	d.BeginRound()
	d.Observe("a", 1)
	if got := d.CorrelatedSeries("does-not-exist", 0.1, 5); got != nil {
		t.Fatalf("expected nil for an untracked subject series, got %+v", got)
	}
}

func TestForecastFitsLinearTrend(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0)
	const slope = 3.0
	const intercept = 100.0
	for i := 0; i < 30; i++ {
		round := d.BeginRound()
		d.Observe("versions", intercept+slope*float64(round))
	}

	f, ok := d.Forecast("versions", 10)
	if !ok {
		t.Fatal("expected a forecast, got ok=false")
	}
	if math.Abs(f.SlopePerTick-slope) > 0.01 {
		t.Fatalf("slope = %.4f, want ~%.1f", f.SlopePerTick, slope)
	}
	if f.RSquared < 0.99 {
		t.Fatalf("expected a near-perfect fit for a noiseless linear series, got R²=%.4f", f.RSquared)
	}
	wantProjected := f.Current + slope*10
	if math.Abs(f.Projected-wantProjected) > 0.5 {
		t.Fatalf("projected = %.2f, want ~%.2f", f.Projected, wantProjected)
	}
}

func TestForecastNoisyFlatSeriesHasLowRSquared(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0)
	vals := []float64{10, 12, 9, 11, 10, 13, 8, 11, 10, 12, 9, 10}
	for _, v := range vals {
		d.BeginRound()
		d.Observe("flat", v)
	}
	f, ok := d.Forecast("flat", 5)
	if !ok {
		t.Fatal("expected a forecast, got ok=false")
	}
	if f.RSquared > 0.5 {
		t.Fatalf("expected a low R² for a flat noisy series, got %.3f", f.RSquared)
	}
}

func TestForecastInsufficientHistoryReturnsFalse(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0)
	for i := 0; i < minForecastSamples-2; i++ {
		d.BeginRound()
		d.Observe("short", float64(i))
	}
	if _, ok := d.Forecast("short", 5); ok {
		t.Fatal("expected ok=false with fewer than minForecastSamples points")
	}
}

func TestForecastUnknownSeriesReturnsFalse(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0)
	if _, ok := d.Forecast("nope", 5); ok {
		t.Fatal("expected ok=false for an untracked series")
	}
}

func TestForecastWithoutBeginRoundHasNoTimeAxis(t *testing.T) {
	// Every sample shares tick 0 if BeginRound is never called (e.g. an
	// existing caller that predates this feature) — Forecast must degrade
	// to "no forecast" rather than divide by zero or fabricate a slope.
	d := NewAnomalyDetector(3.0, 5.0, 0)
	for i := 0; i < minForecastSamples+5; i++ {
		d.Observe("untimed", float64(i))
	}
	if _, ok := d.Forecast("untimed", 5); ok {
		t.Fatal("expected ok=false when every retained point shares the same tick")
	}
}

func TestPearsonRejectsZeroVarianceSeries(t *testing.T) {
	xs := []float64{5, 5, 5, 5, 5}
	ys := []float64{1, 2, 3, 4, 5}
	if _, ok := pearson(xs, ys); ok {
		t.Fatal("expected pearson to reject a constant series (zero variance)")
	}
}

func TestHistoryWindowIsBounded(t *testing.T) {
	d := NewAnomalyDetector(3.0, 5.0, 0)
	for i := 0; i < historyWindow*2; i++ {
		d.BeginRound()
		d.Observe("long", float64(i))
	}
	d.mu.Lock()
	got := len(d.series["long"].history)
	d.mu.Unlock()
	if got != historyWindow {
		t.Fatalf("history length = %d, want capped at %d", got, historyWindow)
	}
}
