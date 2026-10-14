package ai

import (
	"fmt"
	"time"
)

// AutoTuner adaptively adjusts two operational knobs — the MVCC GC interval
// and the raft snapshot threshold — based on observed write pressure. It is
// a simple proportional controller: not a learned model, but genuinely
// online/adaptive control, which is the right tool for a parameter that
// needs to track a moving workload rather than be picked once and forgotten.
//
// Intuition:
//   - If versions are accumulating faster than GC reclaims them (rising
//     "live version" count between ticks), GC is running too infrequently
//     for the current write rate -> shrink the interval.
//   - If GC is running and reclaiming almost nothing, we're wasting CPU on
//     it -> grow the interval back out, within bounds.
//   - Similarly, if the write rate is high, more log entries accumulate
//     between snapshots than the operator's flat threshold assumed ->
//     lower the snapshot threshold so compaction keeps pace; if write rate
//     is low, raise it to avoid needless snapshotting overhead.
type AutoTuner struct {
	minGC, maxGC             time.Duration
	minSnapThresh, maxSnap   uint64
	targetVersionGrowthRatio float64 // desired growth of live versions per tick, as a fraction

	currentGC   time.Duration
	currentSnap uint64

	prevVersionCount int
}

// TunerConfig seeds the tuner's bounds and starting point.
type TunerConfig struct {
	InitialGCInterval    time.Duration
	MinGCInterval        time.Duration
	MaxGCInterval        time.Duration
	InitialSnapThreshold uint64
	MinSnapThreshold     uint64
	MaxSnapThreshold     uint64
}

func NewAutoTuner(cfg TunerConfig) *AutoTuner {
	return &AutoTuner{
		minGC:                    cfg.MinGCInterval,
		maxGC:                    cfg.MaxGCInterval,
		minSnapThresh:            cfg.MinSnapThreshold,
		maxSnap:                  cfg.MaxSnapThreshold,
		targetVersionGrowthRatio: 0.10,
		currentGC:                cfg.InitialGCInterval,
		currentSnap:              cfg.InitialSnapThreshold,
	}
}

// TuneResult reports the tuner's decision for one control-loop tick.
type TuneResult struct {
	Timestamp     time.Time     `json:"timestamp"`
	GCInterval    time.Duration `json:"gc_interval"`
	SnapThreshold uint64        `json:"snapshot_threshold"`
	Reason        string        `json:"reason"`
	Changed       bool          `json:"changed"`
}

// Tick runs one control step. versionCount is the current total MVCC
// version count (mvcc.Store.VersionCount); writeOpsPerSec is the recent
// write throughput (from the metrics registry).
func (t *AutoTuner) Tick(versionCount int, writeOpsPerSec float64) TuneResult {
	prevGC, prevSnap := t.currentGC, t.currentSnap

	growth := 0.0
	if t.prevVersionCount > 0 {
		growth = float64(versionCount-t.prevVersionCount) / float64(t.prevVersionCount)
	}
	t.prevVersionCount = versionCount

	reason := "steady state"

	// GC interval: proportional response to growth relative to target.
	if growth > t.targetVersionGrowthRatio*1.5 {
		t.currentGC = scaleDuration(t.currentGC, 0.75, t.minGC, t.maxGC)
		reason = fmt.Sprintf("version growth %.1f%% exceeds target, tightening GC interval", growth*100)
	} else if growth >= 0 && growth < t.targetVersionGrowthRatio*0.5 {
		t.currentGC = scaleDuration(t.currentGC, 1.15, t.minGC, t.maxGC)
		reason = fmt.Sprintf("version growth %.1f%% well under target, relaxing GC interval", growth*100)
	}

	// Snapshot threshold: scale inversely with write rate so high-throughput
	// clusters snapshot more often (bounding recovery/log-replay time) and
	// idle clusters snapshot less often (avoiding needless I/O).
	switch {
	case writeOpsPerSec > 500:
		t.currentSnap = scaleUint64(t.currentSnap, 0.85, t.minSnapThresh, t.maxSnap)
	case writeOpsPerSec < 20:
		t.currentSnap = scaleUint64(t.currentSnap, 1.10, t.minSnapThresh, t.maxSnap)
	}

	changed := t.currentGC != prevGC || t.currentSnap != prevSnap
	return TuneResult{
		Timestamp:     time.Now(),
		GCInterval:    t.currentGC,
		SnapThreshold: t.currentSnap,
		Reason:        reason,
		Changed:       changed,
	}
}

func scaleDuration(d time.Duration, factor float64, min, max time.Duration) time.Duration {
	nd := time.Duration(float64(d) * factor)
	if nd < min {
		return min
	}
	if nd > max {
		return max
	}
	return nd
}

func scaleUint64(v uint64, factor float64, min, max uint64) uint64 {
	nv := uint64(float64(v) * factor)
	if nv < min {
		return min
	}
	if nv > max {
		return max
	}
	return nv
}
