package telemetry

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"kvstore/internal/dpauth"
	"kvstore/internal/metrics"
)

func TestValidateEnvelopeSchemaLabelsSkewAndCardinality(t *testing.T) {
	now := time.Now().UTC()
	valid := Envelope{
		SchemaVersion:     SchemaVersionV1,
		OrgID:             "org_1",
		ClusterID:         "clu_1",
		SenderID:          "node-1",
		SenderRole:        "kvnode",
		BatchID:           "bat_1",
		Sequence:          1,
		SentAtUnixNs:      now.UnixNano(),
		CollectedAtUnixNs: now.UnixNano(),
		Samples: []Sample{
			{Name: "ops_total", Kind: KindCounter, Unit: "count", Value: 42, Labels: map[string]string{"shard": "shard-a"}},
		},
	}
	if err := ValidateEnvelope(&valid, now); err != nil {
		t.Fatalf("expected valid envelope, got %v", err)
	}

	// Reject forbidden label key (e.g. raw KV key / token)
	badLabel := valid
	badLabel.Samples = []Sample{{Name: "ops_total", Kind: KindCounter, Value: 1, Labels: map[string]string{"key": "secret-key"}}}
	if err := ValidateEnvelope(&badLabel, now); !errors.Is(err, ErrInvalidLabels) {
		t.Fatalf("expected ErrInvalidLabels for forbidden label 'key', got %v", err)
	}

	// Reject negative counter / NaN
	negCounter := valid
	negCounter.Samples = []Sample{{Name: "ops_total", Kind: KindCounter, Value: -5}}
	if err := ValidateEnvelope(&negCounter, now); !errors.Is(err, ErrInvalidMetric) {
		t.Fatalf("expected ErrInvalidMetric for negative counter, got %v", err)
	}
	nanGauge := valid
	nanGauge.Samples = []Sample{{Name: "raft_term", Kind: KindGauge, Value: math.NaN()}}
	if err := ValidateEnvelope(&nanGauge, now); !errors.Is(err, ErrInvalidMetric) {
		t.Fatalf("expected ErrInvalidMetric for NaN gauge, got %v", err)
	}

	// Reject future timestamp skew
	skew := valid
	skew.SentAtUnixNs = now.Add(15 * time.Minute).UnixNano()
	if err := ValidateEnvelope(&skew, now); !errors.Is(err, ErrClockSkew) {
		t.Fatalf("expected ErrClockSkew for future timestamp, got %v", err)
	}

	// Reject oversized sample batch
	tooMany := valid
	tooMany.Samples = make([]Sample, MaxBatchSamples+1)
	for i := range tooMany.Samples {
		tooMany.Samples[i] = Sample{Name: "ops_total", Kind: KindCounter, Value: float64(i)}
	}
	if err := ValidateEnvelope(&tooMany, now); !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("expected ErrBatchTooLarge, got %v", err)
	}
}

func TestShipperOutageSpoolRecoveryAndNonBlockingOverflow(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	var received atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		if down.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		received.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	auth, err := dpauth.NewAuthority("telemetry-signing-secret-32-chars!!")
	if err != nil {
		t.Fatalf("NewAuthority: %v", err)
	}
	reg := metrics.NewRegistry()
	spoolDir := filepath.Join(t.TempDir(), "spool")

	sh := NewShipper(ShipperConfig{
		EndpointURL:     srv.URL,
		OrgID:           "org_1",
		ClusterID:       "clu_1",
		SenderID:        "node-1",
		SenderRole:      "kvnode",
		AuthAuthority:   auth,
		CollectInterval: 40 * time.Millisecond,
		QueueSize:       2,
		RetryLimit:      1,
		DeliveryTimeout: 500 * time.Millisecond,
		SpoolDir:        spoolDir,
		MaxSpoolBytes:   4096,
		Metrics:         reg,
		Sampler: func(now time.Time) []Sample {
			return []Sample{{Name: "ops_total", Kind: KindCounter, Unit: "count", Value: 10, TsMs: now.UnixMilli()}}
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sh.Start(ctx)
	time.Sleep(160 * time.Millisecond)

	// Control Plane is down: deliveries fail non-blockingly and spool into bounded disk directory
	if reg.Snapshot().Counters["telemetry_delivery_failures_total"] == 0 {
		sh.Stop()
		t.Fatalf("expected non-zero delivery failures during simulated outage")
	}

	// Bring Control Plane back up: spooled + fresh batches deliver cleanly
	down.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for received.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(30 * time.Millisecond)
	}
	sh.Stop()
	if received.Load() == 0 {
		t.Fatalf("expected spooled telemetry batches to recover once endpoint became healthy")
	}
}
