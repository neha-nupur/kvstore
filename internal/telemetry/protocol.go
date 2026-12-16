// Package telemetry defines KVStore Enterprise's versioned telemetry ingestion
// envelope, deterministic metric/label/cardinality validation, runtime and Raft/KV
// sample collectors, and non-blocking bounded asynchronous batch delivery.
package telemetry

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	SchemaVersionV1 = "telemetry.v1"

	MaxBatchSamples    = 500
	MaxBatchBytes      = 512 * 1024
	MaxLabelsPerSample = 8
	MaxLabelKeyLen     = 32
	MaxLabelValLen     = 64
	MaxClockSkew       = 5 * time.Minute
	MaxPastSkew        = 24 * time.Hour
)

type MetricKind string

const (
	KindCounter   MetricKind = "counter"
	KindGauge     MetricKind = "gauge"
	KindHistogram MetricKind = "histogram"
)

var (
	ErrUnsupportedSchema  = errors.New("telemetry: unsupported schema version")
	ErrInvalidEnvelope    = errors.New("telemetry: invalid envelope")
	ErrBatchTooLarge      = errors.New("telemetry: batch exceeds sample or byte cap")
	ErrClockSkew          = errors.New("telemetry: timestamp outside allowed clock-skew window")
	ErrInvalidMetric      = errors.New("telemetry: invalid metric name, kind, or value")
	ErrInvalidLabels      = errors.New("telemetry: invalid or forbidden metric label")
	ErrCardinalityCap     = errors.New("telemetry: tenant/cluster active series cardinality limit reached")
	ErrUnauthorizedSender = errors.New("telemetry: sender identity mismatch or unregistered node")
)

var metricNameRe = regexp.MustCompile(`^[a-z][a-z0-9_]{1,95}$`)

// AllowedOperationalLabels restricts labels strictly to bounded infrastructure dimensions.
// High-cardinality or sensitive dimensions (key, value, token, user_id, password, secret) are rejected.
var AllowedOperationalLabels = map[string]bool{
	"shard":   true,
	"node_id": true,
	"role":    true,
	"group":   true,
	"op":      true,
	"status":  true,
	"route":   true,
	"kind":    true,
}

var forbiddenLabelKeys = map[string]bool{
	"key":           true,
	"value":         true,
	"token":         true,
	"secret":        true,
	"password":      true,
	"authorization": true,
	"cookie":        true,
	"user_id":       true,
	"api_key":       true,
	"payload":       true,
}

// Sample represents one counter, gauge, or histogram observation at a point in time.
type Sample struct {
	Name    string            `json:"name"`
	Kind    MetricKind        `json:"kind"`
	Unit    string            `json:"unit,omitempty"`
	Labels  map[string]string `json:"labels,omitempty"`
	Value   float64           `json:"value"`
	Count   uint64            `json:"count,omitempty"`
	Sum     float64           `json:"sum,omitempty"`
	Min     float64           `json:"min,omitempty"`
	Max     float64           `json:"max,omitempty"`
	Buckets []uint64          `json:"buckets,omitempty"`
	TsMs    int64             `json:"ts_ms,omitempty"`
}

// Envelope is the versioned node/gateway -> Control Plane telemetry batch payload.
type Envelope struct {
	SchemaVersion     string            `json:"schema_version"`
	OrgID             string            `json:"org_id"`
	ClusterID         string            `json:"cluster_id"`
	SenderID          string            `json:"sender_id"`
	SenderRole        string            `json:"sender_role"` // "kvnode" | "kvgateway"
	NodeID            uint64            `json:"node_id,omitempty"`
	ShardID           string            `json:"shard_id,omitempty"`
	BatchID           string            `json:"batch_id"`
	Sequence          uint64            `json:"sequence"`
	SentAtUnixNs      int64             `json:"sent_at_unix_ns"`
	CollectedAtUnixNs int64             `json:"collected_at_unix_ns"`
	SourceMeta        map[string]string `json:"source_meta,omitempty"`
	Samples           []Sample          `json:"samples"`
}

// SeriesHash returns a deterministic identifier for (metric_name, sorted labels, shard, sender).
func SeriesHash(metricName, shardID, senderID string, labels map[string]string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(metricName))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(shardID))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(senderID))
	if len(labels) > 0 {
		keys := make([]string, 0, len(labels))
		for k := range labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			_, _ = h.Write([]byte("|"))
			_, _ = h.Write([]byte(k))
			_, _ = h.Write([]byte("="))
			_, _ = h.Write([]byte(labels[k]))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ValidateEnvelope enforces schema, timestamp skew, payload bounds, metric types, and label safety.
func ValidateEnvelope(env *Envelope, now time.Time) error {
	if env == nil {
		return fmt.Errorf("%w: nil envelope", ErrInvalidEnvelope)
	}
	if env.SchemaVersion != SchemaVersionV1 {
		return fmt.Errorf("%w: %q", ErrUnsupportedSchema, env.SchemaVersion)
	}
	if strings.TrimSpace(env.OrgID) == "" || strings.TrimSpace(env.ClusterID) == "" {
		return fmt.Errorf("%w: org_id and cluster_id are required", ErrInvalidEnvelope)
	}
	if strings.TrimSpace(env.SenderID) == "" {
		return fmt.Errorf("%w: sender_id is required", ErrInvalidEnvelope)
	}
	if env.SenderRole != "kvnode" && env.SenderRole != "kvgateway" {
		return fmt.Errorf("%w: unsupported sender_role %q", ErrInvalidEnvelope, env.SenderRole)
	}
	if strings.TrimSpace(env.BatchID) == "" || len(env.BatchID) > 128 {
		return fmt.Errorf("%w: invalid batch_id", ErrInvalidEnvelope)
	}
	if env.Sequence == 0 {
		return fmt.Errorf("%w: sequence must be >= 1", ErrInvalidEnvelope)
	}
	if len(env.Samples) == 0 {
		return fmt.Errorf("%w: batch has no samples", ErrInvalidEnvelope)
	}
	if len(env.Samples) > MaxBatchSamples {
		return fmt.Errorf("%w: %d samples exceeds cap %d", ErrBatchTooLarge, len(env.Samples), MaxBatchSamples)
	}

	if now.IsZero() {
		now = time.Now().UTC()
	}
	if env.SentAtUnixNs <= 0 || env.CollectedAtUnixNs <= 0 {
		return fmt.Errorf("%w: sent_at_unix_ns and collected_at_unix_ns must be positive", ErrClockSkew)
	}
	sentAt := time.Unix(0, env.SentAtUnixNs).UTC()
	collectedAt := time.Unix(0, env.CollectedAtUnixNs).UTC()
	if sentAt.Sub(now) > MaxClockSkew || collectedAt.Sub(now) > MaxClockSkew {
		return fmt.Errorf("%w: timestamp too far in the future", ErrClockSkew)
	}
	if now.Sub(sentAt) > MaxPastSkew || now.Sub(collectedAt) > MaxPastSkew {
		return fmt.Errorf("%w: timestamp too old", ErrClockSkew)
	}

	for i := range env.Samples {
		if err := ValidateSample(&env.Samples[i]); err != nil {
			return err
		}
	}
	return nil
}

// ValidateSample validates metric name, kind, finite numeric values, and bounded allowlisted labels.
func ValidateSample(s *Sample) error {
	if s == nil {
		return fmt.Errorf("%w: nil sample", ErrInvalidMetric)
	}
	if !metricNameRe.MatchString(s.Name) {
		return fmt.Errorf("%w: invalid metric name %q", ErrInvalidMetric, s.Name)
	}
	switch s.Kind {
	case KindCounter, KindGauge, KindHistogram:
	default:
		return fmt.Errorf("%w: invalid metric kind %q", ErrInvalidMetric, s.Kind)
	}
	if math.IsNaN(s.Value) || math.IsInf(s.Value, 0) {
		return fmt.Errorf("%w: non-finite value on %s", ErrInvalidMetric, s.Name)
	}
	if s.Kind == KindCounter && s.Value < 0 {
		return fmt.Errorf("%w: negative counter value on %s", ErrInvalidMetric, s.Name)
	}
	if len(s.Labels) > MaxLabelsPerSample {
		return fmt.Errorf("%w: label count %d exceeds cap %d", ErrInvalidLabels, len(s.Labels), MaxLabelsPerSample)
	}
	for k, v := range s.Labels {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || len(lk) > MaxLabelKeyLen || forbiddenLabelKeys[lk] || !AllowedOperationalLabels[lk] {
			return fmt.Errorf("%w: disallowed label key %q", ErrInvalidLabels, k)
		}
		if len(v) > MaxLabelValLen || strings.ContainsAny(v, "\n\r\t\x00") {
			return fmt.Errorf("%w: invalid label value on %q", ErrInvalidLabels, k)
		}
	}
	if s.Kind == KindHistogram {
		if math.IsNaN(s.Sum) || math.IsInf(s.Sum, 0) || math.IsNaN(s.Min) || math.IsInf(s.Min, 0) || math.IsNaN(s.Max) || math.IsInf(s.Max, 0) {
			return fmt.Errorf("%w: non-finite histogram stats on %s", ErrInvalidMetric, s.Name)
		}
		if len(s.Buckets) > 32 {
			return fmt.Errorf("%w: too many histogram buckets", ErrInvalidMetric)
		}
	}
	return nil
}
