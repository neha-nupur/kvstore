// Package intelligence implements Phase 11 Federated Intelligence,
// distributed anomaly detection, cross-component event correlation,
// evidence-grounded root cause analysis (RCA), predictive forecasting,
// and an evidence-backed natural-language assistant on top of Control Plane
// persistent telemetry and cluster/shard/backup repositories.
package intelligence

import (
	"context"
	"strings"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/repository"
)

const (
	AlgoVersion = "intel.v1"

	// Operational bounds enforcing predictable CPU, memory, and query costs.
	MaxClustersPerOverview = 25
	MaxNodesPerCluster     = 64
	MaxShardsPerCluster    = 128
	MaxSeriesPerAnalysis   = 200
	MaxTimeWindow          = 30 * 24 * time.Hour
	MaxCorrelationWindow   = 6 * time.Hour
	MaxForecastHorizonHrs  = 30 * 24
	MaxResultRows          = 500
	MaxQuestionLength      = 512
	DefaultEvalWindow      = time.Hour
	DefaultStaleThreshold  = 2 * time.Minute
	DefaultCooldown        = 10 * time.Minute
	DefaultRetentionDays   = 30
)

// Epistemic levels explicitly distinguish observations from correlation or proof.
const (
	EpistemicObserved           = "observed"
	EpistemicStronglyCorrelated = "strongly_correlated"
	EpistemicHypothesized       = "hypothesized"
	EpistemicConfirmed          = "confirmed"
)

// TelemetrySource abstracts historical and ingestion telemetry queries.
type TelemetrySource interface {
	ListTelemetrySeries(ctx context.Context, orgID, clusterID, metricName string, limit int) ([]repository.TelemetrySeriesRecord, error)
	QueryRawTelemetrySamples(ctx context.Context, f repository.TelemetryQueryFilter) ([]repository.TelemetrySampleRecord, error)
	QueryTelemetryAggregates(ctx context.Context, f repository.TelemetryQueryFilter) ([]repository.TelemetryAggregateRecord, error)
	ListIngestionStates(ctx context.Context, orgID, clusterID string) ([]repository.TelemetryIngestionState, error)
	ListAlerts(ctx context.Context, orgID, clusterID, state string, limit int) ([]repository.AlertRecord, error)
	ListAlertHistory(ctx context.Context, orgID, clusterID, alertID string, limit int) ([]repository.AlertTransitionRecord, error)
}

// HealthObserver abstracts cached/live Data Plane cluster health observations.
type HealthObserver interface {
	GetCachedHealth(ctx context.Context, orgID, clusterID string, now time.Time) (dataplane.ClusterHealthReport, bool, error)
}

// Options configures background evaluation, retention, and bounded worker behavior.
type Options struct {
	EvalInterval              time.Duration
	ForecastInterval          time.Duration
	RetentionInterval         time.Duration
	RetentionDays             int
	StaleAfter                time.Duration
	FindingCooldown           time.Duration
	SkewTolerance             time.Duration
	MaxConcurrentEvaluations  int
	Explainer                 Explainer // Optional external formatter; deterministic answers require no LLM.
}

// DefaultOptions returns production-safe bounded defaults.
func DefaultOptions() Options {
	return Options{
		EvalInterval:             60 * time.Second,
		ForecastInterval:         5 * time.Minute,
		RetentionInterval:        15 * time.Minute,
		RetentionDays:            DefaultRetentionDays,
		StaleAfter:               DefaultStaleThreshold,
		FindingCooldown:          DefaultCooldown,
		SkewTolerance:            5 * time.Second,
		MaxConcurrentEvaluations: 4,
	}
}

// UnavailableSignal documents telemetry that is not emitted by Data Plane/Gateway
// and therefore is never fabricated by intelligence algorithms.
type UnavailableSignal struct {
	Signal   string `json:"signal"`
	Reason   string `json:"reason"`
	WorkHint string `json:"work_hint"`
}

// DataQuality surfaces completeness, staleness, and missing data honestly.
type DataQuality struct {
	ExpectedSources    int                 `json:"expected_sources"`
	ReportingSources   int                 `json:"reporting_sources"`
	StaleSources       []string            `json:"stale_sources,omitempty"`
	MissingSources     []string            `json:"missing_sources,omitempty"`
	CoverageRatio      float64             `json:"coverage_ratio"`
	FreshnessSec       int64               `json:"freshness_sec"`
	Incomplete         bool                `json:"incomplete"`
	TelemetryGapsCount int                 `json:"telemetry_gaps_count"`
	UnavailableSignals []UnavailableSignal `json:"unavailable_signals,omitempty"`
}

// NodeSignalSummary captures latest federated metrics for a single sender/node.
type NodeSignalSummary struct {
	SenderID           string             `json:"sender_id"`
	Role               string             `json:"role"`
	ShardID            string             `json:"shard_id,omitempty"`
	LastSeenAt         *time.Time         `json:"last_seen_at,omitempty"`
	Stale              bool               `json:"stale"`
	Missing            bool               `json:"missing"`
	IsLeader           bool               `json:"is_leader"`
	HasLeader          bool               `json:"has_leader"`
	Term               uint64             `json:"term"`
	ReplicationMaxLag  float64            `json:"replication_max_lag"`
	CommitApplyLag     float64            `json:"commit_apply_lag"`
	WALBytes           float64            `json:"wal_bytes"`
	WALFailuresDelta   float64            `json:"wal_failures_delta"`
	ElectionsDelta     float64            `json:"elections_delta"`
	LeaderChangesDelta float64            `json:"leader_changes_delta"`
	StorageKeys        float64            `json:"storage_keys"`
	StorageValueBytes  float64            `json:"storage_value_bytes"`
	PendingIntents     float64            `json:"pending_intents"`
	OpLatencyEWMAms    float64            `json:"op_latency_ewma_ms"`
	OpsErrorsDelta     float64            `json:"ops_errors_delta"`
	BackupFailures     float64            `json:"backup_failures"`
	Metrics            map[string]float64 `json:"metrics,omitempty"`
}

// ShardImbalanceSummary quantifies distribution skew across cluster shards.
type ShardImbalanceSummary struct {
	ShardCount        int                `json:"shard_count"`
	KeysByShard       map[string]float64 `json:"keys_by_shard,omitempty"`
	BytesByShard      map[string]float64 `json:"bytes_by_shard,omitempty"`
	MaxToMeanKeyRatio float64            `json:"max_to_mean_key_ratio"`
	HottestShardID    string             `json:"hottest_shard_id,omitempty"`
	Imbalanced        bool               `json:"imbalanced"`
}

// GatewaySignals captures cluster-scoped gateway health & routing telemetry.
type GatewaySignals struct {
	Present             bool    `json:"present"`
	ShardsTotal         float64 `json:"shards_total"`
	ShardsAvailable     float64 `json:"shards_available"`
	ShardsStale         float64 `json:"shards_stale"`
	KVLatencyMs         float64 `json:"kv_latency_ms"`
	XTxnLatencyMs       float64 `json:"xtxn_latency_ms"`
	RoutingErrorsDelta  float64 `json:"routing_errors_delta"`
	StaleTopoRejects    float64 `json:"stale_topology_rejects_delta"`
	FencedWritesDelta   float64 `json:"fenced_writes_delta"`
	PendingXTxns        float64 `json:"pending_xtxns"`
	TopologyVersion     uint64  `json:"topology_version,omitempty"`
}

// ClusterSnapshot is the unified federated telemetry + metadata snapshot for a cluster.
type ClusterSnapshot struct {
	OrgID               string                          `json:"org_id"`
	ClusterID           string                          `json:"cluster_id"`
	ClusterName         string                          `json:"cluster_name"`
	ObservedHealth      string                          `json:"observed_health"`
	HealthScore         float64                         `json:"health_score"`
	WindowStart         time.Time                       `json:"window_start"`
	WindowEnd           time.Time                       `json:"window_end"`
	DataQuality         DataQuality                     `json:"data_quality"`
	Nodes               []NodeSignalSummary             `json:"nodes"`
	Gateway             GatewaySignals                  `json:"gateway"`
	ShardImbalance      ShardImbalanceSummary           `json:"shard_imbalance"`
	ActiveAlertsCount   int                             `json:"active_alerts_count"`
	CriticalAlertsCount int                             `json:"critical_alerts_count"`
	RecentOps           []repository.ClusterOperation   `json:"recent_ops,omitempty"`
	RecentMigrations    []repository.ShardMigration     `json:"recent_migrations,omitempty"`
	RecentBackups       []repository.BackupRecord       `json:"recent_backups,omitempty"`
	RecentAlerts        []repository.AlertTransitionRecord `json:"recent_alert_transitions,omitempty"`
	ActiveMaintenance   string                          `json:"active_maintenance,omitempty"`
	AlgoVersion         string                          `json:"algo_version"`
}

// ClusterOverviewItem summarizes fleet intelligence status for one cluster.
type ClusterOverviewItem struct {
	ClusterID           string      `json:"cluster_id"`
	ClusterName         string      `json:"cluster_name"`
	ObservedHealth      string      `json:"observed_health"`
	HealthScore         float64     `json:"health_score"`
	ActiveAnomalies     int         `json:"active_anomalies"`
	CriticalFindings    int         `json:"critical_findings"`
	ForecastRisks       int         `json:"forecast_risks"`
	LatestRootCause     string      `json:"latest_root_cause,omitempty"`
	DataQuality         DataQuality `json:"data_quality"`
}

// FleetOverviewResponse backs GET /api/v2/intelligence/overview.
type FleetOverviewResponse struct {
	OrgID                 string                         `json:"org_id"`
	GeneratedAt           time.Time                      `json:"generated_at"`
	AlgoVersion           string                         `json:"algo_version"`
	ClusterCount          int                            `json:"cluster_count"`
	HealthyClusters       int                            `json:"healthy_clusters"`
	DegradedClusters      int                            `json:"degraded_clusters"`
	ActiveAnomalies       int                            `json:"active_anomalies"`
	CriticalFindingsCount int                            `json:"critical_findings_count"`
	ForecastRisksCount    int                            `json:"forecast_risks_count"`
	Clusters              []ClusterOverviewItem          `json:"clusters"`
	TopFindings           []repository.IntelligenceFinding `json:"top_findings"`
	TopForecastRisks      []repository.IntelligenceForecast `json:"top_forecast_risks"`
}

// InvestigationRequest specifies scope for an on-demand RCA run.
type InvestigationRequest struct {
	ClusterID  string    `json:"cluster_id"`
	NodeID     string    `json:"node_id,omitempty"`
	ShardID    string    `json:"shard_id,omitempty"`
	WindowFrom time.Time `json:"window_from,omitempty"`
	WindowTo   time.Time `json:"window_to,omitempty"`
	Trigger    string    `json:"trigger,omitempty"`
}

// AlternativeHypothesis offers rival explanations alongside why confidence differed.
type AlternativeHypothesis struct {
	Hypothesis string  `json:"hypothesis"`
	Confidence float64 `json:"confidence"`
	Rationale  string  `json:"rationale"`
}

// InvestigationDetail bundles a persisted investigation with its normalized evidence rows.
type InvestigationDetail struct {
	Investigation       repository.IntelligenceInvestigation `json:"investigation"`
	Evidence            []repository.IntelligenceEvidence    `json:"evidence"`
	AffectedComponents  []string                             `json:"affected_components"`
	AlternativeHypotheses []AlternativeHypothesis            `json:"alternative_hypotheses"`
	Recommendations     []string                             `json:"recommendations"`
	DataQuality         DataQuality                          `json:"data_quality"`
}

// QueryRequest submits an evidence-grounded operational question.
type QueryRequest struct {
	ClusterID string `json:"cluster_id,omitempty"`
	Question  string `json:"question"`
}

// EvidenceRef links an assistant claim back to an observed metric/event/investigation ID.
type EvidenceRef struct {
	SourceType string    `json:"source_type"`
	SourceID   string    `json:"source_id,omitempty"`
	MetricName string    `json:"metric_name,omitempty"`
	ObservedAt time.Time `json:"observed_at,omitempty"`
	Summary    string    `json:"summary"`
}

// QueryResponse returns an audited, bounded, non-mutating operational answer.
type QueryResponse struct {
	QueryID       string        `json:"query_id"`
	OrgID         string        `json:"org_id"`
	ClusterID     string        `json:"cluster_id,omitempty"`
	Question      string        `json:"question"`
	Intent        string        `json:"intent"`
	Status        string        `json:"status"` // answered | insufficient_data | rejected
	Answer        string        `json:"answer"`
	Confidence    float64       `json:"confidence"`
	FreshnessSec  int64         `json:"freshness_sec"`
	CoverageRatio float64       `json:"coverage_ratio"`
	Evidence      []EvidenceRef `json:"evidence"`
	MissingInfo   []string      `json:"missing_info,omitempty"`
	AlgoVersion   string        `json:"algo_version"`
	AnsweredAt    time.Time     `json:"answered_at"`
}

// Explainer is an optional external summarization abstraction (core works deterministically without it).
type Explainer interface {
	Available() bool
	Summarize(ctx context.Context, prompt string, evidenceSummary string) (string, error)
}

var secretSubstrings = []string{
	"secret", "password", "passwd", "token", "bearer ", "authorization", "private_key", "api_key", "apikey",
}

// RedactSensitive strips credential-like strings from text stored or returned by intelligence endpoints.
func RedactSensitive(in string) string {
	s := strings.TrimSpace(in)
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)
	for _, needle := range secretSubstrings {
		if strings.Contains(lower, needle) {
			return "[redacted sensitive pattern]"
		}
	}
	return s
}
