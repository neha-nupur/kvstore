package repository

import (
	"context"
	"time"
)

// IntelligenceBaseline stores statistical baseline parameters per series/window.
type IntelligenceBaseline struct {
	ID          string    `json:"id"`
	OrgID       string    `json:"org_id"`
	ClusterID   string    `json:"cluster_id"`
	SenderID    string    `json:"sender_id"`
	ShardID     string    `json:"shard_id"`
	MetricName  string    `json:"metric_name"`
	WindowLabel string    `json:"window_label"`
	SampleCount int64     `json:"sample_count"`
	MeanVal     float64   `json:"mean_val"`
	StdDevVal   float64   `json:"stddev_val"`
	MedianVal   float64   `json:"median_val"`
	MADVal      float64   `json:"mad_val"`
	EWMAVal     float64   `json:"ewma_val"`
	AlgoVersion string    `json:"algo_version"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// IntelligenceEvaluationRun audits a periodic or on-demand anomaly/correlation evaluation.
type IntelligenceEvaluationRun struct {
	ID              string    `json:"id"`
	OrgID           string    `json:"org_id"`
	ClusterID       string    `json:"cluster_id"`
	RunKind         string    `json:"run_kind"`
	Status          string    `json:"status"`
	WindowStart     time.Time `json:"window_start"`
	WindowEnd       time.Time `json:"window_end"`
	CoverageRatio   float64   `json:"coverage_ratio"`
	FindingsCreated int       `json:"findings_created"`
	CorrelationsNew int       `json:"correlations_new"`
	DurationMs      int64     `json:"duration_ms"`
	AlgoVersion     string    `json:"algo_version"`
	Summary         string    `json:"summary"`
	CreatedAt       time.Time `json:"created_at"`
}

// IntelligenceFinding represents a persisted federated anomaly or distributed risk finding.
type IntelligenceFinding struct {
	ID               string     `json:"id"`
	OrgID            string     `json:"org_id"`
	ClusterID        string     `json:"cluster_id"`
	FindingKey       string     `json:"finding_key"`
	FindingType      string     `json:"finding_type"`
	MetricName       string     `json:"metric_name"`
	NodeID           string     `json:"node_id,omitempty"`
	ShardID          string     `json:"shard_id,omitempty"`
	Detector         string     `json:"detector"`
	Severity         string     `json:"severity"`
	EpistemicState   string     `json:"epistemic_state"`
	ObservedVal      float64    `json:"observed_val"`
	BaselineVal      float64    `json:"baseline_val"`
	DeviationScore   float64    `json:"deviation_score"`
	Sustained        bool       `json:"sustained"`
	SuppressedReason string     `json:"suppressed_reason,omitempty"`
	Title            string     `json:"title"`
	Summary          string     `json:"summary"`
	EvidenceJSON     string     `json:"evidence_json"`
	WindowStart      time.Time  `json:"window_start"`
	WindowEnd        time.Time  `json:"window_end"`
	CooldownUntil    *time.Time `json:"cooldown_until,omitempty"`
	AlgoVersion      string     `json:"algo_version"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

// IntelligenceCorrelation represents a persisted cross-component event/signal correlation.
type IntelligenceCorrelation struct {
	ID              string    `json:"id"`
	OrgID           string    `json:"org_id"`
	ClusterID       string    `json:"cluster_id"`
	CorrelationKey  string    `json:"correlation_key"`
	RuleName        string    `json:"rule_name"`
	CauseType       string    `json:"cause_type"`
	EffectType      string    `json:"effect_type"`
	NodeID          string    `json:"node_id,omitempty"`
	ShardID         string    `json:"shard_id,omitempty"`
	EpistemicState  string    `json:"epistemic_state"`
	Confidence      float64   `json:"confidence"`
	SkewToleranceMs int64     `json:"skew_tolerance_ms"`
	Summary         string    `json:"summary"`
	EvidenceJSON    string    `json:"evidence_json"`
	WindowStart     time.Time `json:"window_start"`
	WindowEnd       time.Time `json:"window_end"`
	AlgoVersion     string    `json:"algo_version"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// IntelligenceInvestigation stores a reproducible distributed RCA investigation record.
type IntelligenceInvestigation struct {
	ID                  string    `json:"id"`
	OrgID               string    `json:"org_id"`
	ClusterID           string    `json:"cluster_id"`
	NodeID              string    `json:"node_id,omitempty"`
	ShardID             string    `json:"shard_id,omitempty"`
	TriggerSource       string    `json:"trigger_source"`
	ActorID             string    `json:"actor_id,omitempty"`
	Status              string    `json:"status"`
	WindowStart         time.Time `json:"window_start"`
	WindowEnd           time.Time `json:"window_end"`
	PrimaryFinding      string    `json:"primary_finding"`
	SuspectedRootCause  string    `json:"suspected_root_cause"`
	Confidence          float64   `json:"confidence"`
	DataCoverageRatio   float64   `json:"data_coverage_ratio"`
	FreshnessSec        int64     `json:"freshness_sec"`
	AffectedJSON        string    `json:"affected_json"`
	RelatedEventsJSON   string    `json:"related_events_json"`
	AlternativesJSON    string    `json:"alternatives_json"`
	RecommendationsJSON string    `json:"recommendations_json"`
	DataQualityJSON     string    `json:"data_quality_json"`
	AlgoVersion         string    `json:"algo_version"`
	CreatedAt           time.Time `json:"created_at"`
}

// IntelligenceEvidence stores an individual piece of evidence linked to an investigation.
type IntelligenceEvidence struct {
	ID              string    `json:"id"`
	InvestigationID string    `json:"investigation_id"`
	OrgID           string    `json:"org_id"`
	ClusterID       string    `json:"cluster_id"`
	SourceType      string    `json:"source_type"`
	SourceID        string    `json:"source_id,omitempty"`
	ObservedAt      time.Time `json:"observed_at"`
	MetricName      string    `json:"metric_name,omitempty"`
	ObservedVal     float64   `json:"observed_val"`
	Weight          float64   `json:"weight"`
	Summary         string    `json:"summary"`
	MetadataJSON    string    `json:"metadata_json"`
}

// IntelligenceForecast stores a bounded predictive trend forecast.
type IntelligenceForecast struct {
	ID               string    `json:"id"`
	OrgID            string    `json:"org_id"`
	ClusterID        string    `json:"cluster_id"`
	TargetMetric     string    `json:"target_metric"`
	ScopeType        string    `json:"scope_type"`
	ScopeID          string    `json:"scope_id,omitempty"`
	HorizonHours     int       `json:"horizon_hours"`
	CurrentVal       float64   `json:"current_val"`
	ProjectedVal     float64   `json:"projected_val"`
	LowerBound       float64   `json:"lower_bound"`
	UpperBound       float64   `json:"upper_bound"`
	SlopePerHour     float64   `json:"slope_per_hour"`
	RSquared         float64   `json:"r_squared"`
	SampleCount      int       `json:"sample_count"`
	InsufficientData bool      `json:"insufficient_data"`
	Unit             string    `json:"unit"`
	AssumptionsJSON  string    `json:"assumptions_json"`
	Recommendation   string    `json:"recommendation"`
	AlgoVersion      string    `json:"algo_version"`
	ComputedAt       time.Time `json:"computed_at"`
}

// IntelligenceQueryRecord stores an evidence-grounded NL assistant query audit entry.
type IntelligenceQueryRecord struct {
	ID               string    `json:"id"`
	OrgID            string    `json:"org_id"`
	ClusterID        string    `json:"cluster_id,omitempty"`
	ActorID          string    `json:"actor_id,omitempty"`
	Question         string    `json:"question"`
	Intent           string    `json:"intent"`
	Status           string    `json:"status"`
	Confidence       float64   `json:"confidence"`
	FreshnessSec     int64     `json:"freshness_sec"`
	CoverageRatio    float64   `json:"coverage_ratio"`
	AnswerSummary    string    `json:"answer_summary"`
	EvidenceRefsJSON string    `json:"evidence_refs_json"`
	MissingInfoJSON  string    `json:"missing_info_json"`
	CreatedAt        time.Time `json:"created_at"`
}

// IntelligenceRepository persists federated intelligence state across SQLite & PostgreSQL.
type IntelligenceRepository interface {
	UpsertBaseline(ctx context.Context, b IntelligenceBaseline) (IntelligenceBaseline, error)
	ListBaselines(ctx context.Context, orgID, clusterID, metricName string, limit int) ([]IntelligenceBaseline, error)
	RecordEvaluationRun(ctx context.Context, r IntelligenceEvaluationRun) (IntelligenceEvaluationRun, error)
	UpsertFinding(ctx context.Context, f IntelligenceFinding) (IntelligenceFinding, bool, error)
	ListFindings(ctx context.Context, orgID, clusterID, severity string, limit, offset int) ([]IntelligenceFinding, error)
	UpsertCorrelation(ctx context.Context, c IntelligenceCorrelation) (IntelligenceCorrelation, bool, error)
	ListCorrelations(ctx context.Context, orgID, clusterID string, limit, offset int) ([]IntelligenceCorrelation, error)
	CreateInvestigation(ctx context.Context, inv IntelligenceInvestigation, ev []IntelligenceEvidence) (IntelligenceInvestigation, error)
	ListInvestigations(ctx context.Context, orgID, clusterID string, limit, offset int) ([]IntelligenceInvestigation, error)
	GetInvestigation(ctx context.Context, orgID, id string) (IntelligenceInvestigation, []IntelligenceEvidence, error)
	UpsertForecast(ctx context.Context, f IntelligenceForecast) (IntelligenceForecast, error)
	ListForecasts(ctx context.Context, orgID, clusterID string, limit int) ([]IntelligenceForecast, error)
	RecordQueryHistory(ctx context.Context, q IntelligenceQueryRecord) (IntelligenceQueryRecord, error)
	ListQueryHistory(ctx context.Context, orgID, clusterID string, limit, offset int) ([]IntelligenceQueryRecord, error)
	PurgeIntelligenceBefore(ctx context.Context, cutoff time.Time) (int64, error)
}
