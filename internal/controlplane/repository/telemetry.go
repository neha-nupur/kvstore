package repository

import (
	"context"
	"time"
)

// TelemetrySeriesRecord tracks an active metric series bounded by tenant/cluster cardinality caps.
type TelemetrySeriesRecord struct {
	ID         string    `json:"id"`
	OrgID      string    `json:"org_id"`
	ClusterID  string    `json:"cluster_id"`
	SenderID   string    `json:"sender_id"`
	ShardID    string    `json:"shard_id"`
	MetricName string    `json:"metric_name"`
	MetricKind string    `json:"metric_kind"`
	Unit       string    `json:"unit"`
	LabelsJSON string    `json:"labels_json"`
	SeriesHash string    `json:"series_hash"`
	LastSeenAt time.Time `json:"last_seen_at"`
	CreatedAt  time.Time `json:"created_at"`
}

// TelemetrySampleRecord represents a persisted metric observation in milliseconds since epoch.
type TelemetrySampleRecord struct {
	ID          string    `json:"id"`
	OrgID       string    `json:"org_id"`
	ClusterID   string    `json:"cluster_id"`
	SeriesID    string    `json:"series_id"`
	SenderID    string    `json:"sender_id"`
	ShardID     string    `json:"shard_id"`
	MetricName  string    `json:"metric_name"`
	MetricKind  string    `json:"metric_kind"`
	Unit        string    `json:"unit"`
	LabelsJSON  string    `json:"labels_json"`
	Value       float64   `json:"value"`
	SampleCount uint64    `json:"sample_count,omitempty"`
	SampleSum   float64   `json:"sample_sum,omitempty"`
	MinVal      float64   `json:"min_val,omitempty"`
	MaxVal      float64   `json:"max_val,omitempty"`
	BucketsJSON string    `json:"buckets_json,omitempty"`
	TsMs        int64     `json:"ts_ms"`
	ReceivedAt  time.Time `json:"received_at"`
}

// TelemetryAggregateRecord represents a time-bucketed rollup (`1m`, `5m`, `1h`, `1d`).
type TelemetryAggregateRecord struct {
	ID            string    `json:"id"`
	OrgID         string    `json:"org_id"`
	ClusterID     string    `json:"cluster_id"`
	SeriesID      string    `json:"series_id"`
	Resolution    string    `json:"resolution"`
	BucketStartMs int64     `json:"bucket_start_ms"`
	MetricName    string    `json:"metric_name"`
	MetricKind    string    `json:"metric_kind"`
	Unit          string    `json:"unit"`
	SampleCount   int64     `json:"sample_count"`
	AvgVal        float64   `json:"avg_val"`
	MinVal        float64   `json:"min_val"`
	MaxVal        float64   `json:"max_val"`
	LastVal       float64   `json:"last_val"`
	DeltaVal      float64   `json:"delta_val"`
	RatePerSec    float64   `json:"rate_per_sec"`
	HistCount     int64     `json:"hist_count"`
	HistSum       float64   `json:"hist_sum"`
	BucketsJSON   string    `json:"buckets_json"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// TelemetryRetentionPolicy configures tenant-scoped raw, rollup, and alert history retention.
type TelemetryRetentionPolicy struct {
	ID                        string    `json:"id"`
	OrgID                     string    `json:"org_id"`
	RawRetentionHours         int       `json:"raw_retention_hours"`
	Agg1mRetentionDays        int       `json:"agg_1m_retention_days"`
	Agg1hRetentionDays        int       `json:"agg_1h_retention_days"`
	AlertHistoryRetentionDays int       `json:"alert_history_retention_days"`
	UpdatedBy                 string    `json:"updated_by,omitempty"`
	UpdatedAt                 time.Time `json:"updated_at"`
}

// TelemetryIngestionState tracks per-sender delivery sequence, batch dedup, and errors.
type TelemetryIngestionState struct {
	SenderKey        string    `json:"sender_key"`
	OrgID            string    `json:"org_id"`
	ClusterID        string    `json:"cluster_id"`
	SenderID         string    `json:"sender_id"`
	SenderRole       string    `json:"sender_role"`
	LastSequence     uint64    `json:"last_sequence"`
	LastBatchID      string    `json:"last_batch_id"`
	LastSeenAt       time.Time `json:"last_seen_at"`
	BatchesAccepted  int64     `json:"batches_accepted"`
	DuplicateBatches int64     `json:"duplicate_batches"`
	SamplesAccepted  int64     `json:"samples_accepted"`
	SamplesRejected  int64     `json:"samples_rejected"`
	LastError        string    `json:"last_error,omitempty"`
}

// NotificationWebhook configures an SSRF-protected signed webhook delivery target.
type NotificationWebhook struct {
	ID               string     `json:"id"`
	OrgID            string     `json:"org_id"`
	Name             string     `json:"name"`
	TargetURL        string     `json:"target_url"`
	SecretCiphertext string     `json:"-"`
	SecretHint       string     `json:"secret_hint,omitempty"`
	Enabled          bool       `json:"enabled"`
	LastDeliveryAt   *time.Time `json:"last_delivery_at,omitempty"`
	LastStatus       string     `json:"last_status,omitempty"`
	LastError        string     `json:"last_error,omitempty"`
	CreatedBy        string     `json:"created_by,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

// AlertRule defines a persisted threshold rule scoped to an org and cluster.
type AlertRule struct {
	ID              string    `json:"id"`
	OrgID           string    `json:"org_id"`
	ClusterID       string    `json:"cluster_id"`
	Name            string    `json:"name"`
	Description     string    `json:"description,omitempty"`
	MetricName      string    `json:"metric_name"`
	Operator        string    `json:"operator"` // gt | gte | lt | lte | eq
	Threshold       float64   `json:"threshold"`
	EvalIntervalSec int       `json:"eval_interval_sec"`
	ForDurationSec  int       `json:"for_duration_sec"`
	Severity        string    `json:"severity"` // info | warning | critical
	ShardID         string    `json:"shard_id,omitempty"`
	NodeID          string    `json:"node_id,omitempty"`
	CooldownSec     int       `json:"cooldown_sec"`
	Enabled         bool      `json:"enabled"`
	WebhookID       string    `json:"webhook_id,omitempty"`
	CreatedBy       string    `json:"created_by,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// AlertRecord tracks an active or resolved alert incident across lifecycle states.
type AlertRecord struct {
	ID              string     `json:"id"`
	OrgID           string     `json:"org_id"`
	ClusterID       string     `json:"cluster_id"`
	RuleID          string     `json:"rule_id"`
	RuleName        string     `json:"rule_name"`
	ResourceKey     string     `json:"resource_key"`
	State           string     `json:"state"` // pending | firing | resolved | silenced
	Severity        string     `json:"severity"`
	MetricName      string     `json:"metric_name"`
	ObservedVal     float64    `json:"observed_val"`
	Threshold       float64    `json:"threshold"`
	Summary         string     `json:"summary"`
	FirstSeenAt     time.Time  `json:"first_seen_at"`
	PendingSince    *time.Time `json:"pending_since,omitempty"`
	FiredAt         *time.Time `json:"fired_at,omitempty"`
	ResolvedAt      *time.Time `json:"resolved_at,omitempty"`
	SilencedUntil   *time.Time `json:"silenced_until,omitempty"`
	SilenceReason   string     `json:"silence_reason,omitempty"`
	LastEvaluatedAt time.Time  `json:"last_evaluated_at"`
	LastNotifiedAt  *time.Time `json:"last_notified_at,omitempty"`
	NotifyStatus    string     `json:"notify_status"`
	NotifyAttempts  int        `json:"notify_attempts"`
	LastNotifyError string     `json:"last_notify_error,omitempty"`
}

// AlertTransitionRecord is an immutable audit history entry of alert lifecycle transitions.
type AlertTransitionRecord struct {
	ID          string    `json:"id"`
	AlertID     string    `json:"alert_id"`
	OrgID       string    `json:"org_id"`
	ClusterID   string    `json:"cluster_id"`
	RuleID      string    `json:"rule_id"`
	FromState   string    `json:"from_state"`
	ToState     string    `json:"to_state"`
	ObservedVal float64   `json:"observed_val"`
	Threshold   float64   `json:"threshold"`
	Message     string    `json:"message"`
	ActorID     string    `json:"actor_id,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// TelemetryIngestInput carries validated samples from one sender batch into persistent storage.
type TelemetryIngestInput struct {
	OrgID      string
	ClusterID  string
	SenderID   string
	SenderRole string
	ShardID    string
	BatchID    string
	Sequence   uint64
	SentAt     time.Time
	ReceivedAt time.Time
	MaxSeries  int
	Samples    []TelemetrySampleRecord
}

// TelemetryIngestOutcome reports transactional batch ingestion and duplicate detection results.
type TelemetryIngestOutcome struct {
	Duplicate       bool `json:"duplicate"`
	SamplesAccepted int  `json:"samples_accepted"`
	SamplesRejected int  `json:"samples_rejected"`
	SeriesCount     int  `json:"series_count"`
}

// TelemetryQueryFilter bounds time-series queries strictly inside a tenant scope.
type TelemetryQueryFilter struct {
	OrgID      string
	ClusterID  string
	MetricName string
	SenderID   string
	ShardID    string
	Resolution string // raw | 1m | 5m | 1h | 1d
	StartMs    int64
	EndMs      int64
	Limit      int
}

// RetentionCleanupStats reports bounded deletion counts per telemetry/alert history table.
type RetentionCleanupStats struct {
	RawSamplesDeleted   int64 `json:"raw_samples_deleted"`
	AggregatesDeleted   int64 `json:"aggregates_deleted"`
	BatchesDeleted      int64 `json:"batches_deleted"`
	AlertHistoryDeleted int64 `json:"alert_history_deleted"`
}

// TelemetryRepository manages persistent telemetry samples, rollups, retention, alert rules,
// alert incident lifecycle transitions, and notification webhooks.
type TelemetryRepository interface {
	IngestTelemetryBatch(ctx context.Context, in TelemetryIngestInput) (TelemetryIngestOutcome, error)
	ListTelemetrySeries(ctx context.Context, orgID, clusterID, metricName string, limit int) ([]TelemetrySeriesRecord, error)
	QueryRawTelemetrySamples(ctx context.Context, f TelemetryQueryFilter) ([]TelemetrySampleRecord, error)
	QueryTelemetryAggregates(ctx context.Context, f TelemetryQueryFilter) ([]TelemetryAggregateRecord, error)
	ComputeRollupsForWindow(ctx context.Context, orgID, clusterID, resolution string, bucketStartMs, bucketEndMs int64) (int, error)
	ListIngestionStates(ctx context.Context, orgID, clusterID string) ([]TelemetryIngestionState, error)

	GetRetentionPolicy(ctx context.Context, orgID string) (TelemetryRetentionPolicy, error)
	UpsertRetentionPolicy(ctx context.Context, p TelemetryRetentionPolicy) (TelemetryRetentionPolicy, error)
	RunTelemetryRetentionCleanup(ctx context.Context, orgID string, now time.Time, batchLimit int) (RetentionCleanupStats, error)
	ListTelemetryOrgIDs(ctx context.Context) ([]string, error)

	CreateAlertRule(ctx context.Context, r AlertRule) (AlertRule, error)
	UpdateAlertRule(ctx context.Context, r AlertRule) (AlertRule, error)
	GetAlertRule(ctx context.Context, orgID, ruleID string) (AlertRule, error)
	ListAlertRules(ctx context.Context, orgID, clusterID string, onlyEnabled bool) ([]AlertRule, error)
	ListAllEnabledAlertRules(ctx context.Context) ([]AlertRule, error)

	GetAlert(ctx context.Context, orgID, alertID string) (AlertRecord, error)
	GetAlertByRuleResource(ctx context.Context, orgID, ruleID, resourceKey string) (AlertRecord, error)
	ListAlerts(ctx context.Context, orgID, clusterID, state string, limit int) ([]AlertRecord, error)
	SaveAlertWithTransition(ctx context.Context, alert AlertRecord, transition *AlertTransitionRecord) (AlertRecord, error)
	ListAlertHistory(ctx context.Context, orgID, clusterID, alertID string, limit int) ([]AlertTransitionRecord, error)

	CreateNotificationWebhook(ctx context.Context, w NotificationWebhook) (NotificationWebhook, error)
	GetNotificationWebhook(ctx context.Context, orgID, webhookID string) (NotificationWebhook, error)
	ListNotificationWebhooks(ctx context.Context, orgID string) ([]NotificationWebhook, error)
	UpdateNotificationWebhookDelivery(ctx context.Context, orgID, webhookID, status, lastErr string, deliveredAt time.Time) error
	DeleteNotificationWebhook(ctx context.Context, orgID, webhookID string) error
}
