package telemetry

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/repository"
)

const (
	AlertStatePending  = "pending"
	AlertStateFiring   = "firing"
	AlertStateResolved = "resolved"
	AlertStateSilenced = "silenced"
)

func ValidateAlertOperator(op string) bool {
	switch op {
	case "gt", "gte", "lt", "lte", "eq":
		return true
	default:
		return false
	}
}

func ValidateAlertSeverity(sev string) bool {
	switch sev {
	case "info", "warning", "critical":
		return true
	default:
		return false
	}
}

func matchesThreshold(val float64, op string, threshold float64) bool {
	switch op {
	case "gt":
		return val > threshold
	case "gte":
		return val >= threshold
	case "lt":
		return val < threshold
	case "lte":
		return val <= threshold
	case "eq":
		return val == threshold
	default:
		return false
	}
}

func (s *Service) CreateAlertRule(ctx context.Context, orgID, actorID string, r repository.AlertRule) (repository.AlertRule, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, r.ClusterID); err != nil {
		return repository.AlertRule{}, err
	}
	if strings.TrimSpace(r.Name) == "" || strings.TrimSpace(r.MetricName) == "" {
		return repository.AlertRule{}, fmt.Errorf("%w: name and metric_name are required", repository.ErrValidation)
	}
	if !ValidateAlertOperator(r.Operator) {
		return repository.AlertRule{}, fmt.Errorf("%w: unsupported operator %q", repository.ErrValidation, r.Operator)
	}
	if r.Severity == "" {
		r.Severity = "warning"
	}
	if !ValidateAlertSeverity(r.Severity) {
		return repository.AlertRule{}, fmt.Errorf("%w: unsupported severity %q", repository.ErrValidation, r.Severity)
	}
	if r.EvalIntervalSec <= 0 {
		r.EvalIntervalSec = 30
	}
	if r.CooldownSec <= 0 {
		r.CooldownSec = 300
	}
	if r.WebhookID != "" {
		if _, err := s.repo.GetNotificationWebhook(ctx, orgID, r.WebhookID); err != nil {
			return repository.AlertRule{}, fmt.Errorf("%w: webhook_id invalid: %v", repository.ErrValidation, err)
		}
	}
	r.OrgID = orgID
	r.CreatedBy = actorID
	saved, err := s.repo.CreateAlertRule(ctx, r)
	if err == nil && s.audit != nil {
		meta, _ := json.Marshal(map[string]any{"rule_id": saved.ID, "name": saved.Name, "metric": saved.MetricName})
		_ = s.audit.AppendAuditEvent(ctx, repository.AuditEvent{
			OrgID: orgID, ActorUserID: actorID, EventType: "alerts.rule.created",
			ResourceType: "alert_rule", ResourceID: saved.ID, Outcome: "success", MetadataJSON: string(meta),
		})
	}
	return saved, err
}

func (s *Service) UpdateAlertRule(ctx context.Context, orgID, ruleID, actorID string, patch repository.AlertRule) (repository.AlertRule, error) {
	cur, err := s.repo.GetAlertRule(ctx, orgID, ruleID)
	if err != nil {
		return repository.AlertRule{}, err
	}
	if strings.TrimSpace(patch.Name) != "" {
		cur.Name = patch.Name
	}
	if patch.Description != "" {
		cur.Description = patch.Description
	}
	if strings.TrimSpace(patch.MetricName) != "" {
		cur.MetricName = patch.MetricName
	}
	if strings.TrimSpace(patch.Operator) != "" {
		if !ValidateAlertOperator(patch.Operator) {
			return repository.AlertRule{}, fmt.Errorf("%w: invalid operator", repository.ErrValidation)
		}
		cur.Operator = patch.Operator
	}
	if patch.Severity != "" {
		if !ValidateAlertSeverity(patch.Severity) {
			return repository.AlertRule{}, fmt.Errorf("%w: invalid severity", repository.ErrValidation)
		}
		cur.Severity = patch.Severity
	}
	cur.Threshold = patch.Threshold
	if patch.ForDurationSec >= 0 {
		cur.ForDurationSec = patch.ForDurationSec
	}
	if patch.CooldownSec > 0 {
		cur.CooldownSec = patch.CooldownSec
	}
	cur.Enabled = patch.Enabled
	if patch.WebhookID != "" {
		if _, err := s.repo.GetNotificationWebhook(ctx, orgID, patch.WebhookID); err != nil {
			return repository.AlertRule{}, err
		}
		cur.WebhookID = patch.WebhookID
	}

	updated, err := s.repo.UpdateAlertRule(ctx, cur)
	if err == nil && s.audit != nil {
		meta, _ := json.Marshal(map[string]any{"rule_id": updated.ID, "enabled": updated.Enabled})
		_ = s.audit.AppendAuditEvent(ctx, repository.AuditEvent{
			OrgID: orgID, ActorUserID: actorID, EventType: "alerts.rule.updated",
			ResourceType: "alert_rule", ResourceID: updated.ID, Outcome: "success", MetadataJSON: string(meta),
		})
	}
	return updated, err
}

func (s *Service) SilenceAlert(ctx context.Context, orgID, alertID, actorID string, duration time.Duration, reason string) (repository.AlertRecord, error) {
	if duration <= 0 || duration > 7*24*time.Hour {
		return repository.AlertRecord{}, fmt.Errorf("%w: silence duration must be between 1s and 7d", repository.ErrValidation)
	}
	cur, err := s.repo.GetAlert(ctx, orgID, alertID)
	if err != nil {
		return repository.AlertRecord{}, err
	}
	now := time.Now().UTC()
	until := now.Add(duration)
	prevState := cur.State
	cur.State = AlertStateSilenced
	cur.SilencedUntil = &until
	cur.SilenceReason = strings.TrimSpace(reason)
	cur.LastEvaluatedAt = now

	saved, err := s.repo.SaveAlertWithTransition(ctx, cur, &repository.AlertTransitionRecord{
		AlertID: cur.ID, OrgID: orgID, ClusterID: cur.ClusterID, RuleID: cur.RuleID,
		FromState: prevState, ToState: AlertStateSilenced, ObservedVal: cur.ObservedVal, Threshold: cur.Threshold,
		Message: "Silenced until " + until.Format(time.RFC3339) + ": " + cur.SilenceReason, ActorID: actorID, CreatedAt: now,
	})
	if err == nil && s.audit != nil {
		meta, _ := json.Marshal(map[string]any{"alert_id": saved.ID, "until": until.Format(time.RFC3339)})
		_ = s.audit.AppendAuditEvent(ctx, repository.AuditEvent{
			OrgID: orgID, ActorUserID: actorID, EventType: "alerts.silenced",
			ResourceType: "alert", ResourceID: saved.ID, Outcome: "success", MetadataJSON: string(meta),
		})
	}
	return saved, err
}

// CreateNotificationWebhook validates target URL against SSRF policy and encrypts signing secret via SecretBox.
func (s *Service) CreateNotificationWebhook(ctx context.Context, orgID, actorID, name, targetURL, rawSecret string) (repository.NotificationWebhook, error) {
	if strings.TrimSpace(name) == "" || strings.TrimSpace(targetURL) == "" {
		return repository.NotificationWebhook{}, fmt.Errorf("%w: name and target_url are required", repository.ErrValidation)
	}
	u, err := dataplane.ValidateEndpointURL(targetURL)
	if err != nil {
		return repository.NotificationWebhook{}, fmt.Errorf("%w: %v", repository.ErrValidation, err)
	}
	if err := dataplane.ValidateHostIPPolicy(ctx, u.Hostname(), s.opts.WebhookPolicy); err != nil {
		return repository.NotificationWebhook{}, fmt.Errorf("%w: %v", repository.ErrValidation, err)
	}
	var cipher, hint string
	if strings.TrimSpace(rawSecret) != "" {
		rawSecret = strings.TrimSpace(rawSecret)
		hint = "***" + rawSecret[maxInt(0, len(rawSecret)-4):]
		if s.secretBox != nil {
			enc, err := s.secretBox.Encrypt(rawSecret)
			if err != nil {
				return repository.NotificationWebhook{}, err
			}
			cipher = enc
		} else {
			cipher = rawSecret
		}
	}
	saved, err := s.repo.CreateNotificationWebhook(ctx, repository.NotificationWebhook{
		OrgID:            orgID,
		Name:             strings.TrimSpace(name),
		TargetURL:        u.String(),
		SecretCiphertext: cipher,
		SecretHint:       hint,
		Enabled:          true,
		CreatedBy:        actorID,
	})
	if err == nil && s.audit != nil {
		meta, _ := json.Marshal(map[string]any{"webhook_id": saved.ID, "name": saved.Name})
		_ = s.audit.AppendAuditEvent(ctx, repository.AuditEvent{
			OrgID: orgID, ActorUserID: actorID, EventType: "alerts.webhook.created",
			ResourceType: "notification_webhook", ResourceID: saved.ID, Outcome: "success", MetadataJSON: string(meta),
		})
	}
	return saved, err
}

func (s *Service) EvaluateAlerts(ctx context.Context, now time.Time) (int, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	rules, err := s.repo.ListAllEnabledAlertRules(ctx)
	if err != nil {
		return 0, err
	}
	transitions := 0
	for _, rule := range rules {
		changed, err := s.evaluateRule(ctx, rule, now)
		if err != nil {
			s.logger.Warn("alert rule evaluation error", slog.String("rule_id", rule.ID), slog.String("error", err.Error()))
			continue
		}
		if changed {
			transitions++
		}
	}
	return transitions, nil
}

func (s *Service) evaluateRule(ctx context.Context, rule repository.AlertRule, now time.Time) (bool, error) {
	winStart := now.Add(-15 * time.Minute).UnixMilli()
	winEnd := now.UnixMilli()
	samples, err := s.repo.QueryRawTelemetrySamples(ctx, repository.TelemetryQueryFilter{
		OrgID:      rule.OrgID,
		ClusterID:  rule.ClusterID,
		MetricName: rule.MetricName,
		SenderID:   rule.NodeID,
		ShardID:    rule.ShardID,
		StartMs:    winStart,
		EndMs:      winEnd,
		Limit:      200,
	})
	if err != nil || len(samples) == 0 {
		return false, err
	}

	latestByResource := make(map[string]repository.TelemetrySampleRecord)
	for _, sm := range samples {
		resKey := rule.ClusterID + ":" + sm.SenderID
		if sm.ShardID != "" {
			resKey += ":" + sm.ShardID
		}
		if prev, ok := latestByResource[resKey]; !ok || sm.TsMs >= prev.TsMs {
			latestByResource[resKey] = sm
		}
	}

	anyTransition := false
	for resKey, latest := range latestByResource {
		breached := matchesThreshold(latest.Value, rule.Operator, rule.Threshold)
		cur, getErr := s.repo.GetAlertByRuleResource(ctx, rule.OrgID, rule.ID, resKey)
		exists := getErr == nil
		if getErr != nil && !errors.Is(getErr, repository.ErrNotFound) {
			return anyTransition, getErr
		}

		// Silenced alerts stay silenced until SilencedUntil passes.
		if exists && cur.State == AlertStateSilenced && cur.SilencedUntil != nil && now.Before(*cur.SilencedUntil) {
			cur.ObservedVal = latest.Value
			cur.LastEvaluatedAt = now
			_, _ = s.repo.SaveAlertWithTransition(ctx, cur, nil)
			continue
		}

		fromState := ""
		if exists {
			fromState = cur.State
		}

		var nextAlert repository.AlertRecord
		var tr *repository.AlertTransitionRecord
		shouldNotify := false

		if !breached {
			if !exists || cur.State == AlertStateResolved {
				continue
			}
			nextAlert = cur
			nextAlert.State = AlertStateResolved
			nextAlert.ObservedVal = latest.Value
			nextAlert.ResolvedAt = &now
			nextAlert.SilencedUntil = nil
			nextAlert.LastEvaluatedAt = now
			nextAlert.Summary = fmt.Sprintf("%s recovered (observed %.4g vs threshold %s %.4g)", rule.Name, latest.Value, rule.Operator, rule.Threshold)
			tr = &repository.AlertTransitionRecord{
				AlertID: cur.ID, OrgID: rule.OrgID, ClusterID: rule.ClusterID, RuleID: rule.ID,
				FromState: fromState, ToState: AlertStateResolved, ObservedVal: latest.Value, Threshold: rule.Threshold,
				Message: nextAlert.Summary, CreatedAt: now,
			}
			shouldNotify = fromState == AlertStateFiring
		} else {
			if !exists {
				cur = repository.AlertRecord{
					ID:           "alrt_" + newTelemetryRandHex(8),
					OrgID:        rule.OrgID,
					ClusterID:    rule.ClusterID,
					RuleID:       rule.ID,
					RuleName:     rule.Name,
					ResourceKey:  resKey,
					Severity:     rule.Severity,
					MetricName:   rule.MetricName,
					Threshold:    rule.Threshold,
					FirstSeenAt:  now,
					NotifyStatus: "none",
				}
			}
			nextAlert = cur
			nextAlert.ObservedVal = latest.Value
			nextAlert.Threshold = rule.Threshold
			nextAlert.LastEvaluatedAt = now

			forDur := time.Duration(rule.ForDurationSec) * time.Second
			switch cur.State {
			case "", AlertStateResolved, AlertStateSilenced:
				if forDur > 0 {
					nextAlert.State = AlertStatePending
					t := now
					nextAlert.PendingSince = &t
					nextAlert.ResolvedAt = nil
					nextAlert.Summary = fmt.Sprintf("%s threshold breached (%.4g %s %.4g), pending %ds", rule.Name, latest.Value, rule.Operator, rule.Threshold, rule.ForDurationSec)
					tr = &repository.AlertTransitionRecord{
						AlertID: nextAlert.ID, OrgID: rule.OrgID, ClusterID: rule.ClusterID, RuleID: rule.ID,
						FromState: fromState, ToState: AlertStatePending, ObservedVal: latest.Value, Threshold: rule.Threshold,
						Message: nextAlert.Summary, CreatedAt: now,
					}
				} else {
					nextAlert.State = AlertStateFiring
					t := now
					nextAlert.FiredAt = &t
					nextAlert.ResolvedAt = nil
					nextAlert.Summary = fmt.Sprintf("%s FIRING: %s=%.4g (%s %.4g)", rule.Name, rule.MetricName, latest.Value, rule.Operator, rule.Threshold)
					tr = &repository.AlertTransitionRecord{
						AlertID: nextAlert.ID, OrgID: rule.OrgID, ClusterID: rule.ClusterID, RuleID: rule.ID,
						FromState: fromState, ToState: AlertStateFiring, ObservedVal: latest.Value, Threshold: rule.Threshold,
						Message: nextAlert.Summary, CreatedAt: now,
					}
					shouldNotify = true
				}
			case AlertStatePending:
				pendSince := now
				if cur.PendingSince != nil {
					pendSince = *cur.PendingSince
				}
				if now.Sub(pendSince) >= forDur {
					nextAlert.State = AlertStateFiring
					t := now
					nextAlert.FiredAt = &t
					nextAlert.Summary = fmt.Sprintf("%s FIRING: %s=%.4g sustained >= %ds", rule.Name, rule.MetricName, latest.Value, rule.ForDurationSec)
					tr = &repository.AlertTransitionRecord{
						AlertID: nextAlert.ID, OrgID: rule.OrgID, ClusterID: rule.ClusterID, RuleID: rule.ID,
						FromState: AlertStatePending, ToState: AlertStateFiring, ObservedVal: latest.Value, Threshold: rule.Threshold,
						Message: nextAlert.Summary, CreatedAt: now,
					}
					shouldNotify = true
				}
			case AlertStateFiring:
				// Deduplicate repeated firing evaluations; re-notify only if cooldown passed AND previous delivery failed.
				nextAlert.Summary = fmt.Sprintf("%s FIRING: %s=%.4g (%s %.4g)", rule.Name, rule.MetricName, latest.Value, rule.Operator, rule.Threshold)
				if cur.NotifyStatus == "failed" && (cur.LastNotifiedAt == nil || now.Sub(*cur.LastNotifiedAt) >= time.Duration(rule.CooldownSec)*time.Second) {
					shouldNotify = true
				}
			}
		}

		saved, err := s.repo.SaveAlertWithTransition(ctx, nextAlert, tr)
		if err != nil {
			return anyTransition, err
		}
		if tr != nil {
			anyTransition = true
		}
		if shouldNotify && rule.WebhookID != "" {
			s.deliverWebhook(ctx, rule, &saved, now)
		}
	}
	return anyTransition, nil
}

func (s *Service) deliverWebhook(ctx context.Context, rule repository.AlertRule, alert *repository.AlertRecord, now time.Time) {
	wh, err := s.repo.GetNotificationWebhook(ctx, rule.OrgID, rule.WebhookID)
	if err != nil || !wh.Enabled {
		return
	}
	u, err := dataplane.ValidateEndpointURL(wh.TargetURL)
	if err != nil {
		s.recordWebhookFailure(ctx, wh, alert, now, err.Error())
		return
	}
	if err := dataplane.ValidateHostIPPolicy(ctx, u.Hostname(), s.opts.WebhookPolicy); err != nil {
		s.recordWebhookFailure(ctx, wh, alert, now, err.Error())
		return
	}

	var secret string
	if wh.SecretCiphertext != "" {
		if s.secretBox != nil {
			if plain, derr := s.secretBox.Decrypt(wh.SecretCiphertext); derr == nil {
				secret = string(plain)
			}
		} else {
			secret = wh.SecretCiphertext
		}
	}

	payload, _ := json.Marshal(map[string]any{
		"event":        "alert." + alert.State,
		"alert_id":     alert.ID,
		"org_id":       alert.OrgID,
		"cluster_id":   alert.ClusterID,
		"rule_id":      rule.ID,
		"rule_name":    rule.Name,
		"severity":     alert.Severity,
		"state":        alert.State,
		"metric_name":  alert.MetricName,
		"observed_val": alert.ObservedVal,
		"threshold":    alert.Threshold,
		"resource_key": alert.ResourceKey,
		"summary":      alert.Summary,
		"timestamp":    now.Format(time.RFC3339),
	})

	var lastErr error
	attempts := 0
	for attempt := 0; attempt < 3; attempt++ {
		attempts++
		req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, wh.TargetURL, bytes.NewReader(payload))
		if rerr != nil {
			lastErr = rerr
			break
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-KV-Delivery-ID", newTelemetryRandHex(8))
		if secret != "" {
			mac := hmac.New(sha256.New, []byte(secret))
			_, _ = mac.Write(payload)
			req.Header.Set("X-KV-Alert-Signature", hex.EncodeToString(mac.Sum(nil)))
		}
		resp, derr := s.whClient.Do(req)
		if derr == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if resp.StatusCode >= 300 && resp.StatusCode < 400 {
				lastErr = fmt.Errorf("webhook redirect rejected (status %d)", resp.StatusCode)
				break
			}
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				alert.NotifyStatus = "delivered"
				alert.NotifyAttempts += attempts
				t := time.Now().UTC()
				alert.LastNotifiedAt = &t
				alert.LastNotifyError = ""
				_, _ = s.repo.SaveAlertWithTransition(ctx, *alert, nil)
				_ = s.repo.UpdateNotificationWebhookDelivery(ctx, wh.OrgID, wh.ID, "delivered", "", t)
				return
			}
			lastErr = fmt.Errorf("webhook status %d", resp.StatusCode)
		} else {
			lastErr = derr
		}
		if attempt < 2 {
			select {
			case <-ctx.Done():
				lastErr = ctx.Err()
				break
			case <-time.After(time.Duration(attempt+1) * 50 * time.Millisecond):
			}
		}
	}
	errStr := "webhook delivery failed"
	if lastErr != nil {
		errStr = lastErr.Error()
	}
	alert.NotifyAttempts += attempts
	s.recordWebhookFailure(ctx, wh, alert, time.Now().UTC(), errStr)
}

func (s *Service) recordWebhookFailure(ctx context.Context, wh repository.NotificationWebhook, alert *repository.AlertRecord, now time.Time, errMsg string) {
	// Never expose webhook secrets in error strings.
	if len(errMsg) > 250 {
		errMsg = errMsg[:250]
	}
	alert.NotifyStatus = "failed"
	alert.LastNotifiedAt = &now
	alert.LastNotifyError = errMsg
	_, _ = s.repo.SaveAlertWithTransition(ctx, *alert, nil)
	_ = s.repo.UpdateNotificationWebhookDelivery(ctx, wh.OrgID, wh.ID, "failed", errMsg, now)
}

func (s *Service) ListAlertRules(ctx context.Context, orgID, clusterID string) ([]repository.AlertRule, error) {
	return s.repo.ListAlertRules(ctx, orgID, clusterID, false)
}

func (s *Service) ListAlerts(ctx context.Context, orgID, clusterID, state string, limit int) ([]repository.AlertRecord, error) {
	return s.repo.ListAlerts(ctx, orgID, clusterID, state, limit)
}

func (s *Service) GetAlert(ctx context.Context, orgID, alertID string) (repository.AlertRecord, error) {
	return s.repo.GetAlert(ctx, orgID, alertID)
}

func (s *Service) ListAlertHistory(ctx context.Context, orgID, clusterID, alertID string, limit int) ([]repository.AlertTransitionRecord, error) {
	return s.repo.ListAlertHistory(ctx, orgID, clusterID, alertID, limit)
}

func (s *Service) ListWebhooks(ctx context.Context, orgID string) ([]repository.NotificationWebhook, error) {
	return s.repo.ListNotificationWebhooks(ctx, orgID)
}

func (s *Service) DeleteWebhook(ctx context.Context, orgID, webhookID, actorID string) error {
	err := s.repo.DeleteNotificationWebhook(ctx, orgID, webhookID)
	if err == nil && s.audit != nil {
		_ = s.audit.AppendAuditEvent(ctx, repository.AuditEvent{
			OrgID: orgID, ActorUserID: actorID, EventType: "alerts.webhook.deleted",
			ResourceType: "notification_webhook", ResourceID: webhookID, Outcome: "success", MetadataJSON: "{}",
		})
	}
	return err
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

var _ = url.Parse
