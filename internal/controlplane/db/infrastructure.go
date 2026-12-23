package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
)

var _ repository.InfrastructureRepository = (*DB)(nil)

func scanInfraProvider(row interface{ Scan(...any) error }) (repository.InfraProvider, error) {
	var p repository.InfraProvider
	var checked sql.NullTime
	err := row.Scan(&p.ID, &p.OrgID, &p.Name, &p.Kind, &p.Endpoint, &p.Namespace, &p.ConfigJSON, &p.CredentialsEnc, &p.Status, &p.LastError, &checked, &p.CreatedBy, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.InfraProvider{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.InfraProvider{}, err
	}
	p.HasCredentials = p.CredentialsEnc != ""
	if checked.Valid {
		t := checked.Time
		p.LastCheckedAt = &t
	}
	return p, nil
}

func (d *DB) CreateInfraProvider(ctx context.Context, p repository.InfraProvider) (repository.InfraProvider, error) {
	if strings.TrimSpace(p.OrgID) == "" || strings.TrimSpace(p.Name) == "" {
		return repository.InfraProvider{}, fmt.Errorf("%w: org_id and name required", repository.ErrValidation)
	}
	switch p.Kind {
	case "docker", "docker_compose", "kubernetes", "systemd":
	default:
		return repository.InfraProvider{}, fmt.Errorf("%w: unsupported provider kind %q", repository.ErrValidation, p.Kind)
	}
	if p.ID == "" {
		p.ID = newEntID("prov")
	}
	if p.Namespace == "" {
		p.Namespace = "default"
	}
	if p.ConfigJSON == "" {
		p.ConfigJSON = "{}"
	}
	if p.Status == "" {
		p.Status = "configured"
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO infra_providers (id, org_id, name, kind, endpoint, namespace, config_json, credentials_enc, status, last_error, created_by, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		p.ID, p.OrgID, strings.TrimSpace(p.Name), p.Kind, strings.TrimSpace(p.Endpoint), p.Namespace, p.ConfigJSON, p.CredentialsEnc, p.Status, p.LastError, p.CreatedBy, now, now)
	if err != nil {
		return repository.InfraProvider{}, err
	}
	return d.GetInfraProvider(ctx, p.OrgID, p.ID)
}

func (d *DB) GetInfraProvider(ctx context.Context, orgID, providerID string) (repository.InfraProvider, error) {
	return scanInfraProvider(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, name, kind, endpoint, namespace, config_json, credentials_enc, status, last_error, last_checked_at, created_by, created_at, updated_at
		FROM infra_providers WHERE org_id = ? AND id = ?`), orgID, providerID))
}

func (d *DB) ListInfraProviders(ctx context.Context, orgID string) ([]repository.InfraProvider, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, name, kind, endpoint, namespace, config_json, credentials_enc, status, last_error, last_checked_at, created_by, created_at, updated_at
		FROM infra_providers WHERE org_id = ? ORDER BY created_at DESC`), orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.InfraProvider
	for rows.Next() {
		p, err := scanInfraProvider(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (d *DB) UpdateInfraProviderStatus(ctx context.Context, orgID, providerID, status, lastErr string) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`UPDATE infra_providers SET status = ?, last_error = ?, last_checked_at = ?, updated_at = ? WHERE org_id = ? AND id = ?`),
		status, lastErr, now, now, orgID, providerID)
	return err
}

func (d *DB) DeleteInfraProvider(ctx context.Context, orgID, providerID string) error {
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM infra_providers WHERE org_id = ? AND id = ?`), orgID, providerID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func scanInfraDeployment(row interface{ Scan(...any) error }) (repository.InfraDeployment, error) {
	var dep repository.InfraDeployment
	var ver sql.NullTime
	err := row.Scan(&dep.ID, &dep.OrgID, &dep.ClusterID, &dep.ProviderID, &dep.ProviderKind, &dep.TargetVersion, &dep.DesiredNodes, &dep.DesiredReplicas,
		&dep.DesiredState, &dep.ObservedState, &dep.ManifestHash, &dep.SpecJSON, &dep.LastError, &ver, &dep.CreatedBy, &dep.CreatedAt, &dep.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.InfraDeployment{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.InfraDeployment{}, err
	}
	if ver.Valid {
		t := ver.Time
		dep.VerifiedAt = &t
	}
	return dep, nil
}

func (d *DB) CreateInfraDeployment(ctx context.Context, dep repository.InfraDeployment) (repository.InfraDeployment, error) {
	if dep.OrgID == "" || dep.ClusterID == "" || dep.ProviderID == "" {
		return repository.InfraDeployment{}, fmt.Errorf("%w: org_id, cluster_id, and provider_id required", repository.ErrValidation)
	}
	if dep.ID == "" {
		dep.ID = newEntID("dep")
	}
	if dep.TargetVersion == "" {
		dep.TargetVersion = "1.0.0"
	}
	if dep.DesiredNodes <= 0 {
		dep.DesiredNodes = 3
	}
	if dep.DesiredReplicas <= 0 {
		dep.DesiredReplicas = dep.DesiredNodes
	}
	if dep.DesiredState == "" {
		dep.DesiredState = "running"
	}
	if dep.ObservedState == "" {
		dep.ObservedState = "unknown"
	}
	if dep.SpecJSON == "" {
		dep.SpecJSON = "{}"
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO infra_deployments (id, org_id, cluster_id, provider_id, provider_kind, target_version, desired_nodes, desired_replicas, desired_state, observed_state, manifest_hash, spec_json, last_error, created_by, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		dep.ID, dep.OrgID, dep.ClusterID, dep.ProviderID, dep.ProviderKind, dep.TargetVersion, dep.DesiredNodes, dep.DesiredReplicas,
		dep.DesiredState, dep.ObservedState, dep.ManifestHash, dep.SpecJSON, dep.LastError, dep.CreatedBy, now, now)
	if err != nil {
		return repository.InfraDeployment{}, err
	}
	return d.GetInfraDeployment(ctx, dep.OrgID, dep.ID)
}

func (d *DB) GetInfraDeployment(ctx context.Context, orgID, deploymentID string) (repository.InfraDeployment, error) {
	return scanInfraDeployment(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, provider_id, provider_kind, target_version, desired_nodes, desired_replicas, desired_state, observed_state, manifest_hash, spec_json, last_error, verified_at, created_by, created_at, updated_at
		FROM infra_deployments WHERE org_id = ? AND id = ?`), orgID, deploymentID))
}

func (d *DB) ListInfraDeployments(ctx context.Context, orgID, clusterID string) ([]repository.InfraDeployment, error) {
	where := "org_id = ?"
	args := []any{orgID}
	if clusterID != "" {
		where += " AND cluster_id = ?"
		args = append(args, clusterID)
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, provider_id, provider_kind, target_version, desired_nodes, desired_replicas, desired_state, observed_state, manifest_hash, spec_json, last_error, verified_at, created_by, created_at, updated_at
		FROM infra_deployments WHERE `+where+` ORDER BY created_at DESC`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.InfraDeployment
	for rows.Next() {
		dep, err := scanInfraDeployment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, dep)
	}
	return out, rows.Err()
}

func (d *DB) UpdateInfraDeploymentState(ctx context.Context, orgID, deploymentID, observed, specJSON, manifestHash, lastErr string) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE infra_deployments SET observed_state = ?, spec_json = CASE WHEN ? <> '' THEN ? ELSE spec_json END, manifest_hash = CASE WHEN ? <> '' THEN ? ELSE manifest_hash END, last_error = ?, verified_at = ?, updated_at = ?
		WHERE org_id = ? AND id = ?`),
		observed, specJSON, specJSON, manifestHash, manifestHash, lastErr, now, now, orgID, deploymentID)
	return err
}

func scanInfraOp(row interface{ Scan(...any) error }) (repository.InfraOperation, error) {
	var op repository.InfraOperation
	var comp sql.NullTime
	err := row.Scan(&op.ID, &op.OrgID, &op.ClusterID, &op.DeploymentID, &op.OperationType, &op.IdempotencyKey, &op.TargetJSON, &op.Status, &op.StepsJSON, &op.LastError, &op.ActorUserID, &op.StartedAt, &comp, &op.CreatedAt, &op.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.InfraOperation{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.InfraOperation{}, err
	}
	if comp.Valid {
		t := comp.Time
		op.CompletedAt = &t
	}
	return op, nil
}

func (d *DB) CreateInfraOperation(ctx context.Context, op repository.InfraOperation) (repository.InfraOperation, error) {
	if op.ID == "" {
		op.ID = newEntID("iop")
	}
	if op.TargetJSON == "" {
		op.TargetJSON = "{}"
	}
	if op.StepsJSON == "" {
		op.StepsJSON = "[]"
	}
	if op.Status == "" {
		op.Status = "pending"
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO infra_operations (id, org_id, cluster_id, deployment_id, operation_type, idempotency_key, target_json, status, steps_json, last_error, actor_user_id, started_at, completed_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		op.ID, op.OrgID, op.ClusterID, op.DeploymentID, op.OperationType, op.IdempotencyKey, op.TargetJSON, op.Status, op.StepsJSON, op.LastError, op.ActorUserID, now, op.CompletedAt, now, now)
	if err != nil {
		return repository.InfraOperation{}, err
	}
	return d.GetInfraOperation(ctx, op.OrgID, op.ID)
}

func (d *DB) GetInfraOperation(ctx context.Context, orgID, opID string) (repository.InfraOperation, error) {
	return scanInfraOp(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, deployment_id, operation_type, idempotency_key, target_json, status, steps_json, last_error, actor_user_id, started_at, completed_at, created_at, updated_at
		FROM infra_operations WHERE org_id = ? AND id = ?`), orgID, opID))
}

func (d *DB) FindInfraOperationByIdempotencyKey(ctx context.Context, orgID, key string) (repository.InfraOperation, error) {
	if strings.TrimSpace(key) == "" {
		return repository.InfraOperation{}, repository.ErrNotFound
	}
	return scanInfraOp(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, deployment_id, operation_type, idempotency_key, target_json, status, steps_json, last_error, actor_user_id, started_at, completed_at, created_at, updated_at
		FROM infra_operations WHERE org_id = ? AND idempotency_key = ? ORDER BY created_at DESC LIMIT 1`), orgID, key))
}

func (d *DB) ListInfraOperations(ctx context.Context, orgID, clusterID string, limit int) ([]repository.InfraOperation, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	where := "org_id = ?"
	args := []any{orgID}
	if clusterID != "" {
		where += " AND cluster_id = ?"
		args = append(args, clusterID)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, deployment_id, operation_type, idempotency_key, target_json, status, steps_json, last_error, actor_user_id, started_at, completed_at, created_at, updated_at
		FROM infra_operations WHERE `+where+` ORDER BY created_at DESC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.InfraOperation
	for rows.Next() {
		op, err := scanInfraOp(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, op)
	}
	return out, rows.Err()
}

func (d *DB) UpdateInfraOperation(ctx context.Context, op repository.InfraOperation) error {
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE infra_operations SET status = ?, steps_json = ?, last_error = ?, completed_at = ?, updated_at = ?
		WHERE org_id = ? AND id = ?`),
		op.Status, op.StepsJSON, op.LastError, op.CompletedAt, now, op.OrgID, op.ID)
	return err
}

func (d *DB) CreateUpgradePlan(ctx context.Context, p repository.ClusterUpgradePlan) (repository.ClusterUpgradePlan, error) {
	if p.ID == "" {
		p.ID = newEntID("upg")
	}
	if p.StepsJSON == "" {
		p.StepsJSON = "[]"
	}
	if p.Status == "" {
		p.Status = "planned"
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO cluster_upgrade_plans (id, org_id, cluster_id, current_version, target_version, pre_backup_id, steps_json, status, current_step_idx, last_error, created_by, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		p.ID, p.OrgID, p.ClusterID, p.CurrentVersion, p.TargetVersion, p.PreBackupID, p.StepsJSON, p.Status, p.CurrentStepIdx, p.LastError, p.CreatedBy, now, now)
	if err != nil {
		return repository.ClusterUpgradePlan{}, err
	}
	return d.GetUpgradePlan(ctx, p.OrgID, p.ID)
}

func (d *DB) GetUpgradePlan(ctx context.Context, orgID, planID string) (repository.ClusterUpgradePlan, error) {
	var p repository.ClusterUpgradePlan
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, current_version, target_version, pre_backup_id, steps_json, status, current_step_idx, last_error, created_by, created_at, updated_at
		FROM cluster_upgrade_plans WHERE org_id = ? AND id = ?`), orgID, planID).
		Scan(&p.ID, &p.OrgID, &p.ClusterID, &p.CurrentVersion, &p.TargetVersion, &p.PreBackupID, &p.StepsJSON, &p.Status, &p.CurrentStepIdx, &p.LastError, &p.CreatedBy, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterUpgradePlan{}, repository.ErrNotFound
	}
	return p, err
}

func (d *DB) ListUpgradePlans(ctx context.Context, orgID, clusterID string) ([]repository.ClusterUpgradePlan, error) {
	where := "org_id = ?"
	args := []any{orgID}
	if clusterID != "" {
		where += " AND cluster_id = ?"
		args = append(args, clusterID)
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, current_version, target_version, pre_backup_id, steps_json, status, current_step_idx, last_error, created_by, created_at, updated_at
		FROM cluster_upgrade_plans WHERE `+where+` ORDER BY created_at DESC LIMIT 50`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.ClusterUpgradePlan
	for rows.Next() {
		var p repository.ClusterUpgradePlan
		if err := rows.Scan(&p.ID, &p.OrgID, &p.ClusterID, &p.CurrentVersion, &p.TargetVersion, &p.PreBackupID, &p.StepsJSON, &p.Status, &p.CurrentStepIdx, &p.LastError, &p.CreatedBy, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (d *DB) UpdateUpgradePlan(ctx context.Context, p repository.ClusterUpgradePlan) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE cluster_upgrade_plans SET steps_json = ?, status = ?, current_step_idx = ?, last_error = ?, pre_backup_id = ?, updated_at = ?
		WHERE org_id = ? AND id = ?`),
		p.StepsJSON, p.Status, p.CurrentStepIdx, p.LastError, p.PreBackupID, time.Now().UTC(), p.OrgID, p.ID)
	return err
}

func (d *DB) UpsertAutoscalingPolicy(ctx context.Context, p repository.AutoscalingPolicy) (repository.AutoscalingPolicy, error) {
	if p.Component == "" {
		p.Component = "dataplane_node"
	}
	if p.Mode == "" {
		p.Mode = "manual"
	}
	if p.MinNodes < 1 {
		p.MinNodes = 3
	}
	if p.MaxNodes < p.MinNodes {
		p.MaxNodes = p.MinNodes
	}
	if p.CooldownSec <= 0 {
		p.CooldownSec = 300
	}
	if p.ID == "" {
		p.ID = newEntID("asp")
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO autoscaling_policies (id, org_id, cluster_id, component, mode, min_nodes, max_nodes, cooldown_sec, hysteresis_pct, cpu_high_pct, storage_high_pct, latency_high_ms, lag_high_entries, enabled, last_scaled_at, updated_by, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id, cluster_id, component) DO UPDATE SET
			mode = excluded.mode, min_nodes = excluded.min_nodes, max_nodes = excluded.max_nodes,
			cooldown_sec = excluded.cooldown_sec, hysteresis_pct = excluded.hysteresis_pct,
			cpu_high_pct = excluded.cpu_high_pct, storage_high_pct = excluded.storage_high_pct,
			latency_high_ms = excluded.latency_high_ms, lag_high_entries = excluded.lag_high_entries,
			enabled = excluded.enabled, updated_by = excluded.updated_by, updated_at = excluded.updated_at`),
		p.ID, p.OrgID, p.ClusterID, p.Component, p.Mode, p.MinNodes, p.MaxNodes, p.CooldownSec, p.HysteresisPct,
		p.CPUHighPct, p.StorageHighPct, p.LatencyHighMS, p.LagHighEntries, p.Enabled, p.LastScaledAt, p.UpdatedBy, now)
	if err != nil {
		return repository.AutoscalingPolicy{}, err
	}
	return d.GetAutoscalingPolicy(ctx, p.OrgID, p.ClusterID, p.Component)
}

func scanAutoscalePolicy(row interface{ Scan(...any) error }) (repository.AutoscalingPolicy, error) {
	var p repository.AutoscalingPolicy
	var en int
	var ls sql.NullTime
	err := row.Scan(&p.ID, &p.OrgID, &p.ClusterID, &p.Component, &p.Mode, &p.MinNodes, &p.MaxNodes, &p.CooldownSec, &p.HysteresisPct, &p.CPUHighPct, &p.StorageHighPct, &p.LatencyHighMS, &p.LagHighEntries, &en, &ls, &p.UpdatedBy, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.AutoscalingPolicy{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.AutoscalingPolicy{}, err
	}
	p.Enabled = en != 0
	if ls.Valid {
		t := ls.Time
		p.LastScaledAt = &t
	}
	return p, nil
}

func (d *DB) GetAutoscalingPolicy(ctx context.Context, orgID, clusterID, component string) (repository.AutoscalingPolicy, error) {
	return scanAutoscalePolicy(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, component, mode, min_nodes, max_nodes, cooldown_sec, hysteresis_pct, cpu_high_pct, storage_high_pct, latency_high_ms, lag_high_entries, CASE WHEN enabled THEN 1 ELSE 0 END, last_scaled_at, updated_by, updated_at
		FROM autoscaling_policies WHERE org_id = ? AND cluster_id = ? AND component = ?`), orgID, clusterID, component))
}

func (d *DB) ListAutoscalingPolicies(ctx context.Context, orgID, clusterID string) ([]repository.AutoscalingPolicy, error) {
	where := "org_id = ?"
	args := []any{orgID}
	if clusterID != "" {
		where += " AND cluster_id = ?"
		args = append(args, clusterID)
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, component, mode, min_nodes, max_nodes, cooldown_sec, hysteresis_pct, cpu_high_pct, storage_high_pct, latency_high_ms, lag_high_entries, CASE WHEN enabled THEN 1 ELSE 0 END, last_scaled_at, updated_by, updated_at
		FROM autoscaling_policies WHERE `+where+` ORDER BY updated_at DESC`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.AutoscalingPolicy
	for rows.Next() {
		p, err := scanAutoscalePolicy(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (d *DB) CreateAutoscalingEvent(ctx context.Context, ev repository.AutoscalingEvent) (repository.AutoscalingEvent, error) {
	if ev.ID == "" {
		ev.ID = newEntID("ase")
	}
	if ev.EvidenceJSON == "" {
		ev.EvidenceJSON = "[]"
	}
	now := time.Now().UTC()
	ev.CreatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO autoscaling_events (id, org_id, cluster_id, policy_id, action, evidence_json, confidence, status, reason, operation_id, created_by, created_at, completed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		ev.ID, ev.OrgID, ev.ClusterID, ev.PolicyID, ev.Action, ev.EvidenceJSON, ev.Confidence, ev.Status, ev.Reason, ev.OperationID, ev.CreatedBy, now, ev.CompletedAt)
	return ev, err
}

func (d *DB) ListAutoscalingEvents(ctx context.Context, orgID, clusterID string, limit int) ([]repository.AutoscalingEvent, error) {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	where := "org_id = ?"
	args := []any{orgID}
	if clusterID != "" {
		where += " AND cluster_id = ?"
		args = append(args, clusterID)
	}
	args = append(args, limit)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, policy_id, action, evidence_json, confidence, status, reason, operation_id, created_by, created_at, completed_at
		FROM autoscaling_events WHERE `+where+` ORDER BY created_at DESC LIMIT ?`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.AutoscalingEvent
	for rows.Next() {
		var x repository.AutoscalingEvent
		var c sql.NullTime
		if err := rows.Scan(&x.ID, &x.OrgID, &x.ClusterID, &x.PolicyID, &x.Action, &x.EvidenceJSON, &x.Confidence, &x.Status, &x.Reason, &x.OperationID, &x.CreatedBy, &x.CreatedAt, &c); err != nil {
			return nil, err
		}
		if c.Valid {
			t := c.Time
			x.CompletedAt = &t
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

func (d *DB) UpdateAutoscalingEvent(ctx context.Context, ev repository.AutoscalingEvent) error {
	_, err := d.SQL.ExecContext(ctx, d.q(`UPDATE autoscaling_events SET status = ?, reason = ?, operation_id = ?, completed_at = ? WHERE org_id = ? AND id = ?`),
		ev.Status, ev.Reason, ev.OperationID, ev.CompletedAt, ev.OrgID, ev.ID)
	return err
}

func (d *DB) UpsertRegion(ctx context.Context, r repository.Region) (repository.Region, error) {
	if r.ID == "" {
		r.ID = newEntID("reg")
	}
	if r.AvailabilityZonesJSON == "" {
		r.AvailabilityZonesJSON = "[]"
	}
	if r.CapacityJSON == "" {
		r.CapacityJSON = "{}"
	}
	if r.LatencyMatrixJSON == "" {
		r.LatencyMatrixJSON = "{}"
	}
	if r.HealthStatus == "" {
		r.HealthStatus = "healthy"
	}
	if r.ReplicationMode == "" {
		r.ReplicationMode = "independent_clusters"
	}
	now := time.Now().UTC()
	r.UpdatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO regions (id, org_id, code, name, availability_zones_json, health_status, capacity_json, latency_matrix_json, replication_mode, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id, code) DO UPDATE SET
			name = excluded.name, availability_zones_json = excluded.availability_zones_json,
			health_status = excluded.health_status, capacity_json = excluded.capacity_json,
			latency_matrix_json = excluded.latency_matrix_json, replication_mode = excluded.replication_mode,
			updated_at = excluded.updated_at`),
		r.ID, r.OrgID, strings.ToLower(strings.TrimSpace(r.Code)), strings.TrimSpace(r.Name), r.AvailabilityZonesJSON, r.HealthStatus, r.CapacityJSON, r.LatencyMatrixJSON, r.ReplicationMode, now)
	return r, err
}

func (d *DB) ListRegions(ctx context.Context, orgID string) ([]repository.Region, error) {
	rows, err := d.SQL.QueryContext(ctx, d.q(`SELECT id, org_id, code, name, availability_zones_json, health_status, capacity_json, latency_matrix_json, replication_mode, updated_at FROM regions WHERE org_id = ? ORDER BY code ASC`), orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.Region
	for rows.Next() {
		var r repository.Region
		if err := rows.Scan(&r.ID, &r.OrgID, &r.Code, &r.Name, &r.AvailabilityZonesJSON, &r.HealthStatus, &r.CapacityJSON, &r.LatencyMatrixJSON, &r.ReplicationMode, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (d *DB) UpsertPlacementPolicy(ctx context.Context, p repository.PlacementPolicy) (repository.PlacementPolicy, error) {
	if p.ID == "" {
		p.ID = newEntID("ppol")
	}
	if p.PreferredRegionsJSON == "" {
		p.PreferredRegionsJSON = "[]"
	}
	if p.RequiredAZSpread <= 0 {
		p.RequiredAZSpread = 3
	}
	if p.ReplicationFactor <= 0 {
		p.ReplicationFactor = 3
	}
	if p.DataLocality == "" {
		p.DataLocality = "regional"
	}
	now := time.Now().UTC()
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO placement_policies (id, org_id, cluster_id, preferred_regions_json, required_az_spread, replication_factor, max_latency_ms, min_free_disk_gb, data_locality, updated_by, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id, cluster_id) DO UPDATE SET
			preferred_regions_json = excluded.preferred_regions_json, required_az_spread = excluded.required_az_spread,
			replication_factor = excluded.replication_factor, max_latency_ms = excluded.max_latency_ms,
			min_free_disk_gb = excluded.min_free_disk_gb, data_locality = excluded.data_locality,
			updated_by = excluded.updated_by, updated_at = excluded.updated_at`),
		p.ID, p.OrgID, p.ClusterID, p.PreferredRegionsJSON, p.RequiredAZSpread, p.ReplicationFactor, p.MaxLatencyMS, p.MinFreeDiskGB, p.DataLocality, p.UpdatedBy, now)
	if err != nil {
		return repository.PlacementPolicy{}, err
	}
	return d.GetPlacementPolicy(ctx, p.OrgID, p.ClusterID)
}

func (d *DB) GetPlacementPolicy(ctx context.Context, orgID, clusterID string) (repository.PlacementPolicy, error) {
	var p repository.PlacementPolicy
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, preferred_regions_json, required_az_spread, replication_factor, max_latency_ms, min_free_disk_gb, data_locality, updated_by, updated_at
		FROM placement_policies WHERE org_id = ? AND cluster_id = ?`), orgID, clusterID).
		Scan(&p.ID, &p.OrgID, &p.ClusterID, &p.PreferredRegionsJSON, &p.RequiredAZSpread, &p.ReplicationFactor, &p.MaxLatencyMS, &p.MinFreeDiskGB, &p.DataLocality, &p.UpdatedBy, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.PlacementPolicy{OrgID: orgID, ClusterID: clusterID, PreferredRegionsJSON: "[]", RequiredAZSpread: 3, ReplicationFactor: 3, MaxLatencyMS: 50, MinFreeDiskGB: 10, DataLocality: "regional"}, nil
	}
	return p, err
}

func (d *DB) CreatePlacementPlan(ctx context.Context, p repository.PlacementPlan) (repository.PlacementPlan, error) {
	if p.ID == "" {
		p.ID = newEntID("pplan")
	}
	if p.RecommendationsJSON == "" {
		p.RecommendationsJSON = "[]"
	}
	if p.ChecksJSON == "" {
		p.ChecksJSON = "[]"
	}
	if p.Status == "" {
		p.Status = "proposed"
	}
	now := time.Now().UTC()
	p.CreatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO placement_plans (id, org_id, cluster_id, policy_id, recommendations_json, checks_json, status, explanation, created_by, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		p.ID, p.OrgID, p.ClusterID, p.PolicyID, p.RecommendationsJSON, p.ChecksJSON, p.Status, p.Explanation, p.CreatedBy, now)
	return p, err
}

func (d *DB) ListPlacementPlans(ctx context.Context, orgID, clusterID string) ([]repository.PlacementPlan, error) {
	where := "org_id = ?"
	args := []any{orgID}
	if clusterID != "" {
		where += " AND cluster_id = ?"
		args = append(args, clusterID)
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, policy_id, recommendations_json, checks_json, status, explanation, created_by, created_at
		FROM placement_plans WHERE `+where+` ORDER BY created_at DESC LIMIT 25`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.PlacementPlan
	for rows.Next() {
		var p repository.PlacementPlan
		if err := rows.Scan(&p.ID, &p.OrgID, &p.ClusterID, &p.PolicyID, &p.RecommendationsJSON, &p.ChecksJSON, &p.Status, &p.Explanation, &p.CreatedBy, &p.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (d *DB) UpsertDRPlan(ctx context.Context, p repository.DRPlan) (repository.DRPlan, error) {
	if p.ID == "" {
		p.ID = newEntID("drp")
	}
	if p.TargetRPOSec <= 0 {
		p.TargetRPOSec = 3600
	}
	if p.TargetRTOSec <= 0 {
		p.TargetRTOSec = 1800
	}
	if p.ReadinessStatus == "" {
		p.ReadinessStatus = "unverified"
	}
	now := time.Now().UTC()
	p.UpdatedAt = now
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO dr_plans (id, org_id, source_cluster_id, target_region, backup_policy_id, target_rpo_sec, target_rto_sec, last_rpo_sec, last_rto_sec, readiness_status, last_drill_at, last_verified_restore_id, runbook_markdown, updated_by, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(org_id, source_cluster_id, target_region) DO UPDATE SET
			backup_policy_id = excluded.backup_policy_id, target_rpo_sec = excluded.target_rpo_sec,
			target_rto_sec = excluded.target_rto_sec, last_rpo_sec = excluded.last_rpo_sec,
			last_rto_sec = excluded.last_rto_sec, readiness_status = excluded.readiness_status,
			last_drill_at = COALESCE(excluded.last_drill_at, dr_plans.last_drill_at),
			last_verified_restore_id = CASE WHEN excluded.last_verified_restore_id <> '' THEN excluded.last_verified_restore_id ELSE dr_plans.last_verified_restore_id END,
			runbook_markdown = excluded.runbook_markdown, updated_by = excluded.updated_by, updated_at = excluded.updated_at`),
		p.ID, p.OrgID, p.SourceClusterID, p.TargetRegion, p.BackupPolicyID, p.TargetRPOSec, p.TargetRTOSec,
		p.LastRPOSec, p.LastRTOSec, p.ReadinessStatus, p.LastDrillAt, p.LastVerifiedRestoreID, p.RunbookMarkdown, p.UpdatedBy, now)
	if err != nil {
		return repository.DRPlan{}, err
	}
	plans, err := d.ListDRPlans(ctx, p.OrgID, p.SourceClusterID)
	if err != nil {
		return repository.DRPlan{}, err
	}
	for _, x := range plans {
		if x.TargetRegion == p.TargetRegion {
			return x, nil
		}
	}
	return p, nil
}

func scanDRPlan(row interface{ Scan(...any) error }) (repository.DRPlan, error) {
	var p repository.DRPlan
	var drill sql.NullTime
	err := row.Scan(&p.ID, &p.OrgID, &p.SourceClusterID, &p.TargetRegion, &p.BackupPolicyID, &p.TargetRPOSec, &p.TargetRTOSec, &p.LastRPOSec, &p.LastRTOSec, &p.ReadinessStatus, &drill, &p.LastVerifiedRestoreID, &p.RunbookMarkdown, &p.UpdatedBy, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.DRPlan{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.DRPlan{}, err
	}
	if drill.Valid {
		t := drill.Time
		p.LastDrillAt = &t
	}
	return p, nil
}

func (d *DB) GetDRPlan(ctx context.Context, orgID, planID string) (repository.DRPlan, error) {
	return scanDRPlan(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, source_cluster_id, target_region, backup_policy_id, target_rpo_sec, target_rto_sec, last_rpo_sec, last_rto_sec, readiness_status, last_drill_at, last_verified_restore_id, runbook_markdown, updated_by, updated_at
		FROM dr_plans WHERE org_id = ? AND id = ?`), orgID, planID))
}

func (d *DB) ListDRPlans(ctx context.Context, orgID, sourceClusterID string) ([]repository.DRPlan, error) {
	where := "org_id = ?"
	args := []any{orgID}
	if sourceClusterID != "" {
		where += " AND source_cluster_id = ?"
		args = append(args, sourceClusterID)
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, source_cluster_id, target_region, backup_policy_id, target_rpo_sec, target_rto_sec, last_rpo_sec, last_rto_sec, readiness_status, last_drill_at, last_verified_restore_id, runbook_markdown, updated_by, updated_at
		FROM dr_plans WHERE `+where+` ORDER BY updated_at DESC`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []repository.DRPlan
	for rows.Next() {
		p, err := scanDRPlan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}
