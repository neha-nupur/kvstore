package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

var _ repository.ClusterRepository = (*DB)(nil)

func validateClusterConfigJSON(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "{}", nil
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || obj == nil {
		return "", fmt.Errorf("%w: config_json must be a valid JSON object", repository.ErrValidation)
	}
	return trimmed, nil
}

func validateDesiredState(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" {
		return "running", nil
	}
	switch s {
	case "running", "paused", "stopped", "archived":
		return s, nil
	default:
		return "", fmt.Errorf("%w: invalid desired_state %q", repository.ErrValidation, s)
	}
}

func validateClusterStatus(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	switch s {
	case "registered", "provisioning", "active", "paused", "stopped", "archived":
		return s, nil
	default:
		return "", fmt.Errorf("%w: invalid cluster status %q", repository.ErrValidation, s)
	}
}

func validateObservedState(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	switch s {
	case "unknown", "healthy", "degraded", "unreachable", "stopped":
		return s, nil
	default:
		return "", fmt.Errorf("%w: invalid observed_state %q", repository.ErrValidation, s)
	}
}

func validateNodeRole(r string) (string, error) {
	r = strings.ToLower(strings.TrimSpace(r))
	if r == "" {
		return "voter", nil
	}
	switch r {
	case "voter", "learner", "leader", "follower":
		return r, nil
	default:
		return "", fmt.Errorf("%w: invalid node role %q", repository.ErrValidation, r)
	}
}

func validateNodeStatus(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	switch s {
	case "registered", "active", "degraded", "unreachable", "removed":
		return s, nil
	default:
		return "", fmt.Errorf("%w: invalid node status %q", repository.ErrValidation, s)
	}
}

func scanCluster(row interface{ Scan(dest ...any) error }) (repository.Cluster, error) {
	var c repository.Cluster
	var lastHealth, archived sql.NullTime
	err := row.Scan(
		&c.ID, &c.OrgID, &c.ProjectID, &c.EnvironmentID, &c.Name, &c.Slug, &c.Description,
		&c.Region, &c.GatewayURL, &c.ReplicationFactor, &c.Status, &c.DesiredState, &c.ObservedState,
		&c.ConfigJSON, &lastHealth, &c.LastError, &archived, &c.CreatedAt, &c.UpdatedAt,
	)
	if err != nil {
		return repository.Cluster{}, err
	}
	if lastHealth.Valid {
		t := lastHealth.Time
		c.LastHealthAt = &t
	}
	if archived.Valid {
		t := archived.Time
		c.ArchivedAt = &t
	}
	return c, nil
}

func scanClusterNode(row interface{ Scan(dest ...any) error }) (repository.ClusterNode, error) {
	var n repository.ClusterNode
	var lastSeen sql.NullTime
	err := row.Scan(
		&n.ID, &n.ClusterID, &n.RaftNodeID, &n.Name, &n.TCPAddr, &n.HTTPAddr,
		&n.Role, &n.Status, &lastSeen, &n.LastError, &n.CreatedAt, &n.UpdatedAt,
	)
	if err != nil {
		return repository.ClusterNode{}, err
	}
	if lastSeen.Valid {
		t := lastSeen.Time
		n.LastSeenAt = &t
	}
	return n, nil
}

const clusterSelectCols = `id, org_id, project_id, environment_id, name, slug, description,
	region, gateway_url, replication_factor, status, desired_state, observed_state,
	config_json, last_health_at, last_error, archived_at, created_at, updated_at`

const nodeSelectCols = `id, cluster_id, raft_node_id, name, tcp_addr, http_addr,
	role, status, last_seen_at, last_error, created_at, updated_at`

func (d *DB) CreateCluster(ctx context.Context, orgID string, in repository.CreateClusterInput) (repository.Cluster, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Cluster{}, err
	}
	name := strings.TrimSpace(in.Name)
	if name == "" || len(name) > 120 {
		return repository.Cluster{}, fmt.Errorf("%w: cluster name must be 1-120 characters", repository.ErrValidation)
	}
	slug := strings.ToLower(strings.TrimSpace(in.Slug))
	if err := validateSlug(slug); err != nil {
		return repository.Cluster{}, err
	}
	region := strings.TrimSpace(in.Region)
	if region == "" {
		region = "local"
	}
	rf := in.ReplicationFactor
	if rf == 0 {
		rf = 3
	}
	if rf < 1 || rf > 15 {
		return repository.Cluster{}, fmt.Errorf("%w: replication_factor must be between 1 and 15", repository.ErrValidation)
	}
	desired, err := validateDesiredState(in.DesiredState)
	if err != nil {
		return repository.Cluster{}, err
	}
	if desired == "archived" {
		return repository.Cluster{}, fmt.Errorf("%w: cannot create cluster in archived state", repository.ErrValidation)
	}
	cfgJSON, err := validateClusterConfigJSON(in.ConfigJSON)
	if err != nil {
		return repository.Cluster{}, err
	}

	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.Cluster{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// Verify org -> project -> environment ownership chain atomically before quota check.
	var verifiedEnvID string
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT e.id
		FROM environments e
		JOIN projects p ON p.id = e.project_id
		WHERE e.id = ? AND e.project_id = ? AND p.org_id = ? AND p.status <> 'archived'`),
		in.EnvironmentID, in.ProjectID, orgID,
	).Scan(&verifiedEnvID)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Cluster{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.Cluster{}, err
	}

	// Lock org_quotas row inside the transaction to serialize concurrent cluster
	// creations for this organization on PostgreSQL as well as SQLite.
	var maxClusters int
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT max_clusters FROM org_quotas WHERE org_id = ?`+d.forUpdateClause()),
		orgID,
	).Scan(&maxClusters)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Cluster{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.Cluster{}, err
	}
	var currentClusters int
	if err := tx.QueryRowContext(ctx, d.q(`
		SELECT COUNT(*) FROM clusters WHERE org_id = ? AND archived_at IS NULL`),
		orgID,
	).Scan(&currentClusters); err != nil {
		return repository.Cluster{}, err
	}
	if currentClusters >= maxClusters {
		return repository.Cluster{}, fmt.Errorf("%w: cluster limit (%d) reached", repository.ErrQuotaExceeded, maxClusters)
	}

	now := time.Now().UTC()
	c := repository.Cluster{
		ID:                newID("clu"),
		OrgID:             orgID,
		ProjectID:         in.ProjectID,
		EnvironmentID:     verifiedEnvID,
		Name:              name,
		Slug:              slug,
		Description:       strings.TrimSpace(in.Description),
		Region:            region,
		GatewayURL:        strings.TrimSpace(in.GatewayURL),
		ReplicationFactor: rf,
		Status:            "registered",
		DesiredState:      desired,
		ObservedState:     "unknown",
		ConfigJSON:        cfgJSON,
		CreatedAt:         now,
		UpdatedAt:         now,
	}

	_, err = tx.ExecContext(ctx, d.q(`
		INSERT INTO clusters (
			id, org_id, project_id, environment_id, name, slug, description,
			region, gateway_url, replication_factor, status, desired_state, observed_state,
			config_json, last_error, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?)`),
		c.ID, c.OrgID, c.ProjectID, c.EnvironmentID, c.Name, c.Slug, c.Description,
		c.Region, c.GatewayURL, c.ReplicationFactor, c.Status, c.DesiredState, c.ObservedState,
		c.ConfigJSON, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.Cluster{}, fmt.Errorf("%w: cluster slug %q already exists in this project", repository.ErrConflict, c.Slug)
		}
		return repository.Cluster{}, err
	}
	if err := tx.Commit(); err != nil {
		return repository.Cluster{}, err
	}
	return c, nil
}

func (d *DB) GetCluster(ctx context.Context, orgID, clusterID string) (repository.Cluster, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Cluster{}, err
	}
	c, err := scanCluster(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT `+clusterSelectCols+` FROM clusters WHERE id = ? AND org_id = ?`),
		clusterID, orgID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Cluster{}, repository.ErrNotFound
	}
	return c, err
}

func (d *DB) ListClusters(ctx context.Context, orgID string, filter repository.ClusterFilter, opts repository.ListOptions) (repository.Page[repository.Cluster], error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Page[repository.Cluster]{}, err
	}
	limit, offset := normalizePage(opts)

	where := []string{"org_id = ?"}
	args := []any{orgID}
	if filter.ProjectID != "" {
		where = append(where, "project_id = ?")
		args = append(args, filter.ProjectID)
	}
	if filter.EnvironmentID != "" {
		where = append(where, "environment_id = ?")
		args = append(args, filter.EnvironmentID)
	}
	if filter.Status != "" {
		where = append(where, "status = ?")
		args = append(args, filter.Status)
	} else if !filter.IncludeArchived {
		where = append(where, "archived_at IS NULL")
	}
	whereSQL := strings.Join(where, " AND ")

	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM clusters WHERE `+whereSQL), args...).Scan(&total); err != nil {
		return repository.Page[repository.Cluster]{}, err
	}

	queryArgs := append(append([]any{}, args...), limit, offset)
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT `+clusterSelectCols+` FROM clusters WHERE `+whereSQL+` ORDER BY created_at DESC LIMIT ? OFFSET ?`),
		queryArgs...,
	)
	if err != nil {
		return repository.Page[repository.Cluster]{}, err
	}
	defer rows.Close()

	items := make([]repository.Cluster, 0)
	for rows.Next() {
		c, err := scanCluster(rows)
		if err != nil {
			return repository.Page[repository.Cluster]{}, err
		}
		items = append(items, c)
	}
	return repository.Page[repository.Cluster]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) UpdateCluster(ctx context.Context, orgID, clusterID string, in repository.UpdateClusterInput) (repository.Cluster, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Cluster{}, err
	}
	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.Cluster{}, err
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := scanCluster(tx.QueryRowContext(ctx, d.q(`
		SELECT `+clusterSelectCols+` FROM clusters WHERE id = ? AND org_id = ?`+d.forUpdateClause()),
		clusterID, orgID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Cluster{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.Cluster{}, err
	}
	if cur.ArchivedAt != nil {
		return repository.Cluster{}, fmt.Errorf("%w: cannot modify an archived cluster", repository.ErrPreconditionFailed)
	}

	if in.Name != nil {
		name := strings.TrimSpace(*in.Name)
		if name == "" || len(name) > 120 {
			return repository.Cluster{}, fmt.Errorf("%w: cluster name must be 1-120 characters", repository.ErrValidation)
		}
		cur.Name = name
	}
	if in.Description != nil {
		cur.Description = strings.TrimSpace(*in.Description)
	}
	if in.Region != nil {
		r := strings.TrimSpace(*in.Region)
		if r == "" {
			return repository.Cluster{}, fmt.Errorf("%w: region cannot be empty", repository.ErrValidation)
		}
		cur.Region = r
	}
	if in.GatewayURL != nil {
		cur.GatewayURL = strings.TrimSpace(*in.GatewayURL)
	}
	if in.ReplicationFactor != nil {
		if *in.ReplicationFactor < 1 || *in.ReplicationFactor > 15 {
			return repository.Cluster{}, fmt.Errorf("%w: replication_factor must be between 1 and 15", repository.ErrValidation)
		}
		cur.ReplicationFactor = *in.ReplicationFactor
	}
	if in.Status != nil {
		st, err := validateClusterStatus(*in.Status)
		if err != nil {
			return repository.Cluster{}, err
		}
		if st == "archived" {
			return repository.Cluster{}, fmt.Errorf("%w: use ArchiveCluster to archive a cluster", repository.ErrValidation)
		}
		cur.Status = st
	}
	if in.DesiredState != nil {
		ds, err := validateDesiredState(*in.DesiredState)
		if err != nil {
			return repository.Cluster{}, err
		}
		if ds == "archived" {
			return repository.Cluster{}, fmt.Errorf("%w: use ArchiveCluster to archive a cluster", repository.ErrValidation)
		}
		cur.DesiredState = ds
	}
	if in.ObservedState != nil {
		os, err := validateObservedState(*in.ObservedState)
		if err != nil {
			return repository.Cluster{}, err
		}
		cur.ObservedState = os
	}
	if in.ConfigJSON != nil {
		cfg, err := validateClusterConfigJSON(*in.ConfigJSON)
		if err != nil {
			return repository.Cluster{}, err
		}
		cur.ConfigJSON = cfg
	}
	if in.LastHealthAt != nil {
		t := in.LastHealthAt.UTC()
		cur.LastHealthAt = &t
	}
	if in.LastError != nil {
		cur.LastError = strings.TrimSpace(*in.LastError)
	}

	cur.UpdatedAt = time.Now().UTC()
	_, err = tx.ExecContext(ctx, d.q(`
		UPDATE clusters SET
			name = ?, description = ?, region = ?, gateway_url = ?, replication_factor = ?,
			status = ?, desired_state = ?, observed_state = ?, config_json = ?,
			last_health_at = ?, last_error = ?, updated_at = ?
		WHERE id = ? AND org_id = ?`),
		cur.Name, cur.Description, cur.Region, cur.GatewayURL, cur.ReplicationFactor,
		cur.Status, cur.DesiredState, cur.ObservedState, cur.ConfigJSON,
		cur.LastHealthAt, cur.LastError, cur.UpdatedAt,
		clusterID, orgID,
	)
	if err != nil {
		return repository.Cluster{}, err
	}
	if err := tx.Commit(); err != nil {
		return repository.Cluster{}, err
	}
	return cur, nil
}

func (d *DB) ArchiveCluster(ctx context.Context, orgID, clusterID string) (repository.Cluster, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Cluster{}, err
	}
	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.Cluster{}, err
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := scanCluster(tx.QueryRowContext(ctx, d.q(`
		SELECT `+clusterSelectCols+` FROM clusters WHERE id = ? AND org_id = ?`+d.forUpdateClause()),
		clusterID, orgID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Cluster{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.Cluster{}, err
	}
	if cur.ArchivedAt != nil {
		return cur, nil
	}

	now := time.Now().UTC()
	cur.Status = "archived"
	cur.DesiredState = "archived"
	cur.ArchivedAt = &now
	cur.UpdatedAt = now

	if _, err := tx.ExecContext(ctx, d.q(`
		UPDATE clusters SET status = ?, desired_state = ?, archived_at = ?, updated_at = ?
		WHERE id = ? AND org_id = ?`),
		cur.Status, cur.DesiredState, now, now, clusterID, orgID,
	); err != nil {
		return repository.Cluster{}, err
	}
	if err := tx.Commit(); err != nil {
		return repository.Cluster{}, err
	}
	return cur, nil
}

func (d *DB) CreateClusterNode(ctx context.Context, orgID, clusterID string, in repository.CreateNodeInput) (repository.ClusterNode, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterNode{}, err
	}
	if in.RaftNodeID <= 0 {
		return repository.ClusterNode{}, fmt.Errorf("%w: raft_node_id must be positive", repository.ErrValidation)
	}
	name := strings.TrimSpace(in.Name)
	if name == "" || len(name) > 120 {
		return repository.ClusterNode{}, fmt.Errorf("%w: node name must be 1-120 characters", repository.ErrValidation)
	}
	tcpAddr := strings.TrimSpace(in.TCPAddr)
	if tcpAddr == "" {
		return repository.ClusterNode{}, fmt.Errorf("%w: tcp_addr is required", repository.ErrValidation)
	}
	role, err := validateNodeRole(in.Role)
	if err != nil {
		return repository.ClusterNode{}, err
	}

	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.ClusterNode{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// Lock org_quotas row inside the transaction to serialize concurrent node
	// registrations for this organization on PostgreSQL as well as SQLite.
	var maxNodes int
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT max_nodes FROM org_quotas WHERE org_id = ?`+d.forUpdateClause()),
		orgID,
	).Scan(&maxNodes)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterNode{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.ClusterNode{}, err
	}
	var currentNodes int
	if err := tx.QueryRowContext(ctx, d.q(`
		SELECT COUNT(*) FROM nodes n
		JOIN clusters c ON c.id = n.cluster_id
		WHERE c.org_id = ? AND c.archived_at IS NULL AND n.status <> 'removed'`),
		orgID,
	).Scan(&currentNodes); err != nil {
		return repository.ClusterNode{}, err
	}
	if currentNodes >= maxNodes {
		return repository.ClusterNode{}, fmt.Errorf("%w: node limit (%d) reached", repository.ErrQuotaExceeded, maxNodes)
	}

	var archived sql.NullTime
	err = tx.QueryRowContext(ctx, d.q(`
		SELECT archived_at FROM clusters WHERE id = ? AND org_id = ?`),
		clusterID, orgID,
	).Scan(&archived)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterNode{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.ClusterNode{}, err
	}
	if archived.Valid {
		return repository.ClusterNode{}, fmt.Errorf("%w: cannot add nodes to an archived cluster", repository.ErrPreconditionFailed)
	}

	now := time.Now().UTC()
	n := repository.ClusterNode{
		ID:         newID("nod"),
		ClusterID:  clusterID,
		RaftNodeID: in.RaftNodeID,
		Name:       name,
		TCPAddr:    tcpAddr,
		HTTPAddr:   strings.TrimSpace(in.HTTPAddr),
		Role:       role,
		Status:     "registered",
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	_, err = tx.ExecContext(ctx, d.q(`
		INSERT INTO nodes (
			id, cluster_id, raft_node_id, name, tcp_addr, http_addr,
			role, status, last_error, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?)`),
		n.ID, n.ClusterID, n.RaftNodeID, n.Name, n.TCPAddr, n.HTTPAddr,
		n.Role, n.Status, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.ClusterNode{}, fmt.Errorf("%w: raft_node_id %d already exists in cluster", repository.ErrConflict, n.RaftNodeID)
		}
		return repository.ClusterNode{}, err
	}
	if err := tx.Commit(); err != nil {
		return repository.ClusterNode{}, err
	}
	return n, nil
}

func (d *DB) GetClusterNode(ctx context.Context, orgID, clusterID, nodeID string) (repository.ClusterNode, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterNode{}, err
	}
	n, err := scanClusterNode(d.SQL.QueryRowContext(ctx, d.q(`
		SELECT n.id, n.cluster_id, n.raft_node_id, n.name, n.tcp_addr, n.http_addr,
		       n.role, n.status, n.last_seen_at, n.last_error, n.created_at, n.updated_at
		FROM nodes n
		JOIN clusters c ON c.id = n.cluster_id
		WHERE n.id = ? AND n.cluster_id = ? AND c.org_id = ?`),
		nodeID, clusterID, orgID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterNode{}, repository.ErrNotFound
	}
	return n, err
}

func (d *DB) ListClusterNodes(ctx context.Context, orgID, clusterID string, opts repository.ListOptions) (repository.Page[repository.ClusterNode], error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Page[repository.ClusterNode]{}, err
	}
	var exists string
	err := d.SQL.QueryRowContext(ctx, d.q(`SELECT id FROM clusters WHERE id = ? AND org_id = ?`), clusterID, orgID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Page[repository.ClusterNode]{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.Page[repository.ClusterNode]{}, err
	}

	limit, offset := normalizePage(opts)
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM nodes WHERE cluster_id = ?`), clusterID).Scan(&total); err != nil {
		return repository.Page[repository.ClusterNode]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT `+nodeSelectCols+` FROM nodes WHERE cluster_id = ? ORDER BY raft_node_id ASC LIMIT ? OFFSET ?`),
		clusterID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.ClusterNode]{}, err
	}
	defer rows.Close()

	items := make([]repository.ClusterNode, 0)
	for rows.Next() {
		n, err := scanClusterNode(rows)
		if err != nil {
			return repository.Page[repository.ClusterNode]{}, err
		}
		items = append(items, n)
	}
	return repository.Page[repository.ClusterNode]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) UpdateClusterNode(ctx context.Context, orgID, clusterID, nodeID string, in repository.UpdateNodeInput) (repository.ClusterNode, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterNode{}, err
	}
	tx, err := d.beginTx(ctx)
	if err != nil {
		return repository.ClusterNode{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// Verify cluster ownership in the same transaction.
	var verifiedClusterID string
	err = tx.QueryRowContext(ctx, d.q(`SELECT id FROM clusters WHERE id = ? AND org_id = ?`), clusterID, orgID).Scan(&verifiedClusterID)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterNode{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.ClusterNode{}, err
	}

	cur, err := scanClusterNode(tx.QueryRowContext(ctx, d.q(`
		SELECT `+nodeSelectCols+` FROM nodes WHERE id = ? AND cluster_id = ?`+d.forUpdateClause()),
		nodeID, verifiedClusterID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return repository.ClusterNode{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.ClusterNode{}, err
	}

	if in.Name != nil {
		name := strings.TrimSpace(*in.Name)
		if name == "" || len(name) > 120 {
			return repository.ClusterNode{}, fmt.Errorf("%w: node name must be 1-120 characters", repository.ErrValidation)
		}
		cur.Name = name
	}
	if in.TCPAddr != nil {
		addr := strings.TrimSpace(*in.TCPAddr)
		if addr == "" {
			return repository.ClusterNode{}, fmt.Errorf("%w: tcp_addr cannot be empty", repository.ErrValidation)
		}
		cur.TCPAddr = addr
	}
	if in.HTTPAddr != nil {
		cur.HTTPAddr = strings.TrimSpace(*in.HTTPAddr)
	}
	if in.Role != nil {
		r, err := validateNodeRole(*in.Role)
		if err != nil {
			return repository.ClusterNode{}, err
		}
		cur.Role = r
	}
	if in.Status != nil {
		st, err := validateNodeStatus(*in.Status)
		if err != nil {
			return repository.ClusterNode{}, err
		}
		cur.Status = st
	}
	if in.LastSeenAt != nil {
		t := in.LastSeenAt.UTC()
		cur.LastSeenAt = &t
	}
	if in.LastError != nil {
		cur.LastError = strings.TrimSpace(*in.LastError)
	}

	cur.UpdatedAt = time.Now().UTC()
	_, err = tx.ExecContext(ctx, d.q(`
		UPDATE nodes SET
			name = ?, tcp_addr = ?, http_addr = ?, role = ?, status = ?,
			last_seen_at = ?, last_error = ?, updated_at = ?
		WHERE id = ? AND cluster_id = ?`),
		cur.Name, cur.TCPAddr, cur.HTTPAddr, cur.Role, cur.Status,
		cur.LastSeenAt, cur.LastError, cur.UpdatedAt,
		nodeID, verifiedClusterID,
	)
	if err != nil {
		return repository.ClusterNode{}, err
	}
	if err := tx.Commit(); err != nil {
		return repository.ClusterNode{}, err
	}
	return cur, nil
}
