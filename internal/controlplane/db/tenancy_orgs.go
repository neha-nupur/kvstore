package db

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

var slugRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,62}[a-z0-9]$`)

func newID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

func (d *DB) q(query string) string {
	if d.Driver != config.DriverPostgres {
		return query
	}
	var b strings.Builder
	b.Grow(len(query) + 16)
	idx := 1
	for i := 0; i < len(query); i++ {
		if query[i] == '?' {
			fmt.Fprintf(&b, "$%d", idx)
			idx++
		} else {
			b.WriteByte(query[i])
		}
	}
	return b.String()
}

func isUniqueErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "23505")
}

func normalizePage(opts repository.ListOptions) (int, int) {
	limit := opts.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	offset := opts.Offset
	if offset < 0 {
		offset = 0
	}
	return limit, offset
}

func validateSlug(slug string) error {
	if !slugRe.MatchString(slug) {
		return fmt.Errorf("%w: slug must be 3-64 lowercase alphanumeric or hyphen characters", repository.ErrValidation)
	}
	return nil
}

func (d *DB) CreateOrganization(ctx context.Context, in repository.CreateOrgInput) (repository.Organization, error) {
	name := strings.TrimSpace(in.Name)
	slug := strings.ToLower(strings.TrimSpace(in.Slug))
	if name == "" || len(name) > 120 {
		return repository.Organization{}, fmt.Errorf("%w: organization name must be 1-120 characters", repository.ErrValidation)
	}
	if err := validateSlug(slug); err != nil {
		return repository.Organization{}, err
	}
	plan := strings.TrimSpace(in.Plan)
	if plan == "" {
		plan = "free"
	}
	retention := in.RetentionDays
	if retention == 0 {
		retention = 30
	}
	if retention < 1 || retention > 3650 {
		return repository.Organization{}, fmt.Errorf("%w: retention_days must be between 1 and 3650", repository.ErrValidation)
	}

	now := time.Now().UTC()
	org := repository.Organization{
		ID:            newID("org"),
		Name:          name,
		Slug:          slug,
		Description:   strings.TrimSpace(in.Description),
		LogoURL:       strings.TrimSpace(in.LogoURL),
		Plan:          plan,
		Status:        "active",
		RetentionDays: retention,
		CreatedAt:     now,
		UpdatedAt:     now,
	}

	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return repository.Organization{}, err
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(ctx, d.q(`
		INSERT INTO organizations (id, name, slug, description, logo_url, plan, status, retention_days, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		org.ID, org.Name, org.Slug, org.Description, org.LogoURL, org.Plan, org.Status, org.RetentionDays, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.Organization{}, fmt.Errorf("%w: organization slug %q already exists", repository.ErrConflict, org.Slug)
		}
		return repository.Organization{}, err
	}

	_, err = tx.ExecContext(ctx, d.q(`INSERT INTO org_quotas (org_id, updated_at) VALUES (?, ?)`), org.ID, now)
	if err != nil {
		return repository.Organization{}, err
	}
	if scope, ok := tenancy.FromContext(ctx); ok && scope.ActorUserID != "" {
		if _, err := tx.ExecContext(ctx, d.q(`
			INSERT INTO org_memberships (id, org_id, user_id, role_name, status, created_at, updated_at)
			VALUES (?, ?, ?, 'org_owner', 'active', ?, ?)`),
			newID("mem"), org.ID, scope.ActorUserID, now, now,
		); err != nil {
			return repository.Organization{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return repository.Organization{}, err
	}
	return org, nil
}

func (d *DB) ListOrganizations(ctx context.Context, opts repository.ListOptions) (repository.Page[repository.Organization], error) {
	limit, offset := normalizePage(opts)
	scope, hasScope := tenancy.FromContext(ctx)

	var total int
	var rows *sql.Rows
	var err error
	if hasScope && scope.OrgID != "" {
		if err = d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM organizations WHERE id = ?`), scope.OrgID).Scan(&total); err != nil {
			return repository.Page[repository.Organization]{}, err
		}
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT id, name, slug, description, logo_url, plan, status, retention_days, created_at, updated_at
			FROM organizations WHERE id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?`),
			scope.OrgID, limit, offset,
		)
	} else if hasScope && scope.ActorUserID != "" {
		if err = d.SQL.QueryRowContext(ctx, d.q(`
			SELECT COUNT(*) FROM organizations o
			JOIN org_memberships om ON om.org_id = o.id
			WHERE om.user_id = ? AND om.status = 'active'`), scope.ActorUserID).Scan(&total); err != nil {
			return repository.Page[repository.Organization]{}, err
		}
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT o.id, o.name, o.slug, o.description, o.logo_url, o.plan, o.status, o.retention_days, o.created_at, o.updated_at
			FROM organizations o
			JOIN org_memberships om ON om.org_id = o.id
			WHERE om.user_id = ? AND om.status = 'active'
			ORDER BY o.created_at DESC LIMIT ? OFFSET ?`),
			scope.ActorUserID, limit, offset,
		)
	} else {
		if err = d.SQL.QueryRowContext(ctx, `SELECT COUNT(*) FROM organizations`).Scan(&total); err != nil {
			return repository.Page[repository.Organization]{}, err
		}
		rows, err = d.SQL.QueryContext(ctx, d.q(`
			SELECT id, name, slug, description, logo_url, plan, status, retention_days, created_at, updated_at
			FROM organizations ORDER BY created_at DESC LIMIT ? OFFSET ?`),
			limit, offset,
		)
	}
	if err != nil {
		return repository.Page[repository.Organization]{}, err
	}
	defer rows.Close()

	items := make([]repository.Organization, 0)
	for rows.Next() {
		var o repository.Organization
		if err := rows.Scan(&o.ID, &o.Name, &o.Slug, &o.Description, &o.LogoURL, &o.Plan, &o.Status, &o.RetentionDays, &o.CreatedAt, &o.UpdatedAt); err != nil {
			return repository.Page[repository.Organization]{}, err
		}
		items = append(items, o)
	}
	return repository.Page[repository.Organization]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) GetOrganization(ctx context.Context, orgID string) (repository.Organization, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Organization{}, err
	}
	var o repository.Organization
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, name, slug, description, logo_url, plan, status, retention_days, created_at, updated_at
		FROM organizations WHERE id = ?`), orgID,
	).Scan(&o.ID, &o.Name, &o.Slug, &o.Description, &o.LogoURL, &o.Plan, &o.Status, &o.RetentionDays, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Organization{}, repository.ErrNotFound
	}
	return o, err
}

func (d *DB) UpdateOrganization(ctx context.Context, orgID string, in repository.UpdateOrgInput) (repository.Organization, error) {
	org, err := d.GetOrganization(ctx, orgID)
	if err != nil {
		return repository.Organization{}, err
	}
	if in.Name != nil {
		n := strings.TrimSpace(*in.Name)
		if n == "" || len(n) > 120 {
			return repository.Organization{}, fmt.Errorf("%w: organization name must be 1-120 characters", repository.ErrValidation)
		}
		org.Name = n
	}
	if in.Description != nil {
		org.Description = strings.TrimSpace(*in.Description)
	}
	if in.LogoURL != nil {
		org.LogoURL = strings.TrimSpace(*in.LogoURL)
	}
	if in.Plan != nil {
		p := strings.TrimSpace(*in.Plan)
		if p == "" {
			return repository.Organization{}, fmt.Errorf("%w: plan cannot be empty", repository.ErrValidation)
		}
		org.Plan = p
	}
	if in.Status != nil {
		switch *in.Status {
		case "active", "archived", "deactivated":
			org.Status = *in.Status
		default:
			return repository.Organization{}, fmt.Errorf("%w: invalid organization status %q", repository.ErrValidation, *in.Status)
		}
	}
	if in.RetentionDays != nil {
		if *in.RetentionDays < 1 || *in.RetentionDays > 3650 {
			return repository.Organization{}, fmt.Errorf("%w: retention_days must be between 1 and 3650", repository.ErrValidation)
		}
		org.RetentionDays = *in.RetentionDays
	}

	org.UpdatedAt = time.Now().UTC()
	_, err = d.SQL.ExecContext(ctx, d.q(`
		UPDATE organizations SET name = ?, description = ?, logo_url = ?, plan = ?, status = ?, retention_days = ?, updated_at = ?
		WHERE id = ?`),
		org.Name, org.Description, org.LogoURL, org.Plan, org.Status, org.RetentionDays, org.UpdatedAt, org.ID,
	)
	return org, err
}

func (d *DB) DeleteOrganization(ctx context.Context, orgID string, force bool) error {
	if _, err := d.GetOrganization(ctx, orgID); err != nil {
		return err
	}

	var clusterCount int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM clusters WHERE org_id = ?`), orgID).Scan(&clusterCount); err != nil {
		return err
	}
	if clusterCount > 0 {
		return fmt.Errorf("%w: cannot delete organization with %d active cluster(s)", repository.ErrPreconditionFailed, clusterCount)
	}

	if !force {
		var activeProjects int
		if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM projects WHERE org_id = ? AND status = 'active'`), orgID).Scan(&activeProjects); err != nil {
			return err
		}
		if activeProjects > 0 {
			return fmt.Errorf("%w: organization has %d active project(s); archive them or pass force=true", repository.ErrPreconditionFailed, activeProjects)
		}
	}

	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM organizations WHERE id = ?`), orgID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}
