package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func (d *DB) CreateProject(ctx context.Context, orgID string, in repository.CreateProjectInput) (repository.Project, error) {
	if _, err := d.GetOrganization(ctx, orgID); err != nil {
		return repository.Project{}, err
	}
	name := strings.TrimSpace(in.Name)
	slug := strings.ToLower(strings.TrimSpace(in.Slug))
	if name == "" || len(name) > 120 {
		return repository.Project{}, fmt.Errorf("%w: project name must be 1-120 characters", repository.ErrValidation)
	}
	if err := validateSlug(slug); err != nil {
		return repository.Project{}, err
	}

	// Enforce max_projects quota against measured project count.
	report, err := d.GetQuotaReport(ctx, orgID)
	if err != nil {
		return repository.Project{}, err
	}
	if report.Usage.ProjectsCount >= report.Quotas.MaxProjects {
		return repository.Project{}, fmt.Errorf("%w: project limit (%d) reached", repository.ErrQuotaExceeded, report.Quotas.MaxProjects)
	}

	now := time.Now().UTC()
	p := repository.Project{
		ID:          newID("proj"),
		OrgID:       orgID,
		Name:        name,
		Slug:        slug,
		Description: strings.TrimSpace(in.Description),
		Status:      "active",
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	_, err = d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO projects (id, org_id, name, slug, description, status, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`),
		p.ID, p.OrgID, p.Name, p.Slug, p.Description, p.Status, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.Project{}, fmt.Errorf("%w: project slug %q already exists in organization", repository.ErrConflict, p.Slug)
		}
		return repository.Project{}, err
	}
	return p, nil
}

func (d *DB) ListProjects(ctx context.Context, orgID string, opts repository.ListOptions) (repository.Page[repository.Project], error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Page[repository.Project]{}, err
	}
	limit, offset := normalizePage(opts)

	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM projects WHERE org_id = ?`), orgID).Scan(&total); err != nil {
		return repository.Page[repository.Project]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, name, slug, description, status, created_at, updated_at
		FROM projects WHERE org_id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?`),
		orgID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.Project]{}, err
	}
	defer rows.Close()

	items := make([]repository.Project, 0)
	for rows.Next() {
		var p repository.Project
		if err := rows.Scan(&p.ID, &p.OrgID, &p.Name, &p.Slug, &p.Description, &p.Status, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return repository.Page[repository.Project]{}, err
		}
		items = append(items, p)
	}
	return repository.Page[repository.Project]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) GetProject(ctx context.Context, orgID, projectID string) (repository.Project, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Project{}, err
	}
	var p repository.Project
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, name, slug, description, status, created_at, updated_at
		FROM projects WHERE id = ? AND org_id = ?`),
		projectID, orgID,
	).Scan(&p.ID, &p.OrgID, &p.Name, &p.Slug, &p.Description, &p.Status, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Project{}, repository.ErrNotFound
	}
	return p, err
}

func (d *DB) UpdateProject(ctx context.Context, orgID, projectID string, in repository.UpdateProjectInput) (repository.Project, error) {
	p, err := d.GetProject(ctx, orgID, projectID)
	if err != nil {
		return repository.Project{}, err
	}
	if in.Name != nil {
		n := strings.TrimSpace(*in.Name)
		if n == "" || len(n) > 120 {
			return repository.Project{}, fmt.Errorf("%w: project name must be 1-120 characters", repository.ErrValidation)
		}
		p.Name = n
	}
	if in.Description != nil {
		p.Description = strings.TrimSpace(*in.Description)
	}
	if in.Status != nil {
		switch *in.Status {
		case "active", "archived":
			p.Status = *in.Status
		default:
			return repository.Project{}, fmt.Errorf("%w: invalid project status %q", repository.ErrValidation, *in.Status)
		}
	}
	p.UpdatedAt = time.Now().UTC()
	_, err = d.SQL.ExecContext(ctx, d.q(`
		UPDATE projects SET name = ?, description = ?, status = ?, updated_at = ?
		WHERE id = ? AND org_id = ?`),
		p.Name, p.Description, p.Status, p.UpdatedAt, p.ID, orgID,
	)
	return p, err
}

func (d *DB) DeleteProject(ctx context.Context, orgID, projectID string) error {
	if _, err := d.GetProject(ctx, orgID, projectID); err != nil {
		return err
	}
	var clusterCount int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM clusters WHERE project_id = ? AND org_id = ?`), projectID, orgID).Scan(&clusterCount); err != nil {
		return err
	}
	if clusterCount > 0 {
		return fmt.Errorf("%w: cannot delete project with %d active cluster(s)", repository.ErrPreconditionFailed, clusterCount)
	}
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM projects WHERE id = ? AND org_id = ?`), projectID, orgID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func validateEnvKind(kind string) (string, error) {
	k := strings.ToLower(strings.TrimSpace(kind))
	switch k {
	case "development", "staging", "production":
		return k, nil
	default:
		return "", fmt.Errorf("%w: environment kind must be development, staging, or production", repository.ErrValidation)
	}
}

func (d *DB) CreateEnvironment(ctx context.Context, orgID, projectID string, in repository.CreateEnvironmentInput) (repository.Environment, error) {
	if _, err := d.GetProject(ctx, orgID, projectID); err != nil {
		return repository.Environment{}, err
	}
	name := strings.TrimSpace(in.Name)
	if name == "" || len(name) > 80 {
		return repository.Environment{}, fmt.Errorf("%w: environment name must be 1-80 characters", repository.ErrValidation)
	}
	kind, err := validateEnvKind(in.Kind)
	if err != nil {
		return repository.Environment{}, err
	}

	now := time.Now().UTC()
	e := repository.Environment{
		ID:        newID("env"),
		ProjectID: projectID,
		Name:      name,
		Kind:      kind,
		CreatedAt: now,
		UpdatedAt: now,
	}
	_, err = d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO environments (id, project_id, name, kind, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)`),
		e.ID, e.ProjectID, e.Name, e.Kind, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.Environment{}, fmt.Errorf("%w: environment %q already exists in project", repository.ErrConflict, e.Name)
		}
		return repository.Environment{}, err
	}
	return e, nil
}

func (d *DB) ListEnvironments(ctx context.Context, orgID, projectID string, opts repository.ListOptions) (repository.Page[repository.Environment], error) {
	if _, err := d.GetProject(ctx, orgID, projectID); err != nil {
		return repository.Page[repository.Environment]{}, err
	}
	limit, offset := normalizePage(opts)

	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM environments WHERE project_id = ?`), projectID).Scan(&total); err != nil {
		return repository.Page[repository.Environment]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT e.id, e.project_id, e.name, e.kind, e.created_at, e.updated_at
		FROM environments e
		JOIN projects p ON p.id = e.project_id
		WHERE e.project_id = ? AND p.org_id = ?
		ORDER BY e.created_at ASC LIMIT ? OFFSET ?`),
		projectID, orgID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.Environment]{}, err
	}
	defer rows.Close()

	items := make([]repository.Environment, 0)
	for rows.Next() {
		var e repository.Environment
		if err := rows.Scan(&e.ID, &e.ProjectID, &e.Name, &e.Kind, &e.CreatedAt, &e.UpdatedAt); err != nil {
			return repository.Page[repository.Environment]{}, err
		}
		items = append(items, e)
	}
	return repository.Page[repository.Environment]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) UpdateEnvironment(ctx context.Context, orgID, projectID, envID string, in repository.UpdateEnvironmentInput) (repository.Environment, error) {
	if _, err := d.GetProject(ctx, orgID, projectID); err != nil {
		return repository.Environment{}, err
	}
	var e repository.Environment
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT e.id, e.project_id, e.name, e.kind, e.created_at, e.updated_at
		FROM environments e
		JOIN projects p ON p.id = e.project_id
		WHERE e.id = ? AND e.project_id = ? AND p.org_id = ?`),
		envID, projectID, orgID,
	).Scan(&e.ID, &e.ProjectID, &e.Name, &e.Kind, &e.CreatedAt, &e.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Environment{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.Environment{}, err
	}

	if in.Name != nil {
		n := strings.TrimSpace(*in.Name)
		if n == "" || len(n) > 80 {
			return repository.Environment{}, fmt.Errorf("%w: environment name must be 1-80 characters", repository.ErrValidation)
		}
		e.Name = n
	}
	if in.Kind != nil {
		k, err := validateEnvKind(*in.Kind)
		if err != nil {
			return repository.Environment{}, err
		}
		e.Kind = k
	}
	e.UpdatedAt = time.Now().UTC()
	_, err = d.SQL.ExecContext(ctx, d.q(`
		UPDATE environments SET name = ?, kind = ?, updated_at = ?
		WHERE id = ? AND project_id = ?`),
		e.Name, e.Kind, e.UpdatedAt, e.ID, projectID,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.Environment{}, fmt.Errorf("%w: environment %q already exists in project", repository.ErrConflict, e.Name)
		}
		return repository.Environment{}, err
	}
	return e, nil
}

func (d *DB) DeleteEnvironment(ctx context.Context, orgID, projectID, envID string) error {
	if _, err := d.GetProject(ctx, orgID, projectID); err != nil {
		return err
	}
	var clusterCount int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM clusters WHERE environment_id = ? AND org_id = ?`), envID, orgID).Scan(&clusterCount); err != nil {
		return err
	}
	if clusterCount > 0 {
		return fmt.Errorf("%w: cannot delete environment with %d active cluster(s)", repository.ErrPreconditionFailed, clusterCount)
	}
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM environments WHERE id = ? AND project_id = ?`), envID, projectID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) CreateTeam(ctx context.Context, orgID string, in repository.CreateTeamInput) (repository.Team, error) {
	if _, err := d.GetOrganization(ctx, orgID); err != nil {
		return repository.Team{}, err
	}
	name := strings.TrimSpace(in.Name)
	if name == "" || len(name) > 100 {
		return repository.Team{}, fmt.Errorf("%w: team name must be 1-100 characters", repository.ErrValidation)
	}
	now := time.Now().UTC()
	t := repository.Team{
		ID:          newID("team"),
		OrgID:       orgID,
		Name:        name,
		Description: strings.TrimSpace(in.Description),
		Status:      "active",
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	_, err := d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO teams (id, org_id, name, description, status, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`),
		t.ID, t.OrgID, t.Name, t.Description, t.Status, now, now,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.Team{}, fmt.Errorf("%w: team %q already exists in organization", repository.ErrConflict, t.Name)
		}
		return repository.Team{}, err
	}
	return t, nil
}

func (d *DB) ListTeams(ctx context.Context, orgID string, opts repository.ListOptions) (repository.Page[repository.Team], error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Page[repository.Team]{}, err
	}
	limit, offset := normalizePage(opts)

	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM teams WHERE org_id = ?`), orgID).Scan(&total); err != nil {
		return repository.Page[repository.Team]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, name, description, status, created_at, updated_at
		FROM teams WHERE org_id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?`),
		orgID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.Team]{}, err
	}
	defer rows.Close()

	items := make([]repository.Team, 0)
	for rows.Next() {
		var t repository.Team
		if err := rows.Scan(&t.ID, &t.OrgID, &t.Name, &t.Description, &t.Status, &t.CreatedAt, &t.UpdatedAt); err != nil {
			return repository.Page[repository.Team]{}, err
		}
		items = append(items, t)
	}
	return repository.Page[repository.Team]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) GetTeam(ctx context.Context, orgID, teamID string) (repository.Team, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.Team{}, err
	}
	var t repository.Team
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, name, description, status, created_at, updated_at
		FROM teams WHERE id = ? AND org_id = ?`),
		teamID, orgID,
	).Scan(&t.ID, &t.OrgID, &t.Name, &t.Description, &t.Status, &t.CreatedAt, &t.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.Team{}, repository.ErrNotFound
	}
	return t, err
}

func (d *DB) UpdateTeam(ctx context.Context, orgID, teamID string, in repository.UpdateTeamInput) (repository.Team, error) {
	t, err := d.GetTeam(ctx, orgID, teamID)
	if err != nil {
		return repository.Team{}, err
	}
	if in.Name != nil {
		n := strings.TrimSpace(*in.Name)
		if n == "" || len(n) > 100 {
			return repository.Team{}, fmt.Errorf("%w: team name must be 1-100 characters", repository.ErrValidation)
		}
		t.Name = n
	}
	if in.Description != nil {
		t.Description = strings.TrimSpace(*in.Description)
	}
	if in.Status != nil {
		switch *in.Status {
		case "active", "archived":
			t.Status = *in.Status
		default:
			return repository.Team{}, fmt.Errorf("%w: invalid team status %q", repository.ErrValidation, *in.Status)
		}
	}
	t.UpdatedAt = time.Now().UTC()
	_, err = d.SQL.ExecContext(ctx, d.q(`
		UPDATE teams SET name = ?, description = ?, status = ?, updated_at = ?
		WHERE id = ? AND org_id = ?`),
		t.Name, t.Description, t.Status, t.UpdatedAt, t.ID, orgID,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.Team{}, fmt.Errorf("%w: team %q already exists in organization", repository.ErrConflict, t.Name)
		}
		return repository.Team{}, err
	}
	return t, nil
}

func (d *DB) DeleteTeam(ctx context.Context, orgID, teamID string) error {
	if _, err := d.GetTeam(ctx, orgID, teamID); err != nil {
		return err
	}
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM teams WHERE id = ? AND org_id = ?`), teamID, orgID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) AddTeamMember(ctx context.Context, orgID, teamID, email, name string) (repository.TeamMember, error) {
	if _, err := d.GetTeam(ctx, orgID, teamID); err != nil {
		return repository.TeamMember{}, err
	}
	email = strings.ToLower(strings.TrimSpace(email))
	name = strings.TrimSpace(name)
	if email == "" || !strings.Contains(email, "@") || len(email) > 200 {
		return repository.TeamMember{}, fmt.Errorf("%w: valid email is required", repository.ErrValidation)
	}
	if name == "" {
		name = strings.SplitN(email, "@", 2)[0]
	}

	report, err := d.GetQuotaReport(ctx, orgID)
	if err != nil {
		return repository.TeamMember{}, err
	}

	tx, err := d.SQL.BeginTx(ctx, nil)
	if err != nil {
		return repository.TeamMember{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var userID, userName string
	err = tx.QueryRowContext(ctx, d.q(`SELECT id, name FROM users WHERE email = ?`), email).Scan(&userID, &userName)
	now := time.Now().UTC()
	if errors.Is(err, sql.ErrNoRows) {
		userID = newID("usr")
		userName = name
		if _, err := tx.ExecContext(ctx, d.q(`
			INSERT INTO users (id, email, name, status, created_at, updated_at)
			VALUES (?, ?, ?, 'active', ?, ?)`),
			userID, email, userName, now, now,
		); err != nil {
			return repository.TeamMember{}, err
		}
	} else if err != nil {
		return repository.TeamMember{}, err
	}

	// Check if user already counts toward org's distinct team members before enforcing quota.
	var alreadyInOrg int
	if err := tx.QueryRowContext(ctx, d.q(`
		SELECT COUNT(*) FROM team_members tm
		JOIN teams t ON t.id = tm.team_id
		WHERE t.org_id = ? AND tm.user_id = ?`), orgID, userID).Scan(&alreadyInOrg); err != nil {
		return repository.TeamMember{}, err
	}
	if alreadyInOrg == 0 && report.Usage.TeamMembersCount >= report.Quotas.MaxTeamMembers {
		return repository.TeamMember{}, fmt.Errorf("%w: team member limit (%d) reached", repository.ErrQuotaExceeded, report.Quotas.MaxTeamMembers)
	}

	if _, err := tx.ExecContext(ctx, d.q(`INSERT INTO team_members (team_id, user_id, added_at) VALUES (?, ?, ?)`), teamID, userID, now); err != nil {
		if isUniqueErr(err) {
			return repository.TeamMember{}, fmt.Errorf("%w: user %q is already a member of this team", repository.ErrConflict, email)
		}
		return repository.TeamMember{}, err
	}
	if err := tx.Commit(); err != nil {
		return repository.TeamMember{}, err
	}
	return repository.TeamMember{TeamID: teamID, UserID: userID, Email: email, Name: userName, AddedAt: now}, nil
}

func (d *DB) ListTeamMembers(ctx context.Context, orgID, teamID string, opts repository.ListOptions) (repository.Page[repository.TeamMember], error) {
	if _, err := d.GetTeam(ctx, orgID, teamID); err != nil {
		return repository.Page[repository.TeamMember]{}, err
	}
	limit, offset := normalizePage(opts)

	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT COUNT(*) FROM team_members tm
		JOIN teams t ON t.id = tm.team_id
		WHERE tm.team_id = ? AND t.org_id = ?`), teamID, orgID).Scan(&total); err != nil {
		return repository.Page[repository.TeamMember]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT tm.team_id, tm.user_id, u.email, u.name, tm.added_at
		FROM team_members tm
		JOIN teams t ON t.id = tm.team_id
		JOIN users u ON u.id = tm.user_id
		WHERE tm.team_id = ? AND t.org_id = ?
		ORDER BY tm.added_at ASC LIMIT ? OFFSET ?`),
		teamID, orgID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.TeamMember]{}, err
	}
	defer rows.Close()

	items := make([]repository.TeamMember, 0)
	for rows.Next() {
		var m repository.TeamMember
		if err := rows.Scan(&m.TeamID, &m.UserID, &m.Email, &m.Name, &m.AddedAt); err != nil {
			return repository.Page[repository.TeamMember]{}, err
		}
		items = append(items, m)
	}
	return repository.Page[repository.TeamMember]{Items: items, Total: total, Limit: limit, Offset: offset}, rows.Err()
}

func (d *DB) RemoveTeamMember(ctx context.Context, orgID, teamID, userID string) error {
	if _, err := d.GetTeam(ctx, orgID, teamID); err != nil {
		return err
	}
	res, err := d.SQL.ExecContext(ctx, d.q(`DELETE FROM team_members WHERE team_id = ? AND user_id = ?`), teamID, userID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return repository.ErrNotFound
	}
	return nil
}

func (d *DB) GetQuotaReport(ctx context.Context, orgID string) (repository.QuotaReport, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.QuotaReport{}, err
	}
	var q repository.OrgQuotas
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT org_id, max_projects, max_clusters, max_nodes, max_storage_bytes, max_api_requests_per_min, max_team_members, updated_at
		FROM org_quotas WHERE org_id = ?`), orgID,
	).Scan(&q.OrgID, &q.MaxProjects, &q.MaxClusters, &q.MaxNodes, &q.MaxStorageBytes, &q.MaxAPIRequestsPerMin, &q.MaxTeamMembers, &q.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.QuotaReport{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.QuotaReport{}, err
	}

	var u repository.OrgUsage
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM projects WHERE org_id = ?`), orgID).Scan(&u.ProjectsCount); err != nil {
		return repository.QuotaReport{}, err
	}
	if err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT COUNT(*) FROM environments e JOIN projects p ON p.id = e.project_id WHERE p.org_id = ?`), orgID).Scan(&u.EnvironmentsCount); err != nil {
		return repository.QuotaReport{}, err
	}
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM teams WHERE org_id = ?`), orgID).Scan(&u.TeamsCount); err != nil {
		return repository.QuotaReport{}, err
	}
	if err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT COUNT(DISTINCT tm.user_id) FROM team_members tm JOIN teams t ON t.id = tm.team_id WHERE t.org_id = ?`), orgID).Scan(&u.TeamMembersCount); err != nil {
		return repository.QuotaReport{}, err
	}
	// ClustersCount, NodesCount, StorageBytes, APIRequestsPerMin remain nil
	// until live Data Plane orchestration and telemetry collection are wired.
	return repository.QuotaReport{Quotas: q, Usage: u}, nil
}

func (d *DB) UpdateQuotas(ctx context.Context, orgID string, in repository.UpdateQuotasInput) (repository.OrgQuotas, error) {
	rep, err := d.GetQuotaReport(ctx, orgID)
	if err != nil {
		return repository.OrgQuotas{}, err
	}
	q := rep.Quotas
	if in.MaxProjects != nil {
		if *in.MaxProjects < 0 {
			return repository.OrgQuotas{}, fmt.Errorf("%w: max_projects must be non-negative", repository.ErrValidation)
		}
		q.MaxProjects = *in.MaxProjects
	}
	if in.MaxClusters != nil {
		if *in.MaxClusters < 0 {
			return repository.OrgQuotas{}, fmt.Errorf("%w: max_clusters must be non-negative", repository.ErrValidation)
		}
		q.MaxClusters = *in.MaxClusters
	}
	if in.MaxNodes != nil {
		if *in.MaxNodes < 0 {
			return repository.OrgQuotas{}, fmt.Errorf("%w: max_nodes must be non-negative", repository.ErrValidation)
		}
		q.MaxNodes = *in.MaxNodes
	}
	if in.MaxStorageBytes != nil {
		if *in.MaxStorageBytes < 0 {
			return repository.OrgQuotas{}, fmt.Errorf("%w: max_storage_bytes must be non-negative", repository.ErrValidation)
		}
		q.MaxStorageBytes = *in.MaxStorageBytes
	}
	if in.MaxAPIRequestsPerMin != nil {
		if *in.MaxAPIRequestsPerMin < 0 {
			return repository.OrgQuotas{}, fmt.Errorf("%w: max_api_requests_per_min must be non-negative", repository.ErrValidation)
		}
		q.MaxAPIRequestsPerMin = *in.MaxAPIRequestsPerMin
	}
	if in.MaxTeamMembers != nil {
		if *in.MaxTeamMembers < 0 {
			return repository.OrgQuotas{}, fmt.Errorf("%w: max_team_members must be non-negative", repository.ErrValidation)
		}
		q.MaxTeamMembers = *in.MaxTeamMembers
	}

	q.UpdatedAt = time.Now().UTC()
	_, err = d.SQL.ExecContext(ctx, d.q(`
		UPDATE org_quotas
		SET max_projects = ?, max_clusters = ?, max_nodes = ?, max_storage_bytes = ?, max_api_requests_per_min = ?, max_team_members = ?, updated_at = ?
		WHERE org_id = ?`),
		q.MaxProjects, q.MaxClusters, q.MaxNodes, q.MaxStorageBytes, q.MaxAPIRequestsPerMin, q.MaxTeamMembers, q.UpdatedAt, orgID,
	)
	return q, err
}
