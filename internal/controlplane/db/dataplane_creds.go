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
)

var _ repository.DataPlaneCredentialRepository = (*DB)(nil)

func (d *DB) CreateDataPlaneCredential(ctx context.Context, in repository.CreateDataPlaneCredentialInput) (repository.DataPlaneCredential, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" || len(name) > 100 {
		return repository.DataPlaneCredential{}, fmt.Errorf("%w: credential name must be 1-100 characters", repository.ErrValidation)
	}
	if strings.TrimSpace(in.TokenHash) == "" || strings.TrimSpace(in.JTI) == "" || len(in.Scopes) == 0 {
		return repository.DataPlaneCredential{}, fmt.Errorf("%w: invalid credential payload", repository.ErrValidation)
	}
	scopesBytes, err := json.Marshal(in.Scopes)
	if err != nil {
		return repository.DataPlaneCredential{}, err
	}
	now := time.Now().UTC()
	rec := repository.DataPlaneCredential{
		ID:              newID("dpc"),
		OrgID:           in.OrgID,
		ClusterID:       in.ClusterID,
		Name:            name,
		KeyPrefix:       in.KeyPrefix,
		TokenHash:       in.TokenHash,
		JTI:             in.JTI,
		KID:             in.KID,
		Scopes:          in.Scopes,
		ExpiresAt:       in.ExpiresAt.UTC(),
		CreatedByUserID: in.CreatedByUserID,
		CreatedByKeyID:  in.CreatedByKeyID,
		CreatedAt:       now,
	}
	_, err = d.SQL.ExecContext(ctx, d.q(`
		INSERT INTO dataplane_credentials
			(id, org_id, cluster_id, name, key_prefix, token_hash, jti, kid, scopes_json, expires_at, created_by_user_id, created_by_key_id, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		rec.ID, rec.OrgID, rec.ClusterID, rec.Name, rec.KeyPrefix, rec.TokenHash, rec.JTI, rec.KID, string(scopesBytes), rec.ExpiresAt, rec.CreatedByUserID, rec.CreatedByKeyID, rec.CreatedAt,
	)
	if err != nil {
		if isUniqueErr(err) {
			return repository.DataPlaneCredential{}, fmt.Errorf("%w: credential already exists", repository.ErrConflict)
		}
		return repository.DataPlaneCredential{}, err
	}
	return rec, nil
}

func (d *DB) GetDataPlaneCredential(ctx context.Context, orgID, clusterID, credID string) (repository.DataPlaneCredential, error) {
	var rec repository.DataPlaneCredential
	var scopesStr string
	var rev sql.NullTime
	err := d.SQL.QueryRowContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, name, key_prefix, jti, kid, scopes_json, expires_at, revoked_at, revoked_reason, created_by_user_id, created_by_key_id, created_at
		FROM dataplane_credentials
		WHERE id = ? AND org_id = ? AND cluster_id = ?`),
		credID, orgID, clusterID,
	).Scan(
		&rec.ID, &rec.OrgID, &rec.ClusterID, &rec.Name, &rec.KeyPrefix, &rec.JTI, &rec.KID,
		&scopesStr, &rec.ExpiresAt, &rev, &rec.RevokedReason, &rec.CreatedByUserID, &rec.CreatedByKeyID, &rec.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return repository.DataPlaneCredential{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.DataPlaneCredential{}, err
	}
	_ = json.Unmarshal([]byte(scopesStr), &rec.Scopes)
	if rev.Valid {
		t := rev.Time
		rec.RevokedAt = &t
	}
	return rec, nil
}

func (d *DB) ListDataPlaneCredentials(ctx context.Context, orgID, clusterID string, opts repository.ListOptions) (repository.Page[repository.DataPlaneCredential], error) {
	limit, offset := normalizePage(opts)
	var total int
	if err := d.SQL.QueryRowContext(ctx, d.q(`SELECT COUNT(*) FROM dataplane_credentials WHERE org_id = ? AND cluster_id = ?`), orgID, clusterID).Scan(&total); err != nil {
		return repository.Page[repository.DataPlaneCredential]{}, err
	}
	rows, err := d.SQL.QueryContext(ctx, d.q(`
		SELECT id, org_id, cluster_id, name, key_prefix, jti, kid, scopes_json, expires_at, revoked_at, revoked_reason, created_by_user_id, created_by_key_id, created_at
		FROM dataplane_credentials
		WHERE org_id = ? AND cluster_id = ?
		ORDER BY created_at DESC LIMIT ? OFFSET ?`),
		orgID, clusterID, limit, offset,
	)
	if err != nil {
		return repository.Page[repository.DataPlaneCredential]{}, err
	}
	defer rows.Close()

	items := make([]repository.DataPlaneCredential, 0)
	for rows.Next() {
		var rec repository.DataPlaneCredential
		var scopesStr string
		var rev sql.NullTime
		if err := rows.Scan(
			&rec.ID, &rec.OrgID, &rec.ClusterID, &rec.Name, &rec.KeyPrefix, &rec.JTI, &rec.KID,
			&scopesStr, &rec.ExpiresAt, &rev, &rec.RevokedReason, &rec.CreatedByUserID, &rec.CreatedByKeyID, &rec.CreatedAt,
		); err != nil {
			return repository.Page[repository.DataPlaneCredential]{}, err
		}
		_ = json.Unmarshal([]byte(scopesStr), &rec.Scopes)
		if rev.Valid {
			t := rev.Time
			rec.RevokedAt = &t
		}
		items = append(items, rec)
	}
	return repository.Page[repository.DataPlaneCredential]{
		Items:  items,
		Total:  total,
		Limit:  limit,
		Offset: offset,
	}, rows.Err()
}

func (d *DB) RevokeDataPlaneCredential(ctx context.Context, orgID, clusterID, credID, reason string) (repository.DataPlaneCredential, error) {
	now := time.Now().UTC()
	reason = strings.TrimSpace(reason)
	res, err := d.SQL.ExecContext(ctx, d.q(`
		UPDATE dataplane_credentials
		SET revoked_at = COALESCE(revoked_at, ?), revoked_reason = CASE WHEN revoked_reason = '' THEN ? ELSE revoked_reason END
		WHERE id = ? AND org_id = ? AND cluster_id = ?`),
		now, reason, credID, orgID, clusterID,
	)
	if err != nil {
		return repository.DataPlaneCredential{}, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return repository.DataPlaneCredential{}, repository.ErrNotFound
	}
	return d.GetDataPlaneCredential(ctx, orgID, clusterID, credID)
}
