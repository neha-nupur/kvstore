// Package migrations manages versioned, transactional SQL schema upgrades
// for both SQLite and PostgreSQL control-plane databases.
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"kvstore/internal/controlplane/config"
)

//go:embed sql/*.sql
var sqlFS embed.FS

// Run applies all pending migrations for the given database driver inside
// transactions and records each applied version in schema_migrations.
// Calling Run multiple times is idempotent.
func Run(ctx context.Context, db *sql.DB, driver string) (int, error) {
	if driver == config.DriverPostgres {
		// Serialize concurrent startup/package migrations across processes using a session advisory lock.
		conn, err := db.Conn(ctx)
		if err != nil {
			return 0, fmt.Errorf("migrations: acquire postgres conn: %w", err)
		}
		defer func() { _ = conn.Close() }()
		const lockID int64 = 748291043
		if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", lockID); err != nil {
			return 0, fmt.Errorf("migrations: acquire advisory lock: %w", err)
		}
		defer func() {
			_, _ = conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1)", lockID)
		}()
	}

	if err := ensureMigrationsTable(ctx, db, driver); err != nil {
		return 0, err
	}

	suffix := "." + driver + ".sql"
	entries, err := fs.ReadDir(sqlFS, "sql")
	if err != nil {
		return 0, fmt.Errorf("migrations: read embedded dir: %w", err)
	}

	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), suffix) {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)

	appliedCount := 0
	for _, name := range files {
		version := strings.TrimSuffix(name, suffix)
		already, err := isApplied(ctx, db, driver, version)
		if err != nil {
			return appliedCount, err
		}
		if already {
			continue
		}

		raw, err := fs.ReadFile(sqlFS, "sql/"+name)
		if err != nil {
			return appliedCount, fmt.Errorf("migrations: read %s: %w", name, err)
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return appliedCount, fmt.Errorf("migrations: begin tx for %s: %w", version, err)
		}
		if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
			_ = tx.Rollback()
			return appliedCount, fmt.Errorf("migrations: exec %s: %w", version, err)
		}
		if err := recordApplied(ctx, tx, driver, version); err != nil {
			_ = tx.Rollback()
			return appliedCount, err
		}
		if err := tx.Commit(); err != nil {
			return appliedCount, fmt.Errorf("migrations: commit %s: %w", version, err)
		}
		appliedCount++
	}
	return appliedCount, nil
}

func ensureMigrationsTable(ctx context.Context, db *sql.DB, driver string) error {
	var ddl string
	switch driver {
	case config.DriverSQLite:
		ddl = `CREATE TABLE IF NOT EXISTS schema_migrations (
			version TEXT PRIMARY KEY,
			applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
		)`
	case config.DriverPostgres:
		ddl = `CREATE TABLE IF NOT EXISTS schema_migrations (
			version TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`
	default:
		return fmt.Errorf("migrations: unsupported driver %q", driver)
	}
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("migrations: create schema_migrations: %w", err)
	}
	return nil
}

func isApplied(ctx context.Context, db *sql.DB, driver, version string) (bool, error) {
	query := "SELECT COUNT(*) FROM schema_migrations WHERE version = ?"
	if driver == config.DriverPostgres {
		query = "SELECT COUNT(*) FROM schema_migrations WHERE version = $1"
	}
	var cnt int
	if err := db.QueryRowContext(ctx, query, version).Scan(&cnt); err != nil {
		return false, fmt.Errorf("migrations: check %s: %w", version, err)
	}
	return cnt > 0, nil
}

func recordApplied(ctx context.Context, tx *sql.Tx, driver, version string) error {
	query := "INSERT INTO schema_migrations (version) VALUES (?)"
	if driver == config.DriverPostgres {
		query = "INSERT INTO schema_migrations (version) VALUES ($1)"
	}
	if _, err := tx.ExecContext(ctx, query, version); err != nil {
		return fmt.Errorf("migrations: record %s: %w", version, err)
	}
	return nil
}
