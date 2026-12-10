// Package db provides the database connection abstraction for the KVStore
// Enterprise Control Plane, supporting PostgreSQL (primary enterprise store)
// and SQLite (zero-dependency local development).
package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/repository"
)

// DB wraps *sql.DB with driver metadata and health-check support.
type DB struct {
	SQL    *sql.DB
	Driver string
}

// Open connects to the configured control-plane database, applies pool/pragma
// settings, and verifies connectivity with PingContext.
func Open(ctx context.Context, driver, dsn string) (*DB, error) {
	var sqlDriver string
	switch driver {
	case config.DriverSQLite:
		sqlDriver = "sqlite"
	case config.DriverPostgres:
		sqlDriver = "pgx"
	default:
		return nil, fmt.Errorf("db: unsupported driver %q", driver)
	}

	conn, err := sql.Open(sqlDriver, dsn)
	if err != nil {
		return nil, fmt.Errorf("db: open %s: %w", driver, err)
	}

	if driver == config.DriverSQLite {
		// SQLite supports one writer at a time; bounding open connections to 1
		// prevents SQLITE_BUSY errors under concurrent requests.
		conn.SetMaxOpenConns(1)
		conn.SetMaxIdleConns(1)
		if _, err := conn.ExecContext(ctx, "PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL;"); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("db: sqlite pragmas: %w", err)
		}
	} else {
		conn.SetMaxOpenConns(25)
		conn.SetMaxIdleConns(5)
		conn.SetConnMaxLifetime(30 * time.Minute)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := conn.PingContext(pingCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("db: ping %s: %w", driver, err)
	}

	return &DB{SQL: conn, Driver: driver}, nil
}

// Close closes the underlying database connection pool.
func (d *DB) Close() error {
	if d == nil || d.SQL == nil {
		return nil
	}
	return d.SQL.Close()
}

// HealthCheck implements repository.SystemRepository.
func (d *DB) HealthCheck(ctx context.Context) (repository.DBHealth, error) {
	start := time.Now()
	if err := d.SQL.PingContext(ctx); err != nil {
		return repository.DBHealth{
			Driver:    d.Driver,
			Connected: false,
		}, err
	}
	latency := float64(time.Since(start).Microseconds()) / 1000.0

	var applied int
	row := d.SQL.QueryRowContext(ctx, "SELECT COUNT(*) FROM schema_migrations")
	if err := row.Scan(&applied); err != nil {
		return repository.DBHealth{
			Driver:    d.Driver,
			Connected: true,
			LatencyMS: latency,
		}, err
	}

	return repository.DBHealth{
		Driver:            d.Driver,
		Connected:         true,
		LatencyMS:         latency,
		MigrationsApplied: applied,
	}, nil
}

// beginTx starts a transaction using Serializable isolation on PostgreSQL so
// concurrent multi-row invariants (refresh rotation, last-owner checks) are safe.
func (d *DB) beginTx(ctx context.Context) (*sql.Tx, error) {
	if d.Driver == config.DriverPostgres {
		return d.SQL.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	}
	return d.SQL.BeginTx(ctx, nil)
}

func (d *DB) forUpdateClause() string {
	if d.Driver == config.DriverPostgres {
		return " FOR UPDATE"
	}
	return ""
}
