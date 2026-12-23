package db_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
)

func TestSQLiteOpenAndMigrationsIdempotent(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "cp.db")

	d, err := db.Open(ctx, config.DriverSQLite, dsn)
	if err != nil {
		t.Fatalf("db.Open(sqlite): %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })

	applied, err := migrations.Run(ctx, d.SQL, config.DriverSQLite)
	if err != nil {
		t.Fatalf("migrations.Run #1: %v", err)
	}
	if applied != 12 {
		t.Fatalf("expected 12 applied migrations on fresh db, got %d", applied)
	}

	// Second run must be idempotent.
	applied2, err := migrations.Run(ctx, d.SQL, config.DriverSQLite)
	if err != nil {
		t.Fatalf("migrations.Run #2: %v", err)
	}
	if applied2 != 0 {
		t.Fatalf("expected 0 applied migrations on second run, got %d", applied2)
	}

	health, err := d.HealthCheck(ctx)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if !health.Connected || health.Driver != config.DriverSQLite || health.MigrationsApplied != 12 {
		t.Fatalf("unexpected health: %+v", health)
	}

	// Verify foreign-key enforcement is active.
	_, err = d.SQL.ExecContext(ctx,
		`INSERT INTO projects (id, org_id, name, slug) VALUES ('p1', 'nonexistent-org', 'Proj', 'proj')`)
	if err == nil {
		t.Fatal("expected foreign key violation when inserting project with missing org_id")
	}
}

func TestPostgresOpenAndMigrationsIfConfigured(t *testing.T) {
	dsn := os.Getenv("KVCONTROL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping live PostgreSQL test")
	}
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverPostgres, dsn)
	if err != nil {
		t.Fatalf("db.Open(postgres): %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })

	if _, err := migrations.Run(ctx, d.SQL, config.DriverPostgres); err != nil {
		t.Fatalf("migrations.Run(postgres): %v", err)
	}
	health, err := d.HealthCheck(ctx)
	if err != nil || !health.Connected {
		t.Fatalf("postgres HealthCheck failed: health=%+v err=%v", health, err)
	}
}
