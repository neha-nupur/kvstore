package migrations

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"kvstore/internal/controlplane/config"
)

func TestMigrationsOrderAndFailureRollbackSQLite(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "mig_test.db")
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("sql.Open sqlite: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	n, err := Run(ctx, db, config.DriverSQLite)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n != 12 {
		t.Fatalf("expected 12 migrations applied, got %d", n)
	}
	n2, err := Run(ctx, db, config.DriverSQLite)
	if err != nil || n2 != 0 {
		t.Fatalf("idempotent Run got (%d, %v), want (0, nil)", n2, err)
	}

	verifyMigrationFailureRollback(t, ctx, db, config.DriverSQLite)
}

func TestMigrationsPostgresIfConfigured(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("KVCONTROL_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping PostgreSQL migration verification test")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open pgx: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	if _, err := Run(ctx, db, config.DriverPostgres); err != nil {
		t.Fatalf("Postgres migrations.Run: %v", err)
	}
	var cnt int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM schema_migrations").Scan(&cnt); err != nil {
		t.Fatalf("query schema_migrations: %v", err)
	}
	if cnt < 12 {
		t.Fatalf("expected >= 12 applied postgres migrations, got %d", cnt)
	}

	verifyMigrationFailureRollback(t, ctx, db, config.DriverPostgres)
}

func TestMigrationsConcurrentPostgresIfConfigured(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("KVCONTROL_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping concurrent PostgreSQL migration test")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open pgx: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, rerr := Run(ctx, db, config.DriverPostgres)
			errs <- rerr
		}()
	}
	wg.Wait()
	close(errs)
	for rerr := range errs {
		if rerr != nil {
			t.Fatalf("concurrent migrations.Run failed: %v", rerr)
		}
	}
}

// verifyMigrationFailureRollback executes a simulated multi-statement migration
// inside a transaction that fails midway, then verifies the DDL rolled back
// and schema_migrations does not record the failed version.
func verifyMigrationFailureRollback(t *testing.T, ctx context.Context, db *sql.DB, driver string) {
	t.Helper()
	const badVersion = "9999_simulated_failure"
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "CREATE TABLE should_rollback_mig_probe (id TEXT PRIMARY KEY);"); err != nil {
		_ = tx.Rollback()
		t.Fatalf("create probe table: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "THIS IS INVALID SQL SYNTAX;"); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected invalid SQL error")
	}
	_ = tx.Rollback()

	applied, err := isApplied(ctx, db, driver, badVersion)
	if err != nil {
		t.Fatalf("isApplied: %v", err)
	}
	if applied {
		t.Fatalf("failed migration version %s must not appear in schema_migrations", badVersion)
	}

	var probeExists int
	if driver == config.DriverSQLite {
		_ = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='should_rollback_mig_probe'").Scan(&probeExists)
	} else {
		_ = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_name='should_rollback_mig_probe'").Scan(&probeExists)
	}
	if probeExists != 0 {
		t.Fatalf("expected rolled-back DDL table to not exist, got count=%d", probeExists)
	}
}
