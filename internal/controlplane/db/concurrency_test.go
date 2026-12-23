package db_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func openPostgresTestDB(t *testing.T) *db.DB {
	t.Helper()
	dsn := os.Getenv("KVCONTROL_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping PostgreSQL concurrency test")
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
	return d
}

func openSQLiteConcurrencyDB(t *testing.T) *db.DB {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "conc.db"))
	if err != nil {
		t.Fatalf("db.Open(sqlite): %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run(sqlite): %v", err)
	}
	return d
}

func runConcurrencySuite(t *testing.T, d *db.DB) {
	ctx := context.Background()

	// 1. Two simultaneous refresh rotations using the same refresh token.
	t.Run("simultaneous_refresh_rotation", func(t *testing.T) {
		suf := fmt.Sprintf("%d", time.Now().UnixNano())
		u, err := d.RegisterUser(ctx, "conc-ref-"+suf+"@kv.io", "RefUser", "hash")
		if err != nil {
			t.Fatalf("RegisterUser: %v", err)
		}
		oldHash := "old-hash-" + suf
		_, err = d.CreateSession(ctx, u.ID, oldHash, "ua", "127.0.0.1", time.Now().UTC().Add(time.Hour))
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}

		var okCount, reuseCount atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				newHash := "new-hash-" + suf + "-" + string(rune('a'+idx))
				_, reuse, err := d.RotateSessionRefresh(ctx, oldHash, newHash, time.Now().UTC().Add(time.Hour))
				if err == nil {
					okCount.Add(1)
				} else if reuse {
					reuseCount.Add(1)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		if okCount.Load() > 1 {
			t.Fatalf("at most 1 concurrent refresh rotation may succeed, got %d", okCount.Load())
		}
		if okCount.Load() == 1 && reuseCount.Load() == 1 {
			sessions, _ := d.ListUserSessions(ctx, u.ID)
			for _, s := range sessions {
				if s.RevokedAt == nil {
					t.Fatalf("expected all sessions revoked after reuse detection")
				}
			}
		}
	})

	// 2. Concurrent removal of multiple owners must leave >= 1 owner.
	t.Run("concurrent_owner_removal", func(t *testing.T) {
		suffix := time.Now().Format("150405000000")
		u1, _ := d.RegisterUser(ctx, "o1-"+suffix+"@kv.io", "O1", "hash")
		u2, _ := d.RegisterUser(ctx, "o2-"+suffix+"@kv.io", "O2", "hash")
		orgCtx := tenancy.WithScope(ctx, tenancy.Scope{ActorUserID: u1.ID, AuthType: "jwt"})
		org, err := d.CreateOrganization(orgCtx, repository.CreateOrgInput{Name: "ConcRem", Slug: "concrem-" + suffix})
		if err != nil {
			t.Fatalf("CreateOrganization: %v", err)
		}
		_, _ = d.UpsertOrgMembership(ctx, org.ID, u2.ID, rbac.RoleOrgOwner)

		var removed atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, uid := range []string{u1.ID, u2.ID} {
			wg.Add(1)
			go func(target string) {
				defer wg.Done()
				<-start
				if err := d.RemoveOrgMember(ctx, org.ID, target); err == nil {
					removed.Add(1)
				}
			}(uid)
		}
		close(start)
		wg.Wait()

		if removed.Load() > 1 {
			t.Fatalf("concurrent owner removal removed %d owners; invariant violated", removed.Load())
		}
		page, _ := d.ListOrgMembers(ctx, org.ID, repository.ListOptions{Limit: 10})
		owners := 0
		for _, m := range page.Items {
			if m.RoleName == rbac.RoleOrgOwner && m.Status == "active" {
				owners++
			}
		}
		if owners < 1 {
			t.Fatalf("organization left with %d owners", owners)
		}
	})

	// 3. Concurrent role demotion of multiple owners must leave >= 1 owner.
	t.Run("concurrent_owner_demotion", func(t *testing.T) {
		suffix := time.Now().Format("150405000000")
		u1, _ := d.RegisterUser(ctx, "d1-"+suffix+"@kv.io", "D1", "hash")
		u2, _ := d.RegisterUser(ctx, "d2-"+suffix+"@kv.io", "D2", "hash")
		orgCtx := tenancy.WithScope(ctx, tenancy.Scope{ActorUserID: u1.ID, AuthType: "jwt"})
		org, err := d.CreateOrganization(orgCtx, repository.CreateOrgInput{Name: "ConcDem", Slug: "concdem-" + suffix})
		if err != nil {
			t.Fatalf("CreateOrganization: %v", err)
		}
		_, _ = d.UpsertOrgMembership(ctx, org.ID, u2.ID, rbac.RoleOrgOwner)

		var demoted atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, uid := range []string{u1.ID, u2.ID} {
			wg.Add(1)
			go func(target string) {
				defer wg.Done()
				<-start
				if _, err := d.UpdateMemberRole(ctx, org.ID, target, rbac.RoleOrgAdmin); err == nil {
					demoted.Add(1)
				}
			}(uid)
		}
		close(start)
		wg.Wait()

		if demoted.Load() > 1 {
			t.Fatalf("concurrent owner demotion demoted %d owners; invariant violated", demoted.Load())
		}
		page, _ := d.ListOrgMembers(ctx, org.ID, repository.ListOptions{Limit: 10})
		owners := 0
		for _, m := range page.Items {
			if m.RoleName == rbac.RoleOrgOwner && m.Status == "active" {
				owners++
			}
		}
		if owners < 1 {
			t.Fatalf("organization left with %d owners", owners)
		}
	})

	// 4. Ownership transfer racing with member removal must leave >= 1 owner.
	t.Run("transfer_racing_with_removal", func(t *testing.T) {
		suffix := time.Now().Format("150405000000")
		u1, _ := d.RegisterUser(ctx, "t1-"+suffix+"@kv.io", "T1", "hash")
		u2, _ := d.RegisterUser(ctx, "t2-"+suffix+"@kv.io", "T2", "hash")
		orgCtx := tenancy.WithScope(ctx, tenancy.Scope{ActorUserID: u1.ID, AuthType: "jwt"})
		org, err := d.CreateOrganization(orgCtx, repository.CreateOrgInput{Name: "ConcTr", Slug: "conctr-" + suffix})
		if err != nil {
			t.Fatalf("CreateOrganization: %v", err)
		}
		_, _ = d.UpsertOrgMembership(ctx, org.ID, u2.ID, rbac.RoleDeveloper)

		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_ = d.TransferOrgOwnership(ctx, org.ID, u1.ID, u2.ID)
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = d.RemoveOrgMember(ctx, org.ID, u2.ID)
		}()
		close(start)
		wg.Wait()

		page, _ := d.ListOrgMembers(ctx, org.ID, repository.ListOptions{Limit: 10})
		owners := 0
		for _, m := range page.Items {
			if m.RoleName == rbac.RoleOrgOwner && m.Status == "active" {
				owners++
			}
		}
		if owners < 1 {
			t.Fatalf("transfer vs removal left organization with %d owners", owners)
		}
	})
}

func TestSQLiteConcurrencyInvariants(t *testing.T) {
	d := openSQLiteConcurrencyDB(t)
	runConcurrencySuite(t, d)
}

func TestPostgresConcurrencyInvariants(t *testing.T) {
	d := openPostgresTestDB(t)
	runConcurrencySuite(t, d)
}
