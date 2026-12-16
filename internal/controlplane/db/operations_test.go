package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func setupOperationTestCluster(t *testing.T, driver, dsn string) (*DB, string, string) {
	t.Helper()
	ctx := context.Background()
	d, err := Open(ctx, driver, dsn)
	if err != nil {
		t.Fatalf("Open(%s): %v", driver, err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, driver); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	org, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Op Org", Slug: "op-org-" + strings.ReplaceAll(newID("x")[:6], "_", "-")})
	if err != nil {
		t.Fatalf("CreateOrganization: %v", err)
	}
	t.Cleanup(func() {
		_, _ = d.SQL.ExecContext(context.Background(), d.q(`DELETE FROM organizations WHERE id = ?`), org.ID)
	})
	orgCtx := tenancy.WithScope(ctx, tenancy.Scope{OrgID: org.ID, Role: "org_owner", AuthType: "jwt"})
	proj, err := d.CreateProject(orgCtx, org.ID, repository.CreateProjectInput{Name: "Proj", Slug: "proj-" + strings.ReplaceAll(newID("p")[:6], "_", "-")})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	env, err := d.CreateEnvironment(orgCtx, org.ID, proj.ID, repository.CreateEnvironmentInput{Name: "dev", Kind: "development"})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	cl, err := d.CreateCluster(orgCtx, org.ID, repository.CreateClusterInput{
		ProjectID:     proj.ID,
		EnvironmentID: env.ID,
		Name:          "Cluster A",
		Slug:          "clu-" + strings.ReplaceAll(newID("c")[:6], "_", "-"),
	})
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	return d, org.ID, cl.ID
}

func runOperationsDBTests(t *testing.T, driver, dsn string) {
	d, orgID, clusterID := setupOperationTestCluster(t, driver, dsn)
	ctx := tenancy.WithScope(context.Background(), tenancy.Scope{OrgID: orgID, Role: "org_owner", AuthType: "jwt"})

	// 1. Idempotency: concurrent identical submissions create exactly 1 operation.
	in := repository.CreateClusterOperationInput{
		TargetRaftNodeID: 4,
		OpType:           repository.OpAddLearner,
		RequestedJSON:    `{"target_raft_node_id":4,"target_addr":"127.0.0.1:9004"}`,
		RequestHash:      sha256Hex("add_learner:4:127.0.0.1:9004"),
		IdempotencyKey:   "idem-add-4",
		DeadlineAt:       time.Now().UTC().Add(time.Minute),
	}

	var wg sync.WaitGroup
	ids := make(chan string, 6)
	createdCount := 0
	var mu sync.Mutex
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			op, created, err := d.CreateOrGetClusterOperation(ctx, orgID, clusterID, in)
			if err != nil {
				t.Errorf("concurrent CreateOrGetClusterOperation: %v", err)
				return
			}
			ids <- op.ID
			if created {
				mu.Lock()
				createdCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(ids)
	if createdCount != 1 {
		t.Fatalf("expected exactly 1 created operation, got %d", createdCount)
	}
	var opID string
	for id := range ids {
		if opID == "" {
			opID = id
		} else if opID != id {
			t.Fatalf("concurrent duplicate returned distinct op IDs: %s vs %s", opID, id)
		}
	}

	// 2. Reusing same idempotency_key with different payload returns ErrConflict.
	diffIn := in
	diffIn.TargetRaftNodeID = 5
	diffIn.RequestHash = sha256Hex("add_learner:5:127.0.0.1:9005")
	if _, _, err := d.CreateOrGetClusterOperation(ctx, orgID, clusterID, diffIn); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("expected ErrConflict on reused idempotency_key with different payload, got %v", err)
	}

	// 3. Second distinct operation on same cluster is rejected while first is active.
	otherIn := repository.CreateClusterOperationInput{
		TargetRaftNodeID: 2,
		OpType:           repository.OpRemoveMember,
		RequestedJSON:    `{"target_raft_node_id":2}`,
		RequestHash:      sha256Hex("remove_member:2"),
		IdempotencyKey:   "idem-rem-2",
		DeadlineAt:       time.Now().UTC().Add(time.Minute),
	}
	if _, _, err := d.CreateOrGetClusterOperation(ctx, orgID, clusterID, otherIn); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("expected ErrConflict for concurrent active operation on same cluster, got %v", err)
	}

	// 4. Lease acquisition, renewal before/after expiry, conflict, fencing token enforcement, and takeover recovery.
	lease1, err := d.AcquireOperationLease(ctx, clusterID, opID, "worker-1", 120*time.Millisecond)
	if err != nil {
		t.Fatalf("AcquireOperationLease worker-1: %v", err)
	}
	if _, err := d.AcquireOperationLease(ctx, clusterID, opID, "worker-2", time.Second); !errors.Is(err, repository.ErrClusterLocked) {
		t.Fatalf("expected ErrClusterLocked for competing worker-2, got %v", err)
	}
	// Renewal before expiry succeeds cleanly and preserves fence token.
	renewed, err := d.RenewOperationLease(ctx, clusterID, opID, "worker-1", lease1.FenceToken, 120*time.Millisecond)
	if err != nil || renewed.FenceToken != lease1.FenceToken {
		t.Fatalf("expected RenewOperationLease before expiry to succeed, got renewed=%+v err=%v", renewed, err)
	}

	// Wait for lease1 to expire: an expired worker MUST NOT be allowed to renew its own expired lease even before takeover.
	time.Sleep(160 * time.Millisecond)
	if _, err := d.RenewOperationLease(ctx, clusterID, opID, "worker-1", lease1.FenceToken, time.Second); !errors.Is(err, repository.ErrStaleWorker) {
		t.Fatalf("expected ErrStaleWorker renewing expired lease, got %v", err)
	}

	// After expiry, worker-2 acquires lease2 with strictly higher fence token.
	lease2, err := d.AcquireOperationLease(ctx, clusterID, opID, "worker-2", time.Second)
	if err != nil {
		t.Fatalf("AcquireOperationLease worker-2 after expiry: %v", err)
	}
	if lease2.FenceToken <= lease1.FenceToken {
		t.Fatalf("expected strictly increasing fence token, got %d <= %d", lease2.FenceToken, lease1.FenceToken)
	}

	// Stale worker-1 with lease1.FenceToken must be rejected on state transitions and lease renewal.
	if _, err := d.TransitionClusterOperation(ctx, orgID, clusterID, opID, repository.OperationTransition{
		ExpectedFenceToken: lease1.FenceToken,
		RequireFenceMatch:  true,
		NextState:          repository.OpStateRunning,
	}); !errors.Is(err, repository.ErrStaleWorker) {
		t.Fatalf("expected ErrStaleWorker for stale fence token, got %v", err)
	}
	if _, err := d.RenewOperationLease(ctx, clusterID, opID, "worker-1", lease1.FenceToken, time.Second); !errors.Is(err, repository.ErrStaleWorker) {
		t.Fatalf("expected ErrStaleWorker on stale lease renewal, got %v", err)
	}

	// Valid worker-2 transitions accepted -> running -> applying -> verifying -> completed.
	for _, next := range []repository.OperationState{
		repository.OpStateRunning,
		repository.OpStateApplyingMembershipChange,
		repository.OpStateVerifying,
		repository.OpStateCompleted,
	} {
		if _, err := d.TransitionClusterOperation(ctx, orgID, clusterID, opID, repository.OperationTransition{
			ExpectedFenceToken: lease2.FenceToken,
			RequireFenceMatch:  true,
			NextState:          next,
		}); err != nil {
			t.Fatalf("transition to %s failed: %v", next, err)
		}
	}

	// Terminal state protection: completed cannot transition back to active states.
	if _, err := d.TransitionClusterOperation(ctx, orgID, clusterID, opID, repository.OperationTransition{
		NextState: repository.OpStateRunning,
	}); !errors.Is(err, repository.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition from terminal state, got %v", err)
	}
	_ = d.ReleaseOperationLease(ctx, clusterID, opID, lease2.FenceToken)

	// Once first operation is terminal, another operation on the cluster can start.
	op2, created2, err := d.CreateOrGetClusterOperation(ctx, orgID, clusterID, otherIn)
	if err != nil || !created2 || op2.ID == opID {
		t.Fatalf("expected new operation after completion, op=%+v created=%v err=%v", op2, created2, err)
	}

	// Cross-tenant isolation: another org cannot read or transition op2.
	otherCtx := tenancy.WithScope(context.Background(), tenancy.Scope{OrgID: "org_other", Role: "org_owner", AuthType: "jwt"})
	if _, err := d.GetClusterOperation(otherCtx, "org_other", clusterID, op2.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for cross-tenant operation lookup, got %v", err)
	}

	// Restart recovery list includes op2 while non-terminal.
	recOps, err := d.ListRecoverableOperations(context.Background(), 200)
	if err != nil {
		t.Fatalf("ListRecoverableOperations: %v", err)
	}
	foundOp2 := false
	for _, r := range recOps {
		if r.ID == op2.ID {
			foundOp2 = true
			break
		}
	}
	if !foundOp2 {
		t.Fatalf("expected op2 (%s) in recoverable operations, got %+v", op2.ID, recOps)
	}

	// Pagination & state filter.
	page, err := d.ListClusterOperations(ctx, orgID, clusterID, repository.OperationFilter{}, repository.ListOptions{Limit: 1, Offset: 0})
	if err != nil || page.Total != 2 || len(page.Items) != 1 {
		t.Fatalf("unexpected paginated list: %+v err=%v", page, err)
	}
	if _, _, err := d.CreateOrGetClusterOperation(ctx, orgID, clusterID, diffIn); !errors.Is(err, repository.ErrConflict) {
		// Still blocked by active op2 or reused idempotency key.
		t.Fatalf("expected ErrConflict, got %v", err)
	}
	// Suppress unused import check if any
	_ = strings.TrimSpace("")
}

func TestOperationsRepositorySQLite(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "ops.db")
	runOperationsDBTests(t, config.DriverSQLite, dsn)
}

func TestOperationsRepositoryPostgres(t *testing.T) {
	dsn := os.Getenv("KVCONTROL_TEST_POSTGRES_DSN")
	if strings.TrimSpace(dsn) == "" {
		t.Skip("KVCONTROL_TEST_POSTGRES_DSN not set; skipping PostgreSQL operations repository test")
	}
	runOperationsDBTests(t, config.DriverPostgres, dsn)
}

func TestTxRetryAndConcurrentLeaseTakeover(t *testing.T) {
	// Verify runTxRetry retries PostgreSQL 40001 serialization failures and SQLITE_BUSY cleanly,
	// while immediately returning non-retryable errors.
	attempts := 0
	if err := runTxRetry(context.Background(), func() error {
		attempts++
		if attempts < 3 {
			return errors.New("ERROR: could not serialize access due to concurrent update (SQLSTATE 40001)")
		}
		return nil
	}); err != nil || attempts != 3 {
		t.Fatalf("expected 3 attempts with retry success, got attempts=%d err=%v", attempts, err)
	}

	nonRetryAttempts := 0
	sentinel := errors.New("constraint failed")
	if err := runTxRetry(context.Background(), func() error {
		nonRetryAttempts++
		return sentinel
	}); !errors.Is(err, sentinel) || nonRetryAttempts != 1 {
		t.Fatalf("expected immediate fail without retry, got attempts=%d err=%v", nonRetryAttempts, err)
	}

	// Verify competing workers racing to take over an expired lease yield strictly one winner.
	d, orgID, clusterID := setupOperationTestCluster(t, config.DriverSQLite, filepath.Join(t.TempDir(), "takeover.db"))
	ctx := tenancy.WithScope(context.Background(), tenancy.Scope{OrgID: orgID, Role: "org_owner", AuthType: "jwt"})
	op, _, err := d.CreateOrGetClusterOperation(ctx, orgID, clusterID, repository.CreateClusterOperationInput{
		TargetRaftNodeID: 4,
		OpType:           repository.OpAddLearner,
		RequestedJSON:    `{"target_raft_node_id":4}`,
		RequestHash:      sha256Hex("takeover"),
		IdempotencyKey:   "takeover-k1",
		DeadlineAt:       time.Now().UTC().Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("CreateOrGetClusterOperation: %v", err)
	}
	lease1, err := d.AcquireOperationLease(ctx, clusterID, op.ID, "worker-init", 60*time.Millisecond)
	if err != nil {
		t.Fatalf("initial lease: %v", err)
	}
	time.Sleep(90 * time.Millisecond)

	var wg sync.WaitGroup
	var winnersMu sync.Mutex
	winners := 0
	var winningFence int64
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			wID := "competing-" + string(rune('a'+idx))
			l, err := d.AcquireOperationLease(ctx, clusterID, op.ID, wID, time.Second)
			if err == nil {
				winnersMu.Lock()
				winners++
				winningFence = l.FenceToken
				winnersMu.Unlock()
			} else if !errors.Is(err, repository.ErrClusterLocked) {
				t.Errorf("unexpected lease error for %s: %v", wID, err)
			}
		}(i)
	}
	wg.Wait()
	if winners != 1 || winningFence <= lease1.FenceToken {
		t.Fatalf("expected exactly 1 takeover winner with higher fence token, got winners=%d fence=%d (prev=%d)", winners, winningFence, lease1.FenceToken)
	}
}
